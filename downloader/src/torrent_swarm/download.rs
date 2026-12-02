//! Pieces coming in: each block into its piece, whole pieces off to be hashed and written, and
//! what a bad hash or a failed write means. Also BEP 52 piece layers fetched for a magnet.

use crate::events::Event;
use crate::layers::Received;
use crate::wire::{BtMessage, Hashes, Piece};
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::Instant;
use tracing::{info, warn};

use super::{
    TorrentSwarm,
    disk::Run,
    in_flight::{InFlight, Stored},
};

impl TorrentSwarm {
    /// BEP 52: asks peers for the piece layers we lack, each from a peer that has some of the
    /// file's pieces (and so must be able to answer) and speaks v2 (a hybrid's v1-only peers
    /// don't know hash requests).
    pub(super) fn request_layers(&mut self) {
        if self.layers.is_empty() {
            return;
        }
        let addrs: Vec<SocketAddr> = self.peers.iter().map(|p| p.remote_addr).collect();
        let (torrent, peers) = (&self.torrent, &self.peers);
        let has = |addr: SocketAddr, file: usize| {
            peers
                .binary_search_by_key(&addr, |p| p.remote_addr)
                .is_ok_and(|i| peers[i].v2 && torrent.pieces_of_file(file).any(|piece| peers[i].they_have(piece)))
        };
        let patience = self.tuning.requests.layer_timeout;
        let requests = self.layers.assign(torrent, &addrs, has, Instant::now(), patience);
        for (addr, req) in requests {
            if let Some(idx) = self.peer_index(addr)
                && self.peers[idx].send(BtMessage::HashRequest(req)).is_err()
            {
                self.drop_peer(idx, "send failed");
            }
        }
    }

    /// BEP 52: piece hashes we asked for; a layer that's complete makes its file's pieces
    /// checkable, so they can be picked.
    pub(super) fn hashes_arrived(&mut self, idx: usize, hashes: Hashes) {
        let addr = self.peers[idx].remote_addr;
        match self.layers.received(&self.torrent, addr, &hashes) {
            Received::Partial => {}
            Received::Layer(file) => {
                info!("piece layer of {:?} in from {addr}", self.torrent.files[file].path);
                self.schedule();
            }
            Received::Bad => {
                warn!("{addr} sent piece hashes that don't add up, disconnecting");
                self.drop_peer(idx, "bad hashes");
                self.ban(addr);
            }
        }
    }

    pub(super) fn block_arrived(&mut self, idx: usize, block: Piece) {
        let peer = &mut self.peers[idx];
        let from = peer.remote_addr;
        if peer.block_received(&block, &self.tuning.requests).is_none() {
            tracing::debug!("{from} sent a block we weren't waiting for, ignoring");
            self.wasted(from, block.len(), "unexpected");
            return;
        }
        self.stat.downloaded += block.len() as u64;
        self.store_block(from, block);
    }

    /// Bytes that came in for nothing.
    pub(super) fn wasted(&mut self, from: SocketAddr, len: u32, why: &'static str) {
        self.stat.wasted += len as u64;
        self.shared.events.emit(Event::BlockWasted {
            info_hash: self.torrent.info_hash,
            addr: from,
            len,
            why,
        });
    }

    /// A block someone (a peer or a web seed) owed us is in: it goes into its piece, and a
    /// piece with every block in goes off to be checked.
    pub(super) fn store_block(&mut self, from: SocketAddr, block: Piece) {
        let piece = block.index;
        let Some(raced) = self.in_flight.get(piece).map(|f| f.racers() > 1) else {
            return;
        };
        let stored = self.in_flight.store(from, &block).expect("in flight");
        if matches!(stored, Stored::Added { .. }) {
            self.disk.unwritten.add(block.data.len());
        }
        match stored {
            Stored::Padding => {}
            Stored::Malformed => {
                warn!("{from} sent a malformed block for piece {piece}, giving up on it there");
                self.release_claim(piece, from);
            }
            Stored::Duplicate => {
                self.wasted(from, block.len(), "lost race");
                if let Some(idx) = self.peer_index(from) {
                    self.refill(idx);
                }
            }
            Stored::Added { blocks_left: 0 } => {
                let in_flight = self.in_flight.finish(piece).expect("stored into it");
                self.cancel_losers(piece, &in_flight);
                self.piece_assembled(piece, in_flight);
            }
            Stored::Added { .. } => {
                if let Some((writes, runs)) = self.in_flight.take_unwritten(piece, self.tuning.memory.write_behind) {
                    self.disk.write(piece, &writes, runs);
                }
                if raced {
                    self.cancel_duplicates(&block, from);
                }
                if let Some(idx) = self.peer_index(from) {
                    self.schedule_peer(idx);
                }
            }
        }
    }

    /// Writes the blocks that have waited `memory.write_wait` for more of their piece to come.
    pub(super) fn write_waiting(&mut self) {
        for (piece, writes, runs) in self.in_flight.take_waited(self.tuning.memory.write_wait) {
            self.disk.write(piece, &writes, runs);
        }
    }

    /// The piece's last block is in: what's left of it in memory is written, and once all of
    /// it is, it's read back and hashed (see `disk`). `piece_done` takes it from there.
    fn piece_assembled(&mut self, piece: u32, mut in_flight: InFlight) {
        self.hashing.insert(piece);
        let (runs, senders) = (in_flight.take_unwritten(), in_flight.senders());
        self.disk.write(piece, &in_flight.writes, runs);
        self.disk.finish(piece, in_flight.writes, senders, in_flight.span);
    }

    pub(super) fn piece_done(&mut self, piece: u32, senders: BTreeSet<SocketAddr>, outcome: Result<bool, String>) {
        self.hashing.remove(&piece);
        match outcome {
            Ok(true) => self.piece_verified(piece, senders),
            Ok(false) => self.piece_failed(piece, senders),
            Err(e) => self.storage_failed(piece, e),
        }
    }

    fn piece_verified(&mut self, piece: u32, senders: BTreeSet<SocketAddr>) {
        let size = self.torrent.nth_piece_size(piece).expect("piece index in range");
        self.stat.verified.set(piece as usize, true);
        self.shared.events.emit(Event::PieceVerified {
            info_hash: self.torrent.info_hash,
            piece,
            len: size,
            peers: senders.into_iter().collect(),
        });
        info!("piece {piece} is completed");
        self.stat.written += size;
        let was_complete = self.stat.completed;
        // what `refresh` would work out, without recounting the whole bitfield per piece
        let wanted = self.stat.wanted[piece as usize];
        if wanted {
            self.stat.left -= size;
        }
        self.stat.completed = self.stat.left == 0;
        if self.stat.completed && !was_complete {
            info!("download complete, {} bytes were received twice", self.stat.wasted);
            if self.partial_seed() {
                // BEP 21: done with what's selected, but not a seed: tell peers we won't ask
                let (size, private, port) = (
                    self.torrent.metadata_size(),
                    self.torrent.private,
                    self.shared.id.advertised_port(),
                );
                let name = self.shared.id.client.name.clone();
                self.broadcast(|peer| peer.send_extended_handshake(size, private, true, port, &name));
            }
        }
        // announcers watch this to send a prompt event=completed rather than waiting for
        // their next periodic announce, which could be minutes away
        self.publish_stats();

        self.broadcast(|peer| {
            peer.send_have(piece)?;
            // one piece fewer to want it for, and perhaps none: the same count as a pass
            // over its bitfield would give, without one per peer per piece
            if wanted && peer.they_have(piece) {
                debug_assert!(
                    peer.of_interest > 0,
                    "{} wasn't counted for piece {piece}",
                    peer.remote_addr
                );
                peer.of_interest = peer.of_interest.saturating_sub(1);
            }
            peer.follow_interest()
        });
        self.schedule();
    }

    /// A piece is downloaded whole from one sender unless it was raced, so a bad one usually
    /// convicts its sender; a raced one can't tell who lied, and is just fetched again.
    fn piece_failed(&mut self, piece: u32, senders: BTreeSet<SocketAddr>) {
        self.shared.events.emit(Event::PieceFailed {
            info_hash: self.torrent.info_hash,
            piece,
            peers: senders.iter().copied().collect(),
        });
        let lone = senders.first().filter(|_| senders.len() == 1).copied();
        match lone.map(|from| (from, self.web_seed_index(from))) {
            Some((_, Some(seed))) => {
                warn!(
                    "piece {piece} from web seed {} failed hash verification",
                    self.web_seeds[seed].url
                );
                self.give_up_web_seed(seed, "sent a bad piece".to_string());
            }
            Some((from, None)) => {
                warn!("piece {piece} from {from} failed hash verification, banning the peer");
                if let Some(idx) = self.peer_index(from) {
                    self.drop_peer(idx, "sent a bad piece");
                }
                self.ban(from);
            }
            None => warn!("piece {piece} failed hash verification, and came from {senders:?}; will retry"),
        }
        self.put_back(piece);
        self.schedule();
    }

    /// Retrying would download the same piece forever into a disk that can't take it, so the
    /// torrent stops here and says why; the resume data keeps what was verified so far.
    fn storage_failed(&mut self, piece: u32, e: String) {
        warn!("couldn't store piece {piece}: {e}; stopping the download");
        self.put_back(piece);
        self.stop_for_storage(e);
    }

    /// A write of some piece's blocks failed. That piece comes round as a `PieceDone` if it
    /// was complete; everything still in flight goes back.
    pub(super) fn write_failed(&mut self, e: String) {
        warn!("couldn't write to disk: {e}; stopping the download");
        self.stop_for_storage(e);
    }

    fn stop_for_storage(&mut self, e: String) {
        if self.stat.storage_error.is_none() {
            self.stat.storage_error = Some(e);
            for (piece, mut f) in self.in_flight.take_all() {
                // what it held in memory goes with it
                let dropped: usize = f.take_unwritten().iter().map(Run::len).sum();
                self.disk.unwritten.sub(dropped);
                for addr in f.claimants() {
                    if let Some(idx) = self.peer_index(addr) {
                        self.peers[idx].forget_piece(piece);
                    }
                }
                self.put_back(piece);
            }
        }
        self.publish_stats();
    }

    /// A block of a raced piece just arrived from `from`: any other racer that asked for the
    /// same block is told not to bother.
    fn cancel_duplicates(&mut self, block: &Piece, from: SocketAddr) {
        let req = block.block();
        let Some(in_flight) = self.in_flight.get(block.index) else {
            return;
        };
        let racers: Vec<SocketAddr> = in_flight.claimants().filter(|&addr| addr != from).collect();
        for addr in racers {
            let Some(idx) = self.peer_index(addr) else {
                continue;
            };
            let peer = &mut self.peers[idx];
            if peer.requested.remove(&req).is_some() && peer.send_cancel(req).is_err() {
                self.drop_peer(idx, "send failed");
            }
        }
    }

    /// A raced piece just completed: every other claimant is told to stop sending the blocks
    /// it still owes. A peer whose socket fails here is dropped.
    fn cancel_losers(&mut self, piece: u32, in_flight: &InFlight) {
        for addr in in_flight.claimants() {
            let Some(idx) = self.peer_index(addr) else {
                continue;
            };
            let peer = &mut self.peers[idx];
            for req in peer.forget_piece(piece) {
                if peer.send_cancel(req).is_err() {
                    self.drop_peer(idx, "send failed");
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::super::test_support::*;
    use super::*;

    /// BEP 3: interested is having something to ask the peer for. A peer with nothing isn't
    /// told so, one that comes by a piece is, and it's taken back once we have the piece too.
    #[tokio::test]
    async fn interest_follows_what_the_peer_has_that_we_still_want() {
        let (swarm, handle, path) = swarm("interest");
        tokio::spawn(swarm.work_loop());

        let mut peer = fake_peer(&handle, "10.0.0.1:6881").await;
        // with nothing declared, this expects no Interested either
        open_with(&mut peer, 0).await;
        peer.send(BtMessage::Have(crate::wire::Have { checked: 1 }))
            .await
            .unwrap();

        let mut said = Vec::new();
        let serving = async {
            while said.last() != Some(&false) {
                match peer.next().await {
                    Some(Ok(BtMessage::Request(req))) => {
                        assert_eq!(said, [true], "asked before saying we're interested");
                        peer.send(block(req)).await.unwrap()
                    }
                    Some(Ok(BtMessage::Interested(_))) => said.push(true),
                    Some(Ok(BtMessage::NotInterested(_))) => said.push(false),
                    Some(Ok(BtMessage::Have(_))) => {}
                    Some(Ok(other)) => panic!("unexpected {other:?}"),
                    other => panic!("peer socket ended: {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), serving).await.unwrap();
        assert_eq!(said, [true, false]);
        let _ = std::fs::remove_file(path);
    }

    /// The swarm looks the piece up in its own bitfields to see whether it's wanted, which a
    /// piece that doesn't exist must never get as far as.
    #[tokio::test]
    async fn a_have_for_a_piece_that_doesnt_exist_costs_the_peer_its_connection_and_nothing_else() {
        let (swarm, handle, path) = swarm("have-out-of-range");
        let mut stats = handle.stats();
        tokio::spawn(swarm.work_loop());

        let mut liar = fake_peer(&handle, "10.0.0.1:6881").await;
        open_with(&mut liar, 0).await;
        liar.send(BtMessage::Have(crate::wire::Have { checked: 9 }))
            .await
            .unwrap();
        let gone = async { while let Some(Ok(_)) = liar.next().await {} };
        tokio::time::timeout(Duration::from_secs(10), gone).await.unwrap();

        let mut seeder = fake_peer(&handle, "10.0.0.2:6881").await;
        open_as_seeder(&mut seeder).await;
        let serving = async {
            loop {
                match seeder.next().await {
                    Some(Ok(BtMessage::Request(req))) => seeder.send(block(req)).await.unwrap(),
                    Some(Ok(_)) => {}
                    other => panic!("peer socket ended: {other:?}"),
                }
            }
        };
        tokio::select! {
            _ = wait_until_complete(&mut stats) => {}
            _ = serving => {}
        }
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn downloads_pieces_from_a_peer_and_announces_them() {
        let (swarm, handle, path) = swarm("happy");
        let mut stats = handle.stats();
        tokio::spawn(swarm.work_loop());

        let mut seeder = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut seeder).await;

        // serve every request, and note every Have the swarm sends back
        let mut haves = Vec::new();
        let serving = async {
            while haves.len() < 3 {
                match seeder.next().await {
                    Some(Ok(BtMessage::Request(req))) => seeder.send(block(req)).await.unwrap(),
                    Some(Ok(BtMessage::Have(have))) => haves.push(have.checked),
                    Some(Ok(other)) => panic!("unexpected {other:?}"),
                    other => panic!("peer socket ended: {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), serving).await.unwrap();
        haves.sort_unstable();
        assert_eq!(
            haves,
            vec![0, 1, 2],
            "BEP 3: every verified piece is announced with Have"
        );

        wait_until_complete(&mut stats).await;
        let stats = stats.borrow().clone();
        assert_eq!(stats.verified_cnt(), 3);
        assert_eq!((stats.left, stats.written), (0, TOTAL));
        assert_eq!(stats.downloaded, TOTAL as u64);
        assert_eq!(std::fs::read(&path).unwrap(), content());
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A piece is downloaded whole from one peer, so a piece that fails its hash convicts its
    /// sender: it's dropped, and refused when it comes back.
    #[tokio::test]
    async fn a_peer_that_sends_a_bad_piece_is_banned() {
        let (swarm, handle, path) = swarm("banned");
        tokio::spawn(swarm.work_loop());

        let mut liar = fake_peer(&handle, "10.0.0.9:6881").await;
        open_as_seeder(&mut liar).await;
        let cut_off = async {
            loop {
                match liar.next().await {
                    Some(Ok(BtMessage::Request(req))) => {
                        let garbage = Piece {
                            index: req.index,
                            begin: req.begin,
                            data: vec![0u8; req.length as usize].into(),
                        };
                        if liar.send(BtMessage::Piece(garbage)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(other)) => panic!("unexpected {other:?}"),
                    Some(Err(_)) | None => break,
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), cut_off)
            .await
            .expect("the swarm should have hung up on the liar");

        let mut again = fake_peer(&handle, "10.0.0.9:6881").await;
        let refused = tokio::time::timeout(Duration::from_secs(5), again.next()).await;
        assert!(
            matches!(refused, Ok(None) | Ok(Some(Err(_)))),
            "the banned peer should be refused without an opening exchange, got {refused:?}"
        );
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A peer that vanishes mid-piece must not keep that piece's slot: another peer has to be
    /// asked for it.
    #[tokio::test]
    async fn pieces_abandoned_by_a_dead_peer_are_requested_from_another() {
        let (swarm, handle, path) = swarm("dead");
        let mut stats = handle.stats();
        tokio::spawn(swarm.work_loop());

        let mut flaky = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut flaky).await;
        let Some(Ok(BtMessage::Request(_))) = flaky.next().await else {
            panic!("expected a request");
        };
        drop(flaky);

        let mut steady = fake_peer(&handle, "10.0.0.2:6881").await;
        open_as_seeder(&mut steady).await;
        let mut asked = BTreeSet::new();
        let serving = async {
            loop {
                match steady.next().await {
                    Some(Ok(BtMessage::Request(req))) => {
                        asked.insert(req.index);
                        steady.send(block(req)).await.unwrap();
                    }
                    Some(Ok(BtMessage::Have(_))) => {
                        if stats.borrow().completed {
                            break;
                        }
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), serving).await.unwrap();
        assert_eq!(
            asked,
            BTreeSet::from([0, 1, 2]),
            "every piece the dead peer held must be re-requested"
        );

        wait_until_complete(&mut stats).await;
        assert_eq!(std::fs::read(&path).unwrap(), content());
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// Serves every request until the torrent is complete.
    async fn serve_until_complete(peer: &mut Wire, stats: &watch::Receiver<TorrentSwarmStats>) {
        let serving = async {
            loop {
                match peer.next().await {
                    Some(Ok(BtMessage::Request(req))) => peer.send(block(req)).await.unwrap(),
                    Some(Ok(BtMessage::Have(_))) if stats.borrow().completed => break,
                    Some(Ok(BtMessage::Have(_))) => {}
                    other => panic!("unexpected {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), serving).await.unwrap();
    }

    /// Waits for the file to hold `bytes` at `at`.
    async fn wait_for_bytes_on_disk(path: &std::path::Path, at: usize, bytes: &[u8]) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while std::fs::read(path).unwrap()[at..at + bytes.len()] != *bytes {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the block should have been written");
    }

    /// A block is on disk before its piece is complete, and the piece is verified from there:
    /// blocks answered in the reverse of the order they were asked for still make the file.
    #[tokio::test]
    async fn blocks_are_written_as_they_arrive_and_the_piece_checked_from_disk() {
        let (mut swarm, handle, path) = swarm("write-first");
        swarm.tuning.memory.write_behind = 1;
        let mut stats = handle.stats();
        tokio::spawn(swarm.work_loop());

        let mut seeder = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut seeder).await;
        let Some(Ok(BtMessage::Request(first))) = seeder.next().await else {
            panic!("expected a request");
        };
        seeder.send(block(first)).await.unwrap();
        let at = first.index as usize * PIECE + first.begin as usize;
        wait_for_bytes_on_disk(&path, at, &content()[at..at + first.length as usize]).await;
        assert_eq!(stats.borrow().verified_cnt(), 0, "its piece isn't complete");

        let serving = async {
            let mut asked = vec![];
            loop {
                match tokio::time::timeout(Duration::from_millis(100), seeder.next()).await {
                    Ok(Some(Ok(BtMessage::Request(req)))) => asked.push(req),
                    Ok(Some(Ok(BtMessage::Have(_)))) if stats.borrow().completed => break,
                    Ok(Some(Ok(BtMessage::Have(_)))) => {}
                    Ok(other) => panic!("unexpected {other:?}"),
                    // nothing more is asked until these are answered: last asked, first sent
                    Err(_) => {
                        while let Some(req) = asked.pop() {
                            seeder.send(block(req)).await.unwrap();
                        }
                    }
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), serving).await.unwrap();
        wait_until_complete(&mut stats).await;
        assert_eq!(std::fs::read(&path).unwrap(), content());
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A block whose piece gets no more for a while is written by the time `write_wait` is up,
    /// though fewer than `write_behind` of the piece's blocks are waiting.
    #[tokio::test]
    async fn a_block_left_waiting_is_written_after_a_while() {
        let (mut swarm, handle, path) = swarm("write-wait");
        assert!(
            swarm.tuning.memory.write_behind > 1,
            "one block alone isn't written for the count"
        );
        swarm.tuning.memory.write_wait = Duration::from_millis(50);
        tokio::spawn(swarm.work_loop());

        let mut seeder = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut seeder).await;
        let Some(Ok(BtMessage::Request(first))) = seeder.next().await else {
            panic!("expected a request");
        };
        seeder.send(block(first)).await.unwrap();
        let at = first.index as usize * PIECE + first.begin as usize;
        wait_for_bytes_on_disk(&path, at, &content()[at..at + first.length as usize]).await;
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A peer delivers one block of a piece and vanishes. The piece is kept as it is, and the
    /// next peer is asked for the rest of it and not for the block that's on disk.
    #[tokio::test]
    async fn a_piece_given_up_part_way_is_taken_up_where_it_was_left() {
        let (swarm, handle, path) = swarm("taken-up");
        let mut stats = handle.stats();
        tokio::spawn(swarm.work_loop());

        let mut flaky = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut flaky).await;
        let Some(Ok(BtMessage::Request(had))) = flaky.next().await else {
            panic!("expected a request");
        };
        flaky.send(block(had)).await.unwrap();
        // the swarm has it once it asks for more
        let Some(Ok(BtMessage::Request(_))) = flaky.next().await else {
            panic!("expected another request");
        };
        drop(flaky);
        let at = had.index as usize * PIECE + had.begin as usize;
        wait_for_bytes_on_disk(&path, at, &content()[at..at + had.length as usize]).await;

        let mut steady = fake_peer(&handle, "10.0.0.2:6881").await;
        open_as_seeder(&mut steady).await;
        let mut asked = vec![];
        let serving = async {
            loop {
                match steady.next().await {
                    Some(Ok(BtMessage::Request(req))) => {
                        asked.push(req);
                        steady.send(block(req)).await.unwrap();
                    }
                    Some(Ok(BtMessage::Have(_))) if stats.borrow().completed => break,
                    Some(Ok(BtMessage::Have(_))) => {}
                    other => panic!("unexpected {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), serving).await.unwrap();
        assert!(
            !asked.contains(&had),
            "the block on disk was asked for again: {asked:?}"
        );
        // three blocks, three and two, less the one on disk
        assert_eq!(asked.len(), 7, "every other block once: {asked:?}");
        wait_until_complete(&mut stats).await;
        assert_eq!(std::fs::read(&path).unwrap(), content());
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A peer delivers one wrong block of a piece and vanishes, and the next peer finishes the
    /// piece. It fails its hash, with two senders and so nobody to convict; fetched again whole
    /// from the peer that's left, over what was written, it passes.
    #[tokio::test]
    async fn what_a_given_up_piece_left_on_disk_doesnt_convict_the_next_peer() {
        let (mut swarm, handle, path) = swarm("stale-block");
        swarm.tuning.memory.write_behind = 1;
        let mut stats = handle.stats();
        tokio::spawn(swarm.work_loop());

        let mut flaky = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut flaky).await;
        let Some(Ok(BtMessage::Request(req))) = flaky.next().await else {
            panic!("expected a request");
        };
        let wrong = vec![0xAA; req.length as usize];
        let stale = Piece {
            index: req.index,
            begin: req.begin,
            data: wrong.clone().into(),
        };
        flaky.send(BtMessage::Piece(stale)).await.unwrap();
        wait_for_bytes_on_disk(&path, req.index as usize * PIECE + req.begin as usize, &wrong).await;
        drop(flaky);

        let mut steady = fake_peer(&handle, "10.0.0.2:6881").await;
        open_as_seeder(&mut steady).await;
        serve_until_complete(&mut steady, &stats).await;
        wait_until_complete(&mut stats).await;
        assert_eq!(std::fs::read(&path).unwrap(), content());
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A piece that failed its hash is on disk as it came; downloaded again, it's written over
    /// and passes.
    #[tokio::test]
    async fn a_piece_that_failed_its_hash_is_written_over() {
        let (mut swarm, handle, path) = swarm("rewritten");
        swarm.tuning.memory.write_behind = 1;
        let mut stats = handle.stats();
        tokio::spawn(swarm.work_loop());

        let mut liar = fake_peer(&handle, "10.0.0.9:6881").await;
        open_as_seeder(&mut liar).await;
        let cut_off = async {
            while let Some(Ok(BtMessage::Request(req))) = liar.next().await {
                let garbage = Piece {
                    index: req.index,
                    begin: req.begin,
                    data: vec![0x55; req.length as usize].into(),
                };
                if liar.send(BtMessage::Piece(garbage)).await.is_err() {
                    break;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), cut_off)
            .await
            .expect("the swarm should have hung up on the liar");
        assert!(
            std::fs::read(&path).unwrap().contains(&0x55),
            "what it sent was written"
        );

        let mut honest = fake_peer(&handle, "10.0.0.2:6881").await;
        open_as_seeder(&mut honest).await;
        serve_until_complete(&mut honest, &stats).await;
        wait_until_complete(&mut stats).await;
        assert_eq!(std::fs::read(&path).unwrap(), content());
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}
