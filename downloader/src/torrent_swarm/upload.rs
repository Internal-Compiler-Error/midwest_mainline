//! Serving peers: block requests read off disk and sent as the upload limit allows, the
//! choking algorithm, ut_metadata pieces and BEP 52 hash requests.

use crate::events::Event;
use crate::layers::{self, Answer};
use crate::peer::parse_ut_metadata_request;
use crate::protocol::{MAX_SERVED_BLOCK, METADATA_PIECE_SIZE};
use crate::storage::TorrentStorage;
use crate::tuning::Sharing;
use crate::wire::{BlockRef, BtMessage, HashRequest, Hashes, Piece};
use rand::seq::IndexedRandom;
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tracing::warn;

use super::{SwarmEvent, TorrentSwarm};

/// Bytes a peer may have accepted from us and not yet taken off the socket: read off disk,
/// held by the upload limit, or queued for its writer. Requests past it are rejected, or a peer
/// that asks for much and reads little would have us hold blocks in memory for it. As deep as
/// the queue our `reqq` advertises to it, at the usual block size.
pub(super) fn max_upload_backlog(queued_limit: usize) -> usize {
    queued_limit * crate::protocol::BLOCK_SIZE
}

/// The blocks `requests` are for, in their order. Requests that follow one another in the
/// torrent (a peer asks for a piece's blocks in order, and for the next piece after it) are
/// one read, however many they are, and their blocks are parts of what it read: a call to the
/// system and an allocation a run, where a read a block was most of what an upload cost.
fn read_runs(storage: &TorrentStorage, requests: &[BlockRef]) -> Vec<anyhow::Result<Piece>> {
    let mut blocks = Vec::with_capacity(requests.len());
    let mut ranges = requests
        .iter()
        .map(|r| storage.block_range(r.index, r.begin, r.length))
        .peekable();
    while let Some(first) = ranges.next() {
        let mut run = match first {
            Ok(range) => range,
            Err(e) => {
                blocks.push(Err(e));
                continue;
            }
        };
        let from = blocks.len();
        let mut ends = vec![run.end];
        while let Some(next) = ranges.next_if(|next| next.as_ref().is_ok_and(|next| next.start == run.end)) {
            run.end = next.expect("checked").end;
            ends.push(run.end);
        }
        match storage.read_range(run.clone()) {
            Ok(data) => {
                let data = bytes::Bytes::from(data);
                let mut start = run.start;
                for (request, end) in requests[from..].iter().zip(ends) {
                    blocks.push(Ok(Piece {
                        index: request.index,
                        begin: request.begin,
                        data: data.slice((start - run.start) as usize..(end - run.start) as usize),
                    }));
                    start = end;
                }
            }
            Err(e) => {
                let e = format!("{e:#}");
                blocks.extend(ends.iter().map(|_| Err(anyhow::anyhow!("{e}"))));
            }
        }
    }
    blocks
}

/// What serving peers keeps besides each peer's own queue.
#[derive(Default)]
pub(super) struct Uploads {
    /// blocks read off disk that the upload limit didn't allow out yet, oldest first;
    /// housekeeping sends what the limit allows
    pub(super) held: VecDeque<(SocketAddr, Piece)>,
    /// Requests accepted from each peer that aren't being read yet, in the order they came.
    /// A peer in here has a read under way, which takes these when it's back: one read at a
    /// time a peer, each of everything the peer asked for during the last.
    pub(super) to_read: HashMap<SocketAddr, Vec<BlockRef>>,
    /// hash requests being answered from data on disk, at most `sharing.hash_reads` of the tuning
    pub(super) hash_reads: usize,
    pub(super) hash_trees: layers::HashTrees,
    /// how many regular (non-optimistic) upload slots there are
    pub(super) slots: Slots,
    /// when the last choking round measured what each peer had taken
    pub(super) measured: Option<Instant>,
}

/// How many regular (non-optimistic) upload slots there are, worked out again at each
/// choking round from what the peers that had one took.
///
/// Other clients fix the count at a handful, which made sense when each upload cost a thread
/// and a disk arm; here a slot costs a queue, so what limits them is the line. While the
/// peers served average `slot_rate` each there is plainly upload enough, and half as many
/// again get a slot. When they average less, either the line is full or the peers are slow,
/// and a socket looks the same either way. What tells them apart is what more peers do to
/// the ones already served: half as many again are let in on trial, and if those served
/// before kept their rate the line had room and the count goes on up, while if they lost
/// some of it the line is full and the newcomers' slots are taken back. A full line is known
/// without a trial when our own upload limit is holding blocks back.
///
/// On a full line the count comes down when the peers average under half of `slot_rate`, to
/// what the upload carries at that rate: too many for any to get on is worse than a few
/// served properly. After a trial that found the line full the next waits, twice as long
/// each time, so a line that stays full isn't made to prove it every round.
#[derive(Default)]
pub(super) struct Slots {
    count: usize,
    trial: Option<Trial>,
    /// choking rounds to let pass before the next trial, and how many have
    rest: u32,
    rested: u32,
}

/// More peers let in to see whether the line has room for them.
struct Trial {
    /// the peers that had a slot before, and what each was taking
    before: Vec<(SocketAddr, f64)>,
    added: usize,
}

/// What the peers of a trial's `before` may lose of their rate, as a share of it, with the
/// line still counted as having room. Half as many peers again on a full line leave them two
/// thirds, and between two rounds on a line with room a tenth comes and goes.
const KEPT_UP: f64 = 0.85;
/// The most rounds between two trials on a line that keeps turning out full.
const LONGEST_REST: u32 = 16;

impl Trial {
    /// Whether the peers served before the trial are still taking what they were, of those
    /// that are still served. With none of them left there's nothing to go by, and no.
    fn kept_up(&self, served: &[(SocketAddr, f64)]) -> bool {
        let (mut before, mut now) = (0.0, 0.0);
        for (addr, was) in &self.before {
            if let Some((_, is)) = served.iter().find(|(served, _)| served == addr) {
                before += was;
                now += is;
            }
        }
        before > 0.0 && now >= KEPT_UP * before
    }
}

impl Slots {
    /// As of the last round; before the first, the fewest there may be.
    pub(super) fn count(&self, tuning: &Sharing) -> usize {
        self.count.max(tuning.upload_slots)
    }

    /// The count for the next round. `served` is the interested peers that had a slot and
    /// the bytes a second each took since the last round, `held_back` whether the upload
    /// limit is keeping blocks from going out, and `room` whether there's memory for more
    /// peers' blocks (see `Memory::unsent_total`).
    ///
    /// Never fewer than the fewest there may be, nor more than are asking, or the count
    /// would run on while few peers ask and unchoke a crowd at once when more turn up.
    pub(super) fn round(
        &mut self,
        served: &[(SocketAddr, f64)],
        interested: usize,
        held_back: bool,
        room: bool,
        tuning: &Sharing,
    ) -> usize {
        let slots = self.count(tuning);
        let trial = self.trial.take();
        let worth = tuning.slot_rate as f64;
        let rate: f64 = served.iter().map(|(_, rate)| rate).sum();
        let each = rate / served.len().max(1) as f64;
        // on a full line: fewer if the upload is spread too thin, else as many as there were
        let full = |slots: usize| match each < worth / 2.0 {
            true => slots.min((rate / worth) as usize),
            false => slots,
        };
        let more = slots + (slots / 2).max(1);

        let mut try_more = false;
        let next = if served.is_empty() {
            slots
        } else if each >= worth {
            (self.rest, self.rested) = (0, 0);
            if room { more } else { slots }
        } else if held_back {
            full(slots - trial.map_or(0, |trial| trial.added))
        } else {
            match trial.map(|trial| (trial.kept_up(served), trial.added)) {
                Some((true, _)) => {
                    (self.rest, self.rested) = (0, 0);
                    try_more = room;
                    if room { more } else { slots }
                }
                Some((false, added)) => {
                    (self.rest, self.rested) = ((self.rest * 2).clamp(2, LONGEST_REST), 0);
                    full(slots - added)
                }
                None if self.rested >= self.rest && room => {
                    try_more = true;
                    more
                }
                None => {
                    self.rested += 1;
                    slots
                }
            }
        };
        self.count = next.min(interested).max(tuning.upload_slots);
        if try_more && self.count > slots {
            self.trial = Some(Trial {
                before: served.to_vec(),
                added: self.count - slots,
            });
        }
        self.count
    }
}

impl TorrentSwarm {
    /// BEP 9: we always have the full metadata, so any piece of it in range is served.
    pub(super) fn serve_metadata(&mut self, idx: usize, payload: &[u8]) {
        let Some(piece) = parse_ut_metadata_request(payload) else {
            return;
        };
        let info = &self.torrent.raw_info;
        let start = piece as usize * METADATA_PIECE_SIZE;
        if start >= info.len() {
            return;
        }
        let data = &info[start..(start + METADATA_PIECE_SIZE).min(info.len())];
        let total_size = self.torrent.metadata_size();
        if self.peers[idx].send_metadata_piece(piece, total_size, data).is_err() {
            self.drop_peer(idx, "send failed");
        }
    }

    /// BEP 52: hashes at or above the piece layer come from the layers we have; below it,
    /// from the data of pieces we've verified, read on the disk threads (`answer_from_data`).
    /// A hybrid whose halves disagree answers nothing: its v2 hashes aren't to be trusted.
    pub(super) fn answer_hash_request(&mut self, idx: usize, req: HashRequest) {
        let reply = match layers::pieces_for(&self.torrent, &req) {
            _ if !self.torrent.v2_consistent() => BtMessage::HashReject(req),
            Some(pieces) => {
                let had = pieces.clone().all(|p| self.stat.verified[p as usize]);
                if had && self.uploads.hash_reads < self.tuning.sharing.hash_reads {
                    self.answer_from_data(self.peers[idx].remote_addr, req, pieces);
                    return;
                }
                BtMessage::HashReject(req)
            }
            None => match self
                .uploads
                .hash_trees
                .answer(&self.torrent, self.peers[idx].remote_addr, req)
            {
                Answer::Now(Some(hashes)) => BtMessage::Hashes(hashes),
                Answer::Now(None) => BtMessage::HashReject(req),
                Answer::Queued => return,
                Answer::Build(build) => {
                    let events = self.events_tx.clone();
                    self.shared.disk.spawn(move || {
                        let answers = build();
                        if let Some(events) = events.upgrade() {
                            let _ = events.blocking_send(SwarmEvent::HashTreeBuilt(answers));
                        }
                    });
                    return;
                }
            },
        };
        if self.peers[idx].send(reply).is_err() {
            self.drop_peer(idx, "send failed");
        }
    }

    /// Sends blocks the upload limit held back, as far as it allows now. A block for a peer
    /// that has since gone is dropped.
    pub(super) fn send_held_uploads(&mut self) {
        while let Some((to, block)) = self.uploads.held.pop_front() {
            let Some(idx) = self.peer_index(to) else {
                continue;
            };
            if let Some(block) = self.deliver(idx, block) {
                self.uploads.held.push_front((to, block));
                break;
            }
        }
    }

    /// Sends a block read for the peer at `idx`, if it still wants it (no Cancel came) and may
    /// have it: it isn't choked, or the piece is one it was granted (BEP 6 asks that a choke
    /// not take those back, so one accepted before the choke goes out too). Otherwise it's
    /// rejected. A block stays in the peer's `uploads` until it's sent, and is handed back if
    /// the upload limit says not yet.
    fn deliver(&mut self, idx: usize, block: Piece) -> Option<Piece> {
        let peer = &mut self.peers[idx];
        let request = block.block();
        if !peer.wants_upload(&request) {
            return None;
        }
        let entitled = !peer.choked_them || peer.granted_fast(request.index);
        if entitled && !self.shared.limiter.take_upload(block.len() as usize) {
            return Some(block);
        }
        peer.take_upload(&request);
        let sent = if entitled {
            self.stat.uploaded += block.len() as u64;
            peer.send_block(block)
        } else {
            peer.send_reject(request)
        };
        if sent.is_err() {
            self.drop_peer(idx, "send failed");
        }
        None
    }

    /// BEP 3: a choked peer isn't entitled to any data, but for the pieces BEP 6 had us grant
    /// it (`grant_allowed_fast`). BEP 6 also turns "ignore it" into "must say so": once Fast
    /// Extension is negotiated a declined request needs an explicit RejectRequest, which
    /// `send_reject` no-ops on its own if it isn't.
    pub(super) fn serve_request(&mut self, idx: usize, request: BlockRef) {
        let peer = &mut self.peers[idx];
        let entitled = !peer.choked_them || peer.allowed_fast(&request);

        // never serve a piece we haven't hash-verified, nor a block size or queue depth past
        // what a well-behaved peer asks for: each accepted request costs a disk read and its
        // block in memory until sent
        let verified = self.stat.verified.get(request.index as usize).is_some_and(|b| *b)
            && peer
                .super_seed
                .as_ref()
                .is_none_or(|view| view.offered.contains(&request.index));
        let sane = request.length > 0 && request.length <= MAX_SERVED_BLOCK;
        let room = peer.queued_uploads() < peer.queued_limit
            && peer.upload_backlog() + request.length as usize <= max_upload_backlog(peer.queued_limit)
            && self.shared.unsent.load(Ordering::Relaxed) < self.tuning.memory.unsent_total;
        if !entitled || !verified || !sane || !room {
            if peer.send_reject(request).is_err() {
                self.drop_peer(idx, "send failed");
            }
            return;
        }

        if !peer.accept_upload(request) {
            // asked twice; the first one is already on its way
            return;
        }
        if peer.choked_them {
            tracing::debug!(parent: &peer.span, ?request, "serving an allowed fast piece to a choked peer");
            peer.spend_allowed_fast(&request);
        }
        let to = peer.remote_addr;
        match self.uploads.to_read.get_mut(&to) {
            Some(waiting) => waiting.push(request),
            None => self.read_for(to, vec![request]),
        }
    }

    /// Reads `requests` for the peer at `to`, off this loop, so a slow disk doesn't hold up
    /// every other peer; the blocks come back as one event and go to the socket then. Until
    /// they do, what else the peer asks for waits (`Uploads::to_read`) and is the next read. A
    /// peer keeps hundreds of requests with us and they come many to a packet, so a read is
    /// mostly of many blocks, and blocks that follow one another are read as one (`read_runs`).
    fn read_for(&mut self, to: SocketAddr, requests: Vec<BlockRef>) {
        self.uploads.to_read.insert(to, vec![]);
        let storage = self.storage.clone();
        let events = self.events_tx.clone();
        self.shared.disk.spawn(move || {
            let blocks = read_runs(&storage, &requests)
                .into_iter()
                .zip(&requests)
                .map(|(block, &request)| {
                    block.map_err(|e| {
                        warn!("couldn't read {request:?} for {to}: {e:#}");
                        request
                    })
                })
                .collect();
            if let Some(events) = events.upgrade() {
                let _ = events.blocking_send(SwarmEvent::BlocksRead { to, blocks });
            }
        });
    }

    /// Answers a hash request below the piece layer from `pieces`' data, read and hashed on the
    /// disk threads; the answer (or a reject, if the data didn't hash right) comes back as
    /// `HashesRead`.
    pub(super) fn answer_from_data(&mut self, to: SocketAddr, req: HashRequest, pieces: std::ops::Range<u32>) {
        self.uploads.hash_reads += 1;
        let (torrent, storage, events) = (self.torrent.clone(), self.storage.clone(), self.events_tx.clone());
        self.shared.disk.spawn(move || {
            let answer = layers::answer_from_data(&torrent, &req, |piece| {
                debug_assert!(pieces.contains(&piece));
                storage.read_piece(piece).ok()
            });
            let reply = match answer {
                Some(hashes) => BtMessage::Hashes(hashes),
                None => {
                    warn!("couldn't answer {to}'s hash request from pieces {pieces:?} on disk");
                    BtMessage::HashReject(req)
                }
            };
            if let Some(events) = events.upgrade() {
                let _ = events.blocking_send(SwarmEvent::HashesRead { to, reply });
            }
        });
    }

    pub(super) fn hashes_read(&mut self, to: SocketAddr, reply: BtMessage) {
        self.uploads.hash_reads -= 1;
        self.send_hash_reply(to, reply);
    }

    /// The answers to the requests that waited for a file's tree to be built.
    pub(super) fn hash_tree_built(&mut self, answers: Vec<(SocketAddr, Hashes)>) {
        for (to, hashes) in answers {
            self.send_hash_reply(to, BtMessage::Hashes(hashes));
        }
    }

    fn send_hash_reply(&mut self, to: SocketAddr, reply: BtMessage) {
        if let Some(idx) = self.peer_index(to)
            && self.peers[idx].send(reply).is_err()
        {
            self.drop_peer(idx, "send failed");
        }
    }

    /// A read for the peer at `to` is back: its blocks are sent, and what the peer asked for
    /// meanwhile and still wants is read next.
    pub(super) fn send_blocks(&mut self, to: SocketAddr, blocks: Vec<Result<Piece, BlockRef>>) {
        for block in blocks {
            self.send_block(to, block);
        }
        let mut waiting = self.uploads.to_read.remove(&to).unwrap_or_default();
        let Some(idx) = self.peer_index(to) else {
            return;
        };
        waiting.retain(|request| self.peers[idx].wants_upload(request));
        if !waiting.is_empty() {
            self.read_for(to, waiting);
        }
    }

    /// Second half of `serve_request`: the bytes are in hand (or the read failed, in which
    /// case the request is declined). The peer may have been choked or dropped meanwhile.
    fn send_block(&mut self, to: SocketAddr, block: Result<Piece, BlockRef>) {
        let Some(idx) = self.peer_index(to) else {
            return;
        };
        match block {
            Ok(block) => {
                if let Some(block) = self.deliver(idx, block) {
                    self.uploads.held.push_back((to, block));
                }
            }
            Err(request) => {
                let peer = &mut self.peers[idx];
                if peer.take_upload(&request) && peer.send_reject(request).is_err() {
                    self.drop_peer(idx, "send failed");
                }
            }
        }
    }

    /// A peer that just declared interest gets a free upload slot now rather than at the next
    /// choking round, up to 10 s away; the round still decides who keeps one.
    pub(super) fn unchoke_if_slot_free(&mut self, idx: usize) {
        let unchoked = self.peers.iter().filter(|p| !p.choked_them).count();
        let peer = &mut self.peers[idx];
        if !peer.choked_them || unchoked >= self.uploads.slots.count(&self.tuning.sharing) {
            return;
        }
        self.shared.events.emit(Event::ChokeChanged {
            info_hash: self.torrent.info_hash,
            addr: peer.remote_addr,
            choked: false,
            by_us: true,
        });
        if peer.unchoke().is_err() {
            self.drop_peer(idx, "send failed");
        }
    }

    /// Unchoking, run periodically. How many peers get a slot follows what the unchoked ones
    /// took since the last round (`Slots`). Which ones: the interested peers (those who
    /// want to download from us) ranked by the download rate they've been giving us, since
    /// reciprocation is the point, and among those giving the same by how fast they take what
    /// we send. A seed is given nothing by anyone, so there it's the second alone, and the
    /// slots go to whoever makes the most of them. Every `optimistic_every` rounds, one
    /// additional peer is unchoked at random so a new or under-rated peer gets a chance to
    /// prove itself instead of the same top N being unchoked forever.
    pub(super) fn run_choking_algorithm(&mut self, round: u64) {
        let now = Instant::now();
        let elapsed = self.uploads.measured.replace(now).map_or(Duration::ZERO, |at| now - at);
        for peer in &mut self.peers {
            peer.measure_upload(elapsed);
        }
        let served: Vec<(SocketAddr, f64)> = self
            .peers
            .iter()
            .filter(|p| p.interested_us && !p.choked_them)
            .map(|p| (p.remote_addr, p.stats.tx_rate))
            .collect();
        let mut interested: Vec<(SocketAddr, f64, f64)> = self
            .peers
            .iter()
            .filter(|p| p.interested_us)
            .map(|p| (p.remote_addr, p.stats.rx_rate, p.stats.tx_rate))
            .collect();
        interested.sort_by(|a, b| b.1.total_cmp(&a.1).then(b.2.total_cmp(&a.2)));

        let unsent = self.shared.unsent.load(Ordering::Relaxed);
        let room = unsent < self.tuning.memory.unsent_total / 2;
        // `RUST_LOG=downloader::choke=debug` shows how the slot count follows the upload
        tracing::debug!(
            target: "downloader::choke",
            "{} interested, {} of them unchoked took {} KiB/s, {} slots were allowed, {} KiB wait to be sent",
            interested.len(),
            served.len(),
            served.iter().map(|(_, rate)| rate).sum::<f64>() as usize / 1024,
            self.uploads.slots.count(&self.tuning.sharing),
            unsent / 1024
        );
        let held_back = !self.uploads.held.is_empty();
        let slots = self
            .uploads
            .slots
            .round(&served, interested.len(), held_back, room, &self.tuning.sharing);
        let mut to_unchoke: Vec<SocketAddr> = interested.iter().take(slots).map(|p| p.0).collect();

        if round.is_multiple_of(self.tuning.sharing.optimistic_every as u64) {
            let candidates: Vec<_> = interested.iter().filter(|p| !to_unchoke.contains(&p.0)).collect();
            if let Some(pick) = candidates.choose(&mut rand::rng()) {
                to_unchoke.push(pick.0);
            }
        }

        for peer in &self.peers {
            let should_unchoke = to_unchoke.contains(&peer.remote_addr);
            if should_unchoke == peer.choked_them {
                self.shared.events.emit(Event::ChokeChanged {
                    info_hash: self.torrent.info_hash,
                    addr: peer.remote_addr,
                    choked: !should_unchoke,
                    by_us: true,
                });
            }
        }
        self.broadcast(|peer| {
            let should_unchoke = to_unchoke.contains(&peer.remote_addr);
            if should_unchoke && peer.choked_them {
                peer.unchoke()
            } else if !should_unchoke && !peer.choked_them {
                peer.choke()
            } else {
                Ok(())
            }
        });
    }
}

#[cfg(test)]
mod test {
    use super::super::test_support::*;
    use super::{Slots, max_upload_backlog, read_runs};
    use crate::tuning::Sharing;
    use std::net::SocketAddr;

    const KIB: f64 = 1024.0;

    /// `n` peers with a slot, taking `each` KiB/s.
    fn served(n: usize, each: f64) -> Vec<(SocketAddr, f64)> {
        (0..n)
            .map(|i| {
                (
                    SocketAddr::from(([10, 0, (i / 256) as u8, (i % 256) as u8], 6881)),
                    each * KIB,
                )
            })
            .collect()
    }

    /// While the peers served take a slot's worth each, half as many again get one, as far
    /// as peers ask and memory allows, and never fewer than the fewest there may be.
    #[test]
    fn slots_grow_while_each_peer_takes_enough() {
        let tuning = Sharing::default();
        assert_eq!((tuning.upload_slots, tuning.slot_rate), (4, 16 * 1024));
        let mut slots = Slots::default();
        assert_eq!(slots.round(&[], 100, false, true, &tuning), 4, "nobody served yet");
        assert_eq!(slots.round(&served(4, 1024.0), 100, false, true, &tuning), 6);
        assert_eq!(slots.round(&served(6, 1024.0), 100, false, true, &tuning), 9);
        assert_eq!(
            slots.round(&served(9, 1024.0), 100, false, false, &tuning),
            9,
            "no memory for more"
        );
        assert_eq!(
            slots.round(&served(9, 1024.0), 11, false, true, &tuning),
            11,
            "eleven ask"
        );
        assert_eq!(
            slots.round(&served(3, 1024.0), 3, false, true, &tuning),
            4,
            "the fewest"
        );
    }

    /// Peers that take little each may be slow peers on a line with room, or a full line.
    /// More are let in on trial: where those served before keep their rate the count goes on
    /// up, though every share is small.
    #[test]
    fn slow_peers_on_a_line_with_room_all_get_slots() {
        let tuning = Sharing::default();
        let mut slots = Slots::default();
        slots.round(&[], 40, false, true, &tuning);
        // each takes 5 KiB/s, under half a slot's worth, however many there are
        let mut count = 4;
        for expected in [6, 9, 13, 19, 28, 40, 40] {
            count = slots.round(&served(count, 5.0), 40, false, true, &tuning);
            assert_eq!(count, expected);
        }
    }

    /// On a full line the peers let in on trial take their rate from the ones served before,
    /// so their slots are taken back; the next trial waits, and longer after each that fails.
    #[test]
    fn a_full_line_takes_back_the_slots_it_tried_and_tries_less_often() {
        let tuning = Sharing::default();
        let mut slots = Slots::default();
        slots.round(&[], 100, false, true, &tuning);
        // 20 slots, the line carrying 240 KiB/s: 12 KiB/s each
        let mut count = 4;
        while count < 20 {
            count = slots.round(&served(count, 64.0), 20, false, true, &tuning);
        }
        let full = |count: usize| served(count, 240.0 / count as f64);

        let mut trials = vec![];
        for round in 0..40 {
            let next = slots.round(&full(count), 100, false, true, &tuning);
            if next > count {
                trials.push(round);
                assert_eq!(next, 30);
                // the thirty share what the twenty had
                assert_eq!(slots.round(&full(30), 100, false, true, &tuning), 20);
            } else {
                assert_eq!(next, 20);
            }
        }
        assert_eq!(
            trials,
            [0, 3, 8, 17, 34],
            "2, 4, 8 and 16 rounds apart, then 16 for good"
        );
    }

    /// The upload limit holding blocks back says the line is full without a trial. Then the
    /// count stays while each peer gets half a slot's worth, and comes down to what the
    /// upload carries when they get less.
    #[test]
    fn a_line_known_to_be_full_holds_its_slots_or_sheds_them() {
        let tuning = Sharing::default();
        let mut slots = Slots::default();
        let mut count = 4;
        slots.round(&[], 100, true, true, &tuning);
        while count < 40 {
            count = slots.round(&served(count, 64.0), 40, true, true, &tuning);
        }
        // 400 KiB/s between forty is 10 KiB/s each: under a slot's worth, over half of it
        assert_eq!(slots.round(&served(40, 10.0), 100, true, true, &tuning), 40);
        // 160 KiB/s between them is 4 KiB/s each: ten are served properly instead
        assert_eq!(slots.round(&served(40, 4.0), 100, true, true, &tuning), 10);
        assert_eq!(
            slots.round(&served(10, 0.5), 100, true, true, &tuning),
            4,
            "never fewer than the fewest"
        );
    }

    /// A seed is given nothing by anyone, so its slots go to the peers that take the most,
    /// and there are more of them each round those peers take a slot's worth.
    #[tokio::test]
    async fn a_seeds_slots_go_to_who_takes_most_and_there_are_more_while_they_take_enough() {
        let (mut swarm, _handle, path) = swarm_with("generous", true);
        let mut wires = vec![];
        for n in 0..12 {
            let (connected, wire) = fake_connection(&format!("10.0.1.{n}:6881"), true).await;
            swarm.add_peer(connected);
            wires.push(wire);
            let peer = swarm.peers.last_mut().unwrap();
            peer.interested_us = true;
            // the later a peer joined, the faster it takes
            peer.stats.tx_rate = (n + 1) as f64 * 1024.0 * KIB;
        }
        // rounds with no time between them, so the rates above stand as what was measured
        let round = |swarm: &mut super::TorrentSwarm| {
            swarm.uploads.measured = None;
            swarm.run_choking_algorithm(1);
            let unchoked: Vec<usize> = (0..12).filter(|&n| !swarm.peers[n].choked_them).collect();
            unchoked
        };
        assert_eq!(
            round(&mut swarm),
            [8, 9, 10, 11],
            "the fewest slots, to the four that take most"
        );
        assert_eq!(round(&mut swarm), [6, 7, 8, 9, 10, 11]);
        assert_eq!(round(&mut swarm).len(), 9);
        assert_eq!(round(&mut swarm).len(), 12, "everyone who asks");

        // the upload limit turns out to carry far less than twelve peers' worth
        for peer in &mut swarm.peers {
            peer.stats.tx_rate = 4.0 * KIB;
        }
        let held = Piece {
            index: 0,
            begin: 0,
            data: vec![0; 16].into(),
        };
        swarm.uploads.held.push_back((swarm.peers[0].remote_addr, held));
        assert_eq!(round(&mut swarm).len(), 4);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// Blocks read together are each the bytes asked for, in the order asked: ones that follow
    /// one another (into the next piece too) as one read, one after a gap as another, and a
    /// request for what isn't there fails alone.
    #[tokio::test]
    async fn blocks_read_together_are_the_blocks_asked_for() {
        let (swarm, _handle, path) = swarm_with("read-runs", true);
        let at = |index: u32, begin: u32, length: u32| BlockRef { index, begin, length };
        let requests = [
            at(0, 0, 16_384),
            at(0, 16_384, 16_384),
            at(0, 32_768, 7_232),
            at(1, 0, 16_384),
            at(2, 16_384, 3_616),
            at(2, 16_384, 5_000),
            at(0, 100, 50),
        ];
        let blocks = read_runs(&swarm.storage, &requests);
        assert_eq!(blocks.len(), requests.len());
        for (request, block) in requests.iter().zip(&blocks) {
            let start = request.index as usize * PIECE + request.begin as usize;
            match block {
                Ok(block) => {
                    assert_eq!((block.index, block.begin), (request.index, request.begin));
                    assert_eq!(block.data[..], content()[start..start + request.length as usize]);
                }
                Err(_) => assert_eq!(*request, at(2, 16_384, 5_000), "it runs past the end of the torrent"),
            }
        }
        assert_eq!(blocks.iter().filter(|block| block.is_err()).count(), 1);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A peer's requests that come while a read for it is under way are the next read, all of
    /// them, and every block the peer asked for is sent to it.
    #[tokio::test]
    async fn requests_that_come_during_a_read_are_read_together_next() {
        let (mut swarm, _handle, path) = swarm_with("read-next", true);
        let (connected, _wire) = fake_connection("10.0.1.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.peers[0].choked_them = false;
        let to = swarm.peers[0].remote_addr;
        let requests: Vec<_> = (0..4u32)
            .map(|n| BlockRef {
                index: n / 2,
                begin: n % 2 * 16_384,
                length: 16_384,
            })
            .collect();
        for &request in &requests {
            swarm.serve_request(0, request);
        }
        assert_eq!(
            swarm.uploads.to_read[&to],
            requests[1..],
            "the first is being read, the rest wait"
        );

        let mut read = vec![];
        while read.len() < requests.len() {
            let Some(SwarmEvent::BlocksRead { to, blocks }) = swarm.events_rx.recv().await else {
                panic!("expected blocks");
            };
            read.push(blocks.len());
            swarm.send_blocks(to, blocks);
            if read.len() == 2 {
                break;
            }
        }
        assert_eq!(read, [1, 3]);
        assert!(
            !swarm.uploads.to_read.contains_key(&to),
            "nothing waits and nothing is being read"
        );
        assert_eq!(swarm.peers[0].queued_uploads(), 0, "every block went to the peer");
        assert_eq!(swarm.stat.uploaded, 4 * 16_384);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// With as much waiting to be sent as the client may hold, across all its torrents, a
    /// request is turned down instead of being read off disk into more memory.
    #[tokio::test]
    async fn a_request_is_turned_down_while_too_much_waits_to_be_sent() {
        let (mut swarm, _handle, path) = swarm_with("unsent", true);
        let (connected, _wire) = fake_connection("10.0.1.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.peers[0].choked_them = false;
        let request = BlockRef {
            index: 0,
            begin: 0,
            length: 16_384,
        };

        let elsewhere = crate::tally::Tally::new(swarm.shared.unsent.clone());
        elsewhere.add(swarm.tuning.memory.unsent_total);
        swarm.serve_request(0, request);
        assert_eq!(swarm.peers[0].queued_uploads(), 0);

        drop(elsewhere);
        swarm.serve_request(0, request);
        assert_eq!(swarm.peers[0].queued_uploads(), 1);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// How fast one peer is served over loopback, blocks coming off a warm page cache:
    /// `cargo test --release -p downloader upload_throughput -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a measurement, not a test"]
    async fn upload_throughput() {
        const SIZE: usize = 64 << 20;
        const PIECE: usize = 256 << 10;
        const BLOCK: usize = 16 << 10;
        const OUTSTANDING: usize = 400;
        let content: Vec<u8> = (0..SIZE).map(|i| (i * 31 % 253) as u8).collect();
        let hashes: Vec<u8> = content.chunks(PIECE).flat_map(|c| Sha1::digest(c).to_vec()).collect();
        let mut info = format!(
            "d6:lengthi{SIZE}e4:name9:bench.bin12:piece lengthi{PIECE}e6:pieces{}:",
            hashes.len()
        )
        .into_bytes();
        info.extend_from_slice(&hashes);
        info.push(b'e');
        let mut torrent = parse_torrent(&build_torrent_file(&info, &[])).unwrap();
        let dir = std::env::temp_dir().join(format!("downloader-upload-bench-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        torrent.files[0].path = dir.join("bench.bin");
        std::fs::write(&torrent.files[0].path, &content).unwrap();
        let pieces = torrent.num_pieces();
        let torrent = Arc::new(torrent);
        let storage = Arc::new(TorrentStorage::new(torrent.clone(), std::path::Path::new("")));
        let verified = bitvec![u8, Msb0; 1; pieces].into_boxed_bitslice();
        let (swarm, handle) =
            TorrentSwarm::new(torrent, storage, verified, shared(crate::bt_client::default_settings()));
        tokio::spawn(swarm.work_loop());

        let mut leech = fake_peer_with(&handle, "10.0.0.4:6881", true).await;
        leech
            .send(BtMessage::Interested(crate::wire::Interested))
            .await
            .unwrap();
        while !matches!(leech.next().await, Some(Ok(BtMessage::Unchoke(_)))) {}
        let blocks = PIECE / BLOCK;
        let request = |n: usize| {
            BtMessage::Request(BlockRef {
                index: (n % pieces) as u32,
                begin: ((n / pieces % blocks) * BLOCK) as u32,
                length: BLOCK as u32,
            })
        };
        for n in 0..OUTSTANDING {
            leech.feed(request(n)).await.unwrap();
        }
        leech.flush().await.unwrap();
        // a fixed amount, so the process's CPU time (`/usr/bin/time`) compares across runs too
        const TRANSFER: usize = 8 << 30;
        let mut next = OUTSTANDING;
        let mut received = 0usize;
        let started = std::time::Instant::now();
        while received < TRANSFER {
            match leech.next().await {
                Some(Ok(BtMessage::Piece(piece))) => {
                    received += piece.data.len();
                    leech.feed(request(next)).await.unwrap();
                    next += 1;
                    if next.is_multiple_of(32) {
                        leech.flush().await.unwrap();
                    }
                }
                Some(Ok(_)) => {}
                other => panic!("connection ended: {other:?}"),
            }
        }
        let mib = received as f64 / (1 << 20) as f64;
        println!("upload: {:.0} MiB/s", mib / started.elapsed().as_secs_f64());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// BEP 3: a choked peer gets no data. Without Fast Extension there's nothing to send back
    /// either -- the request is simply dropped.
    #[tokio::test]
    async fn requests_from_a_choked_peer_are_not_served() {
        let (swarm, handle, path) = swarm("choked");
        tokio::spawn(swarm.work_loop());

        let mut leech = fake_peer(&handle, "10.0.0.3:6881").await;
        let Some(Ok(BtMessage::BitField(_))) = leech.next().await else {
            panic!("expected our bitfield first");
        };
        leech
            .send(BtMessage::Request(BlockRef {
                index: 0,
                begin: 0,
                length: 16,
            }))
            .await
            .unwrap();
        let answer = tokio::time::timeout(Duration::from_millis(500), leech.next()).await;
        assert!(answer.is_err(), "a choked peer must get nothing back, got {answer:?}");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A block the upload limit holds back is still the peer's to cancel: it isn't sent once
    /// the limit allows.
    #[tokio::test]
    async fn a_cancelled_block_held_by_the_upload_limit_is_not_sent() {
        let settings = crate::config::Settings {
            upload_limit: 16_000,
            ..Default::default()
        };
        let (swarm, handle, path) = swarm_with_settings("held", true, settings);
        tokio::spawn(swarm.work_loop());
        let mut leech = fake_peer_with(&handle, "10.0.0.4:6881", true).await;
        leech
            .send(BtMessage::Interested(crate::wire::Interested))
            .await
            .unwrap();
        let next_piece = async |leech: &mut Wire| loop {
            match leech.next().await {
                Some(Ok(BtMessage::Piece(piece))) => return piece,
                Some(Ok(_)) => {}
                other => panic!("connection ended: {other:?}"),
            }
        };
        loop {
            if let Some(Ok(BtMessage::Unchoke(_))) = leech.next().await {
                break;
            }
        }
        let (first, second) = (
            BlockRef {
                index: 0,
                begin: 0,
                length: 16_000,
            },
            BlockRef {
                index: 1,
                begin: 0,
                length: 16_000,
            },
        );
        leech.send(BtMessage::Request(first)).await.unwrap();
        leech.send(BtMessage::Request(second)).await.unwrap();
        // the reads run in parallel, so either block may go first and spend the other's
        // allowance; the other is read, and held
        let piece = tokio::time::timeout(Duration::from_secs(5), next_piece(&mut leech))
            .await
            .unwrap();
        let held = if piece.index == 0 { second } else { first };
        tokio::time::sleep(Duration::from_millis(200)).await;
        leech.send(BtMessage::Cancel(held)).await.unwrap();
        let late = tokio::time::timeout(Duration::from_millis(2500), next_piece(&mut leech)).await;
        assert!(late.is_err(), "the cancelled block was sent");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A peer that asks for far more than it reads gets rejects past `max_upload_backlog`, rather
    /// than having every block it asked for read off disk and queued in memory for it.
    #[tokio::test]
    async fn a_peer_that_does_not_read_cannot_queue_unbounded_uploads() {
        let (swarm, handle, path) = swarm_with("backlog", true);
        tokio::spawn(swarm.work_loop());
        let mut leech = fake_peer_with(&handle, "10.0.0.4:6881", true).await;
        leech
            .send(BtMessage::Interested(crate::wire::Interested))
            .await
            .unwrap();
        loop {
            if let Some(Ok(BtMessage::Unchoke(_))) = leech.next().await {
                break;
            }
        }
        const ASKED: u32 = 1000;
        const LEN: u32 = 16_000;
        for n in 0..ASKED {
            let request = BlockRef {
                index: n % 2,
                begin: n / 2,
                length: LEN,
            };
            leech.send(BtMessage::Request(request)).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(500)).await;

        let (mut served, mut rejected) = (0, 0);
        let answers = async {
            while served + rejected < ASKED {
                match leech.next().await {
                    Some(Ok(BtMessage::Piece(_))) => served += 1,
                    Some(Ok(BtMessage::RejectRequest(_))) => rejected += 1,
                    Some(Ok(_)) => {}
                    other => panic!("connection ended: {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), answers).await.unwrap();
        assert!(rejected > 0, "all {served} blocks were queued");
        assert!(
            (served * LEN) as usize <= max_upload_backlog(500) + 4 * 1024 * 1024,
            "{served} blocks were queued, past what the socket buffers explain"
        );
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// The upload path: an interested peer gets unchoked by the next choking round, its block
    /// requests are answered with the right bytes, and (BEP 6) a request past the end of a
    /// piece is rejected rather than served or dropped.
    #[tokio::test]
    async fn serves_blocks_to_an_unchoked_peer() {
        let (swarm, handle, path) = swarm_with("seed", true);
        let mut stats = handle.stats();
        tokio::spawn(swarm.work_loop());

        let mut leech = fake_peer_with(&handle, "10.0.0.4:6881", true).await;
        let Some(Ok(BtMessage::HaveAll(_))) = leech.next().await else {
            panic!("a seeder greets a fast peer with HaveAll");
        };
        leech
            .send(BtMessage::Interested(crate::wire::Interested))
            .await
            .unwrap();

        // the choking algorithm runs every choking round; we're the only candidate
        let unchoked = async {
            loop {
                if let Some(Ok(BtMessage::Unchoke(_))) = leech.next().await {
                    break;
                }
            }
        };
        tokio::time::timeout(CHOKING_ROUND_INTERVAL + Duration::from_secs(5), unchoked)
            .await
            .expect("never unchoked");

        let good = BlockRef {
            index: 2,
            begin: 4_000,
            length: 16_000, // the last piece is 20_000 bytes
        };
        let past_the_end = BlockRef {
            index: 2,
            begin: 4_001,
            length: 16_000,
        };
        leech.send(BtMessage::Request(good)).await.unwrap();
        leech.send(BtMessage::Request(past_the_end)).await.unwrap();

        let mut got_block = false;
        let mut got_reject = false;
        let answers = async {
            while !(got_block && got_reject) {
                match leech.next().await {
                    Some(Ok(BtMessage::Piece(piece))) => {
                        assert_eq!((piece.index, piece.begin, piece.len()), (2, 4_000, 16_000));
                        assert_eq!(&*piece.data, &content()[2 * PIECE + 4_000..2 * PIECE + 20_000]);
                        got_block = true;
                    }
                    Some(Ok(BtMessage::RejectRequest(reject))) => {
                        assert_eq!((reject.index, reject.begin, reject.length), (2, 4_001, 16_000));
                        got_reject = true;
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), answers).await.unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            while stats.borrow_and_update().uploaded != 16_000 {
                stats.changed().await.unwrap();
            }
        })
        .await
        .expect("uploaded bytes never reached the stats");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}
