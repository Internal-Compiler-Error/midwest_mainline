//! Who is asked for which piece: UCB over the peers (exploring only a subsample of the unproven
//! ones), rarest first or sequential within the files' priorities, and endgame racing.

use crate::events::Event;
use crate::peer::Peer;
use crate::protocol::BLOCK_SIZE;
use crate::torrent::FilePriority;
use bitvec::prelude::*;
use rand::RngExt;
use rand::seq::IndexedRandom;
use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::Instant;

use super::{TorrentSwarm, in_flight::InFlight};

/// What picking pieces and peers goes by.
pub(super) struct Picker {
    /// pieces neither verified nor in flight
    pub(super) missing: Vec<u32>,
    /// per piece, how many connected peers have it; rarest-first reads this instead of
    /// scanning every peer's bitfield for every pick
    pub(super) availability: Vec<u32>,
    /// pick the lowest missing piece instead of the rarest
    pub(super) sequential: bool,
    /// per piece, the tier it's picked in before rarity (or order) counts; see
    /// `Torrent::piece_priorities`
    pub(super) priority: Vec<FilePriority>,
    /// take the files' first and last pieces before the rest, within a priority
    pub(super) edges_first: bool,
    /// per piece, whether it's one of those; none is while `edges_first` is off. See
    /// `Torrent::edge_pieces`
    pub(super) edge: BitBox<u8, Msb0>,
    /// the user's, one per file, what `priority` and `edge` are worked out from
    pub(super) selected: Vec<bool>,
    pub(super) file_priorities: Vec<FilePriority>,
    /// Peers that haven't sent us anything yet and are being given pieces to find out how
    /// they do. Bayati et al., "The Unreasonable Effectiveness of Greedy Algorithms in
    /// Multi-Armed Bandit with Many Arms": with more arms than about sqrt(horizon), trying
    /// each one already costs order-k regret, and sampling sqrt(horizon) of them is
    /// rate-optimal. Unlike the bandit, a swarm can play every good arm at once, so the bound
    /// applies to exploration only: a peer that has delivered is always eligible, and at most
    /// `explore_slots` unproven ones are on trial at a time. A trial ends when the peer
    /// delivers (it graduates), chokes us, or goes away.
    pub(super) exploring: BTreeSet<SocketAddr>,
    pub(super) explore_slots: usize,
    /// block requests sent to any peer this session, UCB's `t`
    pub(super) total_picks: usize,
    /// when `schedule` last ran
    pub(super) last_pass: Instant,
    /// a pass `schedule_soon` put off, for the swarm's loop to run then
    pub(super) pass_due: Option<Instant>,
    #[cfg(test)]
    pub(super) passes: usize,
}

impl Picker {
    /// With `missing` of a torrent's `pieces` still to get.
    pub(super) fn new(missing: Vec<u32>, pieces: usize) -> Self {
        Picker {
            explore_slots: explore_slots(missing.len()),
            missing,
            availability: vec![0; pieces],
            sequential: false,
            priority: vec![FilePriority::Normal; pieces],
            edges_first: false,
            edge: bitbox![u8, Msb0; 0; pieces],
            selected: vec![],
            file_priorities: vec![],
            exploring: BTreeSet::new(),
            total_picks: 0,
            last_pass: Instant::now(),
            pass_due: None,
            #[cfg(test)]
            passes: 0,
        }
    }
}

/// The exploration subsample for a horizon of `pieces` still to get: its square root.
pub(super) fn explore_slots(pieces: usize) -> usize {
    ((pieces as f64).sqrt().ceil() as usize).max(1)
}

/// The group of pieces a pick is made in, lowest first: a file priority, and in it the
/// files' edges ahead of the rest when those go first.
pub(super) type Tier = (Reverse<FilePriority>, Reverse<bool>);

/// Who a piece can be handed to.
#[derive(Clone, Copy)]
pub(super) enum Source {
    Peer(usize),
    Web(usize),
}

impl TorrentSwarm {
    /// Keeps every peer's request window full. UCB orders the peers and each
    /// takes the rarest piece it has (see `assign_pieces`). A piece is assigned whole to one
    /// peer, but its blocks are only requested as that peer's window allows (see `refill`).
    ///
    /// Endgame: when nothing is left to assign, the pieces in flight would otherwise wait on
    /// whichever peer holds them, slow ones included. So peers with room also take the pieces
    /// furthest from done, up to ENDGAME_RACERS per piece, from the other end; each block
    /// that arrives is cancelled at the other racers (`cancel_duplicates`).
    pub(super) fn schedule(&mut self) {
        self.picker.last_pass = Instant::now();
        self.picker.pass_due = None;
        #[cfg(test)]
        {
            self.picker.passes += 1;
        }
        if self.stat.storage_error.is_some() {
            return;
        }
        self.admit_to_exploring();
        self.assign_pieces(None);
        if self.picker.missing.is_empty() {
            self.race_the_last_pieces();
            self.race_web_seeds();
        }
        for idx in (0..self.peers.len()).rev() {
            self.refill(idx);
        }
    }

    /// `schedule` now, or once `requests.pass_gap` of the tuning has passed since the last one: for what a peer
    /// can repeat at will, like flipping its choke.
    pub(super) fn schedule_soon(&mut self) {
        if self.picker.pass_due.is_some() {
            return;
        }
        let due = self.picker.last_pass + self.tuning.requests.pass_gap;
        if due <= Instant::now() {
            self.schedule();
        } else {
            self.picker.pass_due = Some(due);
        }
    }

    /// `schedule` for one peer that just got room (a block arrived) or something new to offer
    /// (a Have): cheap enough to run per message, unlike a full pass.
    pub(super) fn schedule_peer(&mut self, idx: usize) {
        if self.stat.storage_error.is_some() {
            return;
        }
        // usually the pieces it already holds have blocks left to ask for, and that's all
        let addr = self.peers[idx].remote_addr;
        self.refill(idx);
        let Some(idx) = self.peer_index(addr) else {
            return;
        };
        let peer = &self.peers[idx];
        if peer.requested.len() < peer.request_window(&self.tuning.requests) {
            if self.picker.missing.is_empty() {
                self.race_for_peer(idx);
            } else {
                self.assign_pieces(Some(idx));
            }
            self.refill(idx);
        }
    }

    fn eligible(&self, peer: &Peer) -> bool {
        peer.ready() && (peer.proven() || self.picker.exploring.contains(&peer.remote_addr))
    }

    /// Whether the peer's window has room past what it's asked for and what its pieces still
    /// have queued for it.
    fn has_room(&self, peer: &Peer) -> bool {
        peer.requested.len() + self.in_flight.backlog(peer.remote_addr) < peer.request_window(&self.tuning.requests)
    }

    /// Hands out missing pieces to eligible peers with room in their window, best UCB score
    /// first, each taking the rarest piece of the best tier it has (lowest, when
    /// sequential). Peers go round by round, a piece each, so that where peers are after the
    /// same pieces the better ones don't take them all. `only` limits this to one peer.
    ///
    /// Nothing is handed out while more than the budget waits to be written: what's on the
    /// wire arrives whatever the disk is doing, and asking for more would only add to it.
    pub(super) fn assign_pieces(&mut self, only: Option<usize>) {
        let rate_scale = self.rate_scale();
        let mut order: Vec<(Source, f64)> = self
            .peers
            .iter()
            .enumerate()
            .filter(|&(idx, p)| only.is_none_or(|o| o == idx) && self.eligible(p) && self.has_room(p))
            .map(|(idx, p)| (Source::Peer(idx), p.stats.score(self.picker.total_picks, rate_scale)))
            .collect();
        if only.is_none() {
            let now = Instant::now();
            order.extend(
                self.web_seeds
                    .iter()
                    .enumerate()
                    .filter(|(_, w)| w.has_room(now, &self.tuning.web_seeds))
                    .map(|(i, w)| (Source::Web(i), w.stats.score(self.picker.total_picks, rate_scale))),
            );
        }
        order.sort_by(|a, b| b.1.total_cmp(&a.1));

        loop {
            let mut assigned = false;
            for &(source, _) in &order {
                let memory = &self.tuning.memory;
                if self.disk.unwritten.own() >= memory.unwritten || self.disk.unwritten.all() >= memory.unwritten_total
                {
                    return;
                }
                let idx = match source {
                    Source::Peer(idx) => idx,
                    Source::Web(seed) => {
                        assigned |= self.assign_web_run(seed).is_some();
                        continue;
                    }
                };
                if !self.has_room(&self.peers[idx]) {
                    continue;
                }
                let Some(pos) = self.pick_piece_for(idx) else {
                    continue;
                };
                let piece = self.picker.missing.swap_remove(pos);
                let addr = self.peers[idx].remote_addr;
                self.emit_pick(idx, piece, rate_scale);
                self.begin_piece(piece, addr, addr);
                assigned = true;
                tracing::debug!(
                    "requesting piece {piece} from {addr} (window {})",
                    self.peers[idx].request_window(&self.tuning.requests)
                );
            }
            if !assigned {
                return;
            }
        }
    }

    /// Puts `piece` in flight for `claimant` (`shown_as` in the traces): from where it was left
    /// if it was given up part-way, from nothing otherwise.
    pub(super) fn begin_piece(&mut self, piece: u32, claimant: SocketAddr, shown_as: impl std::fmt::Display) {
        if self.in_flight.resume(piece, claimant) {
            return;
        }
        let in_flight = InFlight::new(&self.torrent, piece, claimant, shown_as);
        self.in_flight.start(piece, in_flight);
    }

    pub(super) fn tier(&self, piece: u32) -> Tier {
        let piece = piece as usize;
        (Reverse(self.picker.priority[piece]), Reverse(self.picker.edge[piece]))
    }

    /// Where a piece stands in the pick, lowest first: its tier, then its rarity (its index
    /// when sequential).
    pub(super) fn rank(&self, piece: u32) -> (Tier, u32) {
        let within = if self.picker.sequential {
            piece
        } else {
            self.picker.availability[piece as usize]
        };
        (self.tier(piece), within)
    }

    /// Where in `missing` the piece for this peer is: of the best tier it has, the
    /// rarest, ties broken at random so peers starting together spread out; the lowest one
    /// when sequential.
    pub(super) fn pick_piece_for(&self, idx: usize) -> Option<usize> {
        let peer = &self.peers[idx];
        let n = self.picker.missing.len();
        if n == 0 {
            return None;
        }
        // the scan starts somewhere random and keeps the first of the best it meets, which
        // breaks ties at random with one draw rather than one per tied piece (early on, that's
        // nearly every piece)
        let offset = rand::rng().random_range(0..n);
        let mut best: Option<(usize, (Tier, u32))> = None;
        for pos in (offset..n).chain(0..offset) {
            let piece = self.picker.missing[pos];
            if !peer.they_have(piece) || !self.verifiable(piece) {
                continue;
            }
            let rank = self.rank(piece);
            if best.is_none_or(|(_, best_rank)| rank < best_rank) {
                best = Some((pos, rank));
            }
        }
        best.map(|(pos, _)| pos)
    }

    /// The fastest rate in the swarm, what UCB scales rates by (see `PeerStatistics::ucb_terms`).
    pub(super) fn rate_scale(&self) -> f64 {
        self.peers
            .iter()
            .map(|p| p.stats.rx_rate)
            .chain(self.web_seeds.iter().map(|w| w.stats.rx_rate))
            .fold(1.0, f64::max)
    }

    /// Seconds until `f` is done at the combined rate of everyone on it.
    pub(super) fn eta(&self, f: &InFlight) -> f64 {
        let rate: f64 = f
            .claimants()
            .filter_map(|addr| match self.peer_index(addr) {
                Some(idx) => Some(self.peers[idx].stats.rx_rate),
                None => self.web_seed_index(addr).map(|seed| self.web_seeds[seed].stats.rx_rate),
            })
            .sum();
        (f.blocks_left() * BLOCK_SIZE) as f64 / rate.max(1.0)
    }

    pub(super) fn racers_per_piece(&self) -> usize {
        let tuning = &self.tuning.requests;
        if self.in_flight.len() <= tuning.endgame_last_pieces {
            tuning.endgame_last_racers
        } else {
            tuning.endgame_racers
        }
    }

    /// Endgame for every peer with room, furthest-from-done pieces first.
    pub(super) fn race_the_last_pieces(&mut self) {
        let rate_scale = self.rate_scale();
        let mut by_eta: Vec<(f64, u32)> = self.in_flight.iter().map(|(piece, f)| (self.eta(f), piece)).collect();
        by_eta.sort_by(|a, b| b.0.total_cmp(&a.0));
        for (_, piece) in by_eta {
            while self.in_flight.get(piece).expect("in flight").racers() < self.racers_per_piece() {
                let Some(idx) = self.best_peer(piece, rate_scale) else {
                    break;
                };
                let addr = self.peers[idx].remote_addr;
                self.emit_pick(idx, piece, rate_scale);
                self.in_flight.add_racer(piece, addr);
                tracing::debug!("endgame: also requesting piece {piece} from {addr}");
            }
        }
    }

    /// Endgame for one peer that has room: it joins the pieces furthest from done that it can
    /// help with until its window is full. Cheap enough to run per block, unlike the full pass.
    pub(super) fn race_for_peer(&mut self, idx: usize) {
        let peer = &self.peers[idx];
        if !self.eligible(peer) {
            return;
        }
        let addr = peer.remote_addr;
        let rate_scale = self.rate_scale();
        let racers = self.racers_per_piece();
        while self.has_room(&self.peers[idx]) {
            let peer = &self.peers[idx];
            let Some((_, piece)) = self
                .in_flight
                .iter()
                .filter(|&(p, f)| f.racers() < racers && !f.claimed_by(addr) && peer.they_have(p))
                .map(|(piece, f)| (self.eta(f), piece))
                .max_by(|a, b| a.0.total_cmp(&b.0))
            else {
                return;
            };
            self.emit_pick(idx, piece, rate_scale);
            self.in_flight.add_racer(piece, addr);
            tracing::debug!("endgame: also requesting piece {piece} from {addr}");
        }
    }

    /// Tops the peer's outstanding requests up to its window from the pieces assigned to it.
    /// The peer is dropped if a send fails, so callers must not hold an index past this.
    pub(super) fn refill(&mut self, idx: usize) {
        let peer = &mut self.peers[idx];
        if !peer.ready() {
            return;
        }
        let room = peer
            .request_window(&self.tuning.requests)
            .saturating_sub(peer.requested.len());
        for _ in 0..room.min(self.in_flight.backlog(peer.remote_addr)) {
            // over the download limit for now; housekeeping's schedule() retries
            if !self.shared.limiter.take_download(BLOCK_SIZE) {
                return;
            }
            let Some(req) = self.in_flight.next_request(peer.remote_addr) else {
                return;
            };
            self.picker.total_picks += 1;
            if peer.request_block(req).is_err() {
                self.drop_peer(idx, "send failed");
                return;
            }
        }
    }

    /// Ends the trials that are over (the peer delivered, choked us, or left) and starts new
    /// ones in the free slots, picking at random among the unproven peers that are ready.
    pub(super) fn admit_to_exploring(&mut self) {
        let peers = &self.peers;
        self.picker.exploring.retain(|addr| {
            peers
                .binary_search_by_key(addr, |p| p.remote_addr)
                .is_ok_and(|idx| peers[idx].ready() && !peers[idx].proven())
        });
        let free = self.picker.explore_slots.saturating_sub(self.picker.exploring.len());
        if free == 0 {
            return;
        }
        let candidates: Vec<SocketAddr> = self
            .peers
            .iter()
            .filter(|p| p.ready() && !p.proven() && !self.picker.exploring.contains(&p.remote_addr))
            .map(|p| p.remote_addr)
            .collect();
        for addr in candidates.sample(&mut rand::rng(), free) {
            self.picker.exploring.insert(*addr);
        }
    }

    /// The pick just made, with the two halves of the score that decided it.
    pub(super) fn emit_pick(&self, idx: usize, piece: u32, rate_scale: f64) {
        let peer = &self.peers[idx];
        let (exploit, explore) = if self.picker.total_picks == 0 || peer.stats.picked_count == 0 {
            (0.0, None)
        } else {
            let (exploit, explore) = peer.stats.ucb_terms(self.picker.total_picks, rate_scale);
            (exploit, Some(explore))
        };
        self.shared.events.emit(Event::PeerPicked {
            info_hash: self.torrent.info_hash,
            addr: peer.remote_addr,
            piece,
            exploit,
            explore,
            picked_count: peer.stats.picked_count,
            total_picks: self.picker.total_picks,
        });
    }

    /// UCB peer selection for an endgame racer: of the eligible peers that have `piece`,
    /// aren't already on it, and have room in their request window for more work, the one
    /// with the highest upper confidence bound on its download speed.
    fn best_peer(&self, piece: u32, rate_scale: f64) -> Option<usize> {
        let already_on_it = |p: &Peer| self.in_flight.get(piece).is_some_and(|f| f.claimed_by(p.remote_addr));
        self.peers
            .iter()
            .enumerate()
            .filter(|(_, p)| self.eligible(p) && p.they_have(piece) && self.has_room(p) && !already_on_it(p))
            .map(|(idx, p)| (idx, p.stats.score(self.picker.total_picks, rate_scale)))
            .max_by(|(_, l), (_, r)| l.total_cmp(r))
            .map(|(idx, _)| idx)
    }
}

#[cfg(test)]
mod test {
    use super::super::test_support::*;
    use super::*;

    /// A download limit of two blocks a second lets two requests out at once, then nothing
    /// until the next second's allowance.
    #[tokio::test]
    async fn the_download_limit_paces_requests() {
        let settings = crate::config::Settings {
            download_limit: 2 * BLOCK_SIZE as u64,
            ..crate::config::Settings::default()
        };
        let (swarm, handle, path) = swarm_with_settings("limit", false, settings);
        tokio::spawn(swarm.work_loop());

        let mut seeder = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut seeder).await;
        for _ in 0..2 {
            let Some(Ok(BtMessage::Request(_))) = seeder.next().await else {
                panic!("expected a request");
            };
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(300), seeder.next())
                .await
                .is_err(),
            "the second's allowance is spent"
        );
        let Some(Ok(BtMessage::Request(_))) = tokio::time::timeout(Duration::from_secs(3), seeder.next())
            .await
            .expect("the next second brings more")
        else {
            panic!("expected a request");
        };
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A write budget changed in the settings is the one a running torrent goes by.
    #[tokio::test]
    async fn a_changed_write_budget_is_taken_up_while_running() {
        let (mut swarm, _handle, path) = swarm("retuned");
        let (settings, watched) = tokio::sync::watch::channel(crate::config::Settings::default());
        swarm.shared.settings = watched;
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, BtMessage::HaveAll(crate::wire::HaveAll));
        swarm.peers[0].choked_us = false;
        swarm.picker.exploring.insert(swarm.peers[0].remote_addr);

        let waiting = 2 * swarm.tuning.memory.unwritten;
        swarm.disk.unwritten.add(waiting);
        assert!(swarm.retune().is_none(), "nothing was changed yet");
        swarm.assign_pieces(None);
        assert_eq!(swarm.in_flight.len(), 0);

        settings.send_modify(|settings| settings.tuning.memory.unwritten = 2 * waiting);
        assert!(swarm.retune().is_some());
        swarm.assign_pieces(None);
        assert!(swarm.in_flight.len() > 0, "the larger budget has room for what waits");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// While more than the budget waits to be written no piece is handed out, and once the
    /// disk has caught up they are again.
    #[tokio::test]
    async fn nothing_is_handed_out_while_too_much_waits_for_the_disk() {
        let (mut swarm, _handle, path) = swarm("held-back");
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, BtMessage::HaveAll(crate::wire::HaveAll));
        swarm.peers[0].choked_us = false;
        swarm.picker.exploring.insert(swarm.peers[0].remote_addr);

        swarm.disk.unwritten.add(swarm.tuning.memory.unwritten);
        swarm.assign_pieces(None);
        assert_eq!(swarm.in_flight.len(), 0);

        swarm.disk.unwritten.sub(1);
        swarm.assign_pieces(None);
        assert!(swarm.in_flight.len() > 0);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// What every torrent of the client has waiting counts too: one torrent's backlog holds
    /// the others back, and its going away gives the room back.
    #[tokio::test]
    async fn nothing_is_handed_out_while_the_client_has_too_much_waiting() {
        let (mut swarm, _handle, path) = swarm("held-back-by-others");
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, BtMessage::HaveAll(crate::wire::HaveAll));
        swarm.peers[0].choked_us = false;
        swarm.picker.exploring.insert(swarm.peers[0].remote_addr);

        let another = super::super::disk::Unwritten::new(swarm.shared.unwritten.clone());
        another.add(swarm.tuning.memory.unwritten_total);
        swarm.assign_pieces(None);
        assert_eq!(swarm.in_flight.len(), 0);
        assert_eq!(swarm.disk.unwritten.own(), 0, "none of it is this torrent's");

        drop(another);
        swarm.assign_pieces(None);
        assert!(swarm.in_flight.len() > 0);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// Requests are pipelined: a peer with no measured rate yet gets MIN_REQUEST_WINDOW
    /// requests and nothing more until it delivers, rather than every block of every
    /// assigned piece landing on it at once.
    #[tokio::test]
    async fn requests_are_paced_by_the_peers_window() {
        let (swarm, handle, path) = swarm("window");
        tokio::spawn(swarm.work_loop());

        let mut seeder = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut seeder).await;

        let mut requests = Vec::new();
        for _ in 0..MIN_REQUEST_WINDOW {
            let Some(Ok(BtMessage::Request(req))) = seeder.next().await else {
                panic!("expected a request");
            };
            requests.push(req);
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(300), seeder.next())
                .await
                .is_err(),
            "nothing more until a block is delivered"
        );

        // a delivery both frees a slot and gives the peer a measured rate, which over
        // localhost is enormous, so the window opens up from here
        seeder.send(block(requests[0])).await.unwrap();
        let Some(Ok(BtMessage::Request(_))) = seeder.next().await else {
            panic!("a delivery makes room for more requests");
        };
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// Sequential mode asks for piece 0's blocks first, then piece 1's; rarest first would
    /// start anywhere.
    #[tokio::test]
    async fn sequential_asks_for_pieces_in_order() {
        let (swarm, handle, path) = swarm("sequential");
        tokio::spawn(swarm.work_loop());
        handle.set_sequential(true).await;

        let mut seeder = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut seeder).await;
        let mut pieces = vec![];
        while pieces.len() < 4 {
            let Some(Ok(BtMessage::Request(req))) = seeder.next().await else {
                panic!("expected a request");
            };
            pieces.push(req.index);
        }
        assert_eq!(pieces, [0, 0, 0, 1]);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// With 3 pieces the subsample holds 2 peers. A third ready peer isn't asked for anything,
    /// even when it's the only one UCB hasn't tried, until a member disconnects.
    #[tokio::test]
    async fn only_the_subsample_is_asked_for_pieces() {
        let (swarm, handle, path) = swarm("subsample");
        assert_eq!(swarm.picker.explore_slots, 2);
        tokio::spawn(swarm.work_loop());

        let mut a = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut a).await;
        let Some(Ok(BtMessage::Request(first))) = a.next().await else {
            panic!("expected a request");
        };
        let mut b = fake_peer(&handle, "10.0.0.2:6881").await;
        open_as_seeder(&mut b).await;
        let Some(Ok(BtMessage::Request(_))) = b.next().await else {
            panic!("expected a request");
        };
        let mut c = fake_peer(&handle, "10.0.0.3:6881").await;
        open_as_seeder(&mut c).await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        // a hands a piece back; without subsampling the untried c would get it
        a.send(BtMessage::RejectRequest(first)).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(300), c.next())
                .await
                .is_err(),
            "a peer outside the subsample is never asked"
        );

        drop(a);
        let asked_c = async {
            loop {
                match c.next().await {
                    Some(Ok(BtMessage::Request(_))) => break,
                    Some(Ok(_)) => {}
                    other => panic!("c's socket ended: {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), asked_c)
            .await
            .expect("a member leaving frees its slot for the next peer");
        drop(b);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// Endgame: once nothing is left to assign, the fast peer is also given the pieces the
    /// slow one is sitting on, walking each from the end, and the slow peer gets Cancel for
    /// what it still owed once the fast one finishes.
    #[tokio::test]
    async fn the_last_pieces_are_raced_and_the_loser_is_cancelled() {
        let (swarm, handle, path) = swarm("endgame");
        let mut stats = handle.stats();
        tokio::spawn(swarm.work_loop());

        // slow takes two pieces and never delivers a block
        let mut slow = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut slow).await;
        for _ in 0..MIN_REQUEST_WINDOW {
            let Some(Ok(BtMessage::Request(_))) = slow.next().await else {
                panic!("expected a request");
            };
        }

        let mut fast = fake_peer(&handle, "10.0.0.2:6881").await;
        open_as_seeder(&mut fast).await;
        let mut begins_by_piece: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
        let serving = async {
            loop {
                match fast.next().await {
                    Some(Ok(BtMessage::Request(req))) => {
                        begins_by_piece.entry(req.index).or_default().push(req.begin);
                        fast.send(block(req)).await.unwrap();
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
        wait_until_complete(&mut stats).await;

        assert_eq!(begins_by_piece.len(), 3, "the fast peer ends up delivering every piece");
        let (own, raced): (Vec<_>, Vec<_>) = begins_by_piece
            .values()
            .partition(|begins| begins.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(
            own.len(),
            1,
            "one piece was the fast peer's own, requested front to back"
        );
        assert_eq!(raced.len(), 2, "the two raced pieces were requested back to front");
        for begins in raced {
            assert!(begins.windows(2).all(|w| w[0] > w[1]), "{begins:?}");
        }

        let mut cancelled = BTreeSet::new();
        let drain = async {
            while let Some(Ok(msg)) = slow.next().await {
                if let BtMessage::Cancel(c) = msg {
                    cancelled.insert(c.index);
                }
            }
        };
        let _ = tokio::time::timeout(Duration::from_millis(300), drain).await;
        // both of the slow peer's pieces were taken from it; the fast peer's own piece may
        // have been raced with the slow peer too, so there can be a third
        assert!(
            cancelled.len() >= 2,
            "the slow peer was told to stop on both raced pieces: {cancelled:?}"
        );
        assert_eq!(stats.borrow().wasted, 0, "the slow peer never sent anything to waste");
        assert_eq!(std::fs::read(&path).unwrap(), content());
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A peer whose queue is full rejects a request now and then: the block is asked for
    /// again, from the same peer, and what the piece already has is kept.
    #[tokio::test]
    async fn a_rejected_block_is_asked_for_again() {
        let (swarm, handle, path) = swarm("reject-once");
        tokio::spawn(swarm.work_loop());
        let mut a = fake_peer(&handle, "10.0.0.6:6881").await;
        open_as_seeder(&mut a).await;
        let Some(Ok(BtMessage::Request(first))) = a.next().await else {
            panic!("expected a request");
        };
        a.send(BtMessage::RejectRequest(first)).await.unwrap();
        // it serves everything else, which drains its queue
        let again = async {
            loop {
                match a.next().await {
                    Some(Ok(BtMessage::Request(req))) if req == first => break,
                    Some(Ok(BtMessage::Request(req))) => a.send(block(req)).await.unwrap(),
                    Some(Ok(_)) => {}
                    other => panic!("a's socket ended: {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), again)
            .await
            .expect("the rejected block was never asked for again");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A piece one peer rejects must be re-requested from the *other* ready peer. This used to
    /// fail: after its first request the picked peer's UCB score was NaN, which sorts above the
    /// fresh peer's infinity, so it was picked again and again.
    #[tokio::test]
    async fn a_rejected_piece_goes_to_another_ready_peer() {
        let (swarm, handle, path) = swarm("reject");
        tokio::spawn(swarm.work_loop());

        // a is ready first, so it gets the work; b only has the piece a is about to reject,
        // and is ready before a rejects it
        let mut a = fake_peer(&handle, "10.0.0.6:6881").await;
        open_as_seeder(&mut a).await;
        let Some(Ok(BtMessage::Request(rejected))) = a.next().await else {
            panic!("expected a request");
        };
        let mut b = fake_peer(&handle, "10.0.0.7:6881").await;
        open_with(&mut b, 0x80 >> rejected.index).await;
        // b's bitfield and unchoke travel on a different socket than a's reject below; give
        // the swarm a moment to have seen them, or a is the only ready peer when it reschedules
        tokio::time::sleep(Duration::from_millis(300)).await;

        // a rejects every request for that piece, as one that won't serve it would; one
        // reject is taken for a full queue and retried, a few mean the piece goes elsewhere
        let reject = |req: BlockRef| BtMessage::RejectRequest(req);
        a.send(reject(rejected)).await.unwrap();
        tokio::spawn(async move {
            while let Some(Ok(msg)) = a.next().await {
                if let BtMessage::Request(req) = msg
                    && req.index == rejected.index
                {
                    let _ = a.send(reject(req)).await;
                }
            }
        });

        let b_gets_it = async {
            loop {
                match b.next().await {
                    Some(Ok(BtMessage::Request(req))) if req.index == rejected.index => break,
                    Some(Ok(_)) => {}
                    other => panic!("b's socket ended: {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), b_gets_it)
            .await
            .expect("the rejected piece was never offered to the other peer");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// The order `pick_piece_for` hands a seeder the missing pieces in, each taken out of
    /// `missing` as assigning it would.
    fn pick_order(swarm: &mut TorrentSwarm) -> Vec<u32> {
        let missing = swarm.picker.missing.clone();
        let mut order = vec![];
        while let Some(pos) = swarm.pick_piece_for(0) {
            order.push(swarm.picker.missing.swap_remove(pos));
        }
        swarm.picker.missing = missing;
        order
    }

    /// `a` is pieces 0 and 1, `b` pieces 1 and 2. With `b` high, a seeder is handed 1 and 2
    /// before 0, however rare 0 is; within the tier, rarity still decides.
    #[tokio::test]
    async fn high_priority_pieces_are_picked_first_and_the_rarest_among_them() {
        use crate::torrent::FilePriority::*;
        let (mut swarm, _handle, dir) = two_file_swarm("priority-pick");
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, BtMessage::HaveAll(crate::wire::HaveAll));
        swarm.set_file_priorities(vec![Normal, High]);
        assert_eq!(swarm.picker.priority, [Normal, High, High]);

        swarm.picker.availability = vec![1, 5, 5];
        for _ in 0..20 {
            let order = pick_order(&mut swarm);
            assert_eq!(order.len(), 3);
            assert_eq!(order[2], 0, "the normal piece comes last: {order:?}");
        }
        swarm.picker.availability = vec![1, 5, 2];
        assert_eq!(pick_order(&mut swarm), [2, 1, 0]);

        // sequential goes in order within the tier
        swarm.picker.sequential = true;
        assert_eq!(pick_order(&mut swarm), [1, 2, 0]);
        swarm.picker.sequential = false;

        // low waits behind normal; the piece `a` shares with `b` is as soon as `b` wants it
        swarm.set_file_priorities(vec![Low, Normal]);
        assert_eq!(swarm.picker.priority, [Low, Normal, Normal]);
        assert_eq!(pick_order(&mut swarm), [2, 1, 0]);

        // a skipped file's priority counts for nothing
        swarm.set_file_priorities(vec![Normal, High]);
        swarm.select_files(&[true, false]);
        assert_eq!(swarm.picker.priority, [Normal, Normal, Normal]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// With pieces 0 and 2 a file's edges, a seeder is handed them before 1, however rare 1
    /// is; in order, when sequential too.
    #[tokio::test]
    async fn a_files_first_and_last_pieces_are_picked_before_its_middle() {
        let (mut swarm, _handle, path) = swarm("edges-pick");
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, BtMessage::HaveAll(crate::wire::HaveAll));
        swarm.picker.availability = vec![5, 1, 5];
        assert_eq!(pick_order(&mut swarm)[0], 1);

        swarm.picker.edge = bitbox![u8, Msb0; 1, 0, 1];
        for _ in 0..20 {
            let order = pick_order(&mut swarm);
            assert_eq!(order[2], 1, "the middle comes last: {order:?}");
        }
        swarm.picker.sequential = true;
        assert_eq!(pick_order(&mut swarm), [0, 2, 1]);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// The pieces that are edges are those of the selected files while the switch is on, and
    /// none while it's off. `a` is pieces 0 and 1 and `b` 1 and 2, each all edge at this size.
    #[tokio::test]
    async fn the_edges_follow_the_switch_and_the_selection() {
        let (mut swarm, _handle, dir) = two_file_swarm("edges-switch");
        let edges = |swarm: &TorrentSwarm| swarm.picker.edge.iter_ones().collect::<Vec<_>>();
        assert!(swarm.picker.edge.not_any());
        swarm.set_edges_first(true);
        assert_eq!(edges(&swarm), [0, 1, 2]);
        swarm.select_files(&[true, false]);
        assert_eq!(edges(&swarm), [0, 1]);
        swarm.set_edges_first(false);
        assert!(swarm.picker.edge.not_any());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A file's priority counts before its edges do: the middle of a high file is picked
    /// ahead of the first piece of a normal one.
    #[tokio::test]
    async fn edges_go_first_within_a_priority_not_across() {
        use crate::torrent::FilePriority::*;
        let (mut swarm, _handle, dir) = two_file_swarm("edges-priority");
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, BtMessage::HaveAll(crate::wire::HaveAll));
        swarm.set_file_priorities(vec![Normal, High]);
        // files this short are all edge, so say which pieces are
        swarm.picker.edge = bitbox![u8, Msb0; 1, 0, 1];
        swarm.picker.availability = vec![1, 1, 5];
        assert_eq!(pick_order(&mut swarm), [2, 1, 0]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Every file at normal picks exactly as rarest first always has.
    #[tokio::test]
    async fn all_normal_is_plain_rarest_first() {
        use crate::torrent::FilePriority::*;
        let (mut swarm, _handle, dir) = two_file_swarm("priority-normal");
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, BtMessage::HaveAll(crate::wire::HaveAll));
        swarm.set_file_priorities(vec![Normal, Normal]);
        swarm.picker.availability = vec![3, 1, 2];
        assert_eq!(pick_order(&mut swarm), [1, 2, 0]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// On the wire: with `b` high, a seeder's first window is all blocks of `b`'s pieces, and
    /// the torrent still completes.
    #[tokio::test]
    async fn a_seeder_is_asked_for_the_high_files_pieces_first() {
        use crate::torrent::FilePriority::*;
        let (swarm, handle, dir) = two_file_swarm("priority-wire");
        let mut stats = handle.stats();
        tokio::spawn(swarm.work_loop());
        handle.set_file_priorities(vec![Normal, High]).await;

        let mut seeder = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut seeder).await;
        let mut first = vec![];
        while first.len() < MIN_REQUEST_WINDOW {
            let Some(Ok(BtMessage::Request(req))) = seeder.next().await else {
                panic!("expected a request");
            };
            first.push(req);
        }
        assert!(first.iter().all(|r| r.index != 0), "{first:?}");

        for req in first {
            seeder.send(block(req)).await.unwrap();
        }
        let serving = async {
            loop {
                match seeder.next().await {
                    Some(Ok(BtMessage::Request(req))) => seeder.send(block(req)).await.unwrap(),
                    Some(Ok(_)) => {
                        if stats.borrow().completed {
                            break;
                        }
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), serving).await.unwrap();
        wait_until_complete(&mut stats).await;
        assert_eq!(std::fs::read(dir.join("a")).unwrap(), &content()[..60_000]);
        assert_eq!(std::fs::read(dir.join("b")).unwrap(), &content()[60_000..]);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
