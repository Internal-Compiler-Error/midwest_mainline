//! What peers send: messages about the connection's own state are applied by the `Peer`, and
//! the swarm follows up on what changed; the rest go to the part of the swarm they concern.

use super::in_flight::Rejected;
use crate::events::Event;
use crate::peer::{Extension, Holepunch, ProtocolViolation};
use crate::wire::{BlockRef, BtMessage, Extended};
use std::net::SocketAddr;
use tracing::{info, warn};

use super::TorrentSwarm;

impl TorrentSwarm {
    pub(super) fn on_peer_message(&mut self, idx: usize, msg: BtMessage) {
        match self.apply(idx, msg) {
            Ok(None) => {}
            Ok(Some(msg)) => self.dispatch(idx, msg),
            Err(ProtocolViolation(what)) => {
                let addr = self.peers[idx].remote_addr;
                warn!("{addr} sent {what}, disconnecting");
                self.drop_peer(idx, "protocol violation");
                self.ban(addr);
            }
        }
    }

    /// Has the peer apply `msg` to its state, and follows up on what changed: piece
    /// availability, our public address, scheduling and unchoking. A message that isn't about
    /// the peer's own state is handed back.
    fn apply(&mut self, idx: usize, msg: BtMessage) -> Result<Option<BtMessage>, ProtocolViolation> {
        let peer = &mut self.peers[idx];
        let choked = matches!(msg, BtMessage::Choke(_));
        let choked_us_before = peer.choked_us;
        let became_interested = matches!(msg, BtMessage::Interested(_)) && !peer.interested_us;
        let new_piece = match &msg {
            BtMessage::Have(have) if !peer.they_have(have.checked) => Some(have.checked),
            _ => None,
        };
        // A whole bitfield replaces whatever the peer claimed before. Like libtorrent, we take
        // a second one rather than call it a violation, but only the pieces it changes count:
        // a peer repeating HaveAll costs a compare, not a pass over every piece.
        let before = matches!(
            msg,
            BtMessage::BitField(_) | BtMessage::HaveAll(_) | BtMessage::HaveNone(_)
        )
        .then(|| peer.bitfield().to_bitvec());
        let applied = peer.apply(msg);
        let (mut gained, mut lost) = (false, Vec::new());
        if let Some(mut changed) = before
            && changed != peer.bitfield()
        {
            changed ^= peer.bitfield();
            for p in changed.iter_ones() {
                if peer.they_have(p as u32) {
                    self.picker.availability[p] += 1;
                    gained = true;
                } else {
                    self.picker.availability[p] -= 1;
                    lost.push(p as u32);
                }
            }
        }
        // a Have the peer refused (see `Peer::apply`) names no piece of this torrent
        let new_piece = new_piece.filter(|_| applied.is_ok());
        // before anything is asked of the peer below: a request comes after the interest
        let wanted = |p: usize| self.stat.wanted[p] && !self.stat.verified[p];
        if new_piece.is_some_and(|p| wanted(p as usize)) {
            peer.of_interest += 1;
        } else if gained || !lost.is_empty() {
            peer.of_interest = peer.bitfield().iter_ones().filter(|&p| wanted(p)).count();
        }
        let told = peer.follow_interest();
        if let Some(ip) = peer.yourip.take()
            && let Some(agreed) = self.shared.external.vote(ip, &peer.remote_addr.to_string())
        {
            info!("peers agree our public address is {agreed}");
        }
        if applied.as_ref().is_ok_and(Option::is_none) {
            let choke_changed = peer.choked_us != choked_us_before;
            if choke_changed {
                tracing::debug!(parent: &peer.span, choked = peer.choked_us, "choke changed by the peer");
                self.shared.events.emit(Event::ChokeChanged {
                    info_hash: self.torrent.info_hash,
                    addr: peer.remote_addr,
                    choked: peer.choked_us,
                    by_us: false,
                });
            }
            if told.is_err() {
                self.drop_peer(idx, "send failed");
                return applied;
            }
            let addr = self.peers[idx].remote_addr;
            for &piece in &lost {
                if self.in_flight.holds(addr, piece) {
                    self.release_claim(piece, addr);
                }
            }
            if let Some(piece) = new_piece {
                self.picker.availability[piece as usize] += 1;
                self.schedule_peer(idx);
            } else if choked && choke_changed {
                // BEP 3: a choke discards our outstanding requests, and nothing more will be
                // asked of the peer until it unchokes, so its pieces go back on the pile now
                // for others rather than after a stall timeout
                for piece in self.in_flight.held_by(addr) {
                    self.release_claim(piece, addr);
                }
                self.schedule_soon();
            } else if became_interested {
                if self.grant_allowed_fast(idx) {
                    self.unchoke_if_slot_free(idx);
                }
            } else if gained || !lost.is_empty() || choke_changed {
                // an unchoke or new pieces may have made pieces requestable, and released
                // ones are up for grabs; a peer flipping these can't have a pass each time
                self.schedule_soon();
            }
            if new_piece.is_some() || gained || !lost.is_empty() {
                self.reveal_where_spread();
            }
        }
        applied
    }

    fn dispatch(&mut self, idx: usize, msg: BtMessage) {
        match msg {
            BtMessage::Port(port) => self.ping_dht_node(idx, port.port),
            BtMessage::Request(request) => self.serve_request(idx, request),
            BtMessage::Piece(piece) => self.block_arrived(idx, piece),
            BtMessage::RejectRequest(reject) => self.request_rejected(idx, reject),
            BtMessage::Extended(ext) => self.on_extended(idx, ext),
            BtMessage::HashRequest(req) => self.answer_hash_request(idx, req),
            BtMessage::Hashes(hashes) => self.hashes_arrived(idx, hashes),
            BtMessage::HashReject(_) => {
                self.layers.give_up(self.peers[idx].remote_addr);
                self.request_layers();
            }
            other => unreachable!("Peer::apply handles everything else: {other:?}"),
        }
    }

    fn on_extended(&mut self, idx: usize, ext: Extended) {
        match Extension::from_id(ext.ext_id) {
            Some(Extension::UtMetadata) => self.serve_metadata(idx, &ext.payload),
            Some(Extension::UtPex) => self.on_pex(idx, &ext.payload),
            Some(Extension::LtDonthave) => self.on_donthave(idx, &ext.payload),
            Some(Extension::LtTex) => self.on_tex(idx, &ext.payload),
            Some(Extension::UtHolepunch) => {
                if let Some(msg) = Holepunch::decode(&ext.payload) {
                    self.on_holepunch(idx, msg);
                }
            }
            None => tracing::debug!(
                "{} sent an unsupported extended message id {}",
                self.peers[idx].remote_addr,
                ext.ext_id
            ),
        }
    }

    /// BEP 5: the peer runs a DHT node there; pinging it puts it in our routing table, which
    /// is how the table fills from a swarm rather than the routers.
    fn ping_dht_node(&self, idx: usize, port: u16) {
        // BEP 27: no peer of a private torrent goes into the DHT by way of us
        if self.torrent.private {
            return;
        }
        let addr = self.peers[idx].remote_addr;
        let client = self.shared.dht.borrow().as_ref().and_then(|dht| dht.client_for(&addr));
        if let Some(client) = client {
            let node = SocketAddr::new(addr.ip(), port);
            tokio::spawn(async move {
                let _ = client.ping(node).await;
            });
        }
    }

    /// BEP 6: the peer is declining a request we made. Mostly its queue was full, so the
    /// block is asked for again as its queue drains, and what the piece has already stays; a
    /// peer that keeps rejecting the piece gives it up, and it goes back on the pile rather
    /// than idling out BLOCK_REQUEST_TIMEOUT.
    fn request_rejected(&mut self, idx: usize, reject: BlockRef) {
        let req = reject;
        let peer = &mut self.peers[idx];
        if peer.requested.remove(&req).is_none() {
            return;
        }
        peer.request_rejected();
        let addr = peer.remote_addr;
        match self.in_flight.rejected(addr, req, self.tuning.requests.max_rejects) {
            Rejected::Retry => tracing::debug!("{addr} rejected {req:?}, asking again later"),
            Rejected::GiveUp => {
                tracing::debug!("{addr} rejected {req:?} too often, giving up piece {} there", req.index);
                self.release_claim(req.index, addr);
            }
        }
        self.schedule();
    }

    /// BEP 54: the peer dropped a piece; it can't be given that piece any more.
    fn on_donthave(&mut self, idx: usize, payload: &[u8]) {
        let Ok(raw) = <[u8; 4]>::try_from(payload) else {
            return;
        };
        let piece = u32::from_be_bytes(raw);
        let peer = &mut self.peers[idx];
        if !peer.drop_have(piece) {
            return;
        }
        self.picker.availability[piece as usize] -= 1;
        let addr = peer.remote_addr;
        if self.in_flight.holds(addr, piece) {
            self.release_claim(piece, addr);
            self.schedule();
        }
    }
}

#[cfg(test)]
mod test {
    use super::super::test_support::*;
    use crate::wire::{Choke, HaveAll, HaveNone, Unchoke};

    fn bitfield(bits: u8) -> BtMessage {
        BtMessage::BitField(BitField {
            has: vec![bits; 1].into(),
        })
    }

    /// A second bitfield-type message is taken, as libtorrent takes it: availability follows
    /// what changed, and one that changes nothing doesn't reschedule.
    #[tokio::test]
    async fn a_repeated_bitfield_counts_only_what_changed() {
        let (mut swarm, _handle, path) = swarm("rebitfield");
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, bitfield(0b1010_0000));
        assert_eq!(swarm.picker.availability, [1, 0, 1]);
        swarm.on_peer_message(0, BtMessage::HaveAll(HaveAll));
        assert_eq!(swarm.picker.availability, [1, 1, 1]);

        let passes = swarm.picker.passes;
        let due = swarm.picker.pass_due;
        for _ in 0..100 {
            swarm.on_peer_message(0, BtMessage::HaveAll(HaveAll));
            swarm.on_peer_message(0, bitfield(0b1110_0000));
        }
        assert_eq!(
            (swarm.picker.passes, swarm.picker.pass_due),
            (passes, due),
            "nothing changed, nothing to reschedule"
        );
        assert_eq!(swarm.picker.availability, [1, 1, 1]);

        swarm.on_peer_message(0, bitfield(0b0100_0000));
        assert_eq!(swarm.picker.availability, [0, 1, 0]);
        swarm.on_peer_message(0, BtMessage::HaveNone(HaveNone));
        assert_eq!(swarm.picker.availability, [0, 0, 0]);
        assert_eq!(swarm.peers.len(), 1, "none of it is a violation");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A piece the peer's new bitfield no longer has is taken off it and put back up for
    /// grabs, as a BEP 54 DontHave would.
    #[tokio::test]
    async fn pieces_a_new_bitfield_drops_are_released() {
        let (mut swarm, _handle, path) = swarm("bitfield-release");
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        let addr = connected.remote_addr;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, BtMessage::HaveAll(HaveAll));
        swarm.on_peer_message(0, BtMessage::Unchoke(Unchoke));
        swarm.schedule();
        let held = swarm.in_flight.held_by(addr);
        assert!(!held.is_empty());

        swarm.on_peer_message(0, BtMessage::HaveNone(HaveNone));
        assert!(swarm.in_flight.held_by(addr).is_empty());
        for piece in held {
            assert!(swarm.picker.missing.contains(&piece), "{piece} wasn't put back");
        }
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A peer flipping its choke as fast as it can send gets a pass of the scheduler now and
    /// then, not one per message.
    #[tokio::test]
    async fn choke_flapping_is_rescheduled_at_a_limited_rate() {
        let (mut swarm, _handle, path) = swarm("flap");
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, BtMessage::HaveAll(HaveAll));
        let passes = swarm.picker.passes;
        for _ in 0..1000 {
            swarm.on_peer_message(0, BtMessage::Unchoke(Unchoke));
            swarm.on_peer_message(0, BtMessage::Choke(Choke));
        }
        let ran = swarm.picker.passes - passes;
        assert!(ran < 20, "{ran} passes for 2000 choke changes");
        assert!(ran > 0 || swarm.picker.pass_due.is_some(), "the changes are acted on");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}
