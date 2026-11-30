//! Getting connected: dialing what discovery hands out, taking on handshaken sockets (making
//! room at the connection cap by BEP 40), and our side of the opening exchange.

use crate::events::{DialFailure, Event, PeerSource};
use crate::peer::Peer;
use crate::stream::DialHints;
use crate::wire::BitField;
use std::io;
use std::net::SocketAddr;
use std::time::Instant;
use tracing::Instrument;
use tracing::info;

use super::{ConnectedPeer, SwarmEvent, TorrentSwarm, canonical};

/// Dials queued or under way per swarm, past which more addresses are passed over: a peer can
/// gossip (PEX) or introduce (holepunch) addresses as fast as it can send, and each one waiting
/// for a `HALF_OPEN` slot is a task and an entry in `dialing`. Far more than can be dialled at
/// once anyway.
pub(super) const MAX_PENDING_DIALS: usize = 1024;

impl TorrentSwarm {
    /// Our address as peers see it, for BEP 40: the agreed public IP and our listening port.
    pub(super) fn our_address(&self) -> Option<SocketAddr> {
        let ip = self.shared.external.best()?;
        Some(SocketAddr::new(ip, self.shared.id.serving.port()))
    }

    /// At the cap, the connection `newcomer` may replace (BEP 40): the lowest ranked of those
    /// that have never delivered a block, if `newcomer` outranks it. A peer that has delivered
    /// keeps its place: what UCB measured is better evidence than a hash.
    pub(super) fn make_room_for(&self, newcomer: SocketAddr) -> Option<usize> {
        let us = self.our_address()?;
        let rank = |addr| crate::priority::peer_priority(us, addr);
        let theirs = rank(newcomer)?;
        let (idx, lowest) = self
            .peers
            .iter()
            .enumerate()
            .filter(|(_, p)| p.stats.received == 0)
            .filter_map(|(idx, p)| Some((idx, rank(p.remote_addr)?)))
            .min_by_key(|&(_, r)| r)?;
        (theirs > lowest).then_some(idx)
    }

    /// Takes ownership of a handshaken socket. Sends our side of the opening exchange (BEP 10
    /// extended handshake, then BitField/HaveAll/HaveNone) before the peer
    /// joins `peers`, so nothing else can be written to it first.
    pub(super) fn add_peer(&mut self, connected: ConnectedPeer) {
        let remote_addr = canonical(connected.remote_addr);
        self.directory.dialing.remove(&remote_addr);
        if self.peer_index(remote_addr).is_some() {
            info!("{remote_addr} is already connected, dropping the duplicate");
            return;
        }
        if self.directory.banned(remote_addr, Instant::now()) {
            info!("{remote_addr} is banned, refusing it");
            return;
        }
        // the list changed while it was being dialled or accepted
        if self.blocked(remote_addr) {
            info!("{remote_addr} is blocked, refusing it");
            return;
        }
        if self.peers.len() >= self.shared.settings.borrow().peer_cap() {
            match self.make_room_for(remote_addr) {
                Some(idx) => self.drop_peer(idx, "replaced by a peer of higher BEP 40 priority"),
                None => {
                    tracing::debug!("{remote_addr} refused, at the connection cap");
                    self.directory.entry(remote_addr).connected();
                    return;
                }
            }
        }
        let known = self.directory.entry(remote_addr);
        known.connected();
        if connected.dialed {
            known.opening = Some(connected.stream.opening());
        }

        self.next_conn += 1;
        let (extensions, dht) = (connected.remote_supports_extensions, connected.remote_supports_dht);
        let connected = ConnectedPeer {
            remote_addr,
            ..connected
        };
        let mut peer = Peer::new(
            connected,
            self.torrent.num_pieces(),
            self.next_conn,
            self.inbox.clone(),
            &self.tuning,
        );
        peer.stats = known.stats.clone();
        let opened = self.open(&mut peer, extensions, dht);
        if let Err(e) = opened {
            info!("{remote_addr} went away during the opening exchange ({e})");
            self.directory
                .entry(remote_addr)
                .disconnected(&peer.stats, Instant::now(), &self.tuning.peers);
            return;
        }

        info!("{remote_addr} connected, {} peers now", self.peers.len() + 1);
        peer.span = tracing::info_span!(
            "peer",
            info_hash = %self.torrent.info_hash,
            peer = %remote_addr,
            client = %crate::peer::client_name(&peer.peer_id),
            transport = if peer.utp { "utp" } else { "tcp" },
            encrypted = peer.encrypted,
            dialed = peer.dialed,
            downloaded = tracing::field::Empty,
            uploaded = tracing::field::Empty,
            reason = tracing::field::Empty,
        );
        self.shared.events.emit(Event::PeerConnected {
            info_hash: self.torrent.info_hash,
            addr: remote_addr,
            client: crate::peer::client_name(&peer.peer_id),
            dialed: peer.dialed,
            encrypted: peer.encrypted,
            utp: peer.utp,
        });
        let insert_at = self.peers.partition_point(|p| p.remote_addr < remote_addr);
        self.peers.insert(insert_at, peer);
        self.reveal_next_piece(insert_at);
    }

    /// Our side of the opening exchange, in the order BEP 10 and BEP 6 expect.
    pub(super) fn open(&self, peer: &mut Peer, extensions: bool, dht: bool) -> io::Result<()> {
        if extensions {
            peer.tex_offered = self.announcers.lock().unwrap().verified();
            peer.send_extended_handshake(
                self.torrent.metadata_size(),
                self.torrent.private,
                self.partial_seed(),
                self.shared.id.advertised_port(),
                &self.shared.id.client.name,
            )?;
        }
        // BEP 6: a peer that advertised Fast Extension support accepts HaveAll/HaveNone in
        // place of a BitField for the "everything"/"nothing" cases
        if self.super_seeding() {
            peer.super_seed = Some(Default::default());
            if peer.remote_supports_fast {
                peer.send_have_none()?;
            } else {
                let has = vec![0u8; self.torrent.num_pieces().div_ceil(8)].into_boxed_slice();
                peer.send_bitfield(BitField { has })?;
            }
        } else if peer.remote_supports_fast && self.stat.all_verified() {
            peer.send_have_all()?;
        } else if peer.remote_supports_fast && self.stat.verified_cnt() == 0 {
            peer.send_have_none()?;
        } else {
            let has = Box::from(self.stat.verified.as_raw_slice());
            peer.send_bitfield(BitField { has })?;
        }
        // BEP 5: a peer that has a DHT node too gets told where ours listens, unless the
        // torrent is private (BEP 27): its peers stay off the DHT
        let dht_port = self
            .shared
            .dht
            .borrow()
            .as_ref()
            .map(|d| d.udp_port_for(&peer.remote_addr));
        if dht
            && !self.torrent.private
            && let Some(port) = dht_port
        {
            peer.send_port(port)?;
        }
        // BEP 3: connections start choked and not interested, both ways. Whether to unchoke is
        // the choking algorithm's call, and our interest waits to hear what the peer has
        Ok(())
    }

    /// Addresses from a tracker, the DHT, LSD or the metadata fetch.
    pub(super) fn peers_discovered(&mut self, peers: Vec<SocketAddr>, source: PeerSource) {
        self.shared.events.emit(Event::PeersDiscovered {
            info_hash: self.torrent.info_hash,
            source,
            count: peers.len(),
        });
        self.connect_to_peers(peers.into_iter().map(|addr| (addr, false)).collect(), None);
    }

    /// A dial has failed: the address waits out a backoff, and one PEX told us about may be
    /// reachable through a holepunch.
    pub(super) fn dial_failed(&mut self, addr: SocketAddr, reason: DialFailure) {
        self.shared.events.emit(Event::DialFailed {
            info_hash: self.torrent.info_hash,
            addr,
            reason,
        });
        self.directory.dialing.remove(&addr);
        let addr = canonical(addr);
        self.directory
            .entry(addr)
            .dial_failed(reason, Instant::now(), &self.tuning.peers);
        self.try_holepunch(addr);
    }

    /// Dials what a tracker, the DHT, LSD or PEX handed out, as far as the peer cap allows.
    /// The flag marks an address PEX said speaks uTP; it's remembered only for addresses
    /// that get dialled, so gossip about peers we never call doesn't pile up in `known`.
    pub(super) fn connect_to_peers(&mut self, mut peers: Vec<(SocketAddr, bool)>, via: Option<SocketAddr>) {
        let now = Instant::now();
        // every source of addresses ends up here: what's blocked is neither dialled nor
        // remembered
        peers.retain(|&(addr, _)| !self.blocked(addr));
        let cap = self.shared.settings.borrow().peer_cap();
        // best BEP 40 rank first: what the cap cuts off, and what waits longest for a
        // half-open slot, is the end of the list
        if let Some(us) = self.our_address() {
            peers.sort_by_cached_key(|(addr, _)| std::cmp::Reverse(crate::priority::peer_priority(us, *addr)));
        }
        for (addr, utp_capable) in peers {
            let addr = canonical(addr);
            if !self.room_to_dial(cap) {
                break;
            }
            if !self.worth_dialing(addr, now) {
                continue;
            }
            self.directory.dialing.insert(addr);
            let known = self.directory.entry(addr);
            if utp_capable {
                known.prefers_utp = true;
            }
            if via.is_some() {
                known.via = via;
            }
            let hints = known.dial_hints();
            self.spawn_dial(addr, hints);
        }
    }

    pub(super) fn blocked(&self, addr: SocketAddr) -> bool {
        self.shared.id.blocklist.blocks(addr.ip())
    }

    /// Disconnects and forgets the peers a changed blocklist now covers.
    pub(super) fn drop_blocked_peers(&mut self) {
        if !self.blocklist.has_changed().unwrap_or(false) {
            return;
        }
        self.blocklist.mark_unchanged();
        for idx in (0..self.peers.len()).rev() {
            let addr = self.peers[idx].remote_addr;
            if self.blocked(addr) {
                info!("{addr} is blocked now, disconnecting");
                self.drop_peer(idx, "blocked");
                self.directory.known.remove(&addr);
            }
        }
    }

    /// Whether another dial fits under the connection cap and `MAX_PENDING_DIALS`.
    pub(super) fn room_to_dial(&self, cap: usize) -> bool {
        self.peers.len() + self.directory.dialing.len() < cap && self.directory.dialing.len() < MAX_PENDING_DIALS
    }

    /// Not connected or being dialled, not banned or backing off, and with a port: trackers
    /// and PEX both hand out port 0 for peers whose port they don't know.
    pub(super) fn worth_dialing(&self, addr: SocketAddr, now: Instant) -> bool {
        addr.port() != 0
            && self.directory.known.get(&addr).is_none_or(|k| k.may_dial(now))
            && self.peer_index(addr).is_none()
            && !self.directory.dialing.contains(&addr)
    }

    /// Dials `addr` in the background (one of `connections.half_open` at a time); the outcome comes
    /// back as `PeerConnected` or `DialFailed`. The caller has put it in `dialing`.
    pub(super) fn spawn_dial(&self, addr: SocketAddr, hints: DialHints) {
        let events = self.events_tx.clone();
        let torrent = self.torrent.clone();
        let our_id = self.shared.id.clone();
        let utp = self.shared.utp.borrow().clone();
        tokio::spawn(async move {
            let _pass = HALF_OPEN.enter(|| our_id.tuning().connections.half_open).await;
            if events.upgrade().is_none() {
                return;
            }
            // from here, not from the queueing above: a dial waiting for a slot isn't dialling
            let span = tracing::info_span!(
                "dial",
                info_hash = %torrent.info_hash,
                peer = %addr,
                holepunch = hints.utp_only,
                transport = tracing::field::Empty,
                encrypted = tracing::field::Empty,
                error = tracing::field::Empty,
            );
            let dialed = ConnectedPeer::dial(addr, &torrent, &our_id, utp, hints)
                .instrument(span.clone())
                .await;
            let result = match dialed {
                Ok(connected) => {
                    span.record("transport", if connected.stream.is_utp() { "utp" } else { "tcp" });
                    span.record("encrypted", connected.stream.is_encrypted());
                    SwarmEvent::PeerConnected(connected)
                }
                Err(e) => {
                    tracing::debug!("couldn't connect to {addr}: {e}");
                    span.record("error", e.to_string());
                    SwarmEvent::DialFailed(addr, e.why)
                }
            };
            drop(span);
            // if the swarm is gone meanwhile, the socket just drops here
            if let Some(events) = events.upgrade() {
                let _ = events.send(result).await;
            }
        });
    }
}

/// Dials in flight, of every torrent; see `tuning::Connections::half_open`.
static HALF_OPEN: crate::gate::Gate = crate::gate::Gate::new();

#[cfg(test)]
mod test {
    use super::super::test_support::*;
    use super::*;

    /// Dials still waiting for a half-open slot when the torrent goes away are called off,
    /// rather than connecting for nobody and holding slots other torrents' dials wait for.
    #[tokio::test]
    async fn a_stopped_swarms_queued_dials_are_not_made() {
        let (swarm, handle, path) = swarm("stopped-dials");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        swarm.spawn_dial(listener.local_addr().unwrap(), DialHints::default());
        drop(handle);
        assert!(
            tokio::time::timeout(Duration::from_millis(500), listener.accept())
                .await
                .is_err(),
            "the dial was made"
        );
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// A blocked address handed out by discovery is neither dialled nor remembered; one that
    /// gets connected anyway (its dial or accept was under way when the list changed) is
    /// refused; and a connected peer the list grows to cover is dropped from the peer list.
    #[tokio::test]
    async fn a_blocked_peer_is_neither_dialled_nor_accepted() {
        use crate::blocklist::{Blocklist, parse};
        use std::net::{IpAddr, Ipv6Addr};
        let (mut swarm, handle, path) = swarm("blocklist");
        let blocklist = Blocklist::of(parse("127.0.0.1\n").ranges);
        swarm.shared.id = Arc::new(Identity {
            blocklist: blocklist.clone(),
            ..(*swarm.shared.id).clone()
        });
        swarm.blocklist = blocklist.subscribe();

        let blocked = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let open = TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).await.unwrap();
        let (blocked_addr, open_addr) = (blocked.local_addr().unwrap(), open.local_addr().unwrap());
        let mapped = SocketAddr::new(IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()), blocked_addr.port());
        swarm.connect_to_peers(vec![(blocked_addr, false), (mapped, false), (open_addr, false)], None);
        assert!(!swarm.directory.dialing.contains(&blocked_addr));
        assert!(!swarm.directory.known.contains_key(&blocked_addr));
        assert!(swarm.directory.dialing.contains(&open_addr));
        tokio::spawn(swarm.work_loop());
        tokio::time::timeout(Duration::from_secs(5), open.accept())
            .await
            .expect("an address that isn't blocked is dialled")
            .unwrap();
        let dialled = tokio::time::timeout(Duration::from_millis(300), blocked.accept()).await;
        assert!(dialled.is_err(), "a blocked address was dialled");

        async fn closed(peer: &mut Wire) -> bool {
            let drained = async { while let Some(Ok(_)) = peer.next().await {} };
            tokio::time::timeout(Duration::from_secs(5), drained).await.is_ok()
        }
        let mut refused = fake_peer(&handle, "127.0.0.1:7000").await;
        assert!(
            closed(&mut refused).await,
            "a blocked peer handed over connected is refused"
        );

        let later: SocketAddr = "198.51.100.7:6881".parse().unwrap();
        let mut peer = fake_peer(&handle, &later.to_string()).await;
        let Some(Ok(BtMessage::BitField(_))) = peer.next().await else {
            panic!("expected our opening");
        };
        let mut listed = handle.peers();
        tokio::time::timeout(
            Duration::from_secs(5),
            listed.wait_for(|p| p.iter().any(|p| p.addr == later)),
        )
        .await
        .expect("the peer is listed while it isn't blocked")
        .unwrap();
        blocklist.set(parse("127.0.0.1\n198.51.100.0/24\n").ranges);
        assert!(closed(&mut peer).await, "a peer the list now covers is disconnected");
        tokio::time::timeout(
            Duration::from_secs(5),
            listed.wait_for(|p| p.iter().all(|p| p.addr != later)),
        )
        .await
        .expect("and leaves the peer list")
        .unwrap();
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// BEP 40 at the connection cap: a newcomer that outranks an idle peer takes its place;
    /// one that doesn't is turned away.
    #[tokio::test]
    async fn at_the_cap_a_higher_priority_peer_replaces_an_idle_one() {
        let settings = crate::config::Settings {
            max_peers_per_torrent: 1,
            ..Default::default()
        };
        let (swarm, handle, path) = swarm_with_settings("bep40", true, settings);
        let ours: std::net::IpAddr = "203.0.113.7".parse().unwrap();
        swarm.shared.external.vote(ours, "a");
        swarm.shared.external.vote(ours, "b");
        let us = SocketAddr::new(ours, 0);
        tokio::spawn(swarm.work_loop());
        let mut candidates: Vec<SocketAddr> = (1..=3)
            .map(|n| format!("198.51.{n}.{n}:6881").parse().unwrap())
            .collect();
        candidates.sort_by_key(|addr| crate::priority::peer_priority(us, *addr));
        let [low, mid, high] = candidates[..] else {
            unreachable!()
        };

        // a closed connection reads as the end of the stream, after whatever was sent first
        async fn closed(peer: &mut Wire) -> bool {
            let drained = async { while let Some(Ok(_)) = peer.next().await {} };
            tokio::time::timeout(Duration::from_secs(5), drained).await.is_ok()
        }
        let mut first = fake_peer(&handle, &mid.to_string()).await;
        let mut outranked = fake_peer(&handle, &low.to_string()).await;
        assert!(closed(&mut outranked).await, "a lower rank is refused");
        let _better = fake_peer(&handle, &high.to_string()).await;
        assert!(closed(&mut first).await, "a higher rank replaces the idle peer");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// BEP 5's Port both ways with a peer that has a DHT node, as the control, and BEP 27: a
    /// private torrent's peers are neither told our DHT port nor have theirs pinged, since
    /// that would put them in our table, and from there in others' lookups.
    #[tokio::test]
    async fn a_private_torrent_keeps_its_peers_off_the_dht() {
        use crate::dht::DhtHandle;
        use midwest_mainline::dht::DhtSession;

        let dir = std::env::temp_dir().join(format!("downloader-swarm-private-dht-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let socket = tokio::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let db = dir.join("dht.db");
        let node = Arc::new(DhtSession::with_stable_id(socket, None, db.to_str().unwrap()).unwrap());
        let running = tokio::spawn({
            let node = node.clone();
            async move { node.run().await }
        });
        let (_dht_tx, dht) = watch::channel(Some(DhtHandle::of(node.clone())));

        for private in [false, true] {
            let mut torrent = single_file_torrent();
            torrent.private = private;
            let path = dir.join(format!("private-{private}.bin"));
            torrent.files[0].path = path.clone();
            let file = std::fs::File::create_new(&path).unwrap();
            file.set_len(TOTAL as u64).unwrap();
            let torrent = Arc::new(torrent);
            let storage = Arc::new(TorrentStorage::new(torrent.clone(), std::path::Path::new("")));
            let verified = bitvec![u8, Msb0; 0; 3].into_boxed_bitslice();
            let shared = Shared {
                dht: dht.clone(),
                ..shared(crate::bt_client::default_settings())
            };
            let (swarm, handle) = TorrentSwarm::new(torrent, storage, verified, shared);
            tokio::spawn(swarm.work_loop());

            let their_node = tokio::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let (mut connected, mut peer) = fake_connection("127.0.0.1:7001", false).await;
            connected.remote_supports_dht = true;
            handle.peer_connected(connected).await;

            // our interest, once it's said what it has, is the last of the opening
            let has = vec![0xFF].into();
            peer.send(BtMessage::BitField(crate::wire::BitField { has }))
                .await
                .unwrap();
            let mut opening = vec![];
            while !matches!(opening.last(), Some(BtMessage::Interested(_))) {
                opening.push(peer.next().await.unwrap().unwrap());
            }
            let told = opening.iter().any(|m| matches!(m, BtMessage::Port(_)));
            assert_eq!(told, !private, "our DHT port told (private: {private})");

            let port = their_node.local_addr().unwrap().port();
            peer.send(BtMessage::Port(crate::wire::Port { port })).await.unwrap();
            let mut buf = [0; 1500];
            let pinged = tokio::time::timeout(Duration::from_secs(1), their_node.recv_from(&mut buf)).await;
            assert_eq!(pinged.is_ok(), !private, "their node pinged (private: {private})");
        }
        running.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
