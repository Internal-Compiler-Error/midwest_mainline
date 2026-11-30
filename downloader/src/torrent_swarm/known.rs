//! What the swarm remembers about an address between connections: dial backoff, bans, and
//! the statistics UCB built up on it.

use crate::events::DialFailure;
use crate::peer::PeerStatistics;
use crate::settings::{BAD_PEER_BAN, DIAL_BACKOFF, DIAL_BACKOFF_MAX, FRUITLESS_PEER_COOLDOWN};
use crate::stream::{DialHints, Opening};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Instant;

use super::TorrentSwarm;

/// What the swarm remembers about an address between connections to it. Trackers and PEX
/// hand out the same addresses over and over, so what happened last time decides whether
/// it's worth dialing again, and a returning peer resumes with the statistics UCB built up
/// on it rather than as a stranger to be explored from scratch.
#[derive(Default)]
pub(super) struct KnownPeer {
    pub(super) stats: PeerStatistics,
    pub(super) consecutive_dial_failures: u32,
    /// why the last dial failed, until one gets through
    pub(super) unreached: Option<DialFailure>,
    pub(super) dial_after: Option<Instant>,
    pub(super) banned_until: Option<Instant>,
    /// PEX flagged it uTP-capable
    pub(super) prefers_utp: bool,
    /// what it took when we last dialled it
    pub(super) opening: Option<Opening>,
    /// the peer whose PEX told us about it: who to ask for a holepunch if dialing fails
    pub(super) via: Option<SocketAddr>,
    /// a holepunch was asked for already; one try per address
    pub(super) holepunched: bool,
}

impl KnownPeer {
    pub(super) fn dial_hints(&self) -> DialHints {
        DialHints {
            prefer_utp: self.prefers_utp,
            opening: self.opening,
            utp_only: false,
        }
    }
}

impl KnownPeer {
    pub(super) fn dial_failed(&mut self, why: DialFailure, now: Instant) {
        self.unreached = Some(why);
        self.consecutive_dial_failures += 1;
        let backoff = DIAL_BACKOFF.saturating_mul(1 << (self.consecutive_dial_failures - 1).min(16));
        self.dial_after = Some(now + backoff.min(DIAL_BACKOFF_MAX));
    }

    pub(super) fn connected(&mut self) {
        self.consecutive_dial_failures = 0;
        self.unreached = None;
        self.dial_after = None;
    }

    pub(super) fn disconnected(&mut self, stats: &PeerStatistics, now: Instant) {
        if stats.received + stats.sent == 0 {
            self.dial_after = Some(now + FRUITLESS_PEER_COOLDOWN);
        }
        self.stats = stats.for_reconnect();
    }

    pub(super) fn ban(&mut self, now: Instant) {
        self.banned_until = Some(now + BAD_PEER_BAN);
    }

    pub(super) fn banned(&self, now: Instant) -> bool {
        self.banned_until.is_some_and(|until| until > now)
    }

    pub(super) fn may_dial(&self, now: Instant) -> bool {
        !self.banned(now) && !self.dial_after.is_some_and(|after| after > now)
    }
}

/// The addresses the swarm knows besides its connected peers.
#[derive(Default)]
pub(super) struct Directory {
    /// addresses with a dial in progress, so the same peer isn't dialed twice
    pub(super) dialing: BTreeSet<SocketAddr>,
    /// every address that connected, disconnected, or failed to dial; pruned once it's large
    /// (see `prune_known`)
    pub(super) known: BTreeMap<SocketAddr, KnownPeer>,
}

impl Directory {
    /// What's remembered about `addr`, starting from nothing.
    pub(super) fn entry(&mut self, addr: SocketAddr) -> &mut KnownPeer {
        self.known.entry(addr).or_default()
    }

    pub(super) fn banned(&self, addr: SocketAddr, now: Instant) -> bool {
        self.known.get(&addr).is_some_and(|k| k.banned(now))
    }
}

/// Where the swarm stands with the addresses it has tried: each one counted once, by how its
/// last attempt went, so a dead address dialled again every backoff is still one address. Most
/// of a swarm can't be reached (gone since the tracker heard of them, or behind a NAT), which
/// is why so many are tried at once.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Reach {
    /// peers connected now, web seeds aside
    pub connected: usize,
    /// of those, the ones that called us: none for long means nobody can reach our port
    pub incoming: usize,
    /// dials under way or waiting their turn
    pub trying: usize,
    /// addresses whose last dial failed, by `DialFailure`
    pub refused: usize,
    pub no_answer: usize,
    pub no_route: usize,
    pub turned_away: usize,
    pub other: usize,
    /// `Settings::max_peers_per_torrent`, None for no limit: with `connected` and `trying`
    /// adding up to it, nothing more is dialled
    pub limit: Option<usize>,
}

impl TorrentSwarm {
    pub(super) fn reach(&self) -> Reach {
        let mut reach = Reach {
            connected: self.peers.len(),
            incoming: self.peers.iter().filter(|p| !p.dialed).count(),
            trying: self.directory.dialing.len(),
            limit: Some(self.shared.settings.borrow().peer_cap()).filter(|&cap| cap != usize::MAX),
            ..Default::default()
        };
        for (addr, known) in &self.directory.known {
            // one being dialled again counts as that, until it's known how it went this time
            let Some(why) = known.unreached.filter(|_| !self.directory.dialing.contains(addr)) else {
                continue;
            };
            *match why {
                DialFailure::Refused => &mut reach.refused,
                DialFailure::NoAnswer => &mut reach.no_answer,
                DialFailure::NoRoute => &mut reach.no_route,
                DialFailure::TurnedAway => &mut reach.turned_away,
                DialFailure::Other => &mut reach.other,
            } += 1;
        }
        reach
    }
}

/// See `prune_known`. A few thousand is a busy swarm's worth over days.
pub(super) const KNOWN_PEERS_MAX: usize = 20_000;

impl TorrentSwarm {
    /// Keeps `known` from growing without bound over a long seed: past `KNOWN_PEERS_MAX`, the
    /// entries that remember nothing worth keeping go (never delivered, not banned, not
    /// connected or being dialled, not waiting out a dial backoff).
    pub(super) fn prune_known(&mut self) {
        if self.directory.known.len() <= KNOWN_PEERS_MAX {
            return;
        }
        let now = Instant::now();
        let peers = &self.peers;
        let dialing = &self.directory.dialing;
        self.directory.known.retain(|addr, k| {
            k.stats.received > 0
                || k.banned(now)
                || k.dial_after.is_some_and(|after| after > now)
                || dialing.contains(addr)
                || peers.binary_search_by_key(addr, |p| p.remote_addr).is_ok()
        });
    }
}

#[cfg(test)]
mod test {
    use super::super::test_support::*;
    use super::*;

    #[test]
    fn known_peer_backs_off_failed_dials_and_forgets_on_connect() {
        let t0 = Instant::now();
        let mut k = KnownPeer::default();
        assert!(k.may_dial(t0), "nothing known against it");

        k.dial_failed(DialFailure::NoAnswer, t0);
        assert!(!k.may_dial(t0 + DIAL_BACKOFF / 2));
        assert!(k.may_dial(t0 + DIAL_BACKOFF));
        k.dial_failed(DialFailure::NoAnswer, t0);
        assert!(!k.may_dial(t0 + DIAL_BACKOFF), "the second failure waits twice as long");
        assert!(k.may_dial(t0 + 2 * DIAL_BACKOFF));
        for _ in 0..40 {
            k.dial_failed(DialFailure::NoAnswer, t0);
        }
        assert!(k.may_dial(t0 + DIAL_BACKOFF_MAX), "the backoff is capped");

        k.connected();
        assert!(k.may_dial(t0));
    }

    #[test]
    fn known_peer_cools_down_after_a_fruitless_connection_and_bans_block_dialing() {
        let t0 = Instant::now();
        let mut k = KnownPeer::default();
        k.disconnected(&PeerStatistics::default(), t0);
        assert!(!k.may_dial(t0 + FRUITLESS_PEER_COOLDOWN / 2));
        assert!(k.may_dial(t0 + FRUITLESS_PEER_COOLDOWN));

        let mut useful = PeerStatistics::default();
        useful.block_received(16_384, t0);
        let mut k = KnownPeer::default();
        k.disconnected(&useful, t0);
        assert!(k.may_dial(t0), "a peer that delivered is welcome straight back");
        assert_eq!(k.stats.received, 0, "only the rate and pick count carry over");

        k.ban(t0);
        assert!(k.banned(t0 + BAD_PEER_BAN / 2));
        assert!(!k.may_dial(t0 + BAD_PEER_BAN / 2));
        assert!(!k.banned(t0 + BAD_PEER_BAN));
    }

    /// What became of each address tried is counted by how its dial went: a port nothing
    /// listens on refused it, a peer that hangs up on the handshake turned us away, and one
    /// that called us is connected and incoming.
    #[tokio::test]
    async fn reach_counts_each_address_by_how_its_dial_went() {
        let (swarm, handle, path) = swarm("reach");
        tokio::spawn(swarm.work_loop());

        let closed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let refusing = closed.local_addr().unwrap();
        drop(closed);
        let rude = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hanging_up = rude.local_addr().unwrap();
        // again for the second opening it's tried with
        tokio::spawn(async move { while rude.accept().await.is_ok() {} });
        let _caller = fake_peer(&handle, "198.51.100.7:6881").await;

        handle
            .peers_discovered(vec![refusing, hanging_up], PeerSource::Lsd)
            .await;
        let mut reach = handle.reach();
        let settled = reach.wait_for(|r| r.refused + r.turned_away == 2 && r.connected == 1);
        let reach = *tokio::time::timeout(Duration::from_secs(10), settled)
            .await
            .unwrap_or_else(|_| panic!("it stayed at {:?}", *handle.reach().borrow()))
            .unwrap();
        let limit = crate::config::Settings::default().max_peers_per_torrent;
        let expected = Reach {
            connected: 1,
            incoming: 1,
            refused: 1,
            turned_away: 1,
            limit: Some(limit).filter(|&n| n > 0),
            ..Default::default()
        };
        assert_eq!(reach, expected);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// Trackers and PEX keep handing out the same addresses. One that connected and then hung
    /// up without a block exchanged isn't dialed again for a while; one that delivered is.
    #[tokio::test]
    async fn fruitless_peers_are_not_redialed_but_useful_ones_are() {
        let (swarm, handle, path) = swarm("redial");
        tokio::spawn(swarm.work_loop());

        let fruitless_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let fruitless_addr = fruitless_listener.local_addr().unwrap();
        let mut fruitless = fake_peer_with(&handle, &fruitless_addr.to_string(), false).await;
        open_as_seeder(&mut fruitless).await;
        let Some(Ok(BtMessage::Request(_))) = fruitless.next().await else {
            panic!("expected a request");
        };
        drop(fruitless);

        let useful_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let useful_addr = useful_listener.local_addr().unwrap();
        let mut useful = fake_peer_with(&handle, &useful_addr.to_string(), false).await;
        open_as_seeder(&mut useful).await;
        let Some(Ok(BtMessage::Request(req))) = useful.next().await else {
            panic!("expected a request");
        };
        useful.send(block(req)).await.unwrap();
        // let the swarm take the block before the socket goes away under it
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(useful);
        tokio::time::sleep(Duration::from_millis(100)).await;

        handle
            .tx
            .send(SwarmEvent::PeersDiscovered(
                vec![fruitless_addr, useful_addr],
                PeerSource::Lsd,
            ))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), useful_listener.accept())
            .await
            .expect("a peer that delivered is dialed again")
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(300), fruitless_listener.accept())
                .await
                .is_err(),
            "a peer that delivered nothing is left alone"
        );
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}
