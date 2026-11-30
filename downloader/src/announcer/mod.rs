//! The peer sources that announce a torrent: trackers over HTTP (BEP 3, scraped per BEP 48) and
//! UDP (BEP 15), and the DHT (BEP 5, with BEP 33's swarm estimates). One task per source, each
//! with a row on the torrent's tracker board, reporting the peers it learns about as
//! `SwarmEvent::PeersDiscovered` and reading the swarm's progress off its stats watch. Keyed on
//! a bare `InfoHash` rather than a `Torrent`: a magnet link's pre-metadata phase (see
//! `metadata::fetch`) announces with nothing else to give, which is why these don't live
//! inside `TorrentSwarm`.

mod dht;
pub(crate) mod exchange;
mod http;
mod tracker;
mod udp;

pub(crate) use http::percent_encode;

use crate::defs::Identity;
use crate::dht::DhtWatch;
use crate::events::EventBus;
use crate::external::ExternalAddress;
use crate::torrent_swarm::{SwarmEvent, TorrentSwarmStats};
use midwest_mainline::message::parse_compact_addr;
use midwest_mainline::types::InfoHash;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use tracker::{Client, Tracker};
use url::Url;

/// What a tracker (or the DHT) has done for a torrent lately, for the details panel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackerStatus {
    /// the announce URL, or "DHT"; a hybrid's second row for a source says "(v2 hash)"
    pub url: String,
    /// the tracker as `Announcers::set_trackers` and `Announcers::reannounce` know it; `None`
    /// for the DHT
    pub tracker: Option<String>,
    pub state: TrackerState,
    /// peers the last successful announce returned
    pub peers: usize,
    pub next_announce: Option<Instant>,
    /// the swarm's size as the tracker counts it, from its announce replies or a scrape
    pub swarm: SwarmCounts,
    /// when an announce out of turn may next be asked of it; `None` for a source that can't
    /// be asked (the DHT, a URL nothing here can announce to)
    pub reannounce_from: Option<Instant>,
    /// BEP 28: a peer told us of it; the torrent didn't come with it, nor did the user add it
    pub from_peers: bool,
    /// it has answered an announce since the torrent started, which is BEP 28's "verified"
    answered: bool,
    /// how many announces in a row have failed
    failures: u32,
    /// which announcer the row is, for it to find again however the board changes around it
    key: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrackerState {
    /// not announced yet
    Pending,
    Working,
    /// the last announce failed; retried with backoff, or when the tracker's `retry in` says
    Failed(String),
    /// BEP 31: the tracker answered with this failure reason and `retry in: never`, so it
    /// isn't announced to again
    Refused(String),
}

/// A tracker's count of a torrent's swarm (BEP 3 announce fields, BEP 48 / BEP 15 scrape).
/// Each is `None` until the tracker has said.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SwarmCounts {
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    /// how many times the torrent has been downloaded to completion
    pub downloaded: Option<u32>,
}

impl SwarmCounts {
    /// `newer`'s counts, falling back to these where it says nothing.
    fn updated(self, newer: SwarmCounts) -> SwarmCounts {
        SwarmCounts {
            seeders: newer.seeders.or(self.seeders),
            leechers: newer.leechers.or(self.leechers),
            downloaded: newer.downloaded.or(self.downloaded),
        }
    }
}

/// One announcer's row on its torrent's board, and the user's way of asking it to announce.
#[derive(Debug, Clone)]
struct Row {
    board: Arc<watch::Sender<Vec<TrackerStatus>>>,
    key: u64,
    /// told when the user asks for an announce now
    asked: Arc<Notify>,
}

impl Row {
    /// Changes the row, unless it has been taken off the board.
    fn update(&self, update: impl FnOnce(&mut TrackerStatus)) {
        self.board
            .send_if_modified(|rows| match rows.iter_mut().find(|row| row.key == self.key) {
                Some(row) => {
                    update(row);
                    true
                }
                None => false,
            });
    }
}

/// Whether a torrent's announcers say goodbye (event=stopped) to their trackers when they
/// stop, as they do unless `skip` is called first.
#[derive(Clone, Default)]
pub(crate) struct Goodbye(Arc<AtomicBool>);

impl Goodbye {
    /// For announcers whose torrent lives on in other announcers, who announced it as
    /// started to the same trackers: a goodbye could reach a tracker after their hello.
    pub fn skip(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    fn wanted(&self) -> bool {
        !self.0.load(Ordering::Relaxed)
    }
}

/// A torrent to announce: its hashes, where to announce them, and what its announcers share.
pub(crate) struct Announcing {
    pub info_hash: InfoHash,
    /// BEP 52: a hybrid's truncated v2 hash, announced too (to the DHT and every tracker, as
    /// a swarm of its own) so v2-only peers find us
    pub v2: Option<InfoHash>,
    pub trackers: Vec<String>,
    /// BEP 27: a private torrent's peers come from its trackers alone, so no DHT
    pub private: bool,
    pub dht: DhtWatch,
    pub identity: Arc<Identity>,
    /// what to tell the trackers about our progress
    pub stats: watch::Receiver<TorrentSwarmStats>,
    /// where discovered peers go
    pub events: mpsc::WeakSender<SwarmEvent>,
    pub shutdown: CancellationToken,
    pub bus: EventBus,
    /// where trackers' BEP 24 `external ip` goes
    pub external: ExternalAddress,
    pub goodbye: Goodbye,
}

/// What one announcer works with: the hash it announces, and the rest of `Announcing` that
/// every announcer of the torrent shares.
#[derive(Clone)]
struct Announcer {
    info_hash: InfoHash,
    identity: Arc<Identity>,
    stats: watch::Receiver<TorrentSwarmStats>,
    events: mpsc::WeakSender<SwarmEvent>,
    /// the torrent's, or for a tracker's announcer a child of it that taking the tracker off
    /// the list cancels
    shutdown: CancellationToken,
    bus: EventBus,
    external: ExternalAddress,
    goodbye: Goodbye,
}

/// Where one tracker's announcers get their peers.
#[derive(Clone, Copy)]
enum Protocol {
    Http,
    Udp,
}

impl Protocol {
    /// The protocol a tracker URL names, or why it can't be announced to.
    fn of(url: &Url) -> Result<Protocol, String> {
        match url.scheme() {
            "http" | "https" => Ok(Protocol::Http),
            "udp" if url.host().is_some() && url.port().is_some() => Ok(Protocol::Udp),
            "udp" => Err("a UDP tracker URL needs a host and a port".into()),
            scheme => Err(format!("unsupported scheme {scheme:?}")),
        }
    }
}

/// BEP 31: the trackers that answered an announce of a hash with `retry in: never`, and
/// their reasons. One per process, like `tracker_key`: a torrent's announcers come and go (a
/// magnet's fetch hands over to its swarm, a pause ends the swarm's) and none of them may ask
/// again.
static REFUSED: LazyLock<Mutex<HashMap<(Url, InfoHash), String>>> = LazyLock::new(Default::default);

fn refused(url: &Url, hash: InfoHash) -> Option<String> {
    REFUSED.lock().unwrap().get(&(url.clone(), hash)).cloned()
}

fn refuse(url: &Url, hash: InfoHash, reason: String) {
    REFUSED.lock().unwrap().insert((url.clone(), hash), reason);
}

/// `text` as a tracker this client can announce to, or why it isn't one.
pub(crate) fn tracker_url(text: &str) -> Result<Url, String> {
    let url = Url::parse(text.trim()).map_err(|e| format!("not a URL: {e}"))?;
    Protocol::of(&url)?;
    Ok(url)
}

/// Why an announce out of turn wasn't sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refused {
    /// every announcer asked was announced to too recently; the soonest may be asked from then
    TooSoon(Instant),
    /// no tracker of the torrent's goes by that URL, or none can be announced to
    NoSuchTracker,
}

/// One tracker of the torrent's: the URL, what stops its announcers, and their rows.
struct Listed {
    url: Url,
    /// BEP 28: here because a peer named it, and no part of what `set_trackers` sets
    from_peers: bool,
    stop: CancellationToken,
    /// one per hash it's announced under; for a URL nothing can announce to, a single row with
    /// no announcer behind it
    rows: Vec<Row>,
}

/// A torrent's announcers and their board: the DHT if the client has (or may yet have) a
/// node, and every usable URL of its trackers, a hybrid's under both hashes. Every source has
/// a row on the board from the moment it's there, an unusable tracker URL a failed one.
/// Trackers come and go with `set_trackers`, and from peers (BEP 28, see `exchange`);
/// `reannounce` asks for an announce now. Dropping this leaves the announcers running, until
/// the torrent's `shutdown`.
pub(crate) struct Announcers {
    board: Arc<watch::Sender<Vec<TrackerStatus>>>,
    /// each hash, with what its rows' labels carry after the URL
    hashes: Vec<(InfoHash, &'static str)>,
    /// what each announcer is cloned from, its `info_hash` set to the hash it announces
    shared: Announcer,
    trackers: Vec<Listed>,
    next_key: u64,
    /// BEP 27: its trackers are its own, none are told to peers or taken from them
    private: bool,
    /// BEP 28: trackers no peer gets to add (again): those dropped for never working, and
    /// those the user took off the list
    shunned: HashSet<Url>,
    /// BEP 28: how many trackers peers have added so far
    taken: usize,
}

impl std::fmt::Debug for Announcers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let urls: Vec<&str> = self.trackers.iter().map(|t| t.url.as_str()).collect();
        f.debug_struct("Announcers")
            .field("trackers", &urls)
            .finish_non_exhaustive()
    }
}

/// Spawns the announcers of `torrent`, see `Announcers`.
pub(crate) fn spawn_announcers(torrent: Announcing) -> Announcers {
    let Announcing {
        info_hash,
        v2,
        trackers,
        private,
        dht,
        identity,
        stats,
        events,
        shutdown,
        bus,
        external,
        goodbye,
    } = torrent;
    let hashes = std::iter::once((info_hash, ""))
        .chain(v2.map(|v2| (v2, " (v2 hash)")))
        .collect();
    let mut announcers = Announcers {
        board: Arc::new(watch::channel(vec![]).0),
        hashes,
        shared: Announcer {
            info_hash,
            identity,
            stats,
            events,
            shutdown,
            bus,
            external,
            goodbye,
        },
        trackers: vec![],
        next_key: 0,
        private,
        shunned: HashSet::new(),
        taken: 0,
    };
    // a watch whose sender is gone is a client with no DHT, now or ever; no row for it
    if !private && dht.has_changed().is_ok() {
        for (hash, suffix) in announcers.hashes.clone() {
            let row = announcers.row(format!("DHT{suffix}"), None, TrackerState::Pending, None, false);
            let announcer = Announcer {
                info_hash: hash,
                ..announcers.shared.clone()
            };
            tokio::spawn(dht::announce(announcer, dht.clone(), row));
        }
    }
    announcers.set_trackers(&trackers);
    announcers
}

impl Announcers {
    /// The board: a row per announcer, in the order they came.
    pub fn statuses(&self) -> watch::Receiver<Vec<TrackerStatus>> {
        self.board.subscribe()
    }

    /// Puts a row on the board.
    fn row(
        &mut self,
        label: String,
        tracker: Option<&Url>,
        state: TrackerState,
        reannounce_from: Option<Instant>,
        from_peers: bool,
    ) -> Row {
        let key = self.next_key;
        self.next_key += 1;
        self.board.send_modify(|rows| {
            rows.push(TrackerStatus {
                url: label,
                tracker: tracker.map(Url::to_string),
                state,
                peers: 0,
                next_announce: None,
                swarm: SwarmCounts::default(),
                reannounce_from,
                from_peers,
                answered: false,
                failures: 0,
                key,
            })
        });
        Row {
            board: self.board.clone(),
            key,
            asked: Arc::new(Notify::new()),
        }
    }

    /// Announces to exactly the trackers in `trackers` from now on. One that's new gets its
    /// announcers at once, and so a `started` announce; one that's gone has its announcers
    /// stopped, with a `stopped` announce where it was told we'd started, and its rows taken
    /// off the board. A URL that doesn't parse is skipped, and one listed twice (in two
    /// tiers, say) is announced to once. Taking a tracker off forgets that it said never to
    /// ask again (BEP 31): putting it back is the user's way of asking anyway. Trackers from
    /// peers (BEP 28) are no part of this list and stay as they are, but for one that's in
    /// `trackers`, which is the user's from then on.
    pub fn set_trackers(&mut self, trackers: &[String]) {
        let mut wanted: Vec<Url> = vec![];
        for url in trackers.iter().filter_map(|t| Url::parse(t).ok()) {
            if !wanted.contains(&url) {
                wanted.push(url);
            }
        }
        let (kept, gone): (Vec<Listed>, Vec<Listed>) = std::mem::take(&mut self.trackers)
            .into_iter()
            .partition(|listed| listed.from_peers || wanted.contains(&listed.url));
        self.trackers = kept;
        for listed in &gone {
            let mut refused = REFUSED.lock().unwrap();
            for (hash, _) in &self.hashes {
                refused.remove(&(listed.url.clone(), *hash));
            }
        }
        self.take_off(gone);
        for url in wanted {
            match self.trackers.iter_mut().find(|listed| listed.url == url) {
                Some(listed) if listed.from_peers => {
                    listed.from_peers = false;
                    let rows = &listed.rows;
                    self.board.send_modify(|board| {
                        board
                            .iter_mut()
                            .filter(|status| rows.iter().any(|row| row.key == status.key))
                            .for_each(|status| status.from_peers = false)
                    });
                }
                Some(_) => {}
                None => {
                    self.shunned.remove(&url);
                    self.add(url, false);
                }
            }
        }
    }

    /// Stops the announcers of trackers no longer in `trackers`, and takes their rows off the
    /// board. No peer gets to put one back (BEP 28).
    fn take_off(&mut self, gone: Vec<Listed>) {
        if gone.is_empty() {
            return;
        }
        let keys: Vec<u64> = gone
            .iter()
            .flat_map(|listed| listed.rows.iter().map(|row| row.key))
            .collect();
        self.board
            .send_modify(|rows| rows.retain(|row| !keys.contains(&row.key)));
        for listed in gone {
            listed.stop.cancel();
            self.shunned.insert(listed.url);
        }
    }

    fn add(&mut self, url: Url, from_peers: bool) {
        let stop = self.shared.shutdown.child_token();
        let rows = match Protocol::of(&url) {
            Ok(protocol) => {
                let mut rows = vec![];
                for (hash, suffix) in self.hashes.clone() {
                    let label = format!("{url}{suffix}");
                    if let Some(reason) = refused(&url, hash) {
                        rows.push(self.row(label, Some(&url), TrackerState::Refused(reason), None, from_peers));
                        continue;
                    }
                    let row = self.row(
                        label,
                        Some(&url),
                        TrackerState::Pending,
                        Some(Instant::now()),
                        from_peers,
                    );
                    let announcer = Announcer {
                        info_hash: hash,
                        shutdown: stop.clone(),
                        ..self.shared.clone()
                    };
                    let tracker = Tracker::new(url.clone(), announcer, row.clone());
                    let client = match protocol {
                        Protocol::Http => Client::Http,
                        Protocol::Udp => Client::udp(),
                    };
                    tokio::spawn(tracker::run(tracker, client));
                    rows.push(row);
                }
                rows
            }
            Err(why) => {
                warn!("ignoring tracker {url}: {why}");
                vec![self.row(url.to_string(), Some(&url), TrackerState::Failed(why), None, from_peers)]
            }
        };
        self.trackers.push(Listed {
            url,
            from_peers,
            stop,
            rows,
        });
    }

    /// Asks for an announce now: of the tracker `tracker` names, or with `None` of every one.
    /// Announcers that announced too recently (see `TrackerStatus::reannounce_from`) are left
    /// alone; it's refused only if that leaves none.
    pub fn reannounce(&self, tracker: Option<&Url>) -> Result<(), Refused> {
        let now = Instant::now();
        let board = self.board.borrow();
        let from = |row: &Row| board.iter().find(|status| status.key == row.key)?.reannounce_from;
        let mut asked = false;
        let mut soonest: Option<Instant> = None;
        let listed = self
            .trackers
            .iter()
            .filter(|listed| tracker.is_none_or(|url| *url == listed.url));
        for row in listed.flat_map(|listed| &listed.rows) {
            match from(row) {
                Some(at) if at <= now => {
                    row.asked.notify_one();
                    asked = true;
                }
                Some(at) => soonest = Some(soonest.map_or(at, |soonest| soonest.min(at))),
                None => {}
            }
        }
        match (asked, soonest) {
            (true, _) => Ok(()),
            (false, Some(at)) => Err(Refused::TooSoon(at)),
            (false, None) => Err(Refused::NoSuchTracker),
        }
    }
}

/// The tracker `key` this process announces with (BEP 15's field; on HTTP the de-facto
/// parameter libtorrent and others send, in 8 hex digits): it lets a tracker tell us apart
/// from others behind one address, and recognise us when our address changes. Unlike the
/// peer id, peers never see it.
fn tracker_key() -> u32 {
    static KEY: LazyLock<u32> = LazyLock::new(rand::random);
    *KEY
}

/// Compact peer info (BEP 23, and BEP 7's IPv6 form): `size`-byte entries, 6 for IPv4 and 18
/// for IPv6. A trailing partial entry is dropped.
fn compact_peers(bytes: &[u8], size: usize) -> impl Iterator<Item = SocketAddr> + '_ {
    bytes.chunks_exact(size).filter_map(parse_compact_addr)
}

#[cfg(test)]
pub(crate) mod test {
    use super::*;
    use std::time::Duration;

    pub(super) fn stats(completed: bool) -> (watch::Sender<TorrentSwarmStats>, watch::Receiver<TorrentSwarmStats>) {
        watch::channel(TorrentSwarmStats {
            uploaded: 0,
            downloaded: 0,
            wasted: 0,
            left: 0,
            written: 0,
            verified: bitvec::vec::BitVec::<u8, bitvec::order::Msb0>::new().into_boxed_bitslice(),
            wanted: bitvec::vec::BitVec::<u8, bitvec::order::Msb0>::new().into_boxed_bitslice(),
            completed,
            storage_error: None,
        })
    }

    /// Announcing a torrent with info hash `[2; 20]` and no trackers, DHT, or v2 hash.
    pub(super) fn announcing(events: &mpsc::Sender<SwarmEvent>) -> Announcing {
        Announcing {
            trackers: vec![],
            private: false,
            info_hash: InfoHash::from_bytes(&[2; 20]),
            identity: Arc::new(Identity {
                peer_id: [1; 20],
                serving: "127.0.0.1:0".parse().unwrap(),
                dht: false,
                encryption: crate::config::Encryption::plaintext(),
                client: crate::config::ClientId::ours(),
                net: crate::net::Net::any(),
                blocklist: Default::default(),
                settings: crate::bt_client::default_settings(),
            }),
            stats: stats(false).1,
            events: events.downgrade(),
            shutdown: CancellationToken::new(),
            dht: crate::dht::Dht::none(),
            bus: EventBus::new(),
            external: Default::default(),
            v2: None,
            goodbye: Goodbye::default(),
        }
    }

    /// An announcer of `announcing`'s torrent.
    pub(super) fn announcer(events: &mpsc::Sender<SwarmEvent>) -> Announcer {
        let torrent = announcing(events);
        Announcer {
            info_hash: torrent.info_hash,
            identity: torrent.identity,
            stats: torrent.stats,
            events: torrent.events,
            shutdown: torrent.shutdown,
            bus: torrent.bus,
            external: torrent.external,
            goodbye: torrent.goodbye,
        }
    }

    /// A board of one pending row, and that row.
    pub(super) fn row() -> Row {
        let status = TrackerStatus {
            url: "t".into(),
            tracker: Some("t".into()),
            state: TrackerState::Pending,
            peers: 0,
            next_announce: None,
            swarm: SwarmCounts::default(),
            reannounce_from: None,
            from_peers: false,
            answered: false,
            failures: 0,
            key: 0,
        };
        Row {
            board: Arc::new(watch::channel(vec![status]).0),
            key: 0,
            asked: Arc::new(Notify::new()),
        }
    }

    #[test]
    fn compact_peers_of_both_families() {
        let mut v4 = vec![10, 0, 0, 1, 0x1a, 0xe1];
        v4.extend_from_slice(&[1, 2, 3]);
        assert_eq!(
            compact_peers(&v4, 6).collect::<Vec<_>>(),
            ["10.0.0.1:6881".parse::<SocketAddr>().unwrap()]
        );
        let mut v6 = [0; 18];
        v6[15] = 1;
        v6[17] = 7;
        assert_eq!(
            compact_peers(&v6, 18).collect::<Vec<_>>(),
            ["[::1]:7".parse::<SocketAddr>().unwrap()]
        );
    }

    /// BEP 52: a hybrid is announced to each tracker under both hashes, a row each, and the
    /// peers of both swarms go to the one swarm.
    #[tokio::test]
    async fn a_hybrid_is_announced_under_both_hashes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = vec![0; 4096];
                let n = stream.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..n]).into_owned();
                // a peer per swarm: 10.0.0.2 for the v1 hash, 10.0.0.3 for the v2 one
                let last = if request.contains("info_hash=%03%03") { 3 } else { 2 };
                let mut body = b"d8:intervali1800e5:peers6:".to_vec();
                body.extend_from_slice(&[10, 0, 0, last, 0x1a, 0xe1]);
                body.push(b'e');
                let mut response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .into_bytes();
                response.extend_from_slice(&body);
                let _ = stream.write_all(&response).await;
            }
        });
        let (events, mut rx) = mpsc::channel(8);
        let shutdown = CancellationToken::new();
        let rows = spawn_announcers(Announcing {
            trackers: vec![url.clone(), "wss://nope.test/announce".to_string()],
            v2: Some(InfoHash::from_bytes(&[3; 20])),
            shutdown: shutdown.clone(),
            ..announcing(&events)
        })
        .statuses();
        let urls: Vec<String> = rows.borrow().iter().map(|r| r.url.clone()).collect();
        assert_eq!(
            urls,
            [
                url.clone(),
                format!("{url} (v2 hash)"),
                "wss://nope.test/announce".to_string()
            ],
            "an unusable tracker gets one row"
        );
        let mut found = std::collections::BTreeSet::new();
        while found.len() < 2 {
            let event = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                .await
                .unwrap()
                .unwrap();
            if let SwarmEvent::PeersDiscovered(peers, _) = event {
                found.extend(peers);
            }
        }
        let expected: std::collections::BTreeSet<SocketAddr> = ["10.0.0.2:6881", "10.0.0.3:6881"]
            .iter()
            .map(|a| a.parse().unwrap())
            .collect();
        assert_eq!(found, expected);
        shutdown.cancel();
    }

    /// One row per usable tracker, in order, plus a DHT row only when there is (or may be) a
    /// node; the rows exist before any announcer has done anything.
    #[tokio::test]
    async fn the_board_lists_every_announcer_up_front() {
        let trackers = [
            "http://127.0.0.1:1/announce".to_string(),
            "wss://nope.test/announce".to_string(),
            "udp://127.0.0.1:1".to_string(),
            "udp://no-port.test".to_string(),
        ];
        let (events, _rx) = mpsc::channel(1);
        let shutdown = CancellationToken::new();

        let rows = spawn_announcers(Announcing {
            trackers: trackers.to_vec(),
            shutdown: shutdown.clone(),
            ..announcing(&events)
        })
        .statuses();
        let urls: Vec<String> = rows.borrow().iter().map(|r| r.url.clone()).collect();
        assert_eq!(
            urls,
            [
                "http://127.0.0.1:1/announce",
                "wss://nope.test/announce",
                "udp://127.0.0.1:1",
                "udp://no-port.test"
            ]
        );
        assert!(
            matches!(rows.borrow()[1].state, TrackerState::Failed(_)),
            "unsupported scheme"
        );
        assert!(matches!(rows.borrow()[3].state, TrackerState::Failed(_)), "no port");

        let (dht_tx, dht_rx) = watch::channel(None);
        let rows = spawn_announcers(Announcing {
            trackers: trackers[..1].to_vec(),
            shutdown: shutdown.clone(),
            dht: dht_rx,
            ..announcing(&events)
        })
        .statuses();
        let urls: Vec<String> = rows.borrow().iter().map(|r| r.url.clone()).collect();
        assert_eq!(urls, ["DHT", "http://127.0.0.1:1/announce"]);
        drop(dht_tx);
        shutdown.cancel();
    }

    /// BEP 31: a tracker that answers `retry in: never` hears nothing more of that torrent,
    /// not a goodbye and nothing from the announcers that come after (a magnet's swarm after
    /// its fetch, a resume), whose row says why from the start. Taking it off the list and
    /// putting it back asks it once more.
    #[tokio::test]
    async fn a_tracker_that_said_never_is_left_alone() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", listener.local_addr().unwrap());
        let heard = Arc::new(AtomicUsize::new(0));
        let count = heard.clone();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = vec![0; 4096];
                let _ = stream.read(&mut request).await.unwrap();
                count.fetch_add(1, Ordering::SeqCst);
                let body = "d14:failure reason13:Not a tracker8:retry in5:nevere";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        let (events, _rx) = mpsc::channel(1);
        let spawn = || {
            let shutdown = CancellationToken::new();
            let announcers = spawn_announcers(Announcing {
                trackers: vec![url.clone()],
                info_hash: InfoHash::from_bytes(&[31; 20]),
                shutdown: shutdown.clone(),
                ..announcing(&events)
            });
            (announcers, shutdown)
        };
        let refused = TrackerState::Refused("Not a tracker".into());
        // long enough for an announce that shouldn't happen to reach the tracker
        let quiet = || tokio::time::sleep(Duration::from_millis(300));

        let (announcers, shutdown) = spawn();
        let mut rows = announcers.statuses();
        tokio::time::timeout(Duration::from_secs(10), rows.wait_for(|rows| rows[0].state == refused))
            .await
            .expect("the row never said so")
            .unwrap();
        assert_eq!(
            (rows.borrow()[0].next_announce, rows.borrow()[0].reannounce_from),
            (None, None)
        );
        assert_eq!(announcers.reannounce(None), Err(Refused::NoSuchTracker));
        shutdown.cancel();
        quiet().await;
        assert_eq!(heard.load(Ordering::SeqCst), 1, "no goodbye");

        let (mut announcers, shutdown) = spawn();
        assert_eq!(announcers.statuses().borrow()[0].state, refused);
        quiet().await;
        assert_eq!(heard.load(Ordering::SeqCst), 1, "the next announcers don't ask either");

        announcers.set_trackers(&[]);
        announcers.set_trackers(std::slice::from_ref(&url));
        let mut rows = announcers.statuses();
        assert_eq!(rows.borrow()[0].state, TrackerState::Pending);
        tokio::time::timeout(Duration::from_secs(10), rows.wait_for(|rows| rows[0].state == refused))
            .await
            .expect("put back, it wasn't asked again")
            .unwrap();
        assert_eq!(heard.load(Ordering::SeqCst), 2);
        shutdown.cancel();
    }

    /// A tracker in two tiers, or named twice in a magnet, gets one announcer.
    #[tokio::test]
    async fn a_tracker_listed_twice_is_announced_to_once() {
        let (events, _rx) = mpsc::channel(1);
        let shutdown = CancellationToken::new();
        let rows = spawn_announcers(Announcing {
            trackers: vec![
                "udp://t.test:1".to_string(),
                "http://t.test/announce".to_string(),
                "udp://t.test:1".to_string(),
            ],
            shutdown: shutdown.clone(),
            ..announcing(&events)
        })
        .statuses();
        let urls: Vec<String> = rows.borrow().iter().map(|r| r.url.clone()).collect();
        assert_eq!(urls, ["udp://t.test:1", "http://t.test/announce"]);
        shutdown.cancel();
    }

    /// An HTTP tracker on localhost that answers every announce with the peer 10.0.0.9:6881
    /// and a `min interval` of `min_interval` seconds, and hands on each request's first line.
    pub(crate) async fn fake_tracker(min_interval: u32) -> (String, mpsc::UnboundedReceiver<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", listener.local_addr().unwrap());
        let (heard, requests) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = vec![0; 4096];
                let n = stream.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..n]).into_owned();
                let _ = heard.send(request.lines().next().unwrap_or_default().to_owned());
                let mut body = format!("d8:intervali1800e12:min intervali{min_interval}e5:peers6:").into_bytes();
                body.extend_from_slice(&[10, 0, 0, 9, 0x1a, 0xe1]);
                body.push(b'e');
                let mut response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .into_bytes();
                response.extend_from_slice(&body);
                let _ = stream.write_all(&response).await;
            }
        });
        (url, requests)
    }

    /// The next announce the tracker hears, past the scrapes.
    pub(crate) async fn next_request(requests: &mut mpsc::UnboundedReceiver<String>) -> String {
        loop {
            let request = tokio::time::timeout(Duration::from_secs(10), requests.recv())
                .await
                .expect("the tracker heard nothing")
                .unwrap();
            if request.contains("/announce?") {
                return request;
            }
        }
    }

    /// Whether the tracker has heard an announce since the last look.
    fn heard_announce(requests: &mut mpsc::UnboundedReceiver<String>) -> bool {
        std::iter::from_fn(|| requests.try_recv().ok()).any(|request| request.contains("/announce?"))
    }

    /// A tracker added to a running torrent is announced to straight away and its peers go to
    /// the swarm; one taken off is told `stopped`, loses its row, and hears nothing more.
    #[tokio::test]
    async fn trackers_come_and_go_while_the_torrent_runs() {
        let (url, mut requests) = fake_tracker(0).await;
        let (events, mut rx) = mpsc::channel(8);
        let shutdown = CancellationToken::new();
        let mut announcers = spawn_announcers(Announcing {
            shutdown: shutdown.clone(),
            ..announcing(&events)
        });
        let board = announcers.statuses();
        assert!(board.borrow().is_empty());

        announcers.set_trackers(std::slice::from_ref(&url));
        assert_eq!(board.borrow()[0].tracker.as_deref(), Some(url.as_str()));
        assert!(next_request(&mut requests).await.contains("&event=started "));
        let event = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let SwarmEvent::PeersDiscovered(peers, _) = event else {
            panic!("expected the tracker's peers");
        };
        assert_eq!(peers, ["10.0.0.9:6881".parse::<SocketAddr>().unwrap()]);

        // the same tracker spelled as a second listing changes nothing
        announcers.set_trackers(&[url.clone(), url.clone()]);
        assert_eq!(board.borrow().len(), 1);

        announcers.set_trackers(&[]);
        assert!(board.borrow().is_empty());
        assert!(next_request(&mut requests).await.contains("&event=stopped "));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!heard_announce(&mut requests), "a removed tracker is left alone");
        shutdown.cancel();
    }

    /// An announce asked for out of turn goes out at once, but not again until
    /// `reannounce_min` has passed, or the tracker's `min interval` if that's longer; the
    /// refusal says when it will be allowed.
    #[tokio::test]
    async fn reannouncing_is_limited() {
        const REANNOUNCE_MIN: Duration = Duration::from_secs(60);
        let (url, mut requests) = fake_tracker(0).await;
        let (slow_url, mut slow_requests) = fake_tracker(900).await;
        let (events, _rx) = mpsc::channel(8);
        let shutdown = CancellationToken::new();
        let announcers = spawn_announcers(Announcing {
            trackers: vec![url.clone(), slow_url.clone()],
            shutdown: shutdown.clone(),
            ..announcing(&events)
        });
        let board = announcers.statuses();
        next_request(&mut requests).await;
        next_request(&mut slow_requests).await;
        // until the answers are in, the slow one's `min interval` isn't known
        let mut settled = board.clone();
        settled
            .wait_for(|rows| rows.iter().all(|row| row.state == TrackerState::Working))
            .await
            .unwrap();

        let url = Url::parse(&url).unwrap();
        let Err(Refused::TooSoon(at)) = announcers.reannounce(Some(&url)) else {
            panic!("announced to a moment ago");
        };
        let wait = at - Instant::now();
        assert!(
            wait > REANNOUNCE_MIN - Duration::from_secs(5) && wait <= REANNOUNCE_MIN,
            "{wait:?}"
        );
        let Err(Refused::TooSoon(at)) = announcers.reannounce(None) else {
            panic!("both were announced to a moment ago");
        };
        assert!(at - Instant::now() <= REANNOUNCE_MIN, "the soonest of the two");

        let slow = Url::parse(&slow_url).unwrap();
        let Err(Refused::TooSoon(at)) = announcers.reannounce(Some(&slow)) else {
            panic!("announced to a moment ago");
        };
        assert!(
            at - Instant::now() > Duration::from_secs(890),
            "its min interval is 900 s"
        );

        // as if the limit had passed for the first
        let past = Instant::now() - Duration::from_secs(1);
        board_of(&announcers).send_modify(|rows| rows[0].reannounce_from = Some(past));
        announcers.reannounce(None).unwrap();
        let request = next_request(&mut requests).await;
        assert!(!request.contains("&event="), "a regular announce: {request}");
        assert!(!heard_announce(&mut slow_requests), "the slow one wasn't due");
        assert!(matches!(announcers.reannounce(Some(&url)), Err(Refused::TooSoon(_))));

        let unknown = Url::parse("http://elsewhere.test/announce").unwrap();
        assert_eq!(announcers.reannounce(Some(&unknown)), Err(Refused::NoSuchTracker));
        shutdown.cancel();
    }

    fn board_of(announcers: &Announcers) -> &watch::Sender<Vec<TrackerStatus>> {
        &announcers.board
    }

    /// BEP 27: a private torrent's peers come from its trackers alone, so it never goes near
    /// the DHT, however ready the node is.
    #[tokio::test]
    async fn a_private_torrent_is_not_announced_to_the_dht() {
        let (events, _rx) = mpsc::channel(1);
        let shutdown = CancellationToken::new();
        let (_dht_tx, dht_rx) = watch::channel(None);
        let rows = spawn_announcers(Announcing {
            trackers: vec!["http://127.0.0.1:1/announce".to_string()],
            private: true,
            shutdown: shutdown.clone(),
            dht: dht_rx,
            ..announcing(&events)
        })
        .statuses();
        let urls: Vec<String> = rows.borrow().iter().map(|r| r.url.clone()).collect();
        assert_eq!(urls, ["http://127.0.0.1:1/announce"]);
        shutdown.cancel();
    }
}
