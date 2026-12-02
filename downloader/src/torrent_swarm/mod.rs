use crate::announcer::{Announcers, Announcing, Refused, TrackerStatus, spawn_announcers};
use crate::config::SettingsWatch;
use crate::defs::Identity;
use crate::dht::DhtWatch;
use crate::events::{Event, EventBus, PeerSource};
use crate::external::ExternalAddress;
use crate::layers::LayerFetch;
use crate::limiter::RateLimiter;
pub(crate) use crate::peer::ConnectedPeer;
use crate::peer::{Inbox, Incoming, Peer, PeerSnapshot};
use crate::storage::TorrentStorage;
use crate::torrent::{FilePriority, Torrent};
use crate::tuning::Tuning;
use crate::utp::UtpWatch;
use crate::webseed::{Failure, WebSeed};
use crate::wire::{BlockRef, BtMessage, Piece, V2Support};
use bitvec::prelude::*;
use std::collections::BTreeSet;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio::time::interval;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::info;

mod allowed_fast;
mod connect;
mod disk;
mod download;
mod holepunch;
mod in_flight;
mod known;
mod messages;
mod pex;
mod schedule;
mod super_seed;
#[cfg(test)]
mod test_support;
mod tex;
mod upload;
mod web_seeds;

use in_flight::InFlightPieces;
use known::Directory;
pub use known::Reach;
use schedule::Picker;
use super_seed::SuperSeed;
use upload::Uploads;

#[derive(Clone, Debug, PartialEq)]
pub struct TorrentSwarmStats {
    pub uploaded: u64,
    pub downloaded: u64,
    /// bytes received that we already had: endgame races, and stray blocks
    pub wasted: u64,
    /// how many bytes we don't have yet
    pub left: usize,
    /// how many bytes we've written
    pub written: usize,
    /// indexed by piece number, indicates which pieces have been verified, note it also implies we
    /// have a piece if it's verified
    ///
    /// stored MSB-first (`Msb0`) so `as_raw_slice()` matches BEP 3's bitfield byte layout
    /// directly: piece 0 is the high bit of byte 0.
    pub verified: BitBox<u8, Msb0>,
    /// pieces that belong to a selected file (see `Torrent::wanted_pieces`); `left` and
    /// `completed` only count these
    pub wanted: BitBox<u8, Msb0>,

    pub completed: bool,
    /// the files couldn't be written (disk full, drive gone, ...); downloading has stopped
    pub storage_error: Option<String>,
}

impl TorrentSwarmStats {
    /// The stats of a swarm that has `verified` on disk and hasn't transferred anything yet.
    pub fn for_verified(torrent: &Torrent, verified: BitBox<u8, Msb0>, wanted: BitBox<u8, Msb0>) -> Self {
        let written: usize = verified
            .iter_ones()
            .map(|p| torrent.nth_piece_size(p as u32).expect("index came from the bitfield"))
            .sum();
        let mut stats = Self {
            uploaded: 0,
            downloaded: 0,
            wasted: 0,
            left: 0,
            written,
            completed: false,
            verified,
            wanted,
            storage_error: None,
        };
        stats.refresh(torrent);
        stats
    }

    /// Recomputes `left` and `completed` from `verified` and `wanted`.
    pub fn refresh(&mut self, torrent: &Torrent) {
        self.left = self
            .wanted
            .iter_ones()
            .filter(|&p| !self.verified[p])
            .map(|p| torrent.nth_piece_size(p as u32).expect("index came from the bitfield"))
            .sum();
        self.completed = self.wanted.iter_ones().all(|p| self.verified[p]);
    }

    /// Verified pieces that are wanted; unwanted pieces aren't progress towards anything.
    pub fn verified_cnt(&self) -> usize {
        self.wanted.iter_ones().filter(|&p| self.verified[p]).count()
    }

    /// Wanted pieces, what `verified_cnt` is out of.
    pub fn total_pieces(&self) -> usize {
        self.wanted.count_ones()
    }

    pub fn all_verified(&self) -> bool {
        self.verified.iter().all(|v| *v)
    }
}

/// Keeps its `TorrentSwarm` running: the swarm's event loop ends when the last handle is
/// dropped, closing every peer connection and (via its own token) stopping its announcers with
/// a farewell announce. Everything the swarm spawns for itself holds only a weak sender, so
/// nothing but a handle can keep it alive.
#[derive(Debug, Clone)]
pub struct TorrentSwarmHandle {
    tx: mpsc::Sender<SwarmEvent>,
    stats: watch::Receiver<TorrentSwarmStats>,
    peers: watch::Receiver<Vec<PeerSnapshot>>,
    reach: watch::Receiver<Reach>,
    trackers: watch::Receiver<Vec<TrackerStatus>>,
    announcers: Arc<std::sync::Mutex<Announcers>>,
    /// what handshakes for this torrent say about BEP 52, for the inbound listener's answer
    pub(crate) v2: V2Support,
    /// BEP 27: kept out of local service discovery
    pub(crate) private: bool,
    /// see `stop`
    stop: watch::Sender<Option<mpsc::Sender<SwarmEvent>>>,
}

impl TorrentSwarmHandle {
    /// A live view of the torrent's aggregate progress (uploaded/downloaded/left/written/
    /// verified/completed). Keeps updating for as long as the swarm runs, and outlives this
    /// handle -- it only depends on the channel, not on the swarm still being reachable.
    pub fn stats(&self) -> watch::Receiver<TorrentSwarmStats> {
        self.stats.clone()
    }

    /// Ends the swarm: every connection to its peers closes at once, and it's gone (its stats
    /// closing is how to tell) once the pieces that had fully arrived are checked, see
    /// `TorrentSwarm::wind_down`. Dropping the last handle ends it too, but only once nothing
    /// is on its way to it, and a busy swarm's own tasks (a block written, a dial answered)
    /// can keep something on its way for as long as the peers keep sending.
    pub(crate) fn stop(&self) {
        // with a way back to the swarm for those checks' outcomes, which the handles, about
        // to go, would otherwise take with them
        self.stop.send_replace(Some(self.tx.clone()));
    }

    /// Whether both handles are to one swarm (a hybrid is registered under two hashes).
    pub(crate) fn same_swarm(&self, other: &TorrentSwarmHandle) -> bool {
        self.tx.same_channel(&other.tx)
    }

    /// The connected peers as of the last housekeeping tick (once a second).
    pub fn peers(&self) -> watch::Receiver<Vec<PeerSnapshot>> {
        self.peers.clone()
    }

    /// How its dialling stands, as of the last housekeeping tick.
    pub fn reach(&self) -> watch::Receiver<Reach> {
        self.reach.clone()
    }

    /// Hands a freshly handshaken socket to the swarm, which owns it from here on. Used by both
    /// the inbound listener (`BtClient::accept_incoming`) and the swarm's own dial tasks.
    pub(crate) async fn peer_connected(&self, connected: ConnectedPeer) {
        let _ = self.tx.send(SwarmEvent::PeerConnected(connected)).await;
    }

    /// What each tracker (and the DHT) has done for this torrent lately.
    pub fn trackers(&self) -> watch::Receiver<Vec<TrackerStatus>> {
        self.trackers.clone()
    }

    /// Announces to exactly these trackers from now on, see `Announcers::set_trackers`.
    pub(crate) fn set_trackers(&self, trackers: &[String]) {
        self.announcers.lock().unwrap().set_trackers(trackers);
    }

    /// Asks one tracker, or all of them, for an announce now; see `Announcers::reannounce`.
    pub(crate) fn reannounce(&self, tracker: Option<&url::Url>) -> Result<(), Refused> {
        self.announcers.lock().unwrap().reannounce(tracker)
    }

    /// Addresses worth dialing, from wherever the caller got them.
    pub(crate) async fn peers_discovered(&self, peers: Vec<SocketAddr>, source: PeerSource) {
        let _ = self.tx.send(SwarmEvent::PeersDiscovered(peers, source)).await;
    }

    /// One flag per file; only pieces of selected files are downloaded.
    pub(crate) async fn select_files(&self, selected: Vec<bool>) {
        let _ = self.tx.send(SwarmEvent::FilesSelected(selected)).await;
    }

    /// One priority per file: the pieces of higher ones are fetched first.
    pub(crate) async fn set_file_priorities(&self, priorities: Vec<FilePriority>) {
        let _ = self.tx.send(SwarmEvent::FilePriorities(priorities)).await;
    }

    /// Fetch pieces in order (for playing a file while it downloads) rather than rarest first.
    pub(crate) async fn set_sequential(&self, on: bool) {
        let _ = self.tx.send(SwarmEvent::Sequential(on)).await;
    }

    /// Fetch the first and last pieces of each file before the rest of it: where a media
    /// file's index is, which a player needs before it can play what has arrived.
    pub(crate) async fn set_edges_first(&self, on: bool) {
        let _ = self.tx.send(SwarmEvent::EdgesFirst(on)).await;
    }

    /// BEP 16: while we have every piece, show each new peer only a piece at a time.
    pub(crate) async fn set_super_seed(&self, on: bool) {
        let _ = self.tx.send(SwarmEvent::SuperSeed(on)).await;
    }
}

/// What every swarm of one client has in common: who we are and the client-wide services.
#[derive(Clone)]
pub(crate) struct Shared {
    pub events: EventBus,
    pub id: Arc<Identity>,
    pub dht: DhtWatch,
    pub utp: UtpWatch,
    /// live settings; the connection cap and the rate limits are read from it
    pub settings: SettingsWatch,
    pub limiter: Arc<RateLimiter>,
    pub external: ExternalAddress,
    /// bytes waiting in memory to be written, of every torrent of the client
    pub unwritten: Arc<AtomicUsize>,
    /// bytes read off disk for peers and not yet on a socket, of every torrent of the client
    pub unsent: Arc<AtomicUsize>,
    /// the threads every torrent of the client reads and writes its files on
    pub disk: crate::disk_pool::DiskPool,
    /// the client's: its announcers say goodbye when this goes, not only when the swarm does
    pub shutdown: CancellationToken,
}

/// Everything that reaches the swarm's event loop from outside it: things that happened in
/// tasks it doesn't poll itself (tracker announcers, dial tasks, the inbound listener). The
/// swarm decides what to do about each; the sender never asks it for anything.
pub(crate) enum SwarmEvent {
    /// a tracker, the DHT, LSD or the metadata fetch handed out peers
    PeersDiscovered(Vec<SocketAddr>, PeerSource),
    /// one flag per file, see `TorrentSwarmHandle::select_files`
    FilesSelected(Vec<bool>),
    /// see `TorrentSwarmHandle::set_file_priorities`
    FilePriorities(Vec<FilePriority>),
    /// see `TorrentSwarmHandle::set_sequential`
    Sequential(bool),
    /// see `TorrentSwarmHandle::set_edges_first`
    EdgesFirst(bool),
    SuperSeed(bool),
    /// a socket finished its handshake and is ours to own
    PeerConnected(ConnectedPeer),
    /// the blocks a peer asked for have been read off disk (or couldn't be), see `read_for`
    BlocksRead {
        to: SocketAddr,
        blocks: Vec<Result<Piece, BlockRef>>,
    },
    /// A completed piece, all written, was read back and hashed (see `disk`).
    PieceDone {
        piece: u32,
        senders: BTreeSet<SocketAddr>,
        /// whether it matched its hash, or why it couldn't be written or read back
        outcome: Result<bool, String>,
    },
    /// blocks of a piece couldn't be written (see `disk`), and why
    WriteFailed(String),
    /// A dial spawned by `connect_to_peers` failed. Without this the address would
    /// sit in `dialing` forever, and since dedup against re-discovering the same address checks
    /// `dialing`, it could never be retried -- an address a peer keeps re-gossiping over PEX
    /// needs to actually leave the set on failure.
    DialFailed(SocketAddr, crate::events::DialFailure),
    /// the answer to a hash request below the piece layer, see `answer_from_data`
    HashesRead {
        to: SocketAddr,
        reply: BtMessage,
    },
    /// a file's Merkle tree is built (see `HashTrees::answer`): the answers to the requests
    /// that waited for it
    HashTreeBuilt(Vec<(SocketAddr, crate::wire::Hashes)>),
    /// a web seed's job (see `start_web_job`) fetched a block
    WebSeedBlock {
        seed: usize,
        job: u64,
        block: Piece,
    },
    /// a web seed's job ended; every block it delivered came before this
    WebSeedDone {
        seed: usize,
        job: u64,
        outcome: Result<(), Failure>,
    },
}

/// An IPv4 peer accepted on a dual-stack `[::]` listener shows up as `::ffff:a.b.c.d`;
/// collapsing that to plain `a.b.c.d` gives the peer the same address whether we dialed it or
/// it dialed us, which everything keyed by address depends on.
fn canonical(addr: SocketAddr) -> SocketAddr {
    SocketAddr::new(addr.ip().to_canonical(), addr.port())
}

pub struct TorrentSwarm {
    /// sorted by `remote_addr`; there's only ever one connection per address
    peers: Vec<Peer>,
    /// addresses beyond `peers`: being dialled, and remembered from earlier connections
    directory: Directory,
    /// every peer's reader delivers here (see `Peer`)
    inbox: Inbox,
    incoming: mpsc::Receiver<Incoming>,
    /// the next connection's `Peer::conn`
    next_conn: u64,

    torrent: Arc<Torrent>,
    storage: Arc<TorrentStorage>,
    shared: Shared,

    events_rx: mpsc::Receiver<SwarmEvent>,
    /// for the tasks the swarm spawns for itself (announcers, dials, block reads) to report
    /// back on; weak so they can't keep the swarm alive, only a `TorrentSwarmHandle` can
    events_tx: mpsc::WeakSender<SwarmEvent>,
    /// see `TorrentSwarmHandle::stop`
    stop: watch::Receiver<Option<mpsc::Sender<SwarmEvent>>>,

    /// which pieces are still to be assigned, and to whom
    picker: Picker,
    in_flight: InFlightPieces,
    /// complete pieces off being hashed and written (see `piece_assembled`)
    hashing: BTreeSet<u32>,
    /// where blocks are written and finished pieces checked
    disk: disk::Disk,
    /// the tunables as of the last second (see `retune`)
    tuning: Tuning,
    /// BEP 52: the piece layers a v2 torrent from a magnet still needs from peers; its pieces
    /// can't be checked (so aren't picked) until their file's layer is in
    layers: LayerFetch,
    /// BEP 19, in `torrent.web_seeds` order; the index is how their jobs report back
    web_seeds: Vec<WebSeed>,
    next_web_job: u64,
    uploads: Uploads,
    super_seed: SuperSeed,

    stat: TorrentSwarmStats,
    stat_snapshot_tx: watch::Sender<TorrentSwarmStats>,
    peers_snapshot_tx: watch::Sender<Vec<PeerSnapshot>>,
    reach_tx: watch::Sender<Reach>,
    /// tells when the blocklist changed, to drop the peers it now covers
    blocklist: watch::Receiver<Arc<crate::blocklist::Ranges>>,

    /// the handle's, for BEP 28: its trackers are told to peers, and theirs added to it
    announcers: Arc<std::sync::Mutex<Announcers>>,
    /// cancels the announcers' token when the swarm goes away, so they get to say goodbye
    _stop_announcers: DropGuard,
}

/// A ticker whose period was changed starts over at the new one.
fn retime(ticker: &mut tokio::time::Interval, before: Duration, now: Duration) {
    if before != now {
        *ticker = tokio::time::interval_at(tokio::time::Instant::now() + now, now);
    }
}

impl TorrentSwarm {
    /// Starts a swarm for `torrent` on the current runtime and returns the handle that is its
    /// entire interface (see `TorrentSwarmHandle`). Pieces set in `verified` are taken to be on
    /// disk and correct already: they won't be requested again and count as had for `left`.
    pub(crate) fn spawn(
        torrent: Arc<Torrent>,
        storage: Arc<TorrentStorage>,
        verified: BitBox<u8, Msb0>,
        shared: Shared,
    ) -> TorrentSwarmHandle {
        let (swarm, handle) = Self::new(torrent, storage, verified, shared);
        tokio::spawn(swarm.work_loop());
        handle
    }

    fn new(
        torrent: Arc<Torrent>,
        storage: Arc<TorrentStorage>,
        verified: BitBox<u8, Msb0>,
        shared: Shared,
    ) -> (TorrentSwarm, TorrentSwarmHandle) {
        assert_eq!(
            verified.len(),
            torrent.num_pieces(),
            "verified bitfield must have one bit per piece"
        );
        let pieces = torrent.num_pieces();
        let picker = Picker::new(verified.iter_zeros().map(|p| p as u32).collect(), pieces);
        let wanted = bitvec![u8, Msb0; 1; torrent.num_pieces()].into_boxed_bitslice();
        let stat = TorrentSwarmStats::for_verified(&torrent, verified, wanted);
        let (stat_tx, stat_rx) = watch::channel(stat.clone());

        let tuning = shared.settings.borrow().tuning;
        let (events_tx, events_rx) = mpsc::channel(512);
        let (inbox, incoming) = mpsc::channel(tuning.connections.swarm_inbox);
        let (peers_tx, peers_rx) = watch::channel(vec![]);
        let (reach_tx, reach_rx) = watch::channel(Reach::default());
        let events_tx_weak = events_tx.downgrade();
        let announcers = shared.shutdown.child_token();
        let announcing = spawn_announcers(Announcing {
            trackers: torrent.all_trackers(),
            private: torrent.private,
            info_hash: torrent.info_hash,
            identity: shared.id.clone(),
            stats: stat_rx.clone(),
            events: events_tx_weak.clone(),
            shutdown: announcers.clone(),
            dht: shared.dht.clone(),
            bus: shared.events.clone(),
            external: shared.external.clone(),
            v2: torrent.hybrid_v2_hash(),
            goodbye: Default::default(),
        });
        shared.events.emit(Event::PiecesKnown {
            info_hash: torrent.info_hash,
            bitfield: hex::encode(stat.verified.as_raw_slice()),
        });
        let announcing = Arc::new(std::sync::Mutex::new(announcing));
        let (stop_tx, stop) = watch::channel(None);
        let handle = TorrentSwarmHandle {
            tx: events_tx,
            stats: stat_rx,
            peers: peers_rx,
            reach: reach_rx,
            trackers: announcing.lock().unwrap().statuses(),
            announcers: announcing.clone(),
            v2: torrent.v2_support(),
            private: torrent.private,
            stop: stop_tx,
        };
        let events_tx = events_tx_weak;

        let web_seeds = torrent
            .web_seeds
            .iter()
            .enumerate()
            .map(|(i, url)| WebSeed::new(i, url.clone()))
            .collect();
        let blocklist = shared.id.blocklist.subscribe();
        let disk = disk::Disk {
            storage: storage.clone(),
            events: events_tx.clone(),
            unwritten: Arc::new(crate::tally::Tally::new(shared.unwritten.clone())),
            pool: shared.disk.clone(),
        };
        let swarm = TorrentSwarm {
            peers: vec![],
            directory: Directory::default(),
            inbox,
            incoming,
            next_conn: 0,
            layers: LayerFetch::new(&torrent),
            torrent,
            storage,
            shared,
            events_rx,
            events_tx,
            stop,
            picker,
            in_flight: InFlightPieces::default(),
            hashing: BTreeSet::new(),
            disk,
            tuning,
            web_seeds,
            next_web_job: 0,
            uploads: Uploads::default(),
            super_seed: SuperSeed::new(pieces),
            stat,
            stat_snapshot_tx: stat_tx,
            peers_snapshot_tx: peers_tx,
            reach_tx,
            blocklist,
            announcers: announcing,
            _stop_announcers: announcers.drop_guard(),
        };
        (swarm, handle)
    }

    /// Once a second: where every peer stands, and the torrent's running totals.
    fn sample_peers(&self) {
        let info_hash = self.torrent.info_hash;
        for peer in &self.peers {
            self.shared.events.emit(Event::PeerSample {
                info_hash,
                addr: peer.remote_addr,
                rx_bps: peer.stats.rx_rate,
                downloaded: peer.stats.received as u64,
                uploaded: peer.stats.sent as u64,
                outstanding: peer.requested.len(),
                choked_us: peer.choked_us,
                choked_them: peer.choked_them,
            });
        }
        self.shared.events.emit(Event::Traffic {
            info_hash,
            downloaded: self.stat.downloaded,
            uploaded: self.stat.uploaded,
            wasted: self.stat.wasted,
            peers: self.peers.len(),
        });
    }

    fn publish_stats(&self) {
        self.stat_snapshot_tx.send_if_modified(|published| {
            if *published == self.stat {
                return false;
            }
            *published = self.stat.clone();
            true
        });
    }

    /// Stopped: the peers are hung up on, and nothing more is asked of anyone. What's left is
    /// the pieces whose every block had arrived, on their way through the disk and the hash:
    /// they're waited for, a while, so that stopping doesn't throw away what was downloaded.
    /// Pieces only part there aren't kept (MID-25).
    async fn wind_down(&mut self) {
        let _way_back = self.stop.borrow().clone();
        self.peers.clear();
        let patience = tokio::time::sleep(self.tuning.connections.wind_down);
        tokio::pin!(patience);
        while !self.hashing.is_empty() {
            tokio::select! {
                event = self.events_rx.recv() => match event {
                    Some(SwarmEvent::PieceDone { piece, senders, outcome }) => self.piece_done(piece, senders, outcome),
                    Some(_) => {}
                    None => break,
                },
                _ = &mut patience => break,
            }
        }
    }

    /// The one event loop for this torrent. Every peer's messages arrive here through the
    /// inbox, and every piece of per-torrent state is mutated from here, so nothing needs a
    /// lock to reach it. Sends to peers only queue (see `Peer`), so nothing here waits on a
    /// socket.
    async fn work_loop(mut self) {
        let mut housekeeping_ticker = interval(Duration::from_secs(1));
        let mut keepalive_ticker = interval(self.tuning.connections.keepalive);
        keepalive_ticker.tick().await; // the first tick fires immediately; skip it
        // A round ranks peers by what they took since the one before, so the first comes a
        // full round after the start, with that long to measure. Until then a peer that asks
        // gets a free slot as it asks (`unchoke_if_slot_free`).
        let round = self.tuning.sharing.choking_round;
        let mut choking_ticker = tokio::time::interval_at(tokio::time::Instant::now() + round, round);
        self.uploads.measured = Some(Instant::now());
        let mut choking_round: u64 = 0;
        let mut pex_ticker = interval(self.tuning.discovery.pex_interval);
        let mut tex_ticker = interval(self.tuning.discovery.tex_interval);

        loop {
            let pass_due = self.picker.pass_due;
            let pass = tokio::time::sleep_until(pass_due.unwrap_or_else(Instant::now).into());
            tokio::select! {
                stopped = self.stop.changed() => {
                    if stopped.is_ok() {
                        self.wind_down().await;
                    }
                    break;
                }
                _ = pass, if pass_due.is_some() => self.schedule(),
                Some(Incoming { addr, conn, msg }) = self.incoming.recv() => {
                    // a message from a connection that's already been dropped (possibly
                    // replaced by a newer one to the same address) is stale
                    let Some(idx) = self.peer_index(addr).filter(|&idx| self.peers[idx].conn == conn) else {
                        continue;
                    };
                    match msg {
                        Some(Ok(msg)) => self.on_peer_message(idx, msg),
                        Some(Err(e)) => {
                            info!("{} read failed ({e}), disconnecting", self.peers[idx].remote_addr);
                            self.drop_peer(idx, "read failed");
                        }
                        None => {
                            info!("{} hung up", self.peers[idx].remote_addr);
                            self.drop_peer(idx, "hung up");
                        }
                    }
                }
                event = self.events_rx.recv() => match event {
                    Some(event) => self.process_event(event),
                    // the last TorrentSwarmHandle is gone: this torrent is being dropped
                    None => break,
                },
                _ = housekeeping_ticker.tick() => {
                    self.housekeeping();
                    if let Some(before) = self.retune() {
                        let now = self.tuning;
                        retime(&mut keepalive_ticker, before.connections.keepalive, now.connections.keepalive);
                        retime(&mut choking_ticker, before.sharing.choking_round, now.sharing.choking_round);
                        retime(&mut pex_ticker, before.discovery.pex_interval, now.discovery.pex_interval);
                        retime(&mut tex_ticker, before.discovery.tex_interval, now.discovery.tex_interval);
                    }
                }
                _ = keepalive_ticker.tick() => {
                    self.broadcast(Peer::send_keepalive);
                }
                _ = choking_ticker.tick() => {
                    choking_round += 1;
                    self.run_choking_algorithm(choking_round);
                }
                _ = pex_ticker.tick() => self.run_pex_round(),
                _ = tex_ticker.tick() => self.run_tex_round(),
            }
        }
        info!(
            "{} swarm stopped, {} peers dropped",
            self.torrent.name,
            self.peers.len()
        );
        for w in self.web_seeds.iter().filter(|w| w.stats.received > 0) {
            info!("web seed {} delivered {} bytes", w.url, w.stats.received);
        }
    }

    fn process_event(&mut self, event: SwarmEvent) {
        match event {
            SwarmEvent::PeersDiscovered(peers, source) => self.peers_discovered(peers, source),
            SwarmEvent::FilesSelected(selected) => self.select_files(&selected),
            SwarmEvent::FilePriorities(priorities) => self.set_file_priorities(priorities),
            SwarmEvent::Sequential(on) => self.picker.sequential = on,
            SwarmEvent::EdgesFirst(on) => self.set_edges_first(on),
            SwarmEvent::SuperSeed(on) => self.set_super_seed(on),
            SwarmEvent::PeerConnected(connected) => self.add_peer(connected),
            SwarmEvent::BlocksRead { to, blocks } => self.send_blocks(to, blocks),
            SwarmEvent::PieceDone {
                piece,
                senders,
                outcome,
            } => self.piece_done(piece, senders, outcome),
            SwarmEvent::WriteFailed(error) => self.write_failed(error),
            SwarmEvent::HashesRead { to, reply } => self.hashes_read(to, reply),
            SwarmEvent::HashTreeBuilt(answers) => self.hash_tree_built(answers),
            SwarmEvent::WebSeedBlock { seed, job, block } => self.web_block_arrived(seed, job, block),
            SwarmEvent::WebSeedDone { seed, job, outcome } => self.web_job_done(seed, job, outcome),
            SwarmEvent::DialFailed(addr, why) => self.dial_failed(addr, why),
        }
    }

    /// Wants only the pieces of the selected files from now on. Pieces that stopped being
    /// wanted leave the pile, and ones in flight are allowed to finish; newly wanted pieces
    /// join the pile. Completion and `left` follow the new selection.
    fn select_files(&mut self, selected: &[bool]) {
        self.stat.wanted = self.torrent.wanted_pieces(selected);
        self.picker.selected = selected.to_vec();
        self.rank_pieces();
        self.picker.missing = self
            .stat
            .wanted
            .iter_ones()
            .filter(|&p| {
                !self.stat.verified[p] && !self.in_flight.contains(p as u32) && !self.hashing.contains(&(p as u32))
            })
            .map(|p| p as u32)
            .collect();
        let to_get = self.stat.wanted.iter_ones().filter(|&p| !self.stat.verified[p]).count();
        self.picker.explore_slots = schedule::explore_slots(to_get);
        self.stat.refresh(&self.torrent);
        self.publish_stats();
        let (wanted, verified) = (&self.stat.wanted, &self.stat.verified);
        for peer in &mut self.peers {
            peer.of_interest = peer
                .bitfield()
                .iter_ones()
                .filter(|&p| wanted[p] && !verified[p])
                .count();
        }
        self.broadcast(Peer::follow_interest);
        self.schedule();
    }

    /// Fetches the pieces of higher-priority files first from now on; what's in flight
    /// carries on.
    fn set_file_priorities(&mut self, priorities: Vec<FilePriority>) {
        self.picker.file_priorities = priorities;
        self.rank_pieces();
        self.schedule();
    }

    /// Fetches each file's first and last pieces before the rest of its priority from now
    /// on; what's in flight carries on.
    fn set_edges_first(&mut self, on: bool) {
        self.picker.edges_first = on;
        self.rank_pieces();
        self.schedule();
    }

    fn rank_pieces(&mut self) {
        self.picker.priority = self
            .torrent
            .piece_priorities(&self.picker.selected, &self.picker.file_priorities);
        self.picker.edge = if self.picker.edges_first {
            self.torrent.edge_pieces(&self.picker.selected)
        } else {
            bitbox![u8, Msb0; 0; self.torrent.num_pieces()]
        };
    }

    /// Once a second: time out stalled requests, drop silent peers, keep the request pipeline
    /// full, and publish progress.
    fn housekeeping(&mut self) {
        // `RUST_LOG=downloader::disk=debug` shows whether the disk keeps up
        tracing::debug!(
            target: "downloader::disk",
            "{} pieces in flight, {} being checked, {} KiB waiting to be written",
            self.in_flight.len(),
            self.hashing.len(),
            self.disk.unwritten.own() / 1024
        );
        self.drop_blocked_peers();
        self.time_out_peers();
        self.request_layers();
        self.write_waiting();
        self.schedule();
        self.send_held_uploads();
        self.prune_known();
        self.publish_stats();
        self.sample_peers();
        let peers = self.peers.iter().map(Peer::snapshot).chain(self.web_seed_snapshots());
        let _ = self.peers_snapshot_tx.send(peers.collect());
        self.reach_tx.send_if_modified(|published| {
            let reach = self.reach();
            std::mem::replace(published, reach) != reach
        });
    }

    /// Takes up a change to the tunables, if there was one: `Some` of what they were before.
    fn retune(&mut self) -> Option<Tuning> {
        if !self.shared.settings.has_changed().unwrap_or(false) {
            return None;
        }
        let before = self.tuning;
        self.tuning = self.shared.settings.borrow_and_update().tuning;
        (before != self.tuning).then_some(before)
    }

    /// Drops the peers that have gone silent, and takes back the pieces of those that stopped
    /// delivering (as opposed to disconnecting outright), which would otherwise hold their
    /// slots forever.
    fn time_out_peers(&mut self) {
        let mut stalled = Vec::new();
        let mut silent = Vec::new();
        for (idx, peer) in self.peers.iter().enumerate() {
            if peer.last_received.elapsed() > self.tuning.connections.peer_timeout {
                silent.push(idx);
                continue;
            }
            if peer.stalled(self.tuning.requests.block_timeout) {
                stalled.extend(peer.requested.keys().map(|req| (req.index, peer.remote_addr)));
            }
        }
        for idx in silent.into_iter().rev() {
            info!(
                "{} timed out (no messages for {:?}), disconnecting",
                self.peers[idx].remote_addr, self.tuning.connections.peer_timeout
            );
            self.drop_peer(idx, "timed out");
        }
        stalled.sort_unstable();
        stalled.dedup();
        for (piece, peer) in stalled {
            info!("piece {piece} stalled at {peer}, will retry");
            self.release_claim(piece, peer);
        }
    }

    /// Whether `piece` can be checked once it's in; only a v2 piece whose file's layer
    /// hasn't arrived can't.
    fn verifiable(&self, piece: u32) -> bool {
        self.layers.is_empty() || self.torrent.can_verify(piece)
    }

    fn ban(&mut self, addr: SocketAddr) {
        self.directory.entry(addr).ban(Instant::now(), &self.tuning.peers);
    }

    fn peer_index(&self, addr: SocketAddr) -> Option<usize> {
        self.peers.binary_search_by_key(&addr, |p| p.remote_addr).ok()
    }

    /// Removes a peer and puts whatever it was downloading for us back up for grabs.
    fn drop_peer(&mut self, idx: usize, reason: &'static str) {
        let peer = self.peers.remove(idx);
        peer.span.record("downloaded", peer.stats.received as u64);
        peer.span.record("uploaded", peer.stats.sent as u64);
        peer.span.record("reason", reason);
        self.shared.events.emit(Event::PeerDisconnected {
            info_hash: self.torrent.info_hash,
            addr: peer.remote_addr,
            downloaded: peer.stats.received as u64,
            uploaded: peer.stats.sent as u64,
            reason,
        });
        self.picker.exploring.remove(&peer.remote_addr);
        for piece in peer.pieces() {
            self.picker.availability[piece as usize] -= 1;
        }
        self.directory
            .entry(peer.remote_addr)
            .disconnected(&peer.stats, Instant::now(), &self.tuning.peers);
        for piece in self.in_flight.held_by(peer.remote_addr) {
            self.release_claim(piece, peer.remote_addr);
        }
        self.layers.give_up(peer.remote_addr);
        info!("{} disconnected, {} peers left", peer.remote_addr, self.peers.len());
    }

    /// Takes `peer` off an in-flight piece and forgets its outstanding requests for it. The
    /// piece goes back to `missing` if no one else holds it. Not telling the peer is right in
    /// every case this is used: it choked us, rejected or stalled the request, sent garbage,
    /// or went away. A block for it arriving later is ignored, not a protocol violation.
    fn release_claim(&mut self, piece: u32, peer: SocketAddr) {
        if let Some(idx) = self.peer_index(peer) {
            self.peers[idx].forget_piece(piece);
        }
        // its last claimant: what it has stays, on disk, for whoever takes it next
        if let Some(mut left) = self.in_flight.release(piece, peer) {
            let runs = left.take_unwritten();
            self.disk.write(piece, &left.writes, runs);
            self.in_flight.park(piece, left);
            self.put_back(piece);
        }
    }

    /// Puts a piece that's no longer in flight back up for grabs, unless its files have been
    /// deselected meanwhile; `select_files` brings it back if they're selected again.
    fn put_back(&mut self, piece: u32) {
        if self.stat.wanted[piece as usize] {
            self.picker.missing.push(piece);
        }
    }

    /// Sends to every peer, dropping any the send fails for.
    fn broadcast(&mut self, mut send: impl FnMut(&mut Peer) -> io::Result<()>) {
        let mut dead = Vec::new();
        for (idx, peer) in self.peers.iter_mut().enumerate() {
            if send(peer).is_err() {
                dead.push(idx);
            }
        }
        for idx in dead.into_iter().rev() {
            self.drop_peer(idx, "send failed");
        }
    }
}

#[cfg(test)]
mod test {
    use super::test_support::*;
    use super::*;

    /// The client shutting down has the swarm's trackers told event=stopped (BEP 3) at once:
    /// the swarm itself may take longer to go than the client waits for.
    /// A handle still held stands for what a busy swarm's tasks hold between them: the way
    /// back to it, which there's always one of while blocks keep arriving.
    #[tokio::test]
    async fn a_stopped_swarm_ends_whatever_still_holds_a_way_to_it() {
        let (swarm, handle, path) = swarm("stopped");
        let running = tokio::spawn(swarm.work_loop());
        let mut peer = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut peer).await;
        let held = handle.clone();

        handle.stop();
        tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .expect("the swarm runs on")
            .unwrap();
        let gone = async { while let Some(Ok(_)) = peer.next().await {} };
        tokio::time::timeout(Duration::from_secs(5), gone)
            .await
            .expect("its peer is still connected");
        drop(held);
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn client_shutdown_says_goodbye_to_the_trackers() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let tracker = format!("http://{}/announce", listener.local_addr().unwrap());
        let (requests, mut requested) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = vec![0; 4096];
                let n = stream.read(&mut request).await.unwrap_or(0);
                let _ = requests.send(String::from_utf8_lossy(&request[..n]).into_owned());
                let body = b"d8:intervali1800e5:peers0:e";
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(body).await;
            }
        });

        let mut torrent = single_file_torrent();
        torrent.announce_tiers = vec![vec![tracker]];
        let dir = std::env::temp_dir().join(format!("downloader-swarm-goodbye-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        torrent.files[0].path = dir.join("swarm.bin");
        let file = std::fs::File::create(&torrent.files[0].path).unwrap();
        file.set_len(TOTAL as u64).unwrap();
        let torrent = Arc::new(torrent);
        let storage = Arc::new(TorrentStorage::new(torrent.clone(), std::path::Path::new("")));
        let shared = shared(crate::bt_client::default_settings());
        let client = shared.shutdown.clone();
        let (swarm, handle) =
            TorrentSwarm::new(torrent, storage, bitvec![u8, Msb0; 0; 3].into_boxed_bitslice(), shared);
        tokio::spawn(swarm.work_loop());

        async fn announced(requested: &mut tokio::sync::mpsc::UnboundedReceiver<String>, event: &str) {
            while !requested.recv().await.unwrap().contains(&format!("&event={event} ")) {}
        }
        tokio::time::timeout(Duration::from_secs(5), announced(&mut requested, "started"))
            .await
            .unwrap();
        client.cancel();
        tokio::time::timeout(Duration::from_secs(5), announced(&mut requested, "stopped"))
            .await
            .expect("no event=stopped while the swarm lives on");
        drop(handle);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The bus hears a peer arrive and leave, with the reason.
    #[tokio::test]
    async fn the_bus_hears_peers_come_and_go() {
        let (swarm, handle, path) = swarm("bus");
        let mut events = swarm.shared.events.subscribe();
        tokio::spawn(swarm.work_loop());
        let mut seeder = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut seeder).await;
        drop(seeder);

        let mut saw = Vec::new();
        let wanted = async {
            loop {
                let stamped = events.next().await.expect("the bus is alive");
                match stamped.event {
                    Event::PeerConnected { addr, dialed, .. } => {
                        assert_eq!(addr, "10.0.0.1:6881".parse().unwrap());
                        assert!(!dialed);
                        saw.push("connected");
                    }
                    Event::PeerDisconnected { reason, .. } => {
                        saw.push(reason);
                        break;
                    }
                    _ => {}
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), wanted).await.unwrap();
        assert_eq!(saw, ["connected", "hung up"]);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    /// Two files over three pieces: `a` is pieces 0 and 1, `b` is pieces 1 and 2. Deselecting
    /// `b` means piece 2 is never asked for and the torrent completes with two pieces; selecting
    /// it again fetches the third.
    #[tokio::test]
    async fn deselected_files_pieces_are_not_requested() {
        let (swarm, handle, dir) = two_file_swarm("select");
        let stats = handle.stats();
        tokio::spawn(swarm.work_loop());
        handle.select_files(vec![true, false]).await;

        let mut seeder = fake_peer(&handle, "10.0.0.1:6881").await;
        open_as_seeder(&mut seeder).await;
        let mut asked = BTreeSet::new();
        let serving = async {
            loop {
                match seeder.next().await {
                    Some(Ok(BtMessage::Request(req))) => {
                        asked.insert(req.index);
                        seeder.send(block(req)).await.unwrap();
                    }
                    Some(Ok(BtMessage::Have(_))) => {
                        if stats.borrow().completed {
                            break;
                        }
                    }
                    // BEP 21: done with the selection but not a seed, so upload_only goes out
                    Some(Ok(BtMessage::Extended(ext))) if ext.ext_id == 0 => {
                        assert!(ext.payload.windows(13).any(|w| w == b"11:upload_onl"));
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), serving).await.unwrap();
        assert_eq!(
            asked,
            BTreeSet::from([0, 1]),
            "piece 2 belongs to the unwanted file only"
        );
        let snapshot = stats.borrow().clone();
        assert_eq!((snapshot.verified_cnt(), snapshot.total_pieces()), (2, 2));
        assert_eq!(snapshot.left, 0);

        handle.select_files(vec![true, true]).await;
        let third = async {
            loop {
                match seeder.next().await {
                    Some(Ok(BtMessage::Request(req))) => {
                        assert_eq!(req.index, 2);
                        seeder.send(block(req)).await.unwrap();
                    }
                    Some(Ok(BtMessage::Have(have))) if have.checked == 2 => break,
                    Some(Ok(_)) => {}
                    other => panic!("unexpected {other:?}"),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), third)
            .await
            .expect("selecting the file again fetches its piece");
        assert_eq!(std::fs::read(dir.join("a")).unwrap(), &content()[..60_000]);
        assert_eq!(std::fs::read(dir.join("b")).unwrap(), &content()[60_000..]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A piece in flight when its file is deselected may finish, but once its peer lets it go
    /// it isn't put back up for grabs.
    #[tokio::test]
    async fn a_released_piece_of_a_deselected_file_stays_unwanted() {
        let (mut swarm, _handle, dir) = two_file_swarm("deselect-release");
        let (connected, _theirs) = fake_connection("10.0.0.1:6881", true).await;
        let addr = connected.remote_addr;
        swarm.add_peer(connected);
        swarm.on_peer_message(0, BtMessage::HaveAll(crate::wire::HaveAll));
        swarm.on_peer_message(0, BtMessage::Unchoke(crate::wire::Unchoke));
        swarm.schedule();
        // two of the three pieces fill the peer's first window: 0 or 2 (each in one file only)
        // is among them
        let held = swarm.in_flight.held_by(addr);
        let (unwanted, selection) = if held.contains(&2) {
            (2, vec![true, false])
        } else {
            (0, vec![false, true])
        };
        assert!(held.contains(&unwanted), "{held:?}");

        swarm.select_files(&selection);
        swarm.on_peer_message(0, BtMessage::Choke(crate::wire::Choke));
        assert!(swarm.in_flight.held_by(addr).is_empty(), "a choke releases its pieces");
        assert!(
            !swarm.picker.missing.contains(&unwanted),
            "piece {unwanted} is to be downloaded again: {:?}",
            swarm.picker.missing
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The exploration subsample is sized by what's left to get, which the selection decides.
    #[tokio::test]
    async fn the_selection_resizes_the_exploration_subsample() {
        let (mut swarm, _handle, dir) = two_file_swarm("explore-slots");
        assert_eq!(swarm.picker.explore_slots, 2, "three pieces");
        swarm.select_files(&[false, false]);
        assert_eq!(swarm.picker.explore_slots, 1, "nothing to get still explores one");
        swarm.select_files(&[true, true]);
        assert_eq!(swarm.picker.explore_slots, 2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The handle is what keeps a swarm alive: once the last one is gone the loop ends and
    /// every peer's socket closes with it.
    #[tokio::test]
    async fn dropping_the_last_handle_stops_the_swarm_and_its_peers() {
        let (swarm, handle, path) = swarm("lifetime");
        let running = tokio::spawn(swarm.work_loop());

        let mut peer = fake_peer(&handle, "10.0.0.5:6881").await;
        let Some(Ok(BtMessage::BitField(_))) = peer.next().await else {
            panic!("expected our bitfield");
        };

        drop(handle);
        tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .expect("the swarm loop kept running without a handle")
            .unwrap();
        // whatever's buffered (Interested) drains, then the socket is closed
        let closed = async { while let Some(Ok(_)) = peer.next().await {} };
        tokio::time::timeout(Duration::from_secs(5), closed)
            .await
            .expect("peer socket stayed open after the swarm stopped");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}
