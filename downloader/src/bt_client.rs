use crate::announcer::{Refused, TrackerStatus};
use crate::config::SettingsWatch;
use crate::defs::Identity;
use crate::dht::DhtWatch;
use crate::events::{Event, EventBus, PeerSource};
use crate::external::ExternalAddress;
use crate::limiter::RateLimiter;
use crate::lsd::Lsd;
use crate::net::Net;
use crate::peer::PeerSnapshot;
use crate::portmap::{self, MappingWatch};
use crate::storage::TorrentStorage;
use crate::stream::PeerStream;
use crate::torrent::{FilePriority, Torrent};
use crate::torrent_swarm::{ConnectedPeer, Reach, Shared, TorrentSwarm, TorrentSwarmHandle, TorrentSwarmStats};
use crate::utp::{self, UtpWatch};
use anyhow::{Context, bail};
use bitvec::prelude::*;
use futures::future::select_all;
use midwest_mainline::types::InfoHash;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::fs::File;
use std::net::SocketAddr;
use std::net::{SocketAddrV4, SocketAddrV6};
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/// The set of torrents being served, plus the one inbound listener they share. Torrents can be
/// added and removed at any time; each runs as its own swarm from the moment it's added.
///
/// Cheap to clone: clones share the same torrents. The swarms live for as long as any clone
/// does -- the listener only holds a weak reference to them, so dropping the last clone stops
/// every swarm and the listener with it.
#[derive(Clone)]
pub struct BtClient {
    id: Arc<Identity>,
    /// the handle is all there is of a swarm here; dropping it stops the swarm
    swarms: Arc<Mutex<HashMap<InfoHash, TorrentSwarmHandle>>>,
    /// torrents whose files are being opened, which can take a while; not in `swarms` yet,
    /// but a second add of one is refused all the same
    adding: Arc<Mutex<HashSet<InfoHash>>>,
    /// cancelled to trigger a graceful shutdown: each tracker gets a best-effort
    /// event=stopped announce before the process exits
    shutdown: CancellationToken,
    /// the client's DHT node, shared by every swarm
    dht: DhtWatch,
    /// live settings, read by every swarm
    settings: SettingsWatch,
    utp: UtpWatch,
    port_mapping: MappingWatch,
    /// the download and upload limits, shared by every swarm
    limiter: Arc<RateLimiter>,
    /// local service discovery, poked when a torrent is added
    lsd: Arc<Lsd>,
    /// everything that happens, for whoever listens (see `events`)
    events: EventBus,
    /// our public address as peers and trackers see it
    external: ExternalAddress,
    /// bytes waiting in memory to be written, of every torrent
    unwritten: Arc<std::sync::atomic::AtomicUsize>,
    disk: crate::disk_pool::DiskPool,
    /// bytes read off disk for peers and not yet on a socket, of every torrent
    unsent: Arc<std::sync::atomic::AtomicUsize>,
}

impl BtClient {
    /// The DHT node this client discovers peers with; stays `None` if there is none.
    pub fn dht(&self) -> DhtWatch {
        self.dht.clone()
    }

    pub fn utp(&self) -> UtpWatch {
        self.utp.clone()
    }

    /// Our public address by the votes of peers and trackers (see `external`).
    pub fn external_address(&self) -> Option<std::net::IpAddr> {
        self.external.best()
    }

    pub fn port_mapping(&self) -> MappingWatch {
        self.port_mapping.clone()
    }

    /// Must be called on a tokio runtime: the inbound listener starts right away.
    pub fn new(id: Identity, dht: DhtWatch) -> Self {
        Self::with_events(id, dht, EventBus::new())
    }

    /// `new` with a bus the caller already hands out to other components (the DHT node).
    pub fn with_events(id: Identity, dht: DhtWatch, events: EventBus) -> Self {
        Self::new_with_shutdown(id, CancellationToken::new(), dht, events)
    }

    /// The stream of everything this client does; subscribe to it for a live view.
    pub fn events(&self) -> EventBus {
        self.events.clone()
    }

    /// Like `new`, but driven by a caller-supplied token, so an owner that already has its own
    /// cancellation scope (see `session::Session`) can stop the client along with everything
    /// else it started, rather than having to reach in for `shutdown_token` afterwards.
    pub fn new_with_shutdown(id: Identity, shutdown: CancellationToken, dht: DhtWatch, events: EventBus) -> Self {
        let settings = id.settings.clone();
        let swarms = Arc::new(Mutex::new(HashMap::new()));
        // behind a proxy there's nothing to listen on or send datagrams from: no uTP, and no
        // listeners below
        let hidden = id.net.hides_address();
        let utp = if settings.borrow().utp && !hidden {
            utp::start(id.serving.port(), shutdown.clone(), id.net.clone(), id.tuning())
        } else {
            utp::none()
        };
        // Port mapping and local discovery talk to the LAN through sockets of their own (and
        // of the mapping libraries'), which is exactly what choosing an interface rules out
        let on_the_lan = id.net.speaks_on_the_lan();
        let port_mapping = if settings.borrow().port_mapping && on_the_lan {
            let ports = portmap::Ports {
                peer: id.serving.port(),
                dht: id.dht.then(|| id.dht_port()),
            };
            portmap::start(ports, shutdown.clone(), events.clone(), id.tuning().port_mapping)
        } else {
            portmap::none()
        };
        let client = Self {
            lsd: Arc::new(if on_the_lan {
                Lsd::spawn(
                    Arc::downgrade(&swarms),
                    id.serving.port(),
                    shutdown.clone(),
                    settings.clone(),
                )
            } else {
                Lsd::off()
            }),
            id: Arc::new(id),
            swarms,
            adding: Arc::default(),
            shutdown,
            dht,
            limiter: Arc::new(RateLimiter::new(settings.clone())),
            settings,
            utp,
            port_mapping,
            events,
            external: ExternalAddress::default(),
            unwritten: Arc::default(),
            unsent: Arc::default(),
            disk: Default::default(),
        };
        if hidden {
            return client;
        }
        // the listeners are bound to the interface as it was when they opened, so they're
        // opened again whenever it changes
        tokio::spawn({
            let (id, swarms, events) = (client.id.clone(), Arc::downgrade(&client.swarms), client.events.clone());
            crate::net::supervise(client.id.net.clone(), client.shutdown.clone(), move |life| {
                Self::accept_incoming(id.clone(), swarms.clone(), life, events.clone())
            })
        });
        tokio::spawn(Self::accept_utp(
            client.id.clone(),
            Arc::downgrade(&client.swarms),
            client.shutdown.clone(),
            client.utp.clone(),
            client.events.clone(),
        ));
        client
    }

    /// A handle the caller can cancel (e.g. on Ctrl+C) to trigger a graceful shutdown.
    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    /// Cloned out, so the lock isn't held across what's done with it.
    fn swarm(&self, info_hash: &InfoHash) -> Option<TorrentSwarmHandle> {
        self.swarms.lock().unwrap().get(info_hash).cloned()
    }

    /// The connected peers of a torrent, refreshed once a second.
    pub fn peers(&self, torrent: &Torrent) -> Option<watch::Receiver<Vec<PeerSnapshot>>> {
        self.swarm(&torrent.info_hash).as_ref().map(TorrentSwarmHandle::peers)
    }

    /// How a torrent's dialling stands, refreshed once a second.
    pub fn reach(&self, torrent: &Torrent) -> Option<watch::Receiver<Reach>> {
        self.swarm(&torrent.info_hash).as_ref().map(TorrentSwarmHandle::reach)
    }

    /// What each tracker of a torrent has done lately, refreshed as they announce.
    pub fn trackers(&self, torrent: &Torrent) -> Option<watch::Receiver<Vec<TrackerStatus>>> {
        self.swarm(&torrent.info_hash)
            .as_ref()
            .map(TorrentSwarmHandle::trackers)
    }

    /// A live view of `torrent`'s aggregate progress, if it's been added. Keeps updating for as
    /// long as the torrent's swarm runs -- the receiver only depends on the underlying channel.
    pub fn stats(&self, torrent: &Torrent) -> Option<watch::Receiver<TorrentSwarmStats>> {
        self.swarm(&torrent.info_hash).as_ref().map(TorrentSwarmHandle::stats)
    }

    /// Downloads only the selected files of a torrent from now on (one flag per file, in
    /// `Torrent::files` order). Unknown torrents are ignored.
    pub fn select_files(&self, info_hash: &InfoHash, selected: Vec<bool>) {
        if let Some(handle) = self.swarm(info_hash) {
            tokio::spawn(async move { handle.select_files(selected).await });
        }
    }

    /// Fetches the pieces of a torrent's higher-priority files first from now on (one
    /// priority per file, in `Torrent::files` order). Unknown torrents are ignored.
    pub fn set_file_priorities(&self, info_hash: &InfoHash, priorities: Vec<FilePriority>) {
        if let Some(handle) = self.swarm(info_hash) {
            tokio::spawn(async move { handle.set_file_priorities(priorities).await });
        }
    }

    /// Fetches a torrent's pieces in order rather than rarest first. Unknown torrents are
    /// ignored.
    pub fn set_sequential(&self, info_hash: &InfoHash, on: bool) {
        if let Some(handle) = self.swarm(info_hash) {
            tokio::spawn(async move { handle.set_sequential(on).await });
        }
    }

    /// Fetches the first and last pieces of each of a torrent's files before the rest.
    /// Unknown torrents are ignored.
    pub fn set_edges_first(&self, info_hash: &InfoHash, on: bool) {
        if let Some(handle) = self.swarm(info_hash) {
            tokio::spawn(async move { handle.set_edges_first(on).await });
        }
    }

    /// BEP 16 super-seeding: while the torrent is complete, each newly connected peer is
    /// shown one piece at a time. Unknown torrents are ignored.
    pub fn set_super_seed(&self, info_hash: &InfoHash, on: bool) {
        if let Some(handle) = self.swarm(info_hash) {
            tokio::spawn(async move { handle.set_super_seed(on).await });
        }
    }

    /// Announces a torrent to exactly these trackers from now on: a new one is announced to
    /// at once, and one no longer listed is told `stopped` and left alone. Unknown torrents
    /// are ignored.
    pub(crate) fn set_trackers(&self, info_hash: &InfoHash, trackers: &[String]) {
        if let Some(handle) = self.swarm(info_hash) {
            handle.set_trackers(trackers);
        }
    }

    /// Asks one of a torrent's trackers (by its URL), or with `None` all of them, for an
    /// announce now. One announced to too recently (`settings::REANNOUNCE_MIN`, or its own
    /// `min interval`) isn't asked; if that leaves none, the answer says when the soonest
    /// may be.
    pub(crate) fn reannounce(&self, info_hash: &InfoHash, tracker: Option<&url::Url>) -> Result<(), Refused> {
        match self.swarm(info_hash) {
            Some(handle) => handle.reannounce(tracker),
            None => Err(Refused::NoSuchTracker),
        }
    }

    /// Tells a torrent's swarm about peers found some other way than its own announces, such
    /// as the ones a magnet's metadata fetch met. Unknown torrents are ignored.
    pub fn add_peers(&self, info_hash: &InfoHash, peers: Vec<SocketAddr>) {
        if let Some(handle) = self.swarm(info_hash) {
            tokio::spawn(async move { handle.peers_discovered(peers, PeerSource::Metadata).await });
        }
    }

    /// Stops serving `info_hash`: its swarm ends, and every connection to its peers closes.
    /// The files and any resume data are left where they are. Returns whether it was there.
    pub fn remove_torrent(&self, info_hash: &InfoHash) -> bool {
        let mut swarms = self.swarms.lock().unwrap();
        let Some(removed) = swarms.remove(info_hash) else {
            return false;
        };
        // not left to the handles going: see `TorrentSwarmHandle::stop`
        removed.stop();
        // a hybrid is also there under its v2 hash
        swarms.retain(|_, handle| !handle.same_swarm(&removed));
        true
    }

    /// Starts `torrent` from scratch under `root`: target files are created (never truncated)
    /// and sized. A single-file torrent becomes `root/<name>`, a multi-file one
    /// `root/<name>/...`, the way every mainstream client lays a download out. Blocking: it
    /// does file I/O, which on a slow disk takes a while.
    pub fn add_torrent(&self, torrent: Torrent, root: &Path) -> anyhow::Result<()> {
        let verified = bitvec![u8, Msb0; 0; torrent.num_pieces()].into_boxed_bitslice();
        self.add_torrent_with(torrent, root, verified, true)
    }

    /// `add_torrent` for files a check has just measured: what's missing or short is laid
    /// down, and the pieces in `verified` are taken as had. Blocking.
    pub fn add_torrent_checked(&self, torrent: Torrent, root: &Path, verified: BitBox<u8, Msb0>) -> anyhow::Result<()> {
        if verified.len() != torrent.num_pieces() {
            bail!(
                "bitfield covers {} pieces but the torrent has {}",
                verified.len(),
                torrent.num_pieces()
            );
        }
        self.add_torrent_with(torrent, root, verified, true)
    }

    /// Picks `torrent` back up where a previous run left it: pieces set in `verified` are
    /// taken to be on disk and correct, so they're neither downloaded nor re-hashed. Target
    /// files are opened in place and must already be their full size -- a missing or
    /// wrong-sized file is an error, since the bitfield can't be trusted against it. Blocking,
    /// like `add_torrent`.
    pub fn add_torrent_resumed(&self, torrent: Torrent, root: &Path, verified: BitBox<u8, Msb0>) -> anyhow::Result<()> {
        if verified.len() != torrent.num_pieces() {
            bail!(
                "resume bitfield covers {} pieces but the torrent has {}",
                verified.len(),
                torrent.num_pieces()
            );
        }
        self.add_torrent_with(torrent, root, verified, false)
    }

    fn add_torrent_with(
        &self,
        torrent: Torrent,
        root: &Path,
        verified: BitBox<u8, Msb0>,
        fresh: bool,
    ) -> anyhow::Result<()> {
        let _adding = {
            let swarms = self.swarms.lock().unwrap();
            let mut adding = self.adding.lock().unwrap();
            if swarms.contains_key(&torrent.info_hash) || !adding.insert(torrent.info_hash) {
                bail!("{} is already added", torrent.name);
            }
            Adding {
                adding: self.adding.clone(),
                info_hash: torrent.info_hash,
            }
        };
        lay_down_files(&torrent, root, fresh)?;

        let torrent = Arc::new(torrent);
        let storage = TorrentStorage::new(torrent.clone(), root);
        let storage = Arc::new(storage);

        let shared = Shared {
            events: self.events.clone(),
            id: self.id.clone(),
            dht: self.dht.clone(),
            utp: self.utp.clone(),
            settings: self.settings.clone(),
            limiter: self.limiter.clone(),
            external: self.external.clone(),
            unwritten: self.unwritten.clone(),
            unsent: self.unsent.clone(),
            disk: self.disk.clone(),
            shutdown: self.shutdown.clone(),
        };
        let handle = TorrentSwarm::spawn(torrent.clone(), storage, verified, shared);
        let mut swarms = self.swarms.lock().unwrap();
        // BEP 52: a hybrid's peers may come knocking with its v2 hash, truncated
        if let Some(v2) = torrent.hybrid_v2_hash() {
            swarms.insert(v2, handle.clone());
        }
        swarms.insert(torrent.info_hash, handle);
        drop(swarms);
        self.lsd.announce();
        Ok(())
    }

    /// Listens for and accepts inbound peer connections (BEP 3 requires this: we advertise a
    /// listening port to trackers, so we must actually accept connections on it, not only dial
    /// out). The remote's info hash isn't known until after we read their handshake, so this
    /// reads first and only replies once we've matched it to a torrent we're serving.
    ///
    /// Returns whether to try again once the interface changes: yes when nothing could be
    /// bound, no when the client is gone.
    async fn accept_incoming(
        id: Arc<Identity>,
        swarms: Weak<Mutex<HashMap<InfoHash, TorrentSwarmHandle>>>,
        shutdown: CancellationToken,
        events: EventBus,
    ) -> bool {
        // one listener per family, the IPv6 one v6-only (see `bind_listener`); with port 0 the
        // IPv4 one takes whatever the IPv6 one got, so there's one port to announce
        let mut port = id.serving.port();
        let mut listeners = Vec::new();
        for v6 in [true, false] {
            let (addr, without): (SocketAddr, _) = match v6 {
                true => (
                    SocketAddrV6::new(crate::defs::BIND_V6, port, 0, 0).into(),
                    "ipv6 peers can't dial us",
                ),
                false => (
                    SocketAddrV4::new(crate::defs::BIND_V4, port).into(),
                    "ipv4 peers can't dial us",
                ),
            };
            match bind_listener(addr, &id.net) {
                Ok(listener) => {
                    let bound = listener.local_addr().unwrap_or(addr);
                    port = bound.port();
                    tracing::info!("listening for inbound peer connections on {bound}");
                    events.emit(Event::Listening {
                        transport: "tcp",
                        port: bound.port(),
                    });
                    listeners.push(listener);
                }
                Err(e) => tracing::warn!("no inbound listener on {addr} ({e}); {without}"),
            }
        }

        if listeners.is_empty() {
            tracing::error!("failed to bind any inbound listener on port {port}; not accepting inbound connections");
            return true;
        }

        loop {
            // the client is gone: nothing to route connections to
            if swarms.strong_count() == 0 {
                return false;
            }
            let (tcp, remote_addr) = tokio::select! {
                (accepted, _idx, _rest) = select_all(listeners.iter().map(|l| Box::pin(l.accept()))) => match accepted {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        // typically out of file descriptors, which fails instantly and would
                        // spin this loop until some close
                        tracing::warn!("failed to accept an inbound connection: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                        continue;
                    }
                },
                _ = shutdown.cancelled() => return true,
            };

            tokio::spawn(welcome(PeerStream::Tcp(tcp), remote_addr, id.clone(), swarms.clone()));
        }
    }

    /// Like `accept_incoming`, for uTP: accepts on the socket until shutdown, and on the one
    /// that replaces it when the interface changes (see `utp::start`).
    async fn accept_utp(
        id: Arc<Identity>,
        swarms: Weak<Mutex<HashMap<InfoHash, TorrentSwarmHandle>>>,
        shutdown: CancellationToken,
        mut utp: UtpWatch,
        events: EventBus,
    ) {
        loop {
            let Some(socket) = utp.borrow_and_update().clone() else {
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    changed = utp.changed() => if changed.is_err() { return },
                }
                continue;
            };
            events.emit(Event::Listening {
                transport: "utp",
                port: socket.bind_addr().port(),
            });
            loop {
                if swarms.strong_count() == 0 {
                    return;
                }
                let stream = tokio::select! {
                    accepted = socket.accept() => match accepted {
                        Ok(stream) => stream,
                        // the only error is the socket being gone, so retrying would spin:
                        // wait for the next one
                        Err(e) => {
                            if !shutdown.is_cancelled() {
                                tracing::warn!("no more inbound uTP connections on this socket: {e}");
                            }
                            tokio::select! {
                                _ = shutdown.cancelled() => return,
                                changed = utp.changed() => if changed.is_err() { return },
                            }
                            break;
                        }
                    },
                    _ = shutdown.cancelled() => return,
                    changed = utp.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        break;
                    }
                };
                let remote_addr = stream.remote_addr();
                tokio::spawn(welcome(
                    PeerStream::Utp(stream),
                    remote_addr,
                    id.clone(),
                    swarms.clone(),
                ));
            }
        }
    }
}

/// A TCP listener on `addr`. An IPv6 one is v6-only: whether `[::]` also takes IPv4 is up to
/// the platform (macOS says yes), and one that does holds the port the IPv4 listener needs.
fn bind_listener(addr: SocketAddr, net: &Net) -> std::io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    if addr.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    // what tokio's own `bind` does on Unix: a restart can rebind while old connections linger
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    net.bind_device(socket2::SockRef::from(&socket), addr.is_ipv6())?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    TcpListener::from_std(socket.into())
}

/// BEP 47: links `relative` (under `root`) to `target`, a path from the torrent's top level,
/// with a relative link so the download can be moved. Best effort: an existing entry is left
/// alone, and a failure only costs the link.
fn make_symlink(torrent: &Torrent, root: &Path, relative: &Path, target: &Path) {
    let mut components = relative.components();
    let (Some(top), Some(_)) = (components.next(), components.next()) else {
        return;
    };
    let link = root.join(relative);
    if link.symlink_metadata().is_ok() {
        return;
    }
    let made = (|| {
        let parent = link.parent().expect("a path of two components has a parent");
        fs::create_dir_all(parent)?;
        // the link's directory may run through the torrent's other links, so it's counted up
        // to the top level where it really is, not where its path says: the target then
        // resolves inside the torrent, as do the files later written through this link
        let real_top = root.join(top).canonicalize()?;
        let real_parent = parent.canonicalize()?;
        let below = real_parent
            .strip_prefix(&real_top)
            .map_err(|_| std::io::Error::other("its directory is outside the torrent's"))?;
        let mut link_target: std::path::PathBuf = below.components().map(|_| "..").collect();
        link_target.push(target);
        std::os::unix::fs::symlink(&link_target, &link)
    })();
    if let Err(e) = made {
        tracing::warn!(
            "{}: couldn't link {} to {}: {e}",
            torrent.name,
            link.display(),
            target.display()
        );
    }
}

/// Inbound connections in their opening exchange; see
/// `tuning::Connections::inbound_handshakes`.
static INBOUND_HANDSHAKES: crate::gate::Gate = crate::gate::Gate::new();

/// Takes an inbound connection through its opening (see `stream::accept`), replies to the
/// handshake if it names a torrent we serve, and hands the peer to that torrent's swarm. Every
/// inbound connection, TCP and uTP, comes through here; one from a blocked address is closed
/// before a byte is read.
async fn welcome(
    stream: PeerStream,
    remote_addr: SocketAddr,
    id: Arc<Identity>,
    swarms: Weak<Mutex<HashMap<InfoHash, TorrentSwarmHandle>>>,
) {
    if id.blocklist.blocks(remote_addr.ip()) {
        tracing::debug!("{remote_addr} is blocked, closing its connection");
        return;
    }
    let tuning = id.tuning().connections;
    let Some(_pass) = INBOUND_HANDSHAKES.try_enter(tuning.inbound_handshakes) else {
        tracing::debug!("{remote_addr} turned away, too many inbound handshakes in progress");
        return;
    };
    let served = || {
        swarms
            .upgrade()
            .map(|swarms| swarms.lock().unwrap().keys().copied().collect::<Vec<_>>())
            .unwrap_or_default()
    };
    let opening = tokio::time::timeout(
        tuning.handshake_timeout,
        crate::stream::accept(stream, id.encryption, served),
    );
    let (mut stream, handshake) = match opening.await {
        Ok(Ok(opened)) => opened,
        Ok(Err(e)) => {
            tracing::debug!("bad handshake from {remote_addr}: {e:#}");
            return;
        }
        Err(_) => {
            tracing::debug!("{remote_addr} took too long to handshake");
            return;
        }
    };

    // cloned out so the lock isn't held across the awaits below
    let handle = swarms
        .upgrade()
        .and_then(|swarms| swarms.lock().unwrap().get(&handshake.info_hash).cloned());
    let Some(handle) = handle else {
        tracing::debug!("inbound connection from {remote_addr} named a torrent we're not serving");
        return;
    };

    // BEP 52: a hybrid's peer that supports v2 gets the v2 hash back, upgrading the connection
    let answer = handle.v2.answer(&handshake);
    if let Err(e) = crate::wire::send_handshake(&mut stream, &answer, &id, handle.v2).await {
        tracing::debug!("failed to reply to handshake from {remote_addr}: {e}");
        return;
    }

    handle
        .peer_connected(ConnectedPeer {
            stream,
            dialed: false,
            remote_addr,
            remote_supports_extensions: handshake.supports_extensions(),
            remote_supports_fast: handshake.supports_fast_extension(),
            remote_supports_dht: handshake.supports_dht(),
            remote_supports_v2: handle.v2.v2_peer(&handshake),
            peer_id: handshake.peer_id,
        })
        .await;
}

/// Checks (and, `fresh`, creates and sizes) the files of `torrent` under `root`, one at a
/// time: storage opens them as it needs them. The ones that live only in the piece stream
/// (BEP 47 padding, symlinks) aren't files; symlinks are made here.
fn lay_down_files(torrent: &Torrent, root: &Path, fresh: bool) -> anyhow::Result<()> {
    // checked before anything is created: making the directories of a resumed torrent whose
    // drive isn't mounted would put an empty copy where the mount point is
    if !fresh && !root.is_dir() {
        bail!("{} isn't there; is its drive mounted?", root.display());
    }
    for entry in &torrent.files {
        let (size, relative, attr) = (&entry.len, &entry.path, &entry.attr);
        let file = root.join(relative);
        if attr.virtual_file() {
            if let Some(target) = &attr.symlink {
                make_symlink(torrent, root, relative, target);
            }
            continue;
        }
        if fresh && let Some(dir) = file.parent() {
            fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        }
        // never truncated: a fresh add may be over the very data the torrent describes,
        // which the check that follows finds
        let opened = File::options()
            .read(true)
            .write(true)
            .create(fresh)
            .truncate(false)
            .open(&file);
        let f = match opened {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                bail!("{} is gone; a recheck downloads what's missing again", file.display())
            }
            Err(e) => return Err(e).with_context(|| format!("opening {}", file.display())),
        };
        if fresh {
            if f.metadata()?.len() < *size {
                f.set_len(*size).with_context(|| format!("sizing {}", file.display()))?;
            }
            if attr.executable {
                use std::os::unix::fs::PermissionsExt;
                f.set_permissions(fs::Permissions::from_mode(0o755))?;
            }
        } else {
            let on_disk = f.metadata()?.len();
            if on_disk != *size {
                bail!(
                    "{} is {on_disk} bytes on disk but the torrent says {size}; can't resume",
                    file.display()
                );
            }
        }
    }
    Ok(())
}

/// A torrent's place in `BtClient::adding`, given up when the add is done either way.
struct Adding {
    adding: Arc<Mutex<HashSet<InfoHash>>>,
    info_hash: InfoHash,
}

impl Drop for Adding {
    fn drop(&mut self) {
        self.adding.lock().unwrap().remove(&self.info_hash);
    }
}

/// A settings watch that stays at the defaults, for a client with nobody to change them. Its
/// sender lives for good: a watch whose sender is gone reports a change, an error, on every
/// call, and a loop that waits for changes would spin on it.
#[cfg(test)]
pub(crate) fn default_settings() -> SettingsWatch {
    use crate::config::Settings;
    static DEFAULTS: std::sync::LazyLock<watch::Sender<Settings>> =
        std::sync::LazyLock::new(|| watch::Sender::new(Settings::default()));
    DEFAULTS.subscribe()
}

#[cfg(test)]
mod test {
    use super::*;
    use std::net::Ipv6Addr;

    /// BEP 47 symlink targets are paths from the torrent's top level, but a link whose own
    /// directory runs through another of the torrent's links sits shallower than its path
    /// says: `a/b/c` links to `x`, so `a/b/c/c1/c2/c3/link` is really `x/c1/c2/c3/link`, two levels
    /// up. Its target must still land inside the torrent, and so must a file written through it.
    #[tokio::test]
    async fn symlinks_cannot_reach_outside_the_torrent() {
        let scratch = std::env::temp_dir().join(format!("downloader-symlink-escape-{}", std::process::id()));
        let _ = fs::remove_dir_all(&scratch);
        let (root, outside) = (scratch.join("dl"), scratch.join("outside"));
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&outside).unwrap();

        let mut info = b"d5:filesl".to_vec();
        info.extend_from_slice(b"d6:lengthi1e4:pathl1:x4:keepee");
        info.extend_from_slice(b"d4:attr1:l6:lengthi0e4:pathl1:d1:le12:symlink pathl1:x4:keepee");
        info.extend_from_slice(b"d4:attr1:l6:lengthi0e4:pathl1:a1:b1:ce12:symlink pathl1:xee");
        info.extend_from_slice(b"d4:attr1:l6:lengthi0e4:pathl1:a1:b1:c2:c12:c22:c34:linke");
        info.extend_from_slice(b"12:symlink pathl7:outsideee");
        info.extend_from_slice(b"d6:lengthi1e4:pathl1:a1:b1:c2:c12:c22:c34:link5:pwnedee");
        info.extend_from_slice(b"e4:name1:t12:piece lengthi16e6:pieces20:01234567890123456789e");
        let torrent = crate::torrent::parse_torrent(&crate::metadata::build_torrent_file(&info, &[])).unwrap();

        let client = BtClient::new(
            Identity {
                peer_id: *b"-DL0100-symlinktest.",
                serving: SocketAddr::from(([127, 0, 0, 1], 1)),
                dht: false,
                encryption: crate::config::Encryption::plaintext(),
                client: crate::config::ClientId::ours(),
                net: crate::net::Net::any(),
                blocklist: Default::default(),
                settings: crate::bt_client::default_settings(),
            },
            crate::dht::Dht::none(),
        );
        let _ = client.add_torrent(torrent, &root);

        assert!(
            !outside.join("pwned").exists(),
            "a file was written outside the download root"
        );
        let top = root.join("t").canonicalize().unwrap();
        assert_eq!(
            fs::read_link(root.join("t/d/l")).unwrap(),
            Path::new("../x/keep"),
            "an ordinary link is relative"
        );
        let link = root.join("t/a/b/c/c1/c2/c3/link");
        if let Ok(resolved) = link.canonicalize() {
            assert!(
                resolved.starts_with(&top),
                "{} resolves to {}",
                link.display(),
                resolved.display()
            );
        }
        fs::remove_dir_all(&scratch).unwrap();
    }

    /// A file renamed before the torrent is added is created under its new name, and nothing
    /// is made under the one the torrent gives it: a name doesn't have to exist on disk first
    /// to be changed.
    #[tokio::test]
    async fn a_file_renamed_before_it_exists_is_created_under_its_new_name() {
        let root = std::env::temp_dir().join(format!("downloader-rename-before-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let mut info = b"d5:filesl".to_vec();
        info.extend_from_slice(b"d6:lengthi10e4:pathl6:disc 16:a.flacee");
        info.extend_from_slice(b"d6:lengthi5e4:pathl9:cover.jpgee");
        info.extend_from_slice(b"e4:name5:album12:piece lengthi16384e6:pieces20:01234567890123456789e");
        let mut torrent = crate::torrent::parse_torrent(&crate::metadata::build_torrent_file(&info, &[])).unwrap();
        torrent.rename(Path::new("album/disc 1"), "cd1").unwrap();
        torrent.rename(Path::new("album"), "Album").unwrap();

        let client = BtClient::new(
            Identity {
                peer_id: *b"-DL0100-rename-test.",
                serving: SocketAddr::from(([127, 0, 0, 1], 1)),
                dht: false,
                encryption: crate::config::Encryption::plaintext(),
                client: crate::config::ClientId::ours(),
                net: crate::net::Net::any(),
                blocklist: Default::default(),
                settings: crate::bt_client::default_settings(),
            },
            crate::dht::Dht::none(),
        );
        client.add_torrent(torrent, &root).unwrap();
        assert_eq!(fs::metadata(root.join("Album/cd1/a.flac")).unwrap().len(), 10);
        assert_eq!(fs::metadata(root.join("Album/cover.jpg")).unwrap().len(), 5);
        assert!(
            !root.join("album").exists() || cfg!(target_os = "macos"),
            "one folder on a disk that folds case"
        );
        assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
        assert!(!root.join("Album/disc 1").exists());
        fs::remove_dir_all(&root).unwrap();
    }

    /// An inbound connection from a blocked address is closed before anything is read from it;
    /// one from elsewhere is given the time a handshake takes.
    #[tokio::test]
    async fn a_blocked_address_is_closed_on_at_once() {
        use tokio::io::AsyncReadExt;
        let bus = EventBus::new();
        let mut events = bus.subscribe();
        let _client = BtClient::with_events(
            Identity {
                peer_id: *b"-DL0100-blocked-test",
                serving: SocketAddr::from(([0, 0, 0, 0], 0)),
                dht: false,
                encryption: crate::config::Encryption::plaintext(),
                client: crate::config::ClientId::ours(),
                net: crate::net::Net::any(),
                blocklist: crate::blocklist::Blocklist::of(crate::blocklist::parse("127.0.0.1\n").ranges),
                settings: crate::bt_client::default_settings(),
            },
            crate::dht::Dht::none(),
            bus,
        );
        // both families' listeners, on the one port; a host without IPv6 has just the one
        let ipv6 = crate::test_support::ipv6_loopback();
        let port = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            let mut listening = vec![];
            while listening.len() < if ipv6 { 2 } else { 1 } {
                if let Event::Listening { transport: "tcp", port } = events.next().await.unwrap().event {
                    listening.push(port);
                }
            }
            *listening.last().unwrap()
        })
        .await
        .unwrap();
        let closed_at_once = async |addr: SocketAddr| {
            let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
            let read = tokio::time::timeout(std::time::Duration::from_millis(500), tcp.read(&mut [0; 1])).await;
            matches!(read, Ok(Ok(0) | Err(_)))
        };
        assert!(closed_at_once(SocketAddr::from(([127, 0, 0, 1], port))).await);
        if ipv6 {
            assert!(!closed_at_once(SocketAddr::from((Ipv6Addr::LOCALHOST, port))).await);
        }
    }

    /// One listener per address family on the one port, both up and accepting: the IPv6 one
    /// is v6-only, since one that's dual-stack (macOS's default for `[::]`) takes the IPv4
    /// port from the other.
    #[tokio::test]
    async fn listens_on_both_families_at_one_port() {
        if !crate::test_support::ipv6_loopback() {
            return;
        }
        let v6 = bind_listener(SocketAddr::from((Ipv6Addr::LOCALHOST, 0)), &Net::any()).unwrap();
        assert!(socket2::SockRef::from(&v6).only_v6().unwrap());
        drop(v6);

        // any port: the IPv4 listener takes the one the IPv6 one got. Another test may hold
        // that port for IPv4 already, which leaves this client with the one listener: again
        // then, at another port.
        let mut attempts = 0;
        let (_client, port) = loop {
            let bus = EventBus::new();
            let mut events = bus.subscribe();
            let client = BtClient::with_events(
                Identity {
                    peer_id: *b"-DL0100-listen-test.",
                    serving: SocketAddr::from(([0, 0, 0, 0], 0)),
                    dht: false,
                    encryption: crate::config::Encryption::plaintext(),
                    client: crate::config::ClientId::ours(),
                    net: crate::net::Net::any(),
                    blocklist: Default::default(),
                    settings: crate::bt_client::default_settings(),
                },
                crate::dht::Dht::none(),
                bus,
            );
            let mut tcp = vec![];
            let _ = tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while let Some(stamped) = events.next().await {
                    if let Event::Listening { transport: "tcp", port } = stamped.event {
                        tcp.push(port);
                    }
                }
            })
            .await;
            attempts += 1;
            match tcp[..] {
                [v6_port, v4_port] => {
                    assert_eq!(v6_port, v4_port);
                    break (client, v4_port);
                }
                [_] if attempts < 5 => {}
                _ => panic!("{tcp:?}"),
            }
        };
        for addr in [
            SocketAddr::from(([127, 0, 0, 1], port)),
            SocketAddr::from((Ipv6Addr::LOCALHOST, port)),
        ] {
            tokio::net::TcpStream::connect(addr).await.unwrap();
        }
    }
}
