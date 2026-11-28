//! The client's DHT nodes (BEP 5), from the sibling `midwest_mainline` crate. One per address
//! family, shared by every torrent: swarms and the metadata fetcher ask them for peers and
//! announce themselves through `announcer::dht`. IPv6 is a separate DHT (BEP 32)
//! with its own socket, routing table and node id; the two nodes are paired so each seeds the
//! other's table while it's young.
//!
//! Bootstrapping takes a while, so starting happens in the background and consumers get a
//! `watch` that turns from `None` to a handle once the node is up. A client with no DHT at all just gets a
//! watch that stays `None` (`Dht::none`).

use crate::events::{Event, EventBus};
use crate::net::Net;
use midwest_mainline::dht::DhtSession;
use midwest_mainline::dht::client::DhtClient;
use midwest_mainline::types::Family;
use std::net::{SocketAddr, SocketAddrV4, SocketAddrV6};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{UdpSocket, lookup_host};
use tokio::sync::watch;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{info, warn};

/// Well-known routers that answer `ping` and `find_node` for anyone joining the network. Each
/// node bootstraps from the addresses of its own family.
const BOOTSTRAP_NODES: [&str; 6] = [
    "router.bittorrent.com:6881",
    "router.utorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "dht.libtorrent.org:25401",
    "dht.aelitis.com:6881",
    // IPv6 only
    "router.silotis.us:6881",
];

const ROUTER_DNS_TIMEOUT: Duration = Duration::from_secs(15);

/// The running nodes, one per address family.
#[derive(Clone)]
pub struct DhtHandle {
    v4: Arc<DhtSession>,
    /// if one could be started
    v6: Option<Arc<DhtSession>>,
}

impl DhtHandle {
    fn nodes(&self) -> impl Iterator<Item = &Arc<DhtSession>> {
        std::iter::once(&self.v4).chain(&self.v6)
    }

    /// Nodes in the routing tables, both families, for a status line.
    pub fn node_count(&self) -> usize {
        self.nodes().map(|node| node.node_count()).sum()
    }

    /// One client per family
    pub fn clients(&self) -> Vec<DhtClient> {
        self.nodes().map(|node| node.handle()).collect()
    }

    /// The client of `addr`'s family, the one that can reach it
    pub fn client_for(&self, addr: &SocketAddr) -> Option<DhtClient> {
        match addr {
            SocketAddr::V4(_) => Some(self.v4.handle()),
            SocketAddr::V6(_) => self.v6.as_ref().map(|node| node.handle()),
        }
    }

    /// The DHT port to tell a peer at `addr` about (BEP 5's Port message): the node it can
    /// reach is the one of its own family.
    pub fn udp_port_for(&self, addr: &SocketAddr) -> u16 {
        let node = match (addr, &self.v6) {
            (SocketAddr::V6(_), Some(v6)) => v6,
            _ => &self.v4,
        };
        node.local_addr().port()
    }

    /// A handle on one IPv4 node, for tests that run their own
    #[cfg(test)]
    pub(crate) fn of(session: Arc<DhtSession>) -> Self {
        DhtHandle { v4: session, v6: None }
    }
}

pub type DhtWatch = watch::Receiver<Option<DhtHandle>>;

/// Owns the running node; dropping it stops the node.
pub struct Dht {
    handle: DhtWatch,
    _stop: DropGuard,
}

impl Dht {
    /// Starts the nodes on the current tokio runtime, listening on UDP `port` (or any free
    /// port if that one is taken) and keeping their routing tables in the database at `db`.
    /// `read_only` makes them BEP 43 read-only nodes.
    pub fn start(db: PathBuf, port: u16, read_only: bool, bus: EventBus, net: Net) -> Dht {
        let (tx, rx) = watch::channel(None);
        let stop = CancellationToken::new();
        // the nodes' sockets are bound to the interface as it was when they started; when it
        // changes the nodes start over on new ones, and the watch has none meanwhile
        tokio::spawn({
            let stop = stop.clone();
            async move {
                crate::net::supervise(net.clone(), stop, |life| async {
                    run(db.clone(), port, read_only, &tx, life, bus.clone(), &net).await;
                    let _ = tx.send(None);
                    true
                })
                .await
            }
        });
        Dht {
            handle: rx,
            _stop: stop.drop_guard(),
        }
    }

    /// A watch that never delivers a node, for clients that run without DHT. Its sender is
    /// gone, which is what tells a consumer "no DHT, ever" apart from "not up yet".
    pub fn none() -> DhtWatch {
        watch::channel(None).1
    }

    pub fn watch(&self) -> DhtWatch {
        self.handle.clone()
    }
}

/// A node on `socket` with its database at `db`, off the async threads (opening the database
/// migrates it)
async fn open(socket: UdpSocket, db: String, read_only: bool) -> anyhow::Result<Arc<DhtSession>> {
    // the crate learns our external address from other nodes and derives the BEP 42 node id
    // from it at the next start
    let session = tokio::task::spawn_blocking(move || DhtSession::with_stable_id(socket, None, &db)).await??;
    Ok(Arc::new(session.with_read_only(read_only)))
}

async fn run(
    db: PathBuf,
    port: u16,
    read_only: bool,
    ready: &watch::Sender<Option<DhtHandle>>,
    stop: CancellationToken,
    bus: EventBus,
    net: &Net,
) {
    let socket = match bind(port, net) {
        Ok(socket) => socket,
        Err(e) => {
            warn!("no DHT: couldn't bind a UDP socket ({e:#})");
            return;
        }
    };
    let udp_port = socket.local_addr().map(|a| a.port()).unwrap_or(port);
    // the same port for IPv6 where it's free, so peers see one DHT port
    let socket6 = bind6(udp_port, net)
        .inspect_err(|e| warn!("no IPv6 DHT: couldn't bind an IPv6 UDP socket ({e:#})"))
        .ok();

    let db = db.display().to_string();
    let v4 = match open(socket, db.clone(), read_only).await {
        Ok(session) => session,
        Err(e) => {
            warn!("no DHT: couldn't open its database ({e:#})");
            return;
        }
    };
    let v6 = match socket6 {
        Some(socket) => open(socket, db, read_only)
            .await
            .inspect(|v6| v4.pair_with(v6))
            .inspect_err(|e| warn!("no IPv6 DHT: couldn't open its database ({e:#})"))
            .ok(),
        None => None,
    };
    let handle = DhtHandle { v4, v6 };
    let nodes: Vec<Arc<DhtSession>> = handle.nodes().cloned().collect();

    // the nodes' own tasks must be running before any query can get an answer
    let runners: Vec<_> = handle
        .nodes()
        .map(|node| {
            let node = node.clone();
            tokio::spawn(async move { node.run().await })
        })
        .collect();
    tokio::select! {
        _ = stop.cancelled() => {}
        _ = bootstrap(&handle.v4, handle.v6.as_deref()) => {
            let up: Vec<String> = handle
                .nodes()
                .map(|node| format!("IP{} on UDP port {} with {} nodes", node.family(), node.local_addr().port(), node.node_count()))
                .collect();
            info!("DHT nodes up: {}", up.join(", "));
            bus.emit(Event::DhtUp {
                port: handle.v4.local_addr().port(),
                nodes: handle.node_count(),
            });
            let _ = ready.send(Some(handle));
            stop.cancelled().await;
        }
    }
    for runner in runners {
        runner.abort();
    }
    // the routing tables save in batches; the command line exits without dropping them
    let _ = tokio::task::spawn_blocking(move || nodes.iter().for_each(|node| node.flush())).await;
}

fn bind(port: u16, net: &Net) -> std::io::Result<UdpSocket> {
    net.require_up()?;
    net.udp(SocketAddrV4::new(crate::defs::BIND_V4, port).into())
        .or_else(|e| {
            warn!("UDP port {port} is taken ({e}), the DHT node will use any free port");
            net.udp(SocketAddrV4::new(crate::defs::BIND_V4, 0).into())
        })
}

/// An IPv6-only UDP socket: the IPv4 traffic belongs to the other node, and on Linux a
/// dual-stack socket couldn't share the port with it anyway
fn bind6(port: u16, net: &Net) -> std::io::Result<UdpSocket> {
    net.require_up()?;
    net.udp(SocketAddrV6::new(crate::defs::BIND_V6, port, 0, 0).into())
        .or_else(|e| {
            warn!("IPv6 UDP port {port} is taken ({e}), the IPv6 DHT node will use any free port");
            net.udp(SocketAddrV6::new(crate::defs::BIND_V6, 0, 0, 0).into())
        })
}

/// The routers' addresses, each name given `within` to resolve: the system resolver has no
/// deadline of its own, and one stuck name held up the bootstrap, so the node never came up.
async fn resolve_routers<F, I>(lookup: impl Fn(&'static str) -> F, within: Duration) -> Vec<SocketAddr>
where
    F: Future<Output = std::io::Result<I>>,
    I: Iterator<Item = SocketAddr>,
{
    let lookup = &lookup;
    let resolved = futures::future::join_all(
        BOOTSTRAP_NODES.map(|host| async move { (host, tokio::time::timeout(within, lookup(host)).await) }),
    );
    let mut routers = Vec::new();
    for (host, addrs) in resolved.await {
        match addrs {
            Ok(Ok(addrs)) => routers.extend(addrs),
            Ok(Err(e)) => tracing::debug!("couldn't resolve DHT router {host}: {e}"),
            Err(_) => tracing::debug!("DHT router {host} didn't resolve within {within:?}"),
        }
    }
    routers
}

async fn bootstrap(session: &DhtSession, session6: Option<&DhtSession>) {
    let routers = resolve_routers(lookup_host, ROUTER_DNS_TIMEOUT).await;
    let has = |family| routers.iter().any(|r| Family::of(r) == family);
    if !has(Family::V4) {
        warn!("no IPv4 DHT bootstrap router resolved; relying on the saved routing table");
    }
    let v4 = async {
        if let Err(e) = session.bootstrap(routers.clone()).await {
            warn!("DHT bootstrap failed: {e:#}");
        }
    };
    // the IPv4 node's lookups seed the IPv6 table meanwhile, by asking for nodes6 too
    let v6 = async {
        if let Some(session6) = session6
            && let Err(e) = session6.bootstrap(routers.clone()).await
        {
            warn!("IPv6 DHT bootstrap failed: {e:#}");
        }
    };
    tokio::join!(v4, v6);
}

#[cfg(test)]
mod test {
    use super::*;

    /// A router whose name never resolves doesn't keep the bootstrap from the others.
    #[tokio::test]
    async fn a_stuck_router_name_is_skipped() {
        let lookup = |host: &'static str| async move {
            if host == BOOTSTRAP_NODES[0] {
                std::future::pending::<()>().await;
            }
            Ok(vec![SocketAddr::from(([192, 0, 2, 1], 6881))].into_iter())
        };
        let routers = tokio::time::timeout(
            Duration::from_secs(5),
            resolve_routers(lookup, Duration::from_millis(50)),
        )
        .await
        .expect("held up by the stuck name");
        assert_eq!(routers.len(), BOOTSTRAP_NODES.len() - 1);
    }
}
