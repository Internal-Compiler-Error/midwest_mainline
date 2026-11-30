//! Local Service Discovery (BEP 14): peers on the same LAN find each other by multicasting
//! `BT-SEARCH` messages naming the torrents they serve, to an IPv4 group and an IPv6 one. A
//! task per family sends one message naming every torrent every `lsd_interval` of the tuning (and right after
//! a torrent is added), and listens for everyone else's; a message naming a torrent we have
//! turns its sender into a `PeersDiscovered` for that swarm. Private torrents (BEP 27) take no
//! part. A host without IPv6 runs the IPv4 half alone.

use crate::config::SettingsWatch;
use crate::events::PeerSource;
use crate::magnet::decode_hex;
use crate::torrent_swarm::TorrentSwarmHandle;
use midwest_mainline::types::InfoHash;
use rand::RngExt;
use std::collections::HashMap;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::debug;

const GROUP_V4: Ipv4Addr = Ipv4Addr::new(239, 192, 152, 143);
const GROUP_V6: Ipv6Addr = Ipv6Addr::new(0xff15, 0, 0, 0, 0, 0, 0xefc0, 0x988f);
const PORT: u16 = 6771;
/// Infohash lines per message, keeping it well inside one datagram
const HASHES_PER_MESSAGE: usize = 20;

type Swarms = Weak<Mutex<HashMap<InfoHash, TorrentSwarmHandle>>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Family {
    V4,
    V6,
}

impl Family {
    fn group(self) -> SocketAddr {
        match self {
            Family::V4 => SocketAddr::new(GROUP_V4.into(), PORT),
            Family::V6 => SocketAddr::new(GROUP_V6.into(), PORT),
        }
    }
}

impl std::fmt::Display for Family {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Family::V4 => "IPv4",
            Family::V6 => "IPv6",
        })
    }
}

/// Runs discovery for a client; `announce_now` (see `Lsd::announce`) asks for an announce
/// ahead of the next interval, which a freshly added torrent wants.
pub(crate) struct Lsd {
    announce_now: [Arc<Notify>; 2],
}

impl Lsd {
    /// Local discovery that does nothing, for a client that isn't to speak on the LAN.
    pub fn off() -> Lsd {
        Lsd {
            announce_now: Default::default(),
        }
    }

    pub fn spawn(swarms: Swarms, tcp_port: u16, shutdown: CancellationToken, settings: SettingsWatch) -> Lsd {
        // tells our own announces apart from another client's on this machine
        let cookie: Arc<str> = format!("{:08x}", rand::rng().random::<u32>()).into();
        let announce_now = [Family::V4, Family::V6].map(|family| {
            let announce_now = Arc::new(Notify::new());
            tokio::spawn(run(
                family,
                swarms.clone(),
                tcp_port,
                cookie.clone(),
                announce_now.clone(),
                shutdown.clone(),
                settings.clone(),
            ));
            announce_now
        });
        Lsd { announce_now }
    }

    pub fn announce(&self) {
        for family in &self.announce_now {
            family.notify_one();
        }
    }
}

async fn run(
    family: Family,
    swarms: Swarms,
    tcp_port: u16,
    cookie: Arc<str>,
    announce_now: Arc<Notify>,
    shutdown: CancellationToken,
    settings: SettingsWatch,
) {
    let socket = match multicast_socket(family) {
        Ok(socket) => socket,
        Err(e) => {
            debug!("no {family} local service discovery: {e}");
            return;
        }
    };
    let target = family.group();

    let announce = async {
        loop {
            let hashes = match swarms.upgrade() {
                Some(swarms) => announced(&swarms.lock().unwrap()),
                None => return,
            };
            // IPv4 leaves the choice of interface to the routing table
            let interfaces = match family {
                Family::V4 => vec![None],
                Family::V6 => join_v6(&socket).into_iter().map(Some).collect(),
            };
            for interface in interfaces {
                if let Some(index) = interface
                    && let Err(e) = socket2::SockRef::from(&socket).set_multicast_if_v6(index)
                {
                    debug!("LSD can't send on interface {index}: {e}");
                    continue;
                }
                for chunk in hashes.chunks(HASHES_PER_MESSAGE) {
                    let message = bt_search(target, tcp_port, chunk, &cookie);
                    if let Err(e) = socket.send_to(message.as_bytes(), target).await {
                        debug!("LSD announce to {target} failed: {e}");
                        break;
                    }
                }
            }
            let interval = settings.borrow().tuning.discovery.lsd_interval;
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = announce_now.notified() => {}
            }
        }
    };
    let listen = async {
        let mut buf = [0u8; 1500];
        loop {
            let (n, from) = match socket.recv_from(&mut buf).await {
                Ok(received) => received,
                Err(e) => {
                    debug!("LSD receive failed: {e}");
                    // an error that persists would otherwise spin this loop
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            let Some(search) = parse_bt_search(&buf[..n]) else {
                continue;
            };
            if search.cookie.as_deref() == Some(&cookie) {
                continue;
            }
            let Some(swarms) = swarms.upgrade() else { return };
            let peer = peer_at(from, search.port);
            let handles = searched(&swarms.lock().unwrap(), &search);
            for handle in handles {
                debug!("LSD: {peer} has one of our torrents");
                handle.peers_discovered(vec![peer], PeerSource::Lsd).await;
            }
        }
    };
    tokio::select! {
        _ = shutdown.cancelled() => {}
        _ = announce => {}
        _ = listen => {}
    }
}

/// The interfaces that carry the IPv6 group, by index, joining it on any that haven't yet.
/// Looked up afresh each round, since interfaces come and go; none at all (a host without
/// IPv6) leaves the IPv6 half idle.
fn join_v6(socket: &UdpSocket) -> Vec<u32> {
    let socket = socket2::SockRef::from(socket);
    netdev::get_interfaces()
        .into_iter()
        .filter(carries_v6_group)
        .map(|i| i.index)
        .filter(|&index| match socket.join_multicast_v6(&GROUP_V6, index) {
            Ok(()) => true,
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => true,
            Err(e) => {
                debug!("LSD can't join {GROUP_V6} on interface {index}: {e}");
                false
            }
        })
        .collect()
}

/// Whether the IPv6 group can be reached on `interface`: a LAN (not a tunnel, which is
/// what a VPN is) with an address beyond link-local, since the group's scope is wider than the
/// link and the system won't send to it from a link-local address.
fn carries_v6_group(interface: &netdev::Interface) -> bool {
    interface.is_up()
        && interface.is_multicast()
        && !interface.is_loopback()
        && !interface.is_point_to_point()
        && interface.ipv6.iter().any(|net| !net.addr().is_unicast_link_local())
}

/// Where the sender of a search takes connections: its address with the port it names. The
/// scope of a link-local IPv6 address stays, without which it can't be dialled.
fn peer_at(from: SocketAddr, port: u16) -> SocketAddr {
    let mut peer = from;
    peer.set_port(port);
    peer
}

/// What a swarm is to discovery: something that may or may not take part.
trait Discoverable: Clone {
    fn private(&self) -> bool;
}

impl Discoverable for TorrentSwarmHandle {
    fn private(&self) -> bool {
        self.private
    }
}

/// The torrents our announces name.
fn announced<S: Discoverable>(swarms: &HashMap<InfoHash, S>) -> Vec<InfoHash> {
    swarms
        .iter()
        .filter(|(_, swarm)| !swarm.private())
        .map(|(hash, _)| *hash)
        .collect()
}

/// The swarms `search` names that take its sender as a peer.
fn searched<S: Discoverable>(swarms: &HashMap<InfoHash, S>, search: &BtSearch) -> Vec<S> {
    search
        .info_hashes
        .iter()
        .filter_map(|hash| swarms.get(hash))
        .filter(|swarm| !swarm.private())
        .cloned()
        .collect()
}

/// A search for `hashes` to the group at `group`, which its `Host` header names.
fn bt_search(group: SocketAddr, tcp_port: u16, hashes: &[InfoHash], cookie: &str) -> String {
    let mut message = format!("BT-SEARCH * HTTP/1.1\r\nHost: {group}\r\nPort: {tcp_port}\r\n");
    for hash in hashes {
        message.push_str(&format!("Infohash: {}\r\n", hex::encode_upper(hash.as_bytes())));
    }
    message.push_str(&format!("cookie: {cookie}\r\n\r\n\r\n"));
    message
}

/// A socket for `family`'s LSD group that other clients on this host can share: every client
/// binds the same port. The IPv4 group is joined here; the IPv6 one per interface, as
/// they're found (see `join_v6`).
fn multicast_socket(family: Family) -> std::io::Result<UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let domain = match family {
        Family::V4 => Domain::IPV4,
        Family::V6 => Domain::IPV6,
    };
    let socket = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_address(true)?;
    #[cfg(unix)]
    socket.set_reuse_port(true)?;
    // BEP 14: link-local only
    match family {
        Family::V4 => {
            socket.bind(&SocketAddrV4::new(crate::defs::BIND_V4, PORT).into())?;
            socket.join_multicast_v4(&GROUP_V4, &Ipv4Addr::UNSPECIFIED)?;
            socket.set_multicast_ttl_v4(1)?;
            socket.set_multicast_loop_v4(true)?;
        }
        Family::V6 => {
            socket.set_only_v6(true)?;
            socket.bind(&SocketAddrV6::new(crate::defs::BIND_V6, PORT, 0, 0).into())?;
            socket.set_multicast_hops_v6(1)?;
            socket.set_multicast_loop_v6(true)?;
        }
    }
    socket.set_nonblocking(true)?;
    UdpSocket::from_std(socket.into())
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BtSearch {
    pub port: u16,
    pub info_hashes: Vec<InfoHash>,
    pub cookie: Option<String>,
}

/// Parses a `BT-SEARCH` message: HTTP-style headers, `Port` and one or more `Infohash`
/// (40 hex digits) lines required, `cookie` optional. Header names are case-insensitive.
pub(crate) fn parse_bt_search(bytes: &[u8]) -> Option<BtSearch> {
    let text = std::str::from_utf8(bytes).ok()?;
    let mut lines = text.split("\r\n");
    if !lines.next()?.starts_with("BT-SEARCH ") {
        return None;
    }
    let mut port = None;
    let mut info_hashes = vec![];
    let mut cookie = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        match name.trim().to_ascii_lowercase().as_str() {
            "port" => port = value.parse().ok().filter(|&port: &u16| port != 0),
            "infohash" => info_hashes.extend(decode_hex::<20>(value).map(InfoHash)),
            "cookie" => cookie = Some(value.to_string()),
            _ => {}
        }
    }
    if info_hashes.is_empty() {
        return None;
    }
    Some(BtSearch {
        port: port?,
        info_hashes,
        cookie,
    })
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn parses_a_search_and_rejects_other_things() {
        let msg = b"BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: 6881\r\nInfohash: 000102030405060708090A0B0C0D0E0F10111213\r\ncookie: deadbeef\r\n\r\n\r\n";
        let search = parse_bt_search(msg).unwrap();
        assert_eq!(search.port, 6881);
        assert_eq!(search.cookie.as_deref(), Some("deadbeef"));
        assert_eq!(
            search.info_hashes,
            vec![InfoHash::from_bytes(&(0u8..20).collect::<Vec<_>>())]
        );

        // BEP 14 allows several Infohash lines and lower-case hex; cookie is optional
        let two = b"BT-SEARCH * HTTP/1.1\r\nport: 1\r\ninfohash: 000102030405060708090a0b0c0d0e0f10111213\r\nInfohash: FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF\r\n\r\n";
        let search = parse_bt_search(two).unwrap();
        assert_eq!(search.info_hashes.len(), 2);
        assert_eq!(search.cookie, None);

        assert!(parse_bt_search(b"GET / HTTP/1.1\r\n\r\n").is_none());
        assert!(parse_bt_search(b"BT-SEARCH * HTTP/1.1\r\nInfohash: zz\r\n\r\n").is_none());
        assert!(
            parse_bt_search(b"BT-SEARCH * HTTP/1.1\r\nInfohash: 000102030405060708090A0B0C0D0E0F10111213\r\n\r\n")
                .is_none(),
            "no port"
        );
        assert!(
            parse_bt_search(
                b"BT-SEARCH * HTTP/1.1\r\nPort: 0\r\nInfohash: 000102030405060708090A0B0C0D0E0F10111213\r\n\r\n"
            )
            .is_none(),
            "port 0 is nowhere to dial"
        );
        assert!(parse_bt_search(&[0xff, 0xfe]).is_none());

        // 40 bytes, but 'é' is two of them: must be rejected, not sliced mid-character
        let multibyte = "BT-SEARCH * HTTP/1.1\r\nPort: 1\r\nInfohash: 0é102030405060708090A0B0C0D0E0F10111213\r\n\r\n";
        assert!(parse_bt_search(multibyte.as_bytes()).is_none());
        let signed = b"BT-SEARCH * HTTP/1.1\r\nPort: 1\r\nInfohash: +1+2030405060708090A0B0C0D0E0F1011121314\r\n\r\n";
        assert!(parse_bt_search(signed).is_none(), "not hex");
    }

    impl Discoverable for bool {
        fn private(&self) -> bool {
            *self
        }
    }

    /// BEP 27: a private torrent is neither named in our announces nor given the peers that
    /// others' announces name.
    #[test]
    fn private_torrents_take_no_part() {
        let (public, private) = (InfoHash::from_bytes(&[1; 20]), InfoHash::from_bytes(&[2; 20]));
        let swarms = HashMap::from([(public, false), (private, true)]);
        assert_eq!(announced(&swarms), [public]);
        let search = BtSearch {
            port: 6881,
            info_hashes: vec![public, private],
            cookie: None,
        };
        assert_eq!(searched(&swarms, &search), [false]);
    }

    /// Both families' searches parse back, each naming its own group as BEP 14 writes it.
    #[test]
    fn what_we_send_parses_back() {
        let hashes = [InfoHash::from_bytes(&[1u8; 20]), InfoHash::from_bytes(&[2u8; 20])];
        for (family, host) in [
            (Family::V4, "Host: 239.192.152.143:6771\r\n"),
            (Family::V6, "Host: [ff15::efc0:988f]:6771\r\n"),
        ] {
            let message = bt_search(family.group(), 6881, &hashes, "c0ffee");
            assert!(message.contains(host), "{message}");
            let search = parse_bt_search(message.as_bytes()).unwrap();
            assert_eq!(search.port, 6881);
            assert_eq!(search.info_hashes, hashes);
            assert_eq!(search.cookie.as_deref(), Some("c0ffee"));
        }
    }

    /// The IPv6 group goes out on LAN interfaces with a routable address: a host whose
    /// interfaces have only link-local ones (no IPv6 network) has none, nor do tunnels.
    #[test]
    fn the_ipv6_group_goes_out_on_lan_interfaces_with_a_routable_address() {
        use netdev::interface::flags::{IFF_LOOPBACK, IFF_MULTICAST, IFF_POINTOPOINT, IFF_UP};
        let interface = |flags: u32, addrs: &[&str]| netdev::Interface {
            flags,
            ipv6: addrs
                .iter()
                .map(|a| netdev::ipnet::Ipv6Net::new(a.parse().unwrap(), 64).unwrap())
                .collect(),
            ..netdev::Interface::dummy()
        };
        let lan = (IFF_UP | IFF_MULTICAST) as u32;
        assert!(carries_v6_group(&interface(lan, &["fe80::1", "2001:db8::1"])));
        assert!(carries_v6_group(&interface(lan, &["fd00::1"])), "a ULA");
        assert!(!carries_v6_group(&interface(lan, &["fe80::1"])), "link-local only");
        assert!(!carries_v6_group(&interface(lan, &[])));
        assert!(
            !carries_v6_group(&interface(IFF_UP as u32, &["2001:db8::1"])),
            "no multicast"
        );
        let tunnel = lan | IFF_POINTOPOINT as u32;
        assert!(!carries_v6_group(&interface(tunnel, &["2001:db8::1"])), "a VPN");
        let lo = lan | IFF_LOOPBACK as u32;
        assert!(!carries_v6_group(&interface(lo, &["::1"])));
    }

    /// A link-local sender is dialled on the interface its search came in on.
    #[test]
    fn a_link_local_peer_keeps_its_scope() {
        let from = SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 6771, 0, 4));
        assert_eq!(
            peer_at(from, 51413),
            SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 51413, 0, 4))
        );
        assert_eq!(
            peer_at("192.168.1.2:6771".parse().unwrap(), 51413),
            "192.168.1.2:51413".parse().unwrap()
        );
    }

    /// Two clients on one host find each other over the IPv6 group, on loopback (which
    /// carries multicast on macOS and Linux). A host without IPv6 on loopback skips this.
    #[tokio::test]
    async fn searches_cross_the_ipv6_group() {
        let Ok(a) = multicast_socket(Family::V6) else {
            return;
        };
        let b = multicast_socket(Family::V6).unwrap();
        let socket = socket2::SockRef::from(&a);
        let Some(lo) = netdev::get_interfaces()
            .into_iter()
            .find(|i| i.is_loopback() && i.is_multicast())
        else {
            return;
        };
        if socket.join_multicast_v6(&GROUP_V6, lo.index).is_err() {
            return;
        }
        socket2::SockRef::from(&b)
            .join_multicast_v6(&GROUP_V6, lo.index)
            .unwrap();
        socket.set_multicast_if_v6(lo.index).unwrap();
        let hashes = [InfoHash::from_bytes(&[7u8; 20])];
        let message = bt_search(Family::V6.group(), 51413, &hashes, "c0ffee");
        a.send_to(message.as_bytes(), Family::V6.group()).await.unwrap();
        let mut buf = [0; 1500];
        let (n, from) = tokio::time::timeout(Duration::from_secs(5), b.recv_from(&mut buf))
            .await
            .expect("nothing came over the group")
            .unwrap();
        assert_eq!(parse_bt_search(&buf[..n]).unwrap().info_hashes, hashes);
        assert!(from.is_ipv6());
    }
}
