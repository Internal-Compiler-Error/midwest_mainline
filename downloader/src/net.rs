//! Which network interface the client talks through. By default the system routes every
//! socket as it sees fit. With an interface chosen (`Settings::interface`, typically a VPN's),
//! every socket is bound to that device, so a packet either leaves through it or isn't sent:
//! when the interface goes away nothing falls back to another one.
//!
//! Everything that opens a socket does it through a [`Net`]. Sockets that live for one
//! exchange (a dial, a tracker announce, an HTTP request) fail while the interface is down and
//! are simply tried again later by whoever wanted them. The ones that live as long as the
//! client (the listeners, uTP, the DHT nodes, LSD) are bound to a device that may be gone for
//! good once it drops (a VPN's tunnel usually returns as a new device), so their owners watch
//! [`Net::changed`] and open them afresh.
//!
//! What this doesn't cover is name resolution: tracker and router host names go to the
//! system's resolver, which talks to whatever DNS server the system uses.

use serde::Serialize;
use socket2::{Domain, Protocol, SockRef, Socket, Type};
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::net::{TcpSocket, TcpStream, UdpSocket};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// How often the chosen interface is looked for. A tunnel coming back is noticed within this.
const POLL_EVERY: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Link {
    /// no interface chosen
    Any,
    /// `index` is the device's number, which is what changes when a tunnel is torn down and
    /// set up again under the same name
    Up {
        name: String,
        index: u32,
    },
    Down {
        name: String,
    },
}

/// The chosen interface for the user to see: `None` in `Session::status` when there is none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InterfaceStatus {
    pub name: String,
    pub up: bool,
}

/// One interface the user could choose.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InterfaceInfo {
    pub name: String,
    pub addresses: Vec<String>,
}

/// Which of the client's HTTP clients; each is built once per `Net`, bound to its interface.
#[derive(Clone, Copy)]
pub(crate) enum Http {
    Tracker,
    WebSeed,
}

impl std::fmt::Debug for Net {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.link().fmt(f)
    }
}

#[derive(Clone)]
pub struct Net {
    link: watch::Receiver<Link>,
    http: Arc<[OnceLock<reqwest::Client>; 2]>,
}

impl Net {
    /// No interface chosen: the system routes.
    pub fn any() -> Net {
        Net::of(watch::channel(Link::Any).1)
    }

    /// Everything through `name`, watched from the current tokio runtime until `shutdown`.
    pub fn on(name: String, shutdown: CancellationToken) -> Net {
        Net::watching(name, device_index, POLL_EVERY, shutdown)
    }

    /// `on` with the lookup and its pace given: `lookup` is the device's index while it's up.
    fn watching(
        name: String,
        lookup: impl Fn(&str) -> Option<u32> + Send + 'static,
        every: Duration,
        shutdown: CancellationToken,
    ) -> Net {
        let link_of = move |name: &str| match lookup(name) {
            Some(index) => Link::Up {
                name: name.to_string(),
                index,
            },
            None => Link::Down { name: name.to_string() },
        };
        let first = link_of(&name);
        match &first {
            Link::Down { .. } => warn!("interface {name} is down: nothing is sent until it's up"),
            _ => info!("all traffic goes through interface {name}"),
        }
        let (tx, rx) = watch::channel(first);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(every) => {}
                }
                let now = link_of(&name);
                tx.send_if_modified(|link| {
                    if *link == now {
                        return false;
                    }
                    match &now {
                        Link::Down { .. } => warn!("interface {name} went down: nothing is sent until it's back"),
                        _ => info!("interface {name} is up"),
                    }
                    *link = now;
                    true
                });
            }
        });
        Net::of(rx)
    }

    fn of(link: watch::Receiver<Link>) -> Net {
        Net {
            link,
            http: Arc::default(),
        }
    }

    pub fn link(&self) -> Link {
        self.link.borrow().clone()
    }

    pub fn status(&self) -> Option<InterfaceStatus> {
        match self.link() {
            Link::Any => None,
            Link::Up { name, .. } => Some(InterfaceStatus { name, up: true }),
            Link::Down { name } => Some(InterfaceStatus { name, up: false }),
        }
    }

    /// Resolves when the link is no longer what this handle last saw: the interface went
    /// down, came up, or came back as another device. Never, with no interface chosen.
    pub async fn changed(&mut self) {
        if self.link.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// An error while the chosen interface is down, for work that doesn't open its socket
    /// here (an HTTP request).
    pub fn require_up(&self) -> io::Result<()> {
        match &*self.link.borrow() {
            Link::Down { name } => Err(down(name)),
            _ => Ok(()),
        }
    }

    /// Ties a socket to the chosen interface; call it before the socket is used. With none
    /// chosen it does nothing, and while the interface is down it fails.
    pub fn bind_device(&self, socket: SockRef<'_>, v6: bool) -> io::Result<()> {
        match &*self.link.borrow() {
            Link::Any => Ok(()),
            Link::Down { name } => Err(down(name)),
            Link::Up { name, index } => bind_to(socket, name, *index, v6),
        }
    }

    /// A TCP connection to `addr` over the chosen interface.
    pub async fn connect(&self, addr: SocketAddr) -> io::Result<TcpStream> {
        let socket = match addr {
            SocketAddr::V4(_) => TcpSocket::new_v4()?,
            SocketAddr::V6(_) => TcpSocket::new_v6()?,
        };
        self.bind_device(SockRef::from(&socket), addr.is_ipv6())?;
        socket.connect(addr).await
    }

    /// A UDP socket at `addr` on the chosen interface; an IPv6 one is IPv6-only.
    pub fn udp(&self, addr: SocketAddr) -> io::Result<UdpSocket> {
        let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
        if addr.is_ipv6() {
            socket.set_only_v6(true)?;
        }
        socket.set_nonblocking(true)?;
        self.bind_device(SockRef::from(&socket), addr.is_ipv6())?;
        socket.bind(&addr.into())?;
        UdpSocket::from_std(socket.into())
    }

    /// The HTTP client for `which`, set up by `configure` the first time and then bound to
    /// the chosen interface. A request made while the interface is down fails to connect;
    /// `require_up` says so without trying.
    pub(crate) fn http(
        &self,
        which: Http,
        configure: impl FnOnce(reqwest::ClientBuilder) -> reqwest::ClientBuilder,
    ) -> reqwest::Client {
        self.http[which as usize]
            .get_or_init(|| {
                let builder = configure(reqwest::Client::builder());
                let builder = match self.link() {
                    Link::Any => builder,
                    Link::Up { name, .. } | Link::Down { name } => bind_http(builder, &name),
                };
                builder.build().expect("the HTTP client's configuration is static")
            })
            .clone()
    }
}

/// Keeps something that owns long-lived sockets running across changes of the link. `life`
/// opens them and runs until its token is cancelled, which happens when `stop` is or when the
/// link changes; in the second case it's started again against the new link. A life that ends
/// by itself says whether there's any point in another: `true` when it couldn't open its
/// sockets (the interface being down), which the next change may cure, `false` when whatever
/// it served is gone.
pub(crate) async fn supervise<Life>(
    mut net: Net,
    stop: CancellationToken,
    mut life: impl FnMut(CancellationToken) -> Life,
) where
    Life: Future<Output = bool>,
{
    loop {
        let token = stop.child_token();
        let restart = {
            let mut running = std::pin::pin!(life(token.clone()));
            tokio::select! {
                again = &mut running => {
                    if !again {
                        return;
                    }
                    false
                }
                _ = net.changed() => {
                    token.cancel();
                    running.await;
                    true
                }
            }
        };
        if stop.is_cancelled() {
            return;
        }
        if !restart {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = net.changed() => {}
            }
        }
    }
}

fn down(name: &str) -> io::Error {
    io::Error::new(io::ErrorKind::NetworkDown, format!("interface {name} is down"))
}

/// Whether this platform can tie a socket to a device at all; where it can't, choosing an
/// interface is refused rather than quietly ignored.
pub const SUPPORTED: bool = cfg!(any(target_vendor = "apple", target_os = "linux", target_os = "android"));

#[cfg(target_vendor = "apple")]
fn bind_to(socket: SockRef<'_>, _name: &str, index: u32, v6: bool) -> io::Result<()> {
    let index = std::num::NonZeroU32::new(index);
    if v6 {
        socket.bind_device_by_index_v6(index)
    } else {
        socket.bind_device_by_index_v4(index)
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn bind_to(socket: SockRef<'_>, name: &str, _index: u32, _v6: bool) -> io::Result<()> {
    socket.bind_device(Some(name.as_bytes()))
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
fn bind_to(_socket: SockRef<'_>, name: &str, _index: u32, _v6: bool) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        format!("binding to an interface ({name}) isn't supported on this platform"),
    ))
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
fn bind_http(builder: reqwest::ClientBuilder, name: &str) -> reqwest::ClientBuilder {
    builder.interface(name)
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
fn bind_http(builder: reqwest::ClientBuilder, _name: &str) -> reqwest::ClientBuilder {
    builder
}

/// The device's index while it's up and has an address, which is when it can carry traffic.
fn device_index(name: &str) -> Option<u32> {
    netdev::get_interfaces()
        .into_iter()
        .find(|interface| interface.name == name)
        .filter(|interface| interface.is_up() && !(interface.ipv4.is_empty() && interface.ipv6.is_empty()))
        .map(|interface| interface.index)
}

/// The interfaces that are up with an address, for the settings dialog to offer.
pub fn interfaces() -> Vec<InterfaceInfo> {
    let mut found: Vec<InterfaceInfo> = netdev::get_interfaces()
        .into_iter()
        .filter(|interface| interface.is_up())
        .map(|interface| InterfaceInfo {
            addresses: (interface.ipv4.iter().map(|net| net.addr().to_string()))
                .chain(interface.ipv6.iter().map(|net| net.addr().to_string()))
                .collect(),
            name: interface.name,
        })
        .filter(|interface| !interface.addresses.is_empty())
        .collect();
    found.sort_by(|a, b| a.name.cmp(&b.name));
    found
}

#[cfg(test)]
mod test {
    use super::*;
    use std::net::Ipv4Addr;
    use std::sync::Mutex;

    fn loopback() -> Net {
        let lo = netdev::get_interfaces()
            .into_iter()
            .find(|interface| interface.is_loopback())
            .expect("a loopback interface");
        Net::on(lo.name, CancellationToken::new())
    }

    #[tokio::test]
    async fn the_link_follows_the_interface_down_and_back_as_another_device() {
        let device = Arc::new(Mutex::new(Some(7)));
        let seen = device.clone();
        let mut net = Net::watching(
            "tun0".into(),
            move |_| *seen.lock().unwrap(),
            Duration::from_millis(5),
            CancellationToken::new(),
        );
        let up = |index| Link::Up {
            name: "tun0".into(),
            index,
        };
        assert_eq!(net.link(), up(7));
        assert_eq!(
            net.status(),
            Some(InterfaceStatus {
                name: "tun0".into(),
                up: true
            })
        );

        *device.lock().unwrap() = None;
        net.changed().await;
        assert_eq!(net.link(), Link::Down { name: "tun0".into() });
        assert_eq!(net.require_up().unwrap_err().kind(), io::ErrorKind::NetworkDown);
        assert!(net.udp((Ipv4Addr::LOCALHOST, 0).into()).is_err());
        assert!(net.connect((Ipv4Addr::LOCALHOST, 9).into()).await.is_err());

        *device.lock().unwrap() = Some(9);
        net.changed().await;
        assert_eq!(net.link(), up(9));
    }

    #[tokio::test]
    async fn long_lived_sockets_are_reopened_when_the_link_changes() {
        let device = Arc::new(Mutex::new(None));
        let seen = device.clone();
        let net = Net::watching(
            "tun0".into(),
            move |_| *seen.lock().unwrap(),
            Duration::from_millis(5),
            CancellationToken::new(),
        );
        let stop = CancellationToken::new();
        // each life reports the link it opened on, then lives until it's cancelled; one that
        // finds the interface down gives up, as a failed bind does
        let (lives, mut opened) = tokio::sync::mpsc::unbounded_channel();
        let supervisor = tokio::spawn(supervise(net.clone(), stop.clone(), move |life| {
            let (net, lives) = (net.clone(), lives.clone());
            async move {
                let link = net.link();
                let _ = lives.send(link.clone());
                if matches!(link, Link::Up { .. }) {
                    life.cancelled().await;
                }
                true
            }
        }));
        let up = |index| Link::Up {
            name: "tun0".into(),
            index,
        };
        let down = Link::Down { name: "tun0".into() };

        assert_eq!(opened.recv().await, Some(down.clone()));
        *device.lock().unwrap() = Some(3);
        assert_eq!(opened.recv().await, Some(up(3)));
        *device.lock().unwrap() = None;
        assert_eq!(opened.recv().await, Some(down));
        // back as another device
        *device.lock().unwrap() = Some(4);
        assert_eq!(opened.recv().await, Some(up(4)));

        stop.cancel();
        supervisor.await.unwrap();
        assert_eq!(opened.recv().await, None);
    }

    #[tokio::test]
    async fn no_interface_chosen_binds_nothing_and_never_changes() {
        let mut net = Net::any();
        assert_eq!(net.status(), None);
        net.require_up().unwrap();
        net.udp((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        let changed = tokio::time::timeout(Duration::from_millis(20), net.changed()).await;
        assert!(changed.is_err());
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux"))]
    #[tokio::test]
    async fn a_socket_on_the_loopback_interface_reaches_loopback_and_nothing_else() {
        let net = loopback();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        net.connect(listener.local_addr().unwrap()).await.unwrap();

        // TEST-NET-1 is routed out of the default interface, if at all; never out of loopback
        let outside = SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), 80));
        let dial = tokio::time::timeout(Duration::from_secs(2), net.connect(outside)).await;
        assert!(!matches!(dial, Ok(Ok(_))));

        // UDP has no connection to refuse: macOS fails the send, Linux takes the datagram
        // and drops it on the loopback device. What holds on both is that loopback works.
        let receiver = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let udp = net.udp((Ipv4Addr::UNSPECIFIED, 0).into()).unwrap();
        udp.send_to(b"x", receiver.local_addr().unwrap()).await.unwrap();
        let mut datagram = [0; 1];
        let received = tokio::time::timeout(Duration::from_secs(2), receiver.recv_from(&mut datagram)).await;
        assert!(matches!(received, Ok(Ok((1, _)))));
    }

    #[test]
    fn the_loopback_interface_is_offered() {
        assert!(
            interfaces()
                .iter()
                .any(|interface| interface.addresses.iter().any(|a| a == "127.0.0.1"))
        );
    }
}
