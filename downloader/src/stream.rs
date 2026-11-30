//! The byte stream under a peer connection, whichever transport carries it.
//!
//! Everything above the handshake (`Peer`, the codec, the metadata fetch) reads and writes a
//! `PeerStream` and never asks what's inside. Each transport (TCP, uTP, MSE over either) is
//! one variant, so adding one touches only the connect/accept paths.

use crate::config::{Encryption, Incoming, Outgoing};
use crate::defs::Identity;
use crate::events::DialFailure;
use crate::mse;
use crate::net::Net;
use crate::tuning::Connections;
use crate::wire::{HANDSHAKE_STR, Handshake, V2Support, read_handshake, read_handshake_body, shake_hands};
use librqbit_utp::{UtpSocketUdp, UtpStream};
use midwest_mainline::types::InfoHash;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

pub(crate) enum PeerStream {
    Tcp(TcpStream),
    Utp(UtpStream),
    Mse(Box<mse::MseStream<PeerStream>>),
}

impl PeerStream {
    /// What the connection's MSE exchange settled on, if it opened with one.
    pub fn mse(&self) -> Option<mse::Method> {
        match self {
            PeerStream::Mse(mse) => Some(mse.method()),
            _ => None,
        }
    }

    pub fn opening(&self) -> Opening {
        if self.mse().is_some() {
            Opening::Mse
        } else {
            Opening::Plaintext
        }
    }

    /// Whether the stream's bytes are RC4'd, which an MSE opening alone doesn't say.
    pub fn is_encrypted(&self) -> bool {
        self.mse() == Some(mse::Method::Rc4)
    }

    pub fn is_utp(&self) -> bool {
        match self {
            PeerStream::Tcp(_) => false,
            PeerStream::Utp(_) => true,
            PeerStream::Mse(enc) => enc.get_ref().is_utp(),
        }
    }
}

/// What's remembered about a peer from earlier (see `torrent_swarm::KnownPeer`), to skip
/// attempts that are known to fail.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DialHints {
    /// PEX flagged it uTP-capable: try uTP before TCP
    pub prefer_utp: bool,
    /// what it took when we last dialled it: an `Outgoing` that tries both starts there
    pub opening: Option<Opening>,
    /// BEP 55: a holepunch, where both ends send uTP at once to open their NATs; TCP can't
    pub utp_only: bool,
}

/// What a connection starts with: the BitTorrent handshake, or an MSE exchange with the
/// handshake behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Opening {
    Plaintext,
    Mse,
}

/// The opening to dial with and, for a policy that tries both, the one to dial again with if
/// the peer turns the first down. `worked` is what the peer took last time.
fn openings(policy: Outgoing, worked: Option<Opening>) -> (Opening, Option<Opening>) {
    use Opening::{Mse, Plaintext};
    match (policy, worked) {
        (Outgoing::Plaintext, _) => (Plaintext, None),
        (Outgoing::Mse, _) => (Mse, None),
        (Outgoing::PlaintextFirst, Some(Mse)) | (Outgoing::MseFirst, None | Some(Mse)) => (Mse, Some(Plaintext)),
        (Outgoing::PlaintextFirst | Outgoing::MseFirst, _) => (Plaintext, Some(Mse)),
    }
}

/// Whether a plaintext handshake failed by the peer closing the connection on it, which is
/// all a peer that requires MSE says.
fn hung_up(e: &io::Error) -> bool {
    use ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset, UnexpectedEof};
    matches!(
        e.kind(),
        UnexpectedEof | ConnectionReset | ConnectionAborted | BrokenPipe
    )
}

/// A dial that failed, and how far it had got.
#[derive(Debug)]
pub(crate) struct DialError {
    pub why: DialFailure,
    pub source: io::Error,
}

impl DialError {
    fn other(source: io::Error) -> Self {
        let why = DialFailure::Other;
        DialError { why, source }
    }

    /// A failure after the transport connected: whatever went wrong, the peer was there.
    pub(crate) fn turned_away(source: io::Error) -> Self {
        let why = DialFailure::TurnedAway;
        DialError { why, source }
    }
}

impl std::fmt::Display for DialError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.source.fmt(f)
    }
}

impl std::error::Error for DialError {}

/// Why a transport couldn't connect, as far as its error says.
fn unreached(e: &io::Error) -> DialFailure {
    match e.kind() {
        ErrorKind::ConnectionRefused => DialFailure::Refused,
        ErrorKind::TimedOut => DialFailure::NoAnswer,
        ErrorKind::NetworkUnreachable | ErrorKind::HostUnreachable | ErrorKind::AddrNotAvailable => {
            DialFailure::NoRoute
        }
        _ => DialFailure::Other,
    }
}

/// How a second connection to the same peer is made, when the first opening was turned down.
#[derive(Clone)]
enum Transport {
    Tcp,
    Utp(Arc<UtpSocketUdp>),
}

impl Transport {
    fn name(&self) -> &'static str {
        match self {
            Transport::Tcp => "tcp",
            Transport::Utp(_) => "utp",
        }
    }

    /// A connection to `addr`, if one comes up within `patience`.
    async fn dial(&self, addr: SocketAddr, net: &Net, patience: Duration) -> io::Result<PeerStream> {
        match self {
            Transport::Tcp => {
                let stream = tokio::time::timeout(patience, net.connect(addr))
                    .await
                    .map_err(|_| io::Error::new(ErrorKind::TimedOut, "connect timed out"))??;
                Ok(PeerStream::Tcp(stream))
            }
            Transport::Utp(utp) => {
                // librqbit-utp parents the connection's long-lived span on whatever span is
                // current when it connects, which would keep our dial's span open for as long as
                // the connection lasts; a root span of its own (always enabled, kept out of the
                // traces by its target) cuts that link
                let root = tracing::error_span!(target: "librqbit_utp", parent: None, "utp_connect", %addr);
                let connect = tracing::Instrument::instrument(utp.connect(addr), root);
                let stream = tokio::time::timeout(patience, connect)
                    .await
                    .map_err(|_| io::Error::new(ErrorKind::TimedOut, "uTP connect timed out"))?
                    .map_err(io::Error::other)?;
                Ok(PeerStream::Utp(stream))
            }
        }
    }
}

/// Opens a connection to `addr` and completes the BitTorrent handshake for `info_hash`.
/// With a uTP socket, TCP and uTP race happy-eyeballs style (see `race`): TCP gets a head
/// start, or uTP for a peer PEX flagged uTP-capable, and the first to connect is used. A peer
/// one transport reaches but that rejects the handshake isn't retried over the other: it's
/// reachable and just didn't want us.
/// The opening follows `our_id.encryption.outgoing`. One that tries both dials again over
/// the same transport when the peer turns the first opening down, since a connection is spent
/// once what went out on it wasn't what the peer takes; it starts with what the peer took last
/// time, if that's known. Turning an opening down means failing the MSE exchange, or hanging
/// up on a plaintext handshake, which a peer that is full or doesn't want us does as well, so
/// those get a second dial they'll refuse too. A peer that answered and then rejected us isn't
/// dialled again. `v2` is what the handshake
/// says about BEP 52; a hybrid's peer may answer with its v2 hash instead of `info_hash`.
/// Every peer we dial is dialled here, so this is where a blocked address is refused.
pub(crate) async fn connect(
    addr: SocketAddr,
    info_hash: &InfoHash,
    v2: V2Support,
    our_id: &Identity,
    utp: Option<&Arc<UtpSocketUdp>>,
    hints: DialHints,
) -> Result<(PeerStream, Handshake), DialError> {
    if our_id.blocklist.blocks(addr.ip()) {
        let blocked = io::Error::new(ErrorKind::PermissionDenied, "the address is blocked");
        return Err(DialError::other(blocked));
    }
    let tuning = our_id.tuning().connections;
    let (first, transport) = if hints.utp_only {
        let utp = utp.ok_or_else(|| DialError::other(io::Error::other("holepunch without a uTP socket")))?;
        let transport = Transport::Utp(utp.clone());
        let dialed = transport.dial(addr, &our_id.net, tuning.connect_timeout).await;
        let stream = dialed.map_err(|source| DialError {
            why: unreached(&source),
            source,
        })?;
        (stream, transport)
    } else {
        open_transport(addr, utp, hints.prefer_utp, &our_id.net, &tuning).await?
    };
    let (opening, fallback) = openings(our_id.encryption.outgoing, hints.opening);
    let methods = our_id.encryption.stream;
    // the `bool` of an error: the peer turned the opening down, and may take the other one
    let open = |mut stream: PeerStream, opening: Opening| async move {
        if opening == Opening::Mse {
            let mse = mse::initiate(stream, info_hash, methods).await.map_err(|e| (e, true))?;
            stream = PeerStream::Mse(Box::new(mse));
        }
        match shake_hands(&mut stream, info_hash, our_id, v2).await {
            Ok(handshake) => Ok((stream, handshake)),
            Err(e) => {
                let turned_down = opening == Opening::Plaintext && hung_up(&e);
                Err((e, turned_down))
            }
        }
    };
    match (open(first, opening).await, fallback) {
        (Ok(opened), _) => Ok(opened),
        (Err((e, true)), Some(fallback)) => {
            tracing::debug!("{addr} didn't take a {opening:?} opening ({e}); dialling again with {fallback:?}");
            // it answered a moment ago, so not answering now is still its doing
            let second = transport
                .dial(addr, &our_id.net, tuning.connect_timeout)
                .await
                .map_err(DialError::turned_away)?;
            open(second, fallback).await.map_err(|(e, _)| DialError::turned_away(e))
        }
        (Err((e, _)), _) => Err(DialError::turned_away(e)),
    }
}

/// A connection over whichever of TCP and uTP answers first, the one asked for given a head
/// start.
async fn open_transport(
    addr: SocketAddr,
    utp: Option<&Arc<UtpSocketUdp>>,
    utp_first: bool,
    net: &Net,
    tuning: &Connections,
) -> Result<(PeerStream, Transport), DialError> {
    let Some(utp) = utp else {
        let stream = Transport::Tcp
            .dial(addr, net, tuning.connect_timeout)
            .await
            .map_err(|e| DialError {
                why: unreached(&e),
                source: io::Error::other(format!("tcp: {e}")),
            })?;
        return Ok((stream, Transport::Tcp));
    };
    let utp = Transport::Utp(utp.clone());
    let (first, second) = if utp_first {
        (&utp, &Transport::Tcp)
    } else {
        (&Transport::Tcp, &utp)
    };
    race(addr, first, second, tuning, net).await
}

/// Happy eyeballs (RFC 8305) over two transports: `first` is dialled at once and `second`
/// after the happy eyeballs delay, or as soon as `first` fails. The first connection up wins and the other
/// dial is dropped mid-flight; the race is to connect rather than to handshake, so a peer both
/// reach never sees two of our handshakes and drops one as a duplicate. With both down, why is
/// what TCP's error says, or uTP's where TCP's says nothing: a refusal is the host answering,
/// which uTP's silence from the same address doesn't take back.
async fn race(
    addr: SocketAddr,
    first: &Transport,
    second: &Transport,
    tuning: &Connections,
    net: &Net,
) -> Result<(PeerStream, Transport), DialError> {
    let failed = |transport: &Transport, e: io::Error| (transport.clone(), e);
    let mut first_dial = pin!(first.dial(addr, net, tuning.connect_timeout));
    let early_failure = tokio::select! {
        result = &mut first_dial => match result {
            Ok(stream) => return Ok((stream, first.clone())),
            Err(e) => Some(failed(first, e)),
        },
        () = tokio::time::sleep(tuning.happy_eyeballs_delay) => None,
    };
    let mut second_dial = pin!(second.dial(addr, net, tuning.connect_timeout));
    let (failure, last, last_dial) = match early_failure {
        Some(failure) => (failure, second, second_dial),
        None => tokio::select! {
            result = &mut first_dial => match result {
                Ok(stream) => return Ok((stream, first.clone())),
                Err(e) => (failed(first, e), second, second_dial),
            },
            result = &mut second_dial => match result {
                Ok(stream) => return Ok((stream, second.clone())),
                Err(e) => (failed(second, e), first, first_dial),
            },
        },
    };
    match last_dial.await {
        Ok(stream) => Ok((stream, last.clone())),
        Err(e) => {
            let (early, late) = (failure, failed(last, e));
            let why = [&early, &late]
                .into_iter()
                .map(|(transport, e)| (matches!(transport, Transport::Utp(_)), unreached(e)))
                .filter(|&(_, why)| why != DialFailure::Other)
                .min_by_key(|&(utp, _)| utp)
                .map_or(DialFailure::Other, |(_, why)| why);
            let said = |(transport, e): &(Transport, io::Error)| format!("{}: {e}", transport.name());
            let source = io::Error::other(format!("{}; {}", said(&early), said(&late)));
            Err(DialError { why, source })
        }
    }
}

/// Reads an inbound connection's opening, which is either a plaintext BitTorrent handshake
/// or an MSE exchange (told apart by the first bytes) followed by the handshake inside it.
/// `served` lists the torrents an MSE peer may be after, looked up only when needed. Which
/// openings are taken is `policy.incoming`.
pub(crate) async fn accept(
    mut stream: PeerStream,
    policy: Encryption,
    served: impl FnOnce() -> Vec<InfoHash>,
) -> io::Result<(PeerStream, Handshake)> {
    let mut head = [0u8; HANDSHAKE_STR.len()];
    stream.read_exact(&mut head).await?;
    if head == *HANDSHAKE_STR {
        if policy.incoming == Incoming::Mse {
            return Err(io::Error::other("plaintext handshake refused: MSE is required"));
        }
        let handshake = read_handshake_body(&mut stream).await?;
        return Ok((stream, handshake));
    }
    if policy.incoming == Incoming::Plaintext {
        return Err(io::Error::other("not a BitTorrent handshake, and MSE isn't taken"));
    }
    let (mse, _) = mse::respond(stream, &head, &served(), policy.stream).await?;
    let mut stream = PeerStream::Mse(Box::new(mse));
    let handshake = read_handshake(&mut stream).await?;
    Ok((stream, handshake))
}

impl AsyncRead for PeerStream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            PeerStream::Tcp(tcp) => Pin::new(tcp).poll_read(cx, buf),
            PeerStream::Utp(utp) => Pin::new(utp).poll_read(cx, buf),
            PeerStream::Mse(enc) => Pin::new(enc.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PeerStream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            PeerStream::Tcp(tcp) => Pin::new(tcp).poll_write(cx, buf),
            PeerStream::Utp(utp) => Pin::new(utp).poll_write(cx, buf),
            PeerStream::Mse(enc) => Pin::new(enc.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            PeerStream::Tcp(tcp) => Pin::new(tcp).poll_write_vectored(cx, bufs),
            PeerStream::Utp(utp) => Pin::new(utp).poll_write_vectored(cx, bufs),
            PeerStream::Mse(enc) => Pin::new(enc.as_mut()).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            PeerStream::Tcp(tcp) => tcp.is_write_vectored(),
            PeerStream::Utp(utp) => utp.is_write_vectored(),
            PeerStream::Mse(enc) => enc.is_write_vectored(),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            PeerStream::Tcp(tcp) => Pin::new(tcp).poll_flush(cx),
            // librqbit-utp's flush waits until the remote has ACKed everything written, a
            // round trip per message. Its dispatcher sends what's been written without one, the
            // way the kernel does for TCP, whose flush is likewise a no-op. `Framed::send` flushes
            // after every message, and the swarm loop awaits each send inline, so the real flush
            // would let one uTP peer's round trip hold up every peer of the torrent.
            PeerStream::Utp(_) => Poll::Ready(Ok(())),
            PeerStream::Mse(enc) => Pin::new(enc.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            PeerStream::Tcp(tcp) => Pin::new(tcp).poll_shutdown(cx),
            PeerStream::Utp(utp) => Pin::new(utp).poll_shutdown(cx),
            PeerStream::Mse(enc) => Pin::new(enc.as_mut()).poll_shutdown(cx),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::config::Methods;
    use crate::mse::Method;
    use crate::wire::send_handshake;
    use std::net::Ipv4Addr;
    use tokio::net::TcpListener;

    const OFF: Encryption = Encryption::plaintext();
    const REQUIRE: Encryption = Encryption::rc4_only();
    /// what the fallback to plaintext and MSE over uTP are tested with
    const MSE_FIRST: Encryption = Encryption {
        outgoing: Outgoing::MseFirst,
        incoming: Incoming::Either,
        stream: Methods::PreferPlaintext,
    };

    fn identity(peer_id: u8, encryption: Encryption) -> Identity {
        Identity {
            peer_id: [peer_id; 20],
            serving: (Ipv4Addr::LOCALHOST, 0).into(),
            dht: false,
            encryption,
            client: crate::config::ClientId::ours(),
            net: Net::any(),
            blocklist: Default::default(),
            settings: crate::bt_client::default_settings(),
        }
    }

    /// A listener that finishes `accepts` openings under `policy`, replying to each handshake
    /// it gets, and reports what each connection's MSE exchange settled on (`None`: there was
    /// none, or the opening failed).
    async fn listener(
        policy: Encryption,
        hash: InfoHash,
        accepts: usize,
    ) -> (SocketAddr, tokio::task::JoinHandle<Vec<Option<Method>>>) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut outcomes = vec![];
            while outcomes.len() < accepts {
                let (tcp, _) = listener.accept().await.unwrap();
                match accept(PeerStream::Tcp(tcp), policy, || vec![hash]).await {
                    Ok((mut stream, handshake)) => {
                        assert_eq!(handshake.info_hash, hash);
                        send_handshake(&mut stream, &hash, &identity(2, policy), V2Support::None)
                            .await
                            .unwrap();
                        outcomes.push(stream.mse());
                    }
                    Err(_) => outcomes.push(None),
                }
            }
            outcomes
        });
        (addr, task)
    }

    /// Whoever asks to dial a blocked address, nothing is sent to it, in either of its forms.
    #[tokio::test]
    async fn a_blocked_address_is_not_dialled() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mapped = SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), addr.port());
        let ranges = crate::blocklist::parse("127.0.0.0/8\n").ranges;
        let us = Identity {
            blocklist: crate::blocklist::Blocklist::of(ranges),
            settings: crate::bt_client::default_settings(),
            ..identity(1, OFF)
        };
        for addr in [addr, mapped] {
            let dialed = connect(
                addr,
                &InfoHash::from_bytes(&[7; 20]),
                V2Support::None,
                &us,
                None,
                DialHints::default(),
            )
            .await;
            assert_eq!(dialed.err().map(|e| e.source.kind()), Some(ErrorKind::PermissionDenied));
        }
        let accepted = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
        assert!(accepted.is_err(), "the address was dialled");
    }

    /// Every way of dialling against every way of accepting: which opening the connection
    /// ends up with, if any, and how many connections it took to get there.
    #[tokio::test]
    async fn each_outgoing_policy_meets_each_incoming_one() {
        use Opening::{Mse, Plaintext};
        let hash = InfoHash::from_bytes(&[5; 20]);
        for (outgoing, incoming, opening, dials) in [
            (Outgoing::Plaintext, Incoming::Plaintext, Some(Plaintext), 1),
            (Outgoing::Plaintext, Incoming::Either, Some(Plaintext), 1),
            (Outgoing::Plaintext, Incoming::Mse, None, 1),
            (Outgoing::PlaintextFirst, Incoming::Plaintext, Some(Plaintext), 1),
            (Outgoing::PlaintextFirst, Incoming::Either, Some(Plaintext), 1),
            (Outgoing::PlaintextFirst, Incoming::Mse, Some(Mse), 2),
            (Outgoing::MseFirst, Incoming::Plaintext, Some(Plaintext), 2),
            (Outgoing::MseFirst, Incoming::Either, Some(Mse), 1),
            (Outgoing::MseFirst, Incoming::Mse, Some(Mse), 1),
            (Outgoing::Mse, Incoming::Plaintext, None, 1),
            (Outgoing::Mse, Incoming::Either, Some(Mse), 1),
            (Outgoing::Mse, Incoming::Mse, Some(Mse), 1),
        ] {
            let case = format!("{outgoing:?} dialling {incoming:?}");
            let accepting = Encryption {
                incoming,
                ..Default::default()
            };
            let dialling = Encryption {
                outgoing,
                ..Default::default()
            };
            let (addr, task) = listener(accepting, hash, dials).await;
            let connected = connect(
                addr,
                &hash,
                V2Support::None,
                &identity(1, dialling),
                None,
                DialHints::default(),
            )
            .await;
            assert_eq!(connected.ok().map(|(stream, _)| stream.opening()), opening, "{case}");
            let accepted = task.await.unwrap();
            assert_eq!(accepted.len(), dials, "{case}");
            let method = (opening == Some(Mse)).then_some(Method::Plaintext);
            assert_eq!(accepted.last(), Some(&method), "{case}");
        }
    }

    /// What the stream is left in is the accepting side's pick from what both take.
    #[tokio::test]
    async fn the_accepting_side_picks_the_method() {
        use Methods::{PreferPlaintext, PreferRc4, Rc4};
        let hash = InfoHash::from_bytes(&[5; 20]);
        for (dialling, accepting, method) in [
            (PreferPlaintext, PreferPlaintext, Method::Plaintext),
            (PreferPlaintext, PreferRc4, Method::Rc4),
            (PreferRc4, PreferPlaintext, Method::Plaintext),
            (Rc4, PreferPlaintext, Method::Rc4),
            (PreferPlaintext, Rc4, Method::Rc4),
        ] {
            let policy = |stream| Encryption { stream, ..MSE_FIRST };
            let (addr, task) = listener(policy(accepting), hash, 1).await;
            let (stream, handshake) = connect(
                addr,
                &hash,
                V2Support::None,
                &identity(1, policy(dialling)),
                None,
                DialHints::default(),
            )
            .await
            .unwrap();
            assert_eq!(stream.mse(), Some(method), "{dialling:?} dialling {accepting:?}");
            assert_eq!(stream.is_encrypted(), method == Method::Rc4);
            assert_eq!(handshake.peer_id, [2; 20]);
            assert_eq!(task.await.unwrap(), [Some(method)]);
        }
    }

    /// A peer remembered as taking MSE is dialled with it straight away, where the policy
    /// would have started in plaintext.
    #[tokio::test]
    async fn a_remembered_opening_is_dialled_first() {
        let hash = InfoHash::from_bytes(&[5; 20]);
        let (addr, task) = listener(Encryption::default(), hash, 1).await;
        let hints = DialHints {
            opening: Some(Opening::Mse),
            ..Default::default()
        };
        let (stream, _) = connect(
            addr,
            &hash,
            V2Support::None,
            &identity(1, Encryption::default()),
            None,
            hints,
        )
        .await
        .unwrap();
        assert_eq!(stream.opening(), Opening::Mse);
        assert_eq!(task.await.unwrap(), [Some(Method::Plaintext)]);
    }

    /// A peer with encryption off drops our encrypted opening; `Prefer` comes back in
    /// plaintext on a second connection and that one succeeds.
    #[tokio::test]
    async fn prefer_falls_back_to_plaintext() {
        let hash = InfoHash::from_bytes(&[6; 20]);
        let (addr, task) = listener(OFF, hash, 2).await;
        let (stream, _) = connect(
            addr,
            &hash,
            V2Support::None,
            &identity(1, MSE_FIRST),
            None,
            DialHints::default(),
        )
        .await
        .unwrap();
        assert_eq!(stream.mse(), None);
        assert_eq!(
            task.await.unwrap(),
            [None, None],
            "one refused opening, then a plaintext one"
        );
    }

    #[tokio::test]
    async fn require_refuses_plaintext_both_ways() {
        let hash = InfoHash::from_bytes(&[7; 20]);
        let (addr, task) = listener(REQUIRE, hash, 1).await;
        assert!(
            connect(
                addr,
                &hash,
                V2Support::None,
                &identity(1, OFF),
                None,
                DialHints::default()
            )
            .await
            .is_err()
        );
        assert_eq!(task.await.unwrap(), [None]);

        let (addr, task) = listener(OFF, hash, 1).await;
        assert!(
            connect(
                addr,
                &hash,
                V2Support::None,
                &identity(1, REQUIRE),
                None,
                DialHints::default()
            )
            .await
            .is_err()
        );
        assert_eq!(task.await.unwrap(), [None]);
    }

    /// A peer that completes the MSE exchange and then names another torrent in its handshake
    /// has answered; dialling it again in plaintext would only get the same answer.
    #[tokio::test]
    async fn a_handshake_refused_after_encryption_is_not_retried() {
        let hash = InfoHash::from_bytes(&[9; 20]);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let (mut stream, _) = accept(PeerStream::Tcp(tcp), MSE_FIRST, || vec![hash]).await.unwrap();
            let other = InfoHash::from_bytes(&[10; 20]);
            send_handshake(&mut stream, &other, &identity(2, MSE_FIRST), V2Support::None)
                .await
                .unwrap();
            tokio::time::timeout(std::time::Duration::from_millis(300), listener.accept())
                .await
                .is_err()
        });
        assert!(
            connect(
                addr,
                &hash,
                V2Support::None,
                &identity(1, MSE_FIRST),
                None,
                DialHints::default()
            )
            .await
            .is_err()
        );
        assert!(task.await.unwrap(), "no second connection");
    }

    /// A port with a uTP socket and no TCP listener refuses TCP at once; the dial goes over
    /// uTP, with MSE on top when the policy wants it.
    #[tokio::test]
    async fn utp_is_tried_when_tcp_is_refused() {
        for policy in [OFF, MSE_FIRST] {
            let hash = InfoHash::from_bytes(&[8; 20]);
            let server = UtpSocketUdp::new_udp((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
            let client = UtpSocketUdp::new_udp((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
            let addr = server.bind_addr();
            let acceptor = tokio::spawn(async move {
                let stream = server.accept().await.unwrap();
                let (mut stream, handshake) = accept(PeerStream::Utp(stream), policy, || vec![hash]).await.unwrap();
                assert_eq!(handshake.info_hash, hash);
                send_handshake(&mut stream, &hash, &identity(2, policy), V2Support::None)
                    .await
                    .unwrap();
                (stream.is_utp(), stream.mse())
            });
            let (stream, _) = connect(
                addr,
                &hash,
                V2Support::None,
                &identity(1, policy),
                Some(&client),
                DialHints::default(),
            )
            .await
            .unwrap();
            let expected = (true, (policy == MSE_FIRST).then_some(Method::Plaintext));
            assert_eq!((stream.is_utp(), stream.mse()), expected);
            assert_eq!(acceptor.await.unwrap(), expected);
        }
    }

    /// A burst of small messages over uTP goes out at once. `Framed::send` flushes after each
    /// one, and were flush to wait for the remote's ACK (as librqbit-utp's own does), every
    /// message would cost a round trip plus the receiver's delayed-ACK timer: seconds for
    /// this burst instead of milliseconds.
    #[tokio::test]
    async fn small_messages_over_utp_do_not_wait_for_acks() {
        use crate::wire::{BlockRef, BtCodec, BtMessage};
        use futures::{SinkExt, StreamExt};
        use tokio_util::codec::Framed;

        const BURST: u32 = 200;
        let server = UtpSocketUdp::new_udp((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
        let client = UtpSocketUdp::new_udp((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
        let addr = server.bind_addr();
        let receiver = tokio::spawn(async move {
            let mut framed = Framed::new(PeerStream::Utp(server.accept().await.unwrap()), BtCodec);
            let mut got = 0;
            while got < BURST {
                match framed.next().await.unwrap().unwrap() {
                    BtMessage::Request(req) => {
                        assert_eq!(req.begin, got * 16384);
                        got += 1;
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
        });
        let mut framed = Framed::new(PeerStream::Utp(client.connect(addr).await.unwrap()), BtCodec);
        let started = std::time::Instant::now();
        for i in 0..BURST {
            framed
                .send(BtMessage::Request(BlockRef {
                    index: 0,
                    begin: i * 16384,
                    length: 16384,
                }))
                .await
                .unwrap();
        }
        let sent_in = started.elapsed();
        tokio::time::timeout(std::time::Duration::from_secs(5), receiver)
            .await
            .expect("the burst arrives")
            .unwrap();
        assert!(
            sent_in < std::time::Duration::from_secs(1),
            "{BURST} requests took {sent_in:?} to send"
        );
    }

    /// With TCP and uTP both listening on the port, the hints decide: uTP first, and no
    /// encrypted opening for a peer remembered as refusing one, even under `Prefer`.
    #[tokio::test]
    async fn hints_pick_utp_first_and_skip_the_encrypted_opening() {
        let hash = InfoHash::from_bytes(&[11; 20]);
        // the UDP port is whichever was free, and its TCP twin may be another test's
        let (server, addr, tcp) = loop {
            let server = UtpSocketUdp::new_udp((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
            let addr = server.bind_addr();
            match TcpListener::bind(addr).await {
                Ok(tcp) => break (server, addr, tcp),
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {}
                Err(e) => panic!("{e}"),
            }
        };
        let client = UtpSocketUdp::new_udp((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
        let acceptor = tokio::spawn(async move {
            let stream = server.accept().await.unwrap();
            let (mut stream, _) = accept(PeerStream::Utp(stream), MSE_FIRST, || vec![hash]).await.unwrap();
            send_handshake(&mut stream, &hash, &identity(2, MSE_FIRST), V2Support::None)
                .await
                .unwrap();
            stream.mse()
        });
        let hints = DialHints {
            prefer_utp: true,
            opening: Some(Opening::Plaintext),
            ..Default::default()
        };
        let (stream, _) = connect(
            addr,
            &hash,
            V2Support::None,
            &identity(1, MSE_FIRST),
            Some(&client),
            hints,
        )
        .await
        .unwrap();
        assert!(stream.is_utp() && stream.mse().is_none());
        assert_eq!(acceptor.await.unwrap(), None);
        drop(tcp);
    }

    /// A peer that answers TCP within the head start is reached over TCP alone: uTP is never
    /// dialled, so the peer doesn't see a second connection from us.
    #[tokio::test]
    async fn tcp_that_connects_within_the_head_start_wins_alone() {
        let hash = InfoHash::from_bytes(&[12; 20]);
        let (addr, task) = listener(OFF, hash, 1).await;
        let server = UtpSocketUdp::new_udp(addr).await.unwrap();
        let client = UtpSocketUdp::new_udp((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
        let (stream, _) = connect(
            addr,
            &hash,
            V2Support::None,
            &identity(1, OFF),
            Some(&client),
            DialHints::default(),
        )
        .await
        .unwrap();
        assert!(!stream.is_utp());
        assert_eq!(task.await.unwrap(), [None]);
        let utp_accept = tokio::time::timeout(Duration::from_millis(500), server.accept()).await;
        assert!(utp_accept.is_err(), "no uTP connection");
    }

    /// A peer PEX flagged uTP-capable that doesn't answer uTP gets TCP after the head start,
    /// not after uTP's whole connect timeout.
    #[tokio::test]
    async fn tcp_takes_over_when_preferred_utp_does_not_answer() {
        let hash = InfoHash::from_bytes(&[13; 20]);
        let (addr, task) = listener(OFF, hash, 1).await;
        let client = UtpSocketUdp::new_udp((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
        let hints = DialHints {
            prefer_utp: true,
            opening: None,
            ..Default::default()
        };
        let started = tokio::time::Instant::now();
        let (stream, _) = connect(addr, &hash, V2Support::None, &identity(1, OFF), Some(&client), hints)
            .await
            .unwrap();
        let took = started.elapsed();
        assert!(!stream.is_utp());
        assert!(
            took >= Connections::default().happy_eyeballs_delay && took < Connections::default().connect_timeout / 2,
            "connected in {took:?}"
        );
        assert_eq!(task.await.unwrap(), [None]);
    }

    /// The losing dial is dropped mid-flight, and with both down the error names both.
    #[tokio::test]
    async fn a_failed_race_reports_both_transports() {
        let free = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = free.local_addr().unwrap();
        drop(free);
        let client = UtpSocketUdp::new_udp((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
        let utp = Transport::Utp(client);
        let patient = Connections {
            happy_eyeballs_delay: Duration::from_secs(60),
            ..Default::default()
        };
        let err = race(addr, &Transport::Tcp, &utp, &patient, &Net::any())
            .await
            .err()
            .unwrap();
        assert_eq!(err.why, DialFailure::Refused, "TCP's refusal is why");
        let err = err.to_string();
        assert!(err.starts_with("tcp: ") && err.contains("; utp: "), "{err}");
    }
}
