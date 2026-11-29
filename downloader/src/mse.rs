//! Message Stream Encryption, the "protocol encryption" every mainstream client speaks.
//!
//! Obfuscation, not security: a 768-bit Diffie-Hellman exchange derives RC4 keys, and the
//! torrent's info hash is what ties the keys to a torrent so a responder serving several can
//! tell which one is meant. It hides the BitTorrent protocol from shallow packet inspection
//! and nothing more.
//!
//! The exchange ends by agreeing on a `Method` for the rest of the stream. RC4 costs a core
//! about 350 MiB/s of it, and no implementation does much better, so the spec's other method,
//! "plaintext after the key exchange", is taken too: the exchange is disguised and the
//! BitTorrent handshake and everything after it are not. Which of the two a side offers and
//! selects is `config::Methods`; why the default leans to plaintext is on `config::Encryption`.
//!
//! Spec: <https://wiki.vuze.com/w/Message_Stream_Encryption>.

use crate::config::Methods;
use midwest_mainline::types::InfoHash;
use num_bigint::BigUint;
use sha1::{Digest, Sha1};
use std::io;
use std::pin::Pin;
use std::sync::LazyLock;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio_util::bytes::{Buf, Bytes};

const PRIME_HEX: &str = "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563";
static PRIME: LazyLock<BigUint> = LazyLock::new(|| BigUint::parse_bytes(PRIME_HEX.as_bytes(), 16).unwrap());
const GENERATOR: u32 = 2;
/// public keys and the shared secret are 768-bit numbers, sent big-endian
const KEY_LEN: usize = 96;
/// each side pads its public key with up to this many random bytes, so the other has to hunt
/// for the next fixed-length field
const MAX_PAD: usize = 512;
/// the "verification constant": 8 zero bytes, sent encrypted, that prove the keys agree
const VC: [u8; 8] = [0; 8];
const CRYPTO_PLAINTEXT: u32 = 0x01;
const CRYPTO_RC4: u32 = 0x02;
/// the spec discards this much RC4 output before use, to dodge the cipher's weak start
const RC4_DISCARD: usize = 1024;

/// RC4, straight from the textbook. Nobody should use it for secrecy; MSE's goal is only to
/// not look like BitTorrent.
#[derive(Clone)]
struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    fn new(key: &[u8]) -> Self {
        let mut s = [0u8; 256];
        for (i, v) in s.iter_mut().enumerate() {
            *v = i as u8;
        }
        let mut j: u8 = 0;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        Self { s, i: 0, j: 0 }
    }

    fn discarding(key: &[u8]) -> Self {
        let mut rc4 = Self::new(key);
        rc4.apply(&mut [0u8; RC4_DISCARD]);
        rc4
    }

    /// Encrypts or decrypts `data` in place (the two are the same operation).
    fn apply(&mut self, data: &mut [u8]) {
        let (s, mut i, mut j) = (&mut self.s, self.i, self.j);
        for byte in data {
            i = i.wrapping_add(1);
            let si = s[i as usize];
            j = j.wrapping_add(si);
            let sj = s[j as usize];
            s[i as usize] = sj;
            s[j as usize] = si;
            *byte ^= s[si.wrapping_add(sj) as usize];
        }
        (self.i, self.j) = (i, j);
    }
}

fn sha1(parts: &[&[u8]]) -> [u8; 20] {
    let mut hasher = Sha1::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

fn xor(a: [u8; 20], b: [u8; 20]) -> [u8; 20] {
    std::array::from_fn(|i| a[i] ^ b[i])
}

struct KeyPair {
    private: BigUint,
    public: [u8; KEY_LEN],
}

fn keypair() -> KeyPair {
    // the spec recommends 160 bits of private key: the group's strength doesn't justify more
    let mut seed = [0u8; 20];
    rand::fill(&mut seed);
    let private = BigUint::from_bytes_be(&seed);
    let public = fixed_width(BigUint::from(GENERATOR).modpow(&private, &PRIME));
    KeyPair { private, public }
}

fn shared_secret(ours: &KeyPair, theirs: &[u8; KEY_LEN]) -> [u8; KEY_LEN] {
    fixed_width(BigUint::from_bytes_be(theirs).modpow(&ours.private, &PRIME))
}

/// `to_bytes_be` drops leading zeros; the wire wants exactly 96 bytes.
fn fixed_width(n: BigUint) -> [u8; KEY_LEN] {
    let bytes = n.to_bytes_be();
    let mut out = [0u8; KEY_LEN];
    out[KEY_LEN - bytes.len()..].copy_from_slice(&bytes);
    out
}

fn random_pad() -> Vec<u8> {
    let mut pad = vec![0u8; rand::random_range(0..=MAX_PAD)];
    rand::fill(&mut pad[..]);
    pad
}

/// PadC and PadD may be at most `MAX_PAD` long; a longer one is a peer making us read more
/// than the spec allows.
fn pad_len(bytes: &[u8]) -> io::Result<usize> {
    let len = u16_of(bytes);
    if len > MAX_PAD {
        return Err(err("padding longer than 512 bytes"));
    }
    Ok(len)
}

fn err(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_owned())
}

/// Appends whatever `stream` has next to `buf`; the peer hanging up is an error, since the
/// handshake isn't done.
async fn read_more<S: AsyncRead + Unpin>(stream: &mut S, buf: &mut Vec<u8>) -> io::Result<()> {
    let mut chunk = [0u8; 1024];
    let n = stream.read(&mut chunk).await?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "peer hung up mid-handshake",
        ));
    }
    buf.extend_from_slice(&chunk[..n]);
    Ok(())
}

/// Reads from `stream` until `needle` shows up, tolerating up to `max_before` bytes of
/// padding in front of it. Returns whatever was read past the needle.
async fn skip_to<S: AsyncRead + Unpin>(stream: &mut S, needle: &[u8], max_before: usize) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    loop {
        if let Some(at) = buf.windows(needle.len()).position(|w| w == needle) {
            return Ok(buf.split_off(at + needle.len()));
        }
        if buf.len() >= max_before + needle.len() {
            return Err(err("no sync marker within the allowed padding"));
        }
        read_more(stream, &mut buf).await?;
    }
}

/// The next `n` bytes of the handshake: from `ahead` (what an earlier read pulled in past
/// its own field) first, then the stream. Decrypted with `cipher` if there is one.
async fn take<S: AsyncRead + Unpin>(
    stream: &mut S,
    ahead: &mut Vec<u8>,
    cipher: Option<&mut Rc4>,
    n: usize,
) -> io::Result<Vec<u8>> {
    while ahead.len() < n {
        read_more(stream, ahead).await?;
    }
    let rest = ahead.split_off(n);
    let mut field = std::mem::replace(ahead, rest);
    if let Some(cipher) = cipher {
        cipher.apply(&mut field);
    }
    Ok(field)
}

fn u16_of(bytes: &[u8]) -> usize {
    u16::from_be_bytes([bytes[0], bytes[1]]) as usize
}

/// What the exchange settles on for everything after itself. The exchange's own fields are
/// RC4'd either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Method {
    /// the stream continues in the clear: only the opening is disguised, and nothing is paid
    /// per byte
    Plaintext,
    Rc4,
}

impl Method {
    fn bit(self) -> u32 {
        match self {
            Method::Plaintext => CRYPTO_PLAINTEXT,
            Method::Rc4 => CRYPTO_RC4,
        }
    }

    /// The bits `methods` puts in `crypto_provide`, and takes from a peer's.
    fn offered(methods: Methods) -> u32 {
        match methods {
            Methods::Plaintext => CRYPTO_PLAINTEXT,
            Methods::Rc4 => CRYPTO_RC4,
            Methods::PreferPlaintext | Methods::PreferRc4 => CRYPTO_PLAINTEXT | CRYPTO_RC4,
        }
    }

    /// The initiator's reading of `crypto_select`: exactly one method, and one it offered. A
    /// peer answering with anything else could otherwise talk us out of RC4.
    fn selected(select: u32, methods: Methods) -> io::Result<Self> {
        let method = match select {
            CRYPTO_PLAINTEXT => Method::Plaintext,
            CRYPTO_RC4 => Method::Rc4,
            _ => return Err(err("peer selected no single method")),
        };
        if Self::offered(methods) & select == 0 {
            return Err(err("peer selected a method we didn't offer"));
        }
        Ok(method)
    }

    /// The responder's pick from `crypto_provide`: what both sides take, and of two, ours.
    fn choose(provide: u32, methods: Methods) -> io::Result<Self> {
        match Self::offered(methods) & provide {
            CRYPTO_PLAINTEXT => Ok(Method::Plaintext),
            CRYPTO_RC4 => Ok(Method::Rc4),
            0 => Err(err("peer offers no method we take")),
            _ if methods == Methods::PreferRc4 => Ok(Method::Rc4),
            _ => Ok(Method::Plaintext),
        }
    }
}

struct Ciphers {
    rx: Rc4,
    tx: Rc4,
}

/// A stream that opened with an MSE exchange. With `Method::Rc4` its bytes are RC4'd both
/// ways; with `Method::Plaintext` it only hands out `leftover` and is the inner stream after.
pub(crate) struct MseStream<S> {
    inner: S,
    ciphers: Option<Ciphers>,
    /// plaintext that arrived in the same read as the handshake's last field, handed out
    /// before anything more is read from `inner`
    leftover: Bytes,
    /// ciphertext accepted by `poll_write` and not yet written out. Bytes are encrypted
    /// exactly once, when accepted; a short write must not run them through the cipher
    /// again or the keystreams desynchronise
    pending: Vec<u8>,
    written: usize,
}

impl<S: AsyncRead + AsyncWrite + Unpin> MseStream<S> {
    fn new(inner: S, method: Method, rx: Rc4, tx: Rc4, leftover: Bytes) -> Self {
        Self {
            inner,
            ciphers: (method == Method::Rc4).then_some(Ciphers { rx, tx }),
            leftover,
            pending: Vec::new(),
            written: 0,
        }
    }

    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    pub fn method(&self) -> Method {
        if self.ciphers.is_some() {
            Method::Rc4
        } else {
            Method::Plaintext
        }
    }

    fn drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.written < self.pending.len() {
            let n = ready!(Pin::new(&mut self.inner).poll_write(cx, &self.pending[self.written..]))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.written += n;
        }
        self.pending.clear();
        self.written = 0;
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for MseStream<S> {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !this.leftover.is_empty() {
            let n = this.leftover.len().min(buf.remaining());
            buf.put_slice(&this.leftover[..n]);
            this.leftover.advance(n);
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        ready!(Pin::new(&mut this.inner).poll_read(cx, buf))?;
        if let Some(ciphers) = &mut this.ciphers {
            ciphers.rx.apply(&mut buf.filled_mut()[before..]);
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for MseStream<S> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.ciphers.is_none() {
            return Pin::new(&mut this.inner).poll_write(cx, buf);
        }
        ready!(this.drain(cx))?;
        this.pending.extend_from_slice(buf);
        if let Some(ciphers) = &mut this.ciphers {
            ciphers.tx.apply(&mut this.pending);
        }
        // best effort now; whatever doesn't go out is flushed by the next write or flush
        if let Poll::Ready(Err(e)) = this.drain(cx) {
            return Poll::Ready(Err(e));
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.ciphers.is_none() {
            return Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        }
        let first = bufs.iter().find(|b| !b.is_empty()).map_or(&[][..], |b| &**b);
        Pin::new(this).poll_write(cx, first)
    }

    fn is_write_vectored(&self) -> bool {
        self.ciphers.is_none() && self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.drain(cx))?;
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.drain(cx))?;
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

/// The initiator's side, for a connection we opened to a peer of `info_hash`. On success the
/// BitTorrent handshake goes through the returned stream like through a plain one.
/// `methods` is what the peer is offered.
pub(crate) async fn initiate<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    info_hash: &InfoHash,
    methods: Methods,
) -> io::Result<MseStream<S>> {
    let keys = keypair();
    let mut hello = keys.public.to_vec();
    hello.extend(random_pad());
    stream.write_all(&hello).await?;

    let mut their_public = [0u8; KEY_LEN];
    stream.read_exact(&mut their_public).await?;
    let secret = shared_secret(&keys, &their_public);
    let skey = info_hash.as_bytes();
    let mut tx = Rc4::discarding(&sha1(&[b"keyA", &secret, skey]));
    let mut rx = Rc4::discarding(&sha1(&[b"keyB", &secret, skey]));

    let mut msg = Vec::new();
    msg.extend(sha1(&[b"req1", &secret]));
    msg.extend(xor(sha1(&[b"req2", skey]), sha1(&[b"req3", &secret])));
    let mut sealed = Vec::new();
    sealed.extend(VC);
    sealed.extend(Method::offered(methods).to_be_bytes());
    sealed.extend(0u16.to_be_bytes()); // no PadC
    sealed.extend(0u16.to_be_bytes()); // no initial payload: the handshake follows separately
    tx.apply(&mut sealed);
    msg.extend(sealed);
    stream.write_all(&msg).await?;

    // their reply starts after PadB, whose length we don't know: hunt for the encrypted VC
    let mut marker = VC;
    rx.clone().apply(&mut marker);
    let mut ahead = skip_to(&mut stream, &marker, MAX_PAD).await?;
    rx.apply(&mut [0u8; VC.len()]); // advance past the marker we matched raw
    let select = take(&mut stream, &mut ahead, Some(&mut rx), 4).await?;
    let method = Method::selected(u32::from_be_bytes(select.try_into().unwrap()), methods)?;
    let pad_len = pad_len(&take(&mut stream, &mut ahead, Some(&mut rx), 2).await?)?;
    take(&mut stream, &mut ahead, Some(&mut rx), pad_len).await?;
    // PadD is the last thing RC4'd whatever was selected; what follows is in `method`
    if method == Method::Rc4 {
        rx.apply(&mut ahead);
    }
    Ok(MseStream::new(stream, method, rx, tx, ahead.into()))
}

/// The responder's side, for an inbound connection whose first bytes (`head`, already read
/// to tell it apart from a plaintext handshake) weren't a BitTorrent handshake. `served` is
/// every torrent this client could be dialled for; the one the peer means is returned.
/// The method is selected from what the peer offers and `methods` takes.
pub(crate) async fn respond<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    head: &[u8],
    served: &[InfoHash],
    methods: Methods,
) -> io::Result<(MseStream<S>, InfoHash)> {
    let mut their_public = [0u8; KEY_LEN];
    their_public[..head.len()].copy_from_slice(head);
    stream.read_exact(&mut their_public[head.len()..]).await?;
    let keys = keypair();
    let secret = shared_secret(&keys, &their_public);
    let mut hello = keys.public.to_vec();
    hello.extend(random_pad());
    stream.write_all(&hello).await?;

    let mut ahead = skip_to(&mut stream, &sha1(&[b"req1", &secret]), MAX_PAD).await?;
    let wanted = take(&mut stream, &mut ahead, None, 20).await?;
    let req3 = sha1(&[b"req3", &secret]);
    let info_hash = *served
        .iter()
        .find(|hash| xor(sha1(&[b"req2", hash.as_bytes()]), req3)[..] == wanted[..])
        .ok_or_else(|| err("no torrent we serve matches the encrypted handshake"))?;
    let skey = info_hash.as_bytes();
    let mut rx = Rc4::discarding(&sha1(&[b"keyA", &secret, skey]));
    let mut tx = Rc4::discarding(&sha1(&[b"keyB", &secret, skey]));

    let fields = take(&mut stream, &mut ahead, Some(&mut rx), VC.len() + 4 + 2).await?;
    if fields[..VC.len()] != VC {
        return Err(err("verification constant didn't decrypt to zeros"));
    }
    let provide = u32::from_be_bytes(fields[VC.len()..VC.len() + 4].try_into().unwrap());
    let method = Method::choose(provide, methods)?;
    let pad_len = pad_len(&fields[VC.len() + 4..])?;
    take(&mut stream, &mut ahead, Some(&mut rx), pad_len).await?;
    let payload_len = u16_of(&take(&mut stream, &mut ahead, Some(&mut rx), 2).await?);
    // the initial payload is RC4'd whatever was selected; what follows it is in `method`
    let mut leftover = take(&mut stream, &mut ahead, Some(&mut rx), payload_len).await?;
    if method == Method::Rc4 {
        rx.apply(&mut ahead);
    }
    leftover.extend(ahead);

    let mut reply = Vec::new();
    reply.extend(VC);
    reply.extend(method.bit().to_be_bytes());
    reply.extend(0u16.to_be_bytes()); // no PadD
    tx.apply(&mut reply);
    stream.write_all(&reply).await?;
    Ok((MseStream::new(stream, method, rx, tx, leftover.into()), info_hash))
}

#[cfg(test)]
mod test {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[test]
    fn rc4_matches_the_known_answer() {
        let mut rc4 = Rc4::new(b"Key");
        let mut data = *b"Plaintext";
        rc4.apply(&mut data);
        assert_eq!(data, [0xBB, 0xF3, 0x16, 0xE8, 0xD9, 0x40, 0xAF, 0x0A, 0xD3]);
    }

    #[test]
    fn both_sides_derive_the_same_secret() {
        let a = keypair();
        let b = keypair();
        assert_eq!(shared_secret(&a, &b.public), shared_secret(&b, &a.public));
    }

    /// Records what goes out on the wire, to hold it against what the callers wrote.
    struct Tap<S> {
        inner: S,
        sent: Arc<Mutex<Vec<u8>>>,
    }

    fn tap<S>(inner: S) -> (Tap<S>, Arc<Mutex<Vec<u8>>>) {
        let sent = Arc::new(Mutex::new(Vec::new()));
        (
            Tap {
                inner,
                sent: sent.clone(),
            },
            sent,
        )
    }

    impl<S: AsyncRead + Unpin> AsyncRead for Tap<S> {
        fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
        }
    }

    impl<S: AsyncWrite + Unpin> AsyncWrite for Tap<S> {
        fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            let n = ready!(Pin::new(&mut this.inner).poll_write(cx, buf))?;
            this.sent.lock().unwrap().extend_from_slice(&buf[..n]);
            Poll::Ready(Ok(n))
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_flush(cx)
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
        }
    }

    /// The whole exchange over an in-memory pipe, with a responder serving several torrents
    /// and data flowing both ways afterwards. The responder's data is written right behind
    /// its last field, so the initiator reads both at once and has to know where the
    /// exchange ends. The responder's preference decides between two methods both take, and with
    /// plaintext the data is on the
    /// wire as written; with RC4 it isn't.
    #[tokio::test]
    async fn a_handshake_agrees_on_keys_the_torrent_and_the_method() {
        use Methods::{Plaintext, PreferPlaintext, PreferRc4, Rc4};
        for (initiator, responder, method) in [
            (PreferPlaintext, PreferPlaintext, Method::Plaintext),
            (PreferRc4, PreferPlaintext, Method::Plaintext),
            (PreferPlaintext, PreferRc4, Method::Rc4),
            (Plaintext, PreferRc4, Method::Plaintext),
            (Plaintext, Plaintext, Method::Plaintext),
            (PreferPlaintext, Rc4, Method::Rc4),
            (Rc4, PreferPlaintext, Method::Rc4),
            (Rc4, Rc4, Method::Rc4),
        ] {
            let served: Vec<InfoHash> = (0u8..3).map(|i| InfoHash::from_bytes(&[i; 20])).collect();
            let wanted = served[1];
            let (a, b) = tokio::io::duplex(4096);
            let (a, a_sent) = tap(a);
            let (b, b_sent) = tap(b);

            let initiator = tokio::spawn(async move {
                let mut stream = initiate(a, &wanted, initiator).await.unwrap();
                assert_eq!(stream.method(), method);
                stream.write_all(b"hello from A").await.unwrap();
                let mut reply = [0u8; 12];
                stream.read_exact(&mut reply).await.unwrap();
                reply
            });
            let (mut stream, hash) = respond(b, &[], &served, responder).await.unwrap();
            assert_eq!(hash, wanted);
            assert_eq!(stream.method(), method);
            stream.write_all(b"hello from B").await.unwrap();
            let mut got = [0u8; 12];
            stream.read_exact(&mut got).await.unwrap();
            assert_eq!(&got, b"hello from A");
            assert_eq!(&initiator.await.unwrap(), b"hello from B");

            let in_the_clear = method == Method::Plaintext;
            assert_eq!(a_sent.lock().unwrap().ends_with(b"hello from A"), in_the_clear);
            assert_eq!(b_sent.lock().unwrap().ends_with(b"hello from B"), in_the_clear);
        }
    }

    /// An initiator written out by hand, the way another client may behave: an initial
    /// payload, and more data in the same packet. The payload is RC4'd whatever gets
    /// selected; what's behind it is in the selected method, here plaintext.
    #[tokio::test]
    async fn an_initial_payload_is_rc4_and_what_follows_is_not() {
        let hash = InfoHash::from_bytes(&[4; 20]);
        let (mut a, b) = tokio::io::duplex(4096);
        let responder = tokio::spawn(async move {
            let (mut stream, _) = respond(b, &[], &[hash], Methods::PreferPlaintext).await.unwrap();
            assert_eq!(stream.method(), Method::Plaintext);
            let mut got = [0u8; 10];
            stream.read_exact(&mut got).await.unwrap();
            got
        });

        let keys = keypair();
        a.write_all(&keys.public).await.unwrap();
        let mut their_public = [0u8; KEY_LEN];
        a.read_exact(&mut their_public).await.unwrap();
        let secret = shared_secret(&keys, &their_public);
        let mut msg = Vec::new();
        msg.extend(sha1(&[b"req1", &secret]));
        msg.extend(xor(sha1(&[b"req2", hash.as_bytes()]), sha1(&[b"req3", &secret])));
        let mut sealed = Vec::new();
        sealed.extend(VC);
        sealed.extend((CRYPTO_RC4 | CRYPTO_PLAINTEXT).to_be_bytes());
        sealed.extend(0u16.to_be_bytes());
        sealed.extend(5u16.to_be_bytes());
        sealed.extend(b"early");
        Rc4::discarding(&sha1(&[b"keyA", &secret, hash.as_bytes()])).apply(&mut sealed);
        msg.extend(sealed);
        msg.extend(b"after");
        a.write_all(&msg).await.unwrap();
        assert_eq!(&responder.await.unwrap(), b"earlyafter");
    }

    /// Sides with nothing in common don't connect.
    #[tokio::test]
    async fn methods_with_nothing_in_common_fail_the_exchange() {
        for (initiator, responder) in [(Methods::Plaintext, Methods::Rc4), (Methods::Rc4, Methods::Plaintext)] {
            let hash = InfoHash::from_bytes(&[3; 20]);
            let (a, b) = tokio::io::duplex(4096);
            let dialler = tokio::spawn(async move { initiate(a, &hash, initiator).await.map(|_| ()) });
            assert!(respond(b, &[], &[hash], responder).await.is_err());
            assert!(dialler.await.unwrap().is_err());
        }
    }

    #[test]
    fn a_method_nobody_offered_is_refused() {
        let both = CRYPTO_RC4 | CRYPTO_PLAINTEXT;
        assert_eq!(Method::selected(CRYPTO_RC4, Methods::Rc4).unwrap(), Method::Rc4);
        assert_eq!(
            Method::selected(CRYPTO_PLAINTEXT, Methods::PreferRc4).unwrap(),
            Method::Plaintext
        );
        assert!(
            Method::selected(CRYPTO_PLAINTEXT, Methods::Rc4).is_err(),
            "talked out of RC4"
        );
        assert!(Method::selected(CRYPTO_RC4, Methods::Plaintext).is_err());
        assert!(Method::selected(both, Methods::PreferPlaintext).is_err());
        assert!(Method::selected(0, Methods::PreferPlaintext).is_err());

        assert_eq!(
            Method::choose(both, Methods::PreferPlaintext).unwrap(),
            Method::Plaintext
        );
        assert_eq!(Method::choose(both, Methods::PreferRc4).unwrap(), Method::Rc4);
        assert_eq!(Method::choose(both, Methods::Rc4).unwrap(), Method::Rc4);
        assert_eq!(
            Method::choose(CRYPTO_RC4, Methods::PreferPlaintext).unwrap(),
            Method::Rc4
        );
        assert!(Method::choose(CRYPTO_PLAINTEXT, Methods::Rc4).is_err());
        assert!(Method::choose(0, Methods::PreferPlaintext).is_err());
    }

    #[tokio::test]
    async fn a_torrent_we_do_not_serve_is_refused() {
        let (a, b) = tokio::io::duplex(4096);
        let other = InfoHash::from_bytes(&[9; 20]);
        let initiator = tokio::spawn(async move { initiate(a, &other, Methods::default()).await.map(|_| ()) });
        let served = [InfoHash::from_bytes(&[1; 20])];
        assert!(respond(b, &[], &served, Methods::default()).await.is_err());
        drop(initiator);
    }

    /// The first bytes of an inbound connection get read before anyone knows it's MSE;
    /// `respond` has to treat them as the start of the public key.
    #[tokio::test]
    async fn a_pre_read_head_is_part_of_the_key() {
        let served = [InfoHash::from_bytes(&[7; 20])];
        let (a, mut b) = tokio::io::duplex(4096);
        let initiator = tokio::spawn(async move { initiate(a, &served[0], Methods::default()).await.map(|_| ()) });
        let mut head = [0u8; 20];
        b.read_exact(&mut head).await.unwrap();
        respond(b, &head, &served, Methods::default()).await.unwrap();
        initiator.await.unwrap().unwrap();
    }

    #[test]
    fn padding_past_the_spec_is_refused() {
        assert_eq!(pad_len(&[0x02, 0x00]).unwrap(), 512);
        assert!(pad_len(&[0x02, 0x01]).is_err());
        assert!(pad_len(&[0xff, 0xff]).is_err());
    }
}
