//! Many fast seeds of one torrent on loopback, and a tracker that names them: a swarm to
//! download from at whatever speed the machine can take, with nothing of the network in it.
//!
//! `seeds <torrent file to write> [seeds, 200] [GiB, 8] [bytes/s of the fastest seed, 0 for no
//! limit] [piece length in MiB, 4]`, then give the torrent file to the CLI or the GUI. Every
//! piece of the torrent is the same piece, so a seed holds one piece in memory and answers any
//! request from it. `SEEDS_LEECH=<leechers>,<port>,<seconds>` also has that many leechers dial
//! the client on that port of loopback after that long (once it has the torrent, say), each
//! asking for 500 blocks at a time, as a peer with a deep queue does. `SEEDS_UTP=1` has them listen on uTP alone. With a limit, seed `i` of `n` sends at about `(i + 1) / n` of it, more
//! at some times and less at others: rates all different and changing, as a real swarm's are.

use sha1::{Digest, Sha1};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const BLOCK: usize = 16384;
const TRACKER_PORT: u16 = 53999;
const FIRST_SEED_PORT: u16 = 54000;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let mut args = std::env::args().skip(1);
    let out = args.next().expect("the torrent file to write");
    let mut number = |default: u64| args.next().map_or(default, |s| s.parse().expect("a number"));
    let (seeds, gib, limit, piece_mib) = (number(200), number(8), number(0), number(4));

    let piece_len = (piece_mib << 20) as usize;
    let pieces = ((gib << 30) / piece_len as u64) as usize;
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let piece: Arc<[u8]> = (0..piece_len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let hash = Sha1::digest(&piece);

    let mut torrent = format!("d8:announce{}:{}4:infod", announce().len(), announce()).into_bytes();
    torrent.extend(
        format!(
            "6:lengthi{}e4:name10:seeds.data12:piece lengthi{piece_len}e6:pieces{}:",
            pieces * piece_len,
            pieces * 20
        )
        .bytes(),
    );
    (0..pieces).for_each(|_| torrent.extend_from_slice(&hash));
    torrent.extend(b"ee");
    let info_at = torrent.windows(6).position(|w| w == b"4:info").unwrap() + 6;
    let info_hash: [u8; 20] = Sha1::digest(&torrent[info_at..torrent.len() - 1]).into();
    std::fs::write(&out, torrent)?;

    if let Ok(leech) = std::env::var("SEEDS_LEECH") {
        let mut parts = leech.split(',').map(|part| part.parse::<u64>().expect("a number"));
        let (leechers, port, after) = (
            parts.next().unwrap(),
            parts.next().unwrap() as u16,
            parts.next().unwrap(),
        );
        for _ in 0..leechers {
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(after)).await;
                let stream = TcpStream::connect(("127.0.0.1", port)).await?;
                leecher(stream, info_hash, pieces as u32, (piece_len / BLOCK) as u32).await
            });
        }
    }

    let utp = std::env::var_os("SEEDS_UTP").is_some();
    for i in 0..seeds {
        let addr = SocketAddr::from(([127, 0, 0, 1], FIRST_SEED_PORT + i as u16));
        let rate = limit * (i + 1) / seeds;
        let (piece, bitfield) = (piece.clone(), bitfield(pieces));
        if utp {
            let socket = librqbit_utp::UtpSocketUdp::new_udp(addr)
                .await
                .map_err(std::io::Error::other)?;
            tokio::spawn(async move {
                while let Ok(stream) = socket.accept().await {
                    tokio::spawn(seed(stream, piece.clone(), bitfield.clone(), rate));
                }
            });
        } else {
            let listener = TcpListener::bind(addr).await?;
            tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let _ = stream.set_nodelay(true);
                    tokio::spawn(seed(stream, piece.clone(), bitfield.clone(), rate));
                }
            });
        }
    }

    let mut peers = vec![];
    for i in 0..seeds {
        peers.extend([127, 0, 0, 1]);
        peers.extend((FIRST_SEED_PORT + i as u16).to_be_bytes());
    }
    let mut body = format!("d8:intervali1800e5:peers{}:", peers.len()).into_bytes();
    body.extend(peers);
    body.push(b'e');
    let mut response = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend(body);
    let tracker = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], TRACKER_PORT))).await?;
    println!("{seeds} seeds of {gib} GiB in {pieces} pieces: {out}");
    loop {
        let (mut stream, _) = tracker.accept().await?;
        let response = response.clone();
        tokio::spawn(async move {
            let mut request = vec![];
            while !request.ends_with(b"\r\n\r\n") {
                match stream.read_u8().await {
                    Ok(byte) => request.push(byte),
                    Err(_) => return,
                }
            }
            let _ = stream.write_all(&response).await;
        });
    }
}

fn announce() -> String {
    format!("http://127.0.0.1:{TRACKER_PORT}/announce")
}

/// The Bitfield message of a peer that has every piece.
fn bitfield(pieces: usize) -> Arc<[u8]> {
    let mut bits = vec![0xFFu8; pieces.div_ceil(8)];
    if !pieces.is_multiple_of(8) {
        *bits.last_mut().unwrap() = 0xFF << (8 - pieces % 8);
    }
    let mut message = (bits.len() as u32 + 1).to_be_bytes().to_vec();
    message.push(5);
    message.extend(bits);
    message.into()
}

/// One connection of a seed: it unchokes whoever connects and sends what's asked for, at
/// `rate` bytes a second if that isn't 0.
async fn seed(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    piece: Arc<[u8]>,
    bitfield: Arc<[u8]>,
    rate: u64,
) -> std::io::Result<()> {
    let mut handshake = [0u8; 68];
    stream.read_exact(&mut handshake).await?;
    handshake[20..28].fill(0);
    handshake[48..].copy_from_slice(b"-SD0001-seeds-seeds-");
    stream.write_all(&handshake).await?;
    stream.write_all(&bitfield).await?;
    stream.write_all(&[0, 0, 0, 1, 1]).await?;

    let (started, mut due) = (Instant::now(), Duration::ZERO);
    let mut payload = vec![];
    loop {
        let len = stream.read_u32().await? as usize;
        payload.resize(len, 0);
        stream.read_exact(&mut payload).await?;
        if len != 13 || payload[0] != 6 {
            continue;
        }
        let field = |at: usize| u32::from_be_bytes(payload[at..at + 4].try_into().unwrap());
        let (index, begin, length) = (field(1), field(5) as usize, field(9) as usize);
        let Some(block) = piece.get(begin..begin + length) else {
            continue;
        };
        let mut header = (length as u32 + 9).to_be_bytes().to_vec();
        header.push(7);
        header.extend(index.to_be_bytes());
        header.extend((begin as u32).to_be_bytes());
        stream.write_all(&header).await?;
        stream.write_all(block).await?;
        if rate > 0 {
            // a rate that comes and goes over some tens of seconds, each seed in its own time
            let swing = (started.elapsed().as_secs_f64() / 5.0 + rate as f64).sin();
            due += Duration::from_secs_f64(length as f64 / (rate as f64 * (0.6 + 0.4 * swing)));
            tokio::time::sleep(due.saturating_sub(started.elapsed())).await;
        }
    }
}

/// A peer that wants everything and keeps `QUEUED` requests with the client: it asks for that
/// many blocks in one go whenever the last lot has all come.
async fn leecher(mut stream: TcpStream, info_hash: [u8; 20], pieces: u32, blocks: u32) -> std::io::Result<()> {
    const QUEUED: u32 = 500;
    let mut handshake = [0u8; 68];
    handshake[0] = 19;
    handshake[1..20].copy_from_slice(b"BitTorrent protocol");
    handshake[28..48].copy_from_slice(&info_hash);
    handshake[48..].copy_from_slice(b"-SD0001-leech-leech-");
    stream.write_all(&handshake).await?;
    stream.read_exact(&mut handshake).await?;
    stream.write_all(&[0, 0, 0, 1, 2]).await?;

    // a piece's blocks in order and the next piece after it, each leecher from a piece of its own
    let first = stream.local_addr()?.port() as u32 * 7919 % pieces;
    let (mut waiting, mut next, mut payload) = (0, 0u32, vec![]);
    loop {
        let len = stream.read_u32().await? as usize;
        payload.resize(len, 0);
        stream.read_exact(&mut payload).await?;
        match payload.first() {
            Some(1) => waiting = 0,
            Some(7) => waiting -= 1,
            _ => continue,
        }
        if waiting == 0 {
            let mut requests = vec![];
            for _ in 0..QUEUED {
                requests.extend([0, 0, 0, 13, 6]);
                requests.extend(((first + next / blocks) % pieces).to_be_bytes());
                requests.extend(((next % blocks) * BLOCK as u32).to_be_bytes());
                next += 1;
                requests.extend((BLOCK as u32).to_be_bytes());
            }
            stream.write_all(&requests).await?;
            waiting = QUEUED;
        }
    }
}
