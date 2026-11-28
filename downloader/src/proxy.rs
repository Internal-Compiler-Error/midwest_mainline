//! Reaching a peer through the user's proxy: a TCP connection to the proxy, then the proxy's
//! own exchange asking it to connect onwards. What comes back is the same `TcpStream`, now a
//! tunnel to the peer, so the rest of the client can't tell the difference.
//!
//! The HTTP clients (trackers, web seeds) do their own proxying; see `Net::http`.

use crate::config::{Proxy, ProxyKind};
use base64::prelude::*;
use std::io;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_socks::tcp::Socks5Stream;

/// The most an HTTP proxy's answer to CONNECT may run to before its blank line.
const HTTP_ANSWER_MAX: usize = 8 * 1024;

/// Asks the proxy at the other end of `stream` for a tunnel to `target`. Errors say what the
/// proxy said; naming the proxy is the caller's job.
pub(crate) async fn tunnel(stream: TcpStream, proxy: &Proxy, target: SocketAddr) -> io::Result<TcpStream> {
    match proxy.kind {
        ProxyKind::Socks5 => {
            let tunnelled = if proxy.username.is_empty() {
                Socks5Stream::connect_with_socket(stream, target).await
            } else {
                Socks5Stream::connect_with_password_and_socket(stream, target, &proxy.username, &proxy.password).await
            };
            Ok(tunnelled.map_err(io::Error::other)?.into_inner())
        }
        ProxyKind::Http => http_connect(stream, proxy, target).await,
    }
}

/// RFC 9110's CONNECT. The answer is read a byte at a time up to its blank line, so nothing
/// of what the peer sends first is swallowed with it.
async fn http_connect(mut stream: TcpStream, proxy: &Proxy, target: SocketAddr) -> io::Result<TcpStream> {
    let mut request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n");
    if !proxy.username.is_empty() {
        let credentials = BASE64_STANDARD.encode(format!("{}:{}", proxy.username, proxy.password));
        request.push_str(&format!("Proxy-Authorization: Basic {credentials}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await?;

    let mut answer = Vec::new();
    while !answer.ends_with(b"\r\n\r\n") {
        if answer.len() == HTTP_ANSWER_MAX {
            return Err(io::Error::other("its answer to CONNECT never ended"));
        }
        answer.push(stream.read_u8().await?);
    }
    let status_line = String::from_utf8_lossy(answer.split(|&b| b == b'\r').next().unwrap_or_default()).into_owned();
    let mut parts = status_line.split(' ');
    match (parts.next(), parts.next()) {
        (Some(version), Some("200")) if version.starts_with("HTTP/1.") => Ok(stream),
        _ => Err(io::Error::other(format!("it refused the tunnel: {status_line}"))),
    }
}

#[cfg(test)]
pub(crate) mod test {
    use super::*;
    use std::net::Ipv4Addr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    pub(crate) fn proxy(kind: ProxyKind, at: SocketAddr, credentials: Option<(&str, &str)>) -> Proxy {
        Proxy {
            kind,
            host: at.ip().to_string(),
            port: at.port(),
            username: credentials.map_or("", |c| c.0).into(),
            password: credentials.map_or("", |c| c.1).into(),
            trackers: true,
            peers: true,
        }
    }

    /// A SOCKS5 proxy (RFC 1928, with RFC 1929 passwords when `credentials` are wanted) that
    /// counts the tunnels it opened.
    pub(crate) async fn socks5(credentials: Option<(&'static str, &'static str)>) -> (SocketAddr, Arc<AtomicUsize>) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let at = listener.local_addr().unwrap();
        let tunnels = Arc::new(AtomicUsize::new(0));
        let counted = tunnels.clone();
        tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                let counted = counted.clone();
                tokio::spawn(async move {
                    let serve = async {
                        let mut head = [0; 2];
                        client.read_exact(&mut head).await?;
                        let mut methods = vec![0; head[1] as usize];
                        client.read_exact(&mut methods).await?;
                        match credentials {
                            None => client.write_all(&[5, 0]).await?,
                            Some((user, password)) => {
                                client.write_all(&[5, 2]).await?;
                                let _version = client.read_u8().await?;
                                let got = (field(&mut client).await?, field(&mut client).await?);
                                let ok = got == (user.as_bytes().to_vec(), password.as_bytes().to_vec());
                                client.write_all(&[1, if ok { 0 } else { 1 }]).await?;
                                if !ok {
                                    return Ok(());
                                }
                            }
                        }
                        let mut request = [0; 4];
                        client.read_exact(&mut request).await?;
                        assert_eq!(request[3], 1, "the test proxy only takes IPv4 targets");
                        let mut target = [0; 6];
                        client.read_exact(&mut target).await?;
                        let ip = Ipv4Addr::new(target[0], target[1], target[2], target[3]);
                        let port = u16::from_be_bytes([target[4], target[5]]);
                        let Ok(mut onward) = TcpStream::connect((ip, port)).await else {
                            return client.write_all(&[5, 5, 0, 1, 0, 0, 0, 0, 0, 0]).await;
                        };
                        client.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).await?;
                        counted.fetch_add(1, Ordering::Relaxed);
                        tokio::io::copy_bidirectional(&mut client, &mut onward)
                            .await
                            .map(|_| ())
                    };
                    let _: io::Result<()> = serve.await;
                });
            }
        });
        (at, tunnels)
    }

    /// An HTTP proxy that answers CONNECT with `status` and, on 200, tunnels.
    async fn http(status: &'static str, wants: Option<&'static str>) -> SocketAddr {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let at = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        request.push(client.read_u8().await.unwrap());
                    }
                    let request = String::from_utf8(request).unwrap();
                    let target = request.split(' ').nth(1).unwrap().to_string();
                    assert!(request.starts_with("CONNECT "));
                    if let Some(header) = wants {
                        assert!(request.contains(header), "{request}");
                    }
                    client
                        .write_all(format!("HTTP/1.1 {status}\r\nVia: test\r\n\r\n").as_bytes())
                        .await
                        .unwrap();
                    if status.starts_with("200") {
                        let mut onward = TcpStream::connect(target).await.unwrap();
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut onward).await;
                    }
                });
            }
        });
        at
    }

    /// One length-prefixed field of an RFC 1929 request.
    async fn field(client: &mut TcpStream) -> io::Result<Vec<u8>> {
        let len = client.read_u8().await? as usize;
        let mut value = vec![0; len];
        client.read_exact(&mut value).await?;
        Ok(value)
    }

    /// Something to tunnel to: says hello first, as a peer's side of a stream might.
    async fn greeter() -> SocketAddr {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let at = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let _ = stream.write_all(b"hello").await;
                    let mut echo = [0; 4];
                    if stream.read_exact(&mut echo).await.is_ok() {
                        let _ = stream.write_all(&echo).await;
                    }
                });
            }
        });
        at
    }

    async fn talks(mut tunnel: TcpStream) {
        let mut hello = [0; 5];
        tunnel.read_exact(&mut hello).await.unwrap();
        assert_eq!(&hello, b"hello");
        tunnel.write_all(b"ping").await.unwrap();
        let mut echo = [0; 4];
        tunnel.read_exact(&mut echo).await.unwrap();
        assert_eq!(&echo, b"ping");
    }

    #[tokio::test]
    async fn socks5_tunnels_with_and_without_a_password() {
        let target = greeter().await;
        for credentials in [None, Some(("me", "secret"))] {
            let (at, tunnels) = socks5(credentials).await;
            let proxy = proxy(ProxyKind::Socks5, at, credentials);
            talks(
                tunnel(TcpStream::connect(at).await.unwrap(), &proxy, target)
                    .await
                    .unwrap(),
            )
            .await;
            assert_eq!(tunnels.load(Ordering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn socks5_refusals_are_errors() {
        let (at, tunnels) = socks5(Some(("me", "secret"))).await;
        let wrong = proxy(ProxyKind::Socks5, at, Some(("me", "guess")));
        let stream = TcpStream::connect(at).await.unwrap();
        assert!(tunnel(stream, &wrong, greeter().await).await.is_err());

        // nothing listens on the discard port
        let right = proxy(ProxyKind::Socks5, at, Some(("me", "secret")));
        let stream = TcpStream::connect(at).await.unwrap();
        assert!(tunnel(stream, &right, (Ipv4Addr::LOCALHOST, 9).into()).await.is_err());
        assert_eq!(tunnels.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn http_connect_tunnels_and_keeps_what_follows_the_answer() {
        // "me:secret" in base64
        let at = http(
            "200 Connection established",
            Some("Proxy-Authorization: Basic bWU6c2VjcmV0\r\n"),
        )
        .await;
        let proxy = proxy(ProxyKind::Http, at, Some(("me", "secret")));
        talks(
            tunnel(TcpStream::connect(at).await.unwrap(), &proxy, greeter().await)
                .await
                .unwrap(),
        )
        .await;
    }

    #[tokio::test]
    async fn an_http_proxy_that_refuses_says_why() {
        let at = http("407 Proxy Authentication Required", None).await;
        let proxy = proxy(ProxyKind::Http, at, None);
        let err = tunnel(TcpStream::connect(at).await.unwrap(), &proxy, greeter().await)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("407 Proxy Authentication Required"), "{err}");
    }
}
