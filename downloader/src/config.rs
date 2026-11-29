//! User settings, kept in `<data dir>/settings.json`. Missing keys take their defaults, so
//! a file from an older version still loads and new settings appear with sensible values.

use crate::paths::default_download_dir;
use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use tokio::sync::watch;

/// How peer connections are disguised, if at all, with MSE (see `mse`). Three independent
/// choices, every combination of which is allowed: how we open connections we dial, which
/// openings we take from peers dialling us, and what an MSE exchange may leave the stream in.
/// Takes effect at the next start.
///
/// # Why the default is plaintext first, either, plaintext stream
///
/// MSE was made in 2006 to get BitTorrent past ISP equipment that throttled connections
/// starting with the protocol's name. It does that and nothing else:
///
/// - It is not privacy. The key exchange is 768-bit Diffie-Hellman with nothing
///   authenticating either side, and the keys are derived from it and the info hash, which
///   trackers and the DHT hand to anyone. RC4 has been banned from TLS since 2015 (RFC 7465).
///   Whoever sits in the path and knows the info hash can sit in the exchange too.
/// - It hides nothing from the parties that learn the most. Every peer in the swarm sees our
///   address and what we have, as do the trackers and the DHT we announce to, and none of
///   those messages go through MSE. Not being seen takes a VPN (`Settings::interface`) or a
///   proxy, not this.
/// - It disguises the bytes and not the shape: only the exchange is padded, so message sizes
///   and timing after it are those of BitTorrent.
///
/// Against that, RC4 over the stream costs something on every byte. This client's RC4 does
/// about 344 MiB/s on one core of a Ryzen 2600X, and nothing does much better: OpenSSL's
/// hand-written assembly manages 441 there, libgcrypt 412, Go and nettle about 345. Each byte
/// depends on the one before, so neither SIMD nor more cores help one connection. Both ends
/// pay it, and on loopback one RC4 connection carried 170-210 MiB/s where an unencrypted one
/// carried 420-750. For comparison, rustls does TLS 1.3 with AES-128-GCM, which is actual
/// encryption, at about 2900 MiB/s on the same core. Below roughly a gigabit per connection
/// the cost is CPU and battery, not speed: about 3.5% of that core per 100 Mbit/s, each way.
///
/// So the default pays for RC4 only when a peer leaves no other way to reach it:
///
/// - `outgoing: PlaintextFirst`. Dialling MSE first would mean RC4 with nearly everyone:
///   qBittorrent takes RC4 and nothing else from an MSE exchange (it sets libtorrent's
///   `allowed_enc_level` to `pe_rc4`), and Transmission picks RC4 unless it's set to prefer
///   cleartext. Both take a plaintext connection at their defaults. A peer that insists on MSE
///   hangs up on the plaintext opening and is dialled again with MSE, once; after that the
///   swarm remembers which opening worked.
/// - `incoming: Either`. Turning peers away helps nobody.
/// - `stream: PreferPlaintext`. When a peer does open with MSE and offers the choice, the
///   exchange is disguised and the stream isn't. Then our side of the exchange RC4s 14 or 16
///   bytes in all, and the BitTorrent handshake after it is readable, so this hides next to
///   nothing; it is there so that peers who open with MSE still connect, for free.
///
/// The case for changing it is a network that throttles or blocks what it recognises as
/// BitTorrent, which shows as peers that never connect or transfers that crawl there and not
/// elsewhere. Then `MseFirst` (or `Mse`) with `Rc4` is what MSE was built for. `Mse` in both
/// directions with `Rc4` is what other clients call "require encryption"; it cuts off every
/// peer that has MSE off. `Plaintext` in both directions cuts off every peer that requires it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(from = "EncryptionRepr")]
pub struct Encryption {
    pub outgoing: Outgoing,
    pub incoming: Incoming,
    pub stream: Methods,
}

impl Encryption {
    /// No MSE either way: peers that require it are out of reach.
    pub const fn plaintext() -> Self {
        Self {
            outgoing: Outgoing::Plaintext,
            incoming: Incoming::Plaintext,
            stream: Methods::PreferPlaintext,
        }
    }

    /// MSE with RC4 over the whole stream or no connection: "require encryption" elsewhere.
    pub const fn rc4_only() -> Self {
        Self {
            outgoing: Outgoing::Mse,
            incoming: Incoming::Mse,
            stream: Methods::Rc4,
        }
    }

    /// Whether any connection can go through an MSE exchange, so `stream` matters at all.
    pub fn uses_mse(&self) -> bool {
        self.outgoing != Outgoing::Plaintext || self.incoming != Incoming::Plaintext
    }
}

/// How a connection we dial opens. The two `First` ones dial again with the other opening
/// when the peer turns the first down, which costs a connection, so the swarm remembers what
/// worked per peer (`DialHints::opening`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Outgoing {
    /// the BitTorrent handshake, never MSE
    Plaintext,
    /// the BitTorrent handshake, then MSE if the peer hangs up on it
    #[default]
    PlaintextFirst,
    /// MSE, then the BitTorrent handshake if the peer doesn't complete the exchange
    MseFirst,
    /// MSE, never a plaintext handshake
    Mse,
}

/// Which openings are taken from peers that dial us.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Incoming {
    Plaintext,
    #[default]
    Either,
    Mse,
}

/// What an MSE exchange may settle on for the stream after it (`mse::Method`). The side that
/// dials offers, the side that answers selects, so the two `Prefer` ones offer both and only
/// get their preference when they answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Methods {
    /// only the exchange is disguised; a peer that takes nothing but RC4 (qBittorrent) can't
    /// complete one with us
    Plaintext,
    #[default]
    PreferPlaintext,
    PreferRc4,
    /// RC4 over the whole stream; a peer set to cleartext only can't complete an exchange
    Rc4,
}

/// What `Encryption` is read from: its three parts, any of them left out, or one of the
/// three words it used to be, which settings files and API clients still hold.
#[derive(Deserialize)]
#[serde(untagged)]
enum EncryptionRepr {
    Legacy(LegacyEncryption),
    Parts(EncryptionParts),
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum LegacyEncryption {
    Disabled,
    /// was MSE first with RC4, and the default, so a file holding it mostly records that
    /// nobody chose: it becomes today's default
    Prefer,
    Require,
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct EncryptionParts {
    outgoing: Outgoing,
    incoming: Incoming,
    stream: Methods,
}

impl From<EncryptionRepr> for Encryption {
    fn from(repr: EncryptionRepr) -> Self {
        match repr {
            EncryptionRepr::Legacy(LegacyEncryption::Disabled) => Self::plaintext(),
            EncryptionRepr::Legacy(LegacyEncryption::Prefer) => Self::default(),
            EncryptionRepr::Legacy(LegacyEncryption::Require) => Self::rc4_only(),
            EncryptionRepr::Parts(EncryptionParts {
                outgoing,
                incoming,
                stream,
            }) => Self {
                outgoing,
                incoming,
                stream,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyKind {
    Socks5,
    /// an HTTP proxy, asked to CONNECT for peers
    Http,
}

/// A proxy the user wants their traffic sent through; see `net` for what that covers and
/// what's switched off because it can't be.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proxy {
    pub kind: ProxyKind,
    pub host: String,
    pub port: u16,
    /// empty for a proxy that asks for none
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    /// tracker announces and web seeds go through it
    #[serde(default = "yes")]
    pub trackers: bool,
    /// peer connections go through it, and everything that would give our own address away
    /// is off
    #[serde(default = "yes")]
    pub peers: bool,
}

fn yes() -> bool {
    true
}

impl Proxy {
    /// `host:port`, for messages
    pub fn address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// Settings get logged; the password doesn't.
impl std::fmt::Debug for Proxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Proxy")
            .field("kind", &self.kind)
            .field("address", &self.address())
            .field("username", &self.username)
            .field("password", &if self.password.is_empty() { "" } else { "(set)" })
            .field("trackers", &self.trackers)
            .field("peers", &self.peers)
            .finish()
    }
}

pub const FILE_NAME: &str = "settings.json";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    /// port for inbound peers, TCP and uTP alike; the DHT node takes the next one up (see
    /// `Identity::dht_port`). 0 is a free one found at each start (see `net::free_port`).
    /// Takes effect at the next start.
    pub listen_port: u16,
    /// where a new torrent goes unless the user picks somewhere else
    pub download_dir: PathBuf,
    /// run a DHT node; off means peers come from trackers and PEX only. Next start.
    pub dht: bool,
    /// BEP 43: the DHT node asks but never answers, and other nodes leave it out of their
    /// routing tables; for a host that can't take inbound UDP or is on a metered link. Next
    /// start.
    pub dht_read_only: bool,
    /// connections per torrent, inbound and outbound together, 0 for no limit; applies live
    pub max_peers_per_torrent: usize,
    /// bytes per second across all torrents, 0 for no limit; applies live
    pub download_limit: u64,
    pub upload_limit: u64,
    /// stop seeding once uploaded / torrent size reaches this, 0 to seed forever; applies
    /// live. The upload total survives restarts, so a torrent that seeded 1.5 last week and
    /// comes back with a limit of 2 keeps going until it has uploaded 2 sizes in all.
    pub seed_ratio_limit: f64,
    /// whether and how connections are disguised with MSE. Next start.
    pub encryption: Encryption,
    /// accept and dial peers over uTP as well as TCP. Next start.
    pub utp: bool,
    /// ask the router to forward our ports (NAT-PMP, PCP, or UPnP). Next start.
    pub port_mapping: bool,
    /// torrents downloading at once, 0 for no limit; the rest wait their turn (seeding
    /// doesn't count). Applies live, though a running download keeps its place.
    pub max_active_downloads: usize,
    /// The network interface all traffic is bound to (`utun4`, `wg0`); `None` leaves routing
    /// to the system. See `net`.
    pub interface: Option<String>,
    /// `None` for direct connections. The password is kept here as it's typed.
    pub proxy: Option<Proxy>,
    /// a file of address ranges never to connect to or accept, `None` for none (see
    /// `blocklist` for its formats); read again whenever this changes
    pub blocklist: Option<PathBuf>,
    /// addresses blocked besides the file's; applies live, like the file
    pub blocked_addresses: Vec<IpAddr>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            listen_port: 6881,
            download_dir: default_download_dir(),
            dht: true,
            dht_read_only: false,
            max_peers_per_torrent: 0,
            download_limit: 0,
            upload_limit: 0,
            seed_ratio_limit: 0.0,
            encryption: Encryption::default(),
            utp: true,
            port_mapping: true,
            max_active_downloads: 0,
            interface: None,
            proxy: None,
            blocklist: None,
            blocked_addresses: vec![],
        }
    }
}

impl Settings {
    /// Whether going from `before` to these changes something that only a restart applies
    /// (the ones documented "next start").
    pub fn restart_needed(&self, before: &Settings) -> bool {
        self.listen_port != before.listen_port
            || self.dht != before.dht
            || self.dht_read_only != before.dht_read_only
            || self.encryption != before.encryption
            || self.utp != before.utp
            || self.port_mapping != before.port_mapping
            || self.interface != before.interface
            || self.proxy != before.proxy
    }

    /// `max_peers_per_torrent` with 0 read as no limit
    pub fn peer_cap(&self) -> usize {
        match self.max_peers_per_torrent {
            0 => usize::MAX,
            n => n,
        }
    }

    /// The settings in `data_dir`, or the defaults if there's no file yet. A file that
    /// doesn't parse is treated as absent rather than blocking startup, and moved aside to
    /// `settings.json.bad` so the next save doesn't destroy what the user had. One that can't
    /// be read at all (its permissions, say) is an error: it may hold perfectly good settings,
    /// and `save` leaves it alone until it can be read.
    pub fn load(data_dir: &Path) -> anyhow::Result<Self> {
        let path = data_dir.join(FILE_NAME);
        match std::fs::read(&path) {
            Ok(bytes) => Ok(serde_json::from_slice(&bytes).unwrap_or_else(|e| {
                let bad = path.with_extension("json.bad");
                match std::fs::rename(&path, &bad) {
                    Ok(()) => tracing::warn!(
                        "{} doesn't parse ({e}); using the defaults, the old file is kept as {}",
                        path.display(),
                        bad.display()
                    ),
                    Err(rename) => tracing::warn!(
                        "{} doesn't parse ({e}), using the defaults; couldn't move it aside: {rename}",
                        path.display()
                    ),
                }
                Self::default()
            })),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
        }
    }

    /// Writes the settings to `data_dir`, unless a file is there that can't be read: that one
    /// is the user's to sort out, not to be replaced by whatever this session runs with.
    pub fn save(&self, data_dir: &Path) -> anyhow::Result<()> {
        std::fs::create_dir_all(data_dir)?;
        let path = data_dir.join(FILE_NAME);
        if let Err(e) = std::fs::File::open(&path)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            anyhow::bail!(
                "{} can't be read ({e}), so it isn't overwritten; fix its permissions or remove it",
                path.display()
            );
        }
        let tmp = path.with_extension("json.tmp");
        crate::resume::replace_file(&path, &tmp, &serde_json::to_vec_pretty(self)?)?;
        Ok(())
    }
}

/// How the live settings reach the parts that apply them (swarms read the connection cap
/// and the rate limits from it).
pub type SettingsWatch = watch::Receiver<Settings>;

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn only_next_start_settings_need_a_restart() {
        let before = Settings::default();
        let live = Settings {
            upload_limit: 1,
            seed_ratio_limit: 2.0,
            max_active_downloads: 3,
            ..before.clone()
        };
        assert!(!live.restart_needed(&before));
        let port = Settings {
            listen_port: 7000,
            ..before.clone()
        };
        assert!(port.restart_needed(&before));
        let read_only = Settings {
            dht_read_only: true,
            ..before.clone()
        };
        assert!(read_only.restart_needed(&before));
    }

    /// The three words `encryption` used to be still load, as do its parts with some left
    /// out; a part that doesn't exist is an error, not a silent default.
    #[test]
    fn encryption_reads_its_parts_and_its_old_words() {
        let read = |json: &str| serde_json::from_str::<Encryption>(json);
        assert_eq!(read(r#""disabled""#).unwrap(), Encryption::plaintext());
        assert_eq!(read(r#""prefer""#).unwrap(), Encryption::default());
        assert_eq!(read(r#""require""#).unwrap(), Encryption::rc4_only());
        assert_eq!(read("{}").unwrap(), Encryption::default());
        assert_eq!(
            read(r#"{"outgoing": "mse_first", "stream": "rc4"}"#).unwrap(),
            Encryption {
                outgoing: Outgoing::MseFirst,
                incoming: Incoming::Either,
                stream: Methods::Rc4,
            }
        );
        assert!(read(r#"{"outgoing": "sometimes"}"#).is_err());
        assert!(read(r#"{"outbound": "mse"}"#).is_err());
        assert!(read(r#""always""#).is_err());

        let written = serde_json::to_string(&Encryption::default()).unwrap();
        assert_eq!(
            written,
            r#"{"outgoing":"plaintext_first","incoming":"either","stream":"prefer_plaintext"}"#
        );
        assert_eq!(read(&written).unwrap(), Encryption::default());
        assert!(!Encryption::plaintext().uses_mse() && Encryption::default().uses_mse());
    }

    #[test]
    fn missing_file_is_defaults_and_a_partial_file_fills_in() {
        let dir = std::env::temp_dir().join(format!("downloader-settings-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        assert_eq!(Settings::load(&dir).unwrap(), Settings::default());

        std::fs::write(dir.join(FILE_NAME), r#"{"listen_port": 7000}"#).unwrap();
        let loaded = Settings::load(&dir).unwrap();
        assert_eq!(loaded.listen_port, 7000);
        assert_eq!(loaded.max_peers_per_torrent, Settings::default().max_peers_per_torrent);

        let mut changed = loaded.clone();
        changed.upload_limit = 12_345;
        changed.save(&dir).unwrap();
        assert_eq!(Settings::load(&dir).unwrap(), changed);

        std::fs::write(dir.join(FILE_NAME), "not json").unwrap();
        assert_eq!(Settings::load(&dir).unwrap(), Settings::default(), "garbage is ignored");
        assert!(!dir.join(FILE_NAME).exists());
        assert_eq!(
            std::fs::read(dir.join("settings.json.bad")).unwrap(),
            b"not json",
            "but kept where the next save won't overwrite it"
        );
        changed.save(&dir).unwrap();
        assert_eq!(Settings::load(&dir).unwrap(), changed);
        assert!(!dir.join("settings.json.tmp").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A settings file that can't be read is an error rather than the defaults, and the next
    /// save leaves it be.
    #[test]
    fn an_unreadable_file_is_kept() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("downloader-settings-unreadable-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE_NAME);
        std::fs::write(&path, r#"{"listen_port": 7000}"#).unwrap();
        let set_mode = |mode| std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        set_mode(0o000);

        let e = Settings::load(&dir).unwrap_err();
        assert!(format!("{e:#}").contains(FILE_NAME), "{e:#}");
        let e = Settings::default().save(&dir).unwrap_err();
        assert!(e.to_string().contains("isn't overwritten"), "{e}");

        set_mode(0o600);
        assert_eq!(Settings::load(&dir).unwrap().listen_port, 7000);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
