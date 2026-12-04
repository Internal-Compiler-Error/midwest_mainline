//! User settings, kept in `<data dir>/settings.json`. Missing keys take their defaults, so
//! a file from an older version still loads and new settings appear with sensible values.

use crate::labels::Category;
use crate::paths::default_download_dir;
use crate::tuning::Tuning;
use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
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

/// What the client calls itself where a BitTorrent client says who it is: the peer id (in the
/// handshake and in tracker announces), `v` in the extended handshake (BEP 10), and the
/// `User-Agent` of HTTP requests to trackers and web seeds. `Settings::client` holds one to
/// pass for another client, the way a browser's user agent string can be changed; `PRESETS`
/// are ones copied from real clients.
///
/// Only the names change. The order of announce parameters, `numwant`, the handshake's
/// reserved bits and the extensions offered stay this client's, so a tracker that looks
/// closely can still tell, and one that restricts clients may count this against its rules.
/// The DHT's version tag isn't covered: no tracker sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientId {
    /// what the peer id starts with: `-qB5310-`, `A2-1-37-0-`
    pub peer_id_prefix: String,
    /// how the rest of the peer id's 20 bytes are made up, new every start
    pub peer_id_fill: PeerIdFill,
    /// the extended handshake's `v`
    pub name: String,
    pub user_agent: String,
}

/// What follows a peer id's prefix. Clients differ, and a tracker can see the difference.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PeerIdFill {
    /// any bytes at all (aria2, and this client)
    #[default]
    Bytes,
    /// letters, digits and `-_.!~*()`, which need no escaping in a URL (libtorrent, so
    /// qBittorrent and Deluge)
    UrlSafe,
    /// digits and lower-case letters, the last one chosen so that all of them, read as
    /// base-36 digits, sum to a multiple of 36 (Transmission)
    Base36Sum,
}

/// A `ClientId` copied from a real client, taken from a capture of that version's tracker
/// announce and handshakes (2026-11-29) and not from memory or documentation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ClientPreset {
    pub label: &'static str,
    pub client: ClientId,
}

/// The identities there are to choose from: this client's own and the ones copied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ClientIds {
    pub ours: ClientId,
    pub presets: Vec<ClientPreset>,
}

impl ClientIds {
    pub fn known() -> Self {
        Self {
            ours: ClientId::ours(),
            presets: ClientId::presets(),
        }
    }
}

impl ClientId {
    /// This client, at the version it was built as.
    pub fn ours() -> Self {
        Self {
            peer_id_prefix: "-DL0100-".into(),
            peer_id_fill: PeerIdFill::Bytes,
            name: concat!("downloader ", env!("CARGO_PKG_VERSION")).into(),
            user_agent: concat!("midwest_mainline/", env!("CARGO_PKG_VERSION")).into(),
        }
    }

    pub fn presets() -> Vec<ClientPreset> {
        let preset = |label, prefix: &str, peer_id_fill, name: &str, user_agent: &str| ClientPreset {
            label,
            client: ClientId {
                peer_id_prefix: prefix.into(),
                peer_id_fill,
                name: name.into(),
                user_agent: user_agent.into(),
            },
        };
        vec![
            preset(
                "qBittorrent 5.3.1",
                "-qB5310-",
                PeerIdFill::UrlSafe,
                "qBittorrent/5.3.1",
                "qBittorrent/5.3.1",
            ),
            preset(
                "Transmission 4.1.4",
                "-TR4140-",
                PeerIdFill::Base36Sum,
                "Transmission 4.1.4",
                "Transmission/4.1.4",
            ),
            preset(
                "aria2 1.37.0",
                "A2-1-37-0-",
                PeerIdFill::Bytes,
                "aria2/1.37.0",
                "aria2/1.37.0",
            ),
        ]
    }

    /// What's wrong with it, if anything: each part has to fit where it's sent.
    pub fn check(&self) -> Result<(), String> {
        let printable = |s: &str| s.bytes().all(|b| (0x20..0x7f).contains(&b));
        if self.peer_id_prefix.len() > 20 || !printable(&self.peer_id_prefix) {
            return Err("the peer id prefix is at most 20 printable ASCII characters".into());
        }
        if self.name.is_empty() || self.name.len() > 64 || !printable(&self.name) {
            return Err("the client name is 1 to 64 printable ASCII characters".into());
        }
        if self.user_agent.is_empty() || self.user_agent.len() > 128 || !printable(&self.user_agent) {
            return Err("the User-Agent is 1 to 128 printable ASCII characters".into());
        }
        Ok(())
    }

    /// A fresh peer id: the prefix, then the fill. New every start, so peers can't track us
    /// across sessions by it.
    pub fn peer_id(&self) -> [u8; 20] {
        const BASE36: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
        const URL_SAFE: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_.!~*()";
        let mut id = [0u8; 20];
        let prefix = &self.peer_id_prefix.as_bytes()[..self.peer_id_prefix.len().min(20)];
        id[..prefix.len()].copy_from_slice(prefix);
        let rest = &mut id[prefix.len()..];
        let mut rng = rand::rng();
        match self.peer_id_fill {
            PeerIdFill::Bytes => rand::Rng::fill_bytes(&mut rng, rest),
            PeerIdFill::UrlSafe => rest
                .iter_mut()
                .for_each(|b| *b = URL_SAFE[rand::random_range(0..URL_SAFE.len())]),
            PeerIdFill::Base36Sum => {
                let mut sum = 0;
                if let Some((last, others)) = rest.split_last_mut() {
                    for b in others {
                        let digit = rand::random_range(0..36usize);
                        sum += digit;
                        *b = BASE36[digit];
                    }
                    *last = BASE36[(36 - sum % 36) % 36];
                }
            }
        }
        id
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
    /// `Identity::dht_port`). 0, the default, is a free one found at each start (see
    /// `net::free_port`): port mapping follows it, and a fixed number is only for a port
    /// forwarded by hand. 6881, the port BitTorrent is known by, is also the first one a
    /// network that minds blocks, and the one another client on the machine has taken.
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
    /// another client to pass for; `None` is this one, at whatever version is running, so an
    /// upgrade isn't left announcing an old one. Next start.
    pub client: Option<ClientId>,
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
    /// the categories torrents are sorted into that have something said about them, by name
    /// (see `labels`); `Session::define_category` and `remove_category` change it
    pub categories: BTreeMap<String, Category>,
    /// how much memory, how many connections, how long to wait: see `tuning`, where each one
    /// says when a change to it applies
    pub tuning: Tuning,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            listen_port: 0,
            download_dir: default_download_dir(),
            dht: true,
            dht_read_only: false,
            max_peers_per_torrent: 0,
            download_limit: 0,
            upload_limit: 0,
            seed_ratio_limit: 0.0,
            encryption: Encryption::default(),
            client: None,
            utp: true,
            port_mapping: true,
            max_active_downloads: 0,
            interface: None,
            proxy: None,
            blocklist: None,
            blocked_addresses: vec![],
            categories: BTreeMap::new(),
            tuning: Tuning::default(),
        }
    }
}

impl Settings {
    /// Where a torrent added with `category` goes when nobody says where: the category's
    /// folder if it has one, else the download directory.
    pub fn dir_for(&self, category: Option<&str>) -> PathBuf {
        category
            .and_then(|name| self.categories.get(name))
            .and_then(|category| category.dir.clone())
            .unwrap_or_else(|| self.download_dir.clone())
    }

    /// Whether every category is one a torrent could be given: a proper name (as it would be
    /// kept, so without space around it) and, if it has a folder, an absolute one. An error
    /// is a sentence for the user.
    pub fn check_categories(&self) -> Result<(), String> {
        for (name, category) in &self.categories {
            if crate::labels::name(name)? != *name {
                return Err(format!("The category name {name:?} has space around it."));
            }
            if category.dir.as_ref().is_some_and(|dir| !dir.is_absolute()) {
                return Err(format!("The folder of the category {name} has to be an absolute path."));
            }
        }
        Ok(())
    }

    /// Whether going from `before` to these changes something that only a restart applies
    /// (the ones documented "next start").
    pub fn restart_needed(&self, before: &Settings) -> bool {
        self.listen_port != before.listen_port
            || self.dht != before.dht
            || self.dht_read_only != before.dht_read_only
            || self.encryption != before.encryption
            || self.client != before.client
            || self.utp != before.utp
            || self.port_mapping != before.port_mapping
            || self.interface != before.interface
            || self.proxy != before.proxy
            || self.tuning.restart_needed(&before.tuning)
    }

    /// What the client calls itself: `client` if it's set and fits where it's sent, else
    /// this client's own.
    pub fn client_id(&self) -> ClientId {
        match &self.client {
            Some(client) if client.check().is_ok() => client.clone(),
            Some(client) => {
                tracing::warn!(
                    "ignoring the client identity in the settings: {}",
                    client.check().unwrap_err()
                );
                ClientId::ours()
            }
            None => ClientId::ours(),
        }
    }

    /// `max_peers_per_torrent` with 0 read as no limit
    pub fn peer_cap(&self) -> usize {
        match self.max_peers_per_torrent {
            0 => usize::MAX,
            n => n,
        }
    }

    /// The settings in `config_dir`, or the defaults if there's no file yet. A file that
    /// doesn't parse is treated as absent rather than blocking startup, and moved aside to
    /// `settings.json.bad` so the next save doesn't destroy what the user had. One that can't
    /// be read at all (its permissions, say) is an error: it may hold perfectly good settings,
    /// and `save` leaves it alone until it can be read.
    pub fn load(config_dir: &Path) -> anyhow::Result<Self> {
        let path = config_dir.join(FILE_NAME);
        match std::fs::read(&path) {
            Ok(bytes) => Ok(Self::read(&bytes, &path).unwrap_or_else(|e| {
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

    /// The settings a file's bytes hold. A file somebody wrote by hand is taken as far as it
    /// can be, and what isn't taken is said: a key that names no setting is left out (it may
    /// be one of another version), and a tunable outside its range is moved into it.
    fn read(bytes: &[u8], path: &Path) -> serde_json::Result<Self> {
        let (mut settings, unknown) = Self::parse(bytes)?;
        for key in unknown {
            tracing::warn!("{}: there is no setting {key}, so it's ignored", path.display());
        }
        for problem in settings.tuning.problems() {
            tracing::warn!("{}: {problem} It's changed to fit.", path.display());
        }
        settings.tuning.repair();
        Ok(settings)
    }

    /// Settings from JSON, and the keys in it that name no setting, as paths (`tuning.memory.x`).
    pub fn parse(bytes: &[u8]) -> serde_json::Result<(Self, Vec<String>)> {
        let mut unknown = vec![];
        let mut json = serde_json::Deserializer::from_slice(bytes);
        let settings = serde_ignored::deserialize(&mut json, |path| unknown.push(path.to_string()))?;
        json.end()?;
        Ok((settings, unknown))
    }

    /// Writes the settings to `config_dir`, unless a file is there that can't be read: that one
    /// is the user's to sort out, not to be replaced by whatever this session runs with.
    pub fn save(&self, config_dir: &Path) -> anyhow::Result<()> {
        std::fs::create_dir_all(config_dir)?;
        let path = config_dir.join(FILE_NAME);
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
        let mut tuned = Settings::default();
        tuned.tuning.connections.half_open = 8;
        assert!(!tuned.restart_needed(&Settings::default()));
        tuned.tuning.utp.max_connections = 8;
        assert!(tuned.restart_needed(&Settings::default()));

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

    /// Each fill has the shape the client it copies was seen to send, and a fresh id every
    /// time.
    #[test]
    fn peer_ids_take_the_shape_of_the_client_they_copy() {
        for ClientPreset { label, client } in ClientId::presets() {
            client.check().unwrap();
            let id = client.peer_id();
            let prefix = client.peer_id_prefix.as_bytes();
            assert!(id.starts_with(prefix), "{label}");
            assert_ne!(id, client.peer_id(), "{label}");
            let rest = &id[prefix.len()..];
            match client.peer_id_fill {
                PeerIdFill::Bytes => {}
                PeerIdFill::UrlSafe => assert!(
                    rest.iter()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.!~*()".contains(b)),
                    "{label}"
                ),
                PeerIdFill::Base36Sum => {
                    let digits = rest.iter().map(|&b| (b as char).to_digit(36).expect("base 36"));
                    assert!(rest.iter().all(|b| !b.is_ascii_uppercase()), "{label}");
                    assert_eq!(digits.sum::<u32>() % 36, 0, "{label}");
                }
            }
        }
        // what Transmission 4.1.4 sent, which is where the sum rule was read from
        let sum: u32 = b"1ijfgea7dkmp".iter().map(|&b| (b as char).to_digit(36).unwrap()).sum();
        assert_eq!(sum % 36, 0);

        assert!(ClientId::ours().peer_id().starts_with(b"-DL0100-"));
        // a prefix that is the whole id leaves nothing to fill
        let whole = ClientId {
            peer_id_prefix: "-XX0000-abcdefghijkl".into(),
            peer_id_fill: PeerIdFill::Base36Sum,
            ..ClientId::ours()
        };
        assert_eq!(&whole.peer_id(), b"-XX0000-abcdefghijkl");
    }

    /// A client identity that wouldn't fit where it's sent is refused, and one already in a
    /// settings file is ignored for this client's own.
    #[test]
    fn a_client_identity_has_to_fit_where_it_is_sent() {
        let with = |change: fn(&mut ClientId)| {
            let mut client = ClientId::ours();
            change(&mut client);
            client
        };
        assert!(ClientId::ours().check().is_ok());
        assert!(with(|c| c.peer_id_prefix = "x".repeat(21)).check().is_err());
        assert!(with(|c| c.peer_id_prefix = "-é-".into()).check().is_err());
        assert!(with(|c| c.name = String::new()).check().is_err());
        assert!(with(|c| c.user_agent = "a\r\nX-Injected: 1".into()).check().is_err());

        let settings = Settings {
            client: Some(with(|c| c.user_agent = String::new())),
            ..Settings::default()
        };
        assert_eq!(settings.client_id(), ClientId::ours());
        let preset = ClientId::presets().remove(0).client;
        let settings = Settings {
            client: Some(preset.clone()),
            ..Settings::default()
        };
        assert_eq!(settings.client_id(), preset);
        assert!(settings.restart_needed(&Settings::default()));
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

    /// A file written by hand is taken as far as it can be: a key that names no setting is
    /// left out and a tunable outside its range is moved into it, and the rest stands.
    #[test]
    fn a_file_with_unknown_keys_and_values_out_of_range_still_loads() {
        let dir = std::env::temp_dir().join(format!("downloader-settings-tuning-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file = r#"{
            "listen_port": 7000,
            "no_such_setting": true,
            "tuning": {
                "sharing": {"upload_slots": 0, "gone_in_this_version": 3},
                "connections": {"half_open": 32}
            }
        }"#;
        assert_eq!(
            Settings::parse(file.as_bytes()).unwrap().1,
            ["no_such_setting", "tuning.sharing.gone_in_this_version"]
        );

        std::fs::write(dir.join(FILE_NAME), file).unwrap();
        let loaded = Settings::load(&dir).unwrap();
        assert_eq!(loaded.listen_port, 7000);
        assert_eq!(loaded.tuning.connections.half_open, 32);
        assert_eq!(loaded.tuning.sharing.upload_slots, 1, "the least it may be");
        assert_eq!(loaded.tuning.check(), Ok(()));
        assert!(
            dir.join(FILE_NAME).exists(),
            "nothing was wrong enough to set the file aside"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A settings file that can't be read is an error rather than the defaults, and the next
    /// save leaves it be.
    #[test]
    fn an_unreadable_file_is_kept() {
        if !crate::test_support::file_modes_bind_us() {
            return;
        }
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
