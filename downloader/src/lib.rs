mod announcer;
pub mod api;
mod bencode;
pub mod blocklist;
mod bt_client;
pub mod check;
pub mod config;
pub mod control;
mod defs;
pub mod dht;
pub mod eta;
pub mod events;
pub mod external;
pub mod feed;
mod gate;
pub mod labels;
mod layers;
mod limiter;
pub mod logs;
mod lsd;
pub mod magnet;
mod merkle;
pub mod metadata;
mod mse;
pub mod net;
pub mod paths;
mod peer;
pub mod portmap;
pub mod priority;
mod protocol;
mod proxy;
pub mod resume;
pub mod session;
mod storage;
mod stream;
mod tally;
pub mod telemetry;
mod torrent;
pub mod torrent_swarm;
pub mod tuning;
pub mod utp;
mod webseed;
mod wire;

pub use announcer::TrackerState;
pub use blocklist::{Blocklist, BlocklistStatus};
pub use bt_client::BtClient;
pub use config::{
    ClientId, ClientIds, ClientPreset, Encryption, PeerIdFill, Proxy, ProxyKind, Settings, SettingsWatch,
};
pub use defs::{Identity, random_peer_id};
pub use dht::{Dht, DhtWatch};
pub use events::{Event, EventBus, Events, PeerSource, Stamped};
pub use labels::{Category, CategoryInfo, Labels};
pub use logs::LogBuffer;
pub use magnet::{MagnetLink, is_magnet_uri, parse_magnet};
pub use paths::{data_dir, default_download_dir};
pub use peer::PeerTransport;
pub use portmap::MappingState;
pub use resume::{ResumeData, ResumeSummary, list_resume_files};
pub use session::{
    FileInfo, PauseReason, PeerInfo, Progress, Reannounce, Session, SessionConfig, SessionStatus, TorrentId,
    TorrentState, TrackerInfo, TrackerRefusal,
};
pub use telemetry::Telemetry;
pub use torrent::{FilePriority, Torrent, TorrentFile, parse_torrent};
pub use torrent_swarm::TorrentSwarmStats;
pub use tuning::Tuning;
pub use utp::UtpWatch;
#[cfg(fuzzing)]
pub use wire::fuzz_peer_wire;

use anyhow::Context;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

/// Resolves whatever the user handed us -- a path to a `.torrent` file, or a magnet URI -- into
/// a `Torrent` ready for `BtClient::add_torrent`.
///
/// A `.torrent` returns basically immediately. A magnet has to go find its metadata on the
/// network first (announce to the magnet's trackers, then fetch the info dict from a peer over
/// BEP 9), so it can take a while and needs a working network; see `metadata::fetch`.
pub async fn load_source(
    source: &str,
    identity: Arc<Identity>,
    shutdown: CancellationToken,
    dht: DhtWatch,
    utp: UtpWatch,
    bus: EventBus,
) -> anyhow::Result<Loaded> {
    if is_magnet_uri(source) {
        let magnet = parse_magnet(source)?;
        let fetched = metadata::fetch(&magnet, identity, shutdown, dht, utp, bus).await?;
        Ok(Loaded {
            torrent: fetched.torrent,
            peers: fetched.peers,
        })
    } else {
        let bytes = tokio::fs::read(source)
            .await
            .with_context(|| format!("reading {source}"))?;
        Ok(Loaded {
            torrent: parse_torrent(&bytes)?,
            peers: vec![],
        })
    }
}

/// What `load_source` produces: the torrent, and any peers already known for it (a magnet's
/// metadata fetch meets plenty), to give the swarm a head start via `BtClient::add_peers`.
pub struct Loaded {
    pub torrent: Torrent,
    pub peers: Vec<std::net::SocketAddr>,
}
