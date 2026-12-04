//! A multi-torrent download session, with all the orchestration a UI would otherwise have to
//! do itself: owning a runtime, resolving sources (file or magnet), driving the client, saving
//! resume data, tracking transfer rates, and cleaning up on removal.
//!
//! The point is that a front end shouldn't need to know about tokio, channels, or the shape of
//! the client at all. It calls [`Session::add`] with whatever the user typed, calls
//! [`Session::torrents`] whenever it wants to draw, and renders the [`TorrentState`]s it gets
//! back.

use crate::announcer::{TrackerState, TrackerStatus};
use crate::blocklist::{Blocklist, BlocklistStatus};
use crate::config::{Settings, SettingsWatch};
use crate::defs::Identity;
use crate::dht::{Dht, DhtWatch};
use crate::eta::{Pace, TimeLeft};
use crate::events::{Event, EventBus, Events};
use crate::feed::{Feed, FeedKey, Found};
use crate::labels::{Category, CategoryInfo, Labels};
use crate::net::{InterfaceStatus, Net};
use crate::paths::Dirs;
use crate::peer::{PeerSnapshot, PeerTransport};
use crate::portmap::MappingState;
use crate::resume::{
    Modes, ResumeData, ResumeInputs, ResumeSummary, keep_saving, list_resume_files, scan_resume_files,
};
use crate::torrent::{FilePriority, Torrent};
use crate::torrent_swarm::{Reach, TorrentSwarmStats};
use crate::utp::UtpWatch;
use crate::{BtClient, Loaded, load_source};
use anyhow::Context;
use bitvec::prelude::*;
use midwest_mainline::types::InfoHash;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{File, TryLockError};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::runtime::{Handle, Runtime};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Identifies a torrent within one session, from `add`/`resume` until `remove`.
pub type TorrentId = u64;

/// Everything a front end needs to render one torrent, with no channels or futures in sight.
/// Serializes as JSON a web front end can take as it is: tagged by `kind`, `elapsed` in
/// milliseconds.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TorrentState {
    /// Resolving a source into a torrent. For a magnet this means announcing to its trackers
    /// and fetching metadata from a peer, which can take a while; `elapsed` is for showing
    /// that something is still happening.
    Resolving {
        source: String,
        #[serde(rename = "elapsed_ms", serialize_with = "json::millis")]
        elapsed: Duration,
    },
    /// Running: downloading, or seeding once `Progress::completed`, which is the same thing to
    /// a front end (peers, rates, the pause button) but for the label
    Downloading(Progress),
    /// Stopped by the user, or by the seeding ratio limit (`reason` says which): no
    /// connections, files and progress kept, ready to `unpause`
    Paused {
        #[serde(flatten)]
        progress: Progress,
        reason: PauseReason,
    },
    /// Known, and waiting for the user to say which files they want and where
    /// (`Session::add_asking`); nothing is on disk or being downloaded until `Session::start`.
    /// `files` carry what a magnet's `so=` preselected.
    Choosing {
        info_hash: String,
        name: String,
        /// the folder suggested when it was added
        root: String,
        files: Vec<FileInfo>,
        total_size: u64,
    },
    /// Waiting for one of `Settings::max_active_downloads` slots; starts by itself
    Queued(Progress),
    /// Re-hashing the files on disk (`recheck`); goes back to downloading or paused after
    Checking {
        name: String,
        checked_pieces: usize,
        total_pieces: usize,
    },
    /// Its files are on their way to another folder (`Session::move_to`), with the torrent
    /// stopped meanwhile; goes back to whichever of running, paused or queued it was in after.
    /// `total_bytes` stays 0 for a rename, which is over at once; a copy across volumes counts.
    Moving {
        info_hash: String,
        name: String,
        /// where its files are
        root: String,
        to: String,
        moved_bytes: u64,
        total_bytes: u64,
    },
    Failed {
        source: String,
        error: String,
    },
}

impl TorrentState {
    /// The progress of a torrent that's known and not being checked: running, paused or
    /// queued.
    pub fn progress(&self) -> Option<&Progress> {
        match self {
            TorrentState::Downloading(p) | TorrentState::Paused { progress: p, .. } | TorrentState::Queued(p) => {
                Some(p)
            }
            TorrentState::Resolving { .. }
            | TorrentState::Choosing { .. }
            | TorrentState::Checking { .. }
            | TorrentState::Moving { .. }
            | TorrentState::Failed { .. } => None,
        }
    }
}

/// What stopped a paused torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PauseReason {
    User,
    /// it's complete and has uploaded `Settings::seed_ratio_limit` times its size; unpausing
    /// stops it again at once unless the limit has been raised past its ratio
    RatioReached,
}

/// A flat snapshot of download progress, in the units a UI wants to display.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Progress {
    /// 40 hex digits, what the event bus names the torrent by
    pub info_hash: String,
    pub name: String,
    /// the directory the files are under
    pub root: String,
    pub files: Vec<FileInfo>,
    pub total_size: u64,
    pub downloaded: u64,
    /// bytes received that we already had: endgame races, and stray blocks
    pub wasted: u64,
    pub uploaded: u64,
    pub left: u64,
    pub verified_pieces: usize,
    pub total_pieces: usize,
    pub completed: bool,
    pub download_bps: f64,
    pub upload_bps: f64,
    /// when it would be done, as a range (see `eta`); None when it's complete, not running,
    /// or nothing is arriving
    pub time_left: Option<TimeLeft>,
    /// The connected peers. Of a paused torrent, the ones it had when it stopped, as they
    /// were then and with nothing moving; after a restart only their addresses are known.
    pub peers: Vec<PeerInfo>,
    /// how it stands with the addresses it has tried; None unless it's running
    pub reach: Option<Reach>,
    /// pieces are fetched in order, see `Session::set_sequential`
    pub sequential: bool,
    /// each file's first and last pieces are fetched first, see `Session::set_edges_first`
    pub edges_first: bool,
    /// BEP 16, see `Session::set_super_seed`
    pub super_seed: bool,
    /// BEP 27: its peers come from its own trackers alone, and no tracker can be added to it
    /// (see `Session::add_tracker`)
    pub private: bool,
    /// the trackers and the DHT; empty while paused
    pub trackers: Vec<TrackerInfo>,
    /// BEP 46: the DHT key it updates through, if it does
    pub feed: Option<Feed>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TrackerInfo {
    /// the announce URL, or "DHT"; a hybrid's second row for a source says "(v2 hash)"
    pub url: String,
    /// the tracker as `Session::remove_tracker` and `Session::reannounce` take it; `None` for
    /// the DHT, which is no tracker
    pub tracker: Option<String>,
    /// BEP 28: a peer told us of it. It's announced to like the others, but isn't in the list
    /// that's kept, so `Session::remove_tracker` has nothing to take off
    pub from_peers: bool,
    pub reannounce: Reannounce,
    /// as `state` ("pending", "working" or "failed") and, when failed, `error`
    #[serde(flatten, serialize_with = "json::tracker_state")]
    pub state: TrackerState,
    /// peers the last announce returned
    pub peers: usize,
    pub next_announce_secs: Option<u64>,
    /// the swarm's size as this tracker counts it; `None` where it hasn't said
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    /// times the torrent has been downloaded to completion
    pub downloaded: Option<u32>,
}

/// Whether a source can be asked for an announce now, see `Session::reannounce`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Reannounce {
    Allowed,
    /// it was announced to too recently; allowed in `secs`
    After {
        secs: u64,
    },
    /// the DHT, and a URL nothing here can announce to
    Never,
}

/// Why `Session::add_tracker` or `Session::reannounce` did nothing. Displays as a sentence
/// for the user.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrackerRefusal {
    /// no such torrent, or it isn't known yet (a magnet still fetching its metadata)
    NotKnown,
    /// what's wrong with the URL
    NotATracker(String),
    /// BEP 27: a private torrent's peers are to come from the trackers it names alone, and
    /// adding one would tell a tracker its owner never chose that we're in its swarm
    Private,
    AlreadyListed,
    /// it's paused, queued or being checked, so nothing announces it
    NotRunning,
    NoSuchTracker,
    /// every tracker asked was announced to too recently; the soonest can be asked after this
    TooSoon(Duration),
}

impl std::fmt::Display for TrackerRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TrackerRefusal::NotKnown => write!(f, "The torrent isn't known yet."),
            TrackerRefusal::NotATracker(why) => write!(f, "That isn't a tracker this app can announce to: {why}."),
            TrackerRefusal::Private => write!(
                f,
                "This torrent is private: its peers come from the trackers it came with, and no other tracker can be added."
            ),
            TrackerRefusal::AlreadyListed => write!(f, "That tracker is already in the list."),
            TrackerRefusal::NotRunning => write!(f, "The torrent isn't running, so it isn't being announced."),
            TrackerRefusal::NoSuchTracker => write!(f, "There's no tracker to announce to."),
            TrackerRefusal::TooSoon(wait) => {
                let secs = wait.as_secs_f64().ceil() as u64;
                let wait = match secs {
                    0..60 => format!("{secs} s"),
                    _ => format!("{} min {} s", secs / 60, secs % 60),
                };
                write!(f, "Announced to too recently; it can be asked again in {wait}.")
            }
        }
    }
}

impl std::error::Error for TrackerRefusal {}

impl Progress {
    /// Uploaded over the torrent's whole life as a share of its size, what the seeding
    /// ratio limit compares against.
    pub fn ratio(&self) -> f64 {
        if self.total_size == 0 {
            0.0
        } else {
            self.uploaded as f64 / self.total_size as f64
        }
    }
}

/// One of a torrent's files.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FileInfo {
    pub path: String,
    pub size: u64,
    /// whether the user wants it downloaded; see `Session::select_files`
    pub selected: bool,
    /// how soon, among the selected files; see `Session::set_file_priorities`
    pub priority: FilePriority,
    /// how many of its bytes are here and verified, selected or not: a skipped file has
    /// what the pieces it shares with a wanted one brought
    pub have: u64,
    /// BEP 47 padding: part of the piece stream, never on disk, nothing to show
    pub pad: bool,
}

/// A torrent's files with the user's choice of them; a file past the end of `selected` or
/// `priorities` is wanted, at normal priority. `verified` is the pieces it has, if any could
/// be had yet.
fn file_infos(
    torrent: &Torrent,
    selected: &[bool],
    priorities: &[FilePriority],
    verified: Option<&BitSlice<u8, Msb0>>,
) -> Vec<FileInfo> {
    let had = verified.map(|verified| torrent.bytes_had(verified));
    torrent
        .files
        .iter()
        .enumerate()
        .map(|(i, file)| FileInfo {
            path: file.path.display().to_string(),
            size: file.len,
            selected: selected.get(i).copied().unwrap_or(true),
            priority: priorities.get(i).copied().unwrap_or_default(),
            have: had.as_ref().map_or(0, |had| had[i]),
            pad: file.attr.pad,
        })
        .collect()
}

/// One connected peer, ready to render.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PeerInfo {
    pub addr: String,
    pub client: String,
    /// the share of the torrent the peer has, in 0.0..=1.0
    pub progress: f32,
    pub downloaded: u64,
    pub uploaded: u64,
    pub download_bps: f64,
    pub upload_bps: f64,
    pub choked_us: bool,
    pub choked_them: bool,
    pub interested_us: bool,
    pub interested_them: bool,
    pub encrypted: bool,
    pub transport: PeerTransport,
    /// `transport` is uTP: what said so before `transport` did, kept for clients that read it
    pub utp: bool,
}

impl Progress {
    /// Fraction of pieces verified, in 0.0..=1.0. Zero-piece torrents can't happen from a valid
    /// file, but clamping keeps this total for a UI that divides by it.
    pub fn fraction(&self) -> f32 {
        if self.total_pieces == 0 {
            return 0.0;
        }
        (self.verified_pieces as f32 / self.total_pieces as f32).clamp(0.0, 1.0)
    }
}

/// What `launch` needs to start a torrent once its source has been resolved.
struct Resolved {
    torrent: Torrent,
    root: PathBuf,
    verified: BitBox<u8, Msb0>,
    /// it comes from a resume file: its files are expected to exist already (checked, not
    /// created), and it has been away a while, so a key it follows is polled soon
    resumed: bool,
    /// start paused rather than downloading
    paused: Option<PauseReason>,
    /// peers already known for it, handed to the swarm right away
    peers: Vec<std::net::SocketAddr>,
    /// one flag per file
    selected: Vec<bool>,
    /// one per file
    priorities: Vec<FilePriority>,
    /// bytes uploaded in earlier sessions
    uploaded: u64,
    modes: Modes,
    labels: Labels,
    /// when it was added, as its resume file has it; none for a torrent new to the session,
    /// which was added when its entry was made
    added: Option<u64>,
    /// BEP 46: the key it follows
    feed: Option<Feed>,
}

impl Resolved {
    /// A torrent new to the session: nothing verified, every file selected.
    fn new(loaded: Loaded, root: PathBuf) -> Self {
        let Loaded { torrent, peers } = loaded;
        Self {
            verified: bitvec![u8, Msb0; 0; torrent.num_pieces()].into_boxed_bitslice(),
            selected: vec![true; torrent.files.len()],
            priorities: vec![FilePriority::Normal; torrent.files.len()],
            torrent,
            root,
            resumed: false,
            paused: None,
            peers,
            uploaded: 0,
            modes: Modes::default(),
            labels: Labels::default(),
            added: None,
            feed: None,
        }
    }

    /// Takes a switch flipped before the torrent was known. A file selection or priorities can
    /// only fit by chance, since the files weren't known either.
    fn switch(&mut self, switch: Switch) {
        match switch {
            Switch::Files(selected) => {
                if selected.len() == self.selected.len() {
                    self.selected = selected;
                }
            }
            Switch::Priorities(priorities) => {
                if priorities.len() == self.priorities.len() {
                    self.priorities = priorities;
                }
            }
            Switch::Sequential(on) => self.modes.sequential = on,
            Switch::EdgesFirst(on) => self.modes.edges_first = on,
            Switch::SuperSeed(on) => self.modes.super_seed = on,
            Switch::Category(_) | Switch::Tags(_) | Switch::DropCategory(_) => {
                switch.label(&mut self.labels);
            }
            Switch::AddTracker(_) | Switch::RemoveTracker(_) => {
                let mut trackers = self.torrent.all_trackers();
                if switch.edit(&mut trackers) {
                    self.torrent.announce_tiers = trackers.into_iter().map(|t| vec![t]).collect();
                }
            }
        }
    }

    /// Picks a torrent back up from its resume file. Blocking.
    fn read(path: &Path) -> anyhow::Result<Self> {
        let data = ResumeData::read(path)?;
        let torrent = data.to_torrent()?;
        Ok(Self {
            selected: data.selected,
            priorities: data.priorities,
            torrent,
            root: data.root,
            verified: data.verified,
            resumed: true,
            paused: match (data.paused, data.ratio_reached) {
                (false, _) => None,
                (true, false) => Some(PauseReason::User),
                (true, true) => Some(PauseReason::RatioReached),
            },
            peers: data.peers,
            uploaded: data.uploaded,
            modes: data.modes,
            labels: data.labels,
            added: data.added,
            feed: data.feed,
        })
    }
}

/// What resolving a source needs from the session, for a torrent's task to take along.
#[derive(Clone)]
struct Loader {
    identity: Arc<Identity>,
    dht: DhtWatch,
    utp: UtpWatch,
    bus: EventBus,
}

impl Loader {
    async fn load(&self, source: &str, cancel: CancellationToken) -> anyhow::Result<Loaded> {
        let Self {
            identity,
            dht,
            utp,
            bus,
        } = self.clone();
        load_source(source, identity, cancel, dht, utp, bus).await
    }
}

/// What changes what a torrent is doing; the user's, except `Shutdown` and the two the
/// running torrent comes to by itself.
#[derive(Debug)]
enum Action {
    Pause,
    /// a pause by the seeding ratio limit
    RatioReached,
    /// it has something to download again, and no slot to do it in
    Requeue,
    Unpause,
    /// the user's answer for a torrent that's `Choosing`
    Start {
        root: PathBuf,
        selected: Vec<bool>,
        priorities: Vec<FilePriority>,
    },
    Recheck,
    /// its files to another folder, `reply` told how that went
    Move {
        to: PathBuf,
        reply: MoveReply,
    },
    /// the file or folder at `from`, relative to its root, to `name`; `reply` told how that went
    Rename {
        from: PathBuf,
        name: String,
        reply: MoveReply,
    },
    Remove {
        delete_files: bool,
    },
    Shutdown,
}

/// The answer to `Session::move_to` or `Session::rename`: how it went, in words to show the
/// user if it didn't.
type MoveReply = tokio::sync::oneshot::Sender<Result<(), String>>;

/// Turns down a move the torrent can't make in the state it's in.
fn refuse_move(reply: MoveReply, why: &str) {
    let _ = reply.send(Err(why.to_string()));
}

/// A per-torrent choice that holds whatever the torrent is doing.
enum Switch {
    Files(Vec<bool>),
    Priorities(Vec<FilePriority>),
    Sequential(bool),
    EdgesFirst(bool),
    SuperSeed(bool),
    Category(Option<String>),
    Tags(BTreeSet<String>),
    /// out of this category, if it's in it: the category is being deleted
    DropCategory(String),
    AddTracker(String),
    /// every listed URL that names this tracker
    RemoveTracker(String),
}

/// What a front end can do to a torrent; the torrent's task carries it out.
enum Command {
    Act(Action),
    Set(Switch),
    /// Carries nothing out: the task answers it as it comes to it, which tells whoever holds
    /// the other end that every command sent before it has been carried out.
    Mark(tokio::sync::oneshot::Sender<()>),
}

/// A torrent's task's side of the user: the commands its entry sends, the switches they
/// set, and the session's shutdown.
struct Controls {
    commands: mpsc::UnboundedReceiver<Command>,
    cancel: CancellationToken,
    /// the file selection, read by the resume saver and shown in the phase
    selected: watch::Sender<Vec<bool>>,
    priorities: watch::Sender<Vec<FilePriority>>,
    modes: watch::Sender<Modes>,
    /// the tracker list, read by the resume saver and the session's entry
    trackers: watch::Sender<Vec<String>>,
    /// the category and tags, read by those two as well
    labels: watch::Sender<Labels>,
    /// when the torrent was added: now for one new to the session, and for one picked back up
    /// what its resume file says, once that's read
    added: watch::Sender<Option<u64>>,
}

impl Controls {
    /// The next command; `Shutdown` once the session is going away.
    async fn recv(&mut self) -> Command {
        tokio::select! {
            _ = self.cancel.cancelled() => Command::Act(Action::Shutdown),
            command = self.commands.recv() => command.unwrap_or(Command::Act(Action::Shutdown)),
        }
    }

    /// The next action. A switch that comes first is recorded, and passed on to the swarm
    /// `running` names, if any; that returns `None`, for a caller that shows the switches.
    async fn next(&mut self, running: Option<(&BtClient, &InfoHash)>) -> Option<Action> {
        loop {
            match self.recv().await {
                Command::Act(action) => return Some(action),
                Command::Set(switch) => {
                    self.set(switch, running);
                    return None;
                }
                Command::Mark(reached) => {
                    let _ = reached.send(());
                }
            }
        }
    }

    fn set(&self, switch: Switch, running: Option<(&BtClient, &InfoHash)>) {
        if let Some((client, info_hash)) = running {
            match &switch {
                Switch::Files(selected) => client.select_files(info_hash, selected.clone()),
                Switch::Priorities(priorities) => client.set_file_priorities(info_hash, priorities.clone()),
                Switch::Sequential(on) => client.set_sequential(info_hash, *on),
                Switch::EdgesFirst(on) => client.set_edges_first(info_hash, *on),
                Switch::SuperSeed(on) => client.set_super_seed(info_hash, *on),
                Switch::Category(_)
                | Switch::Tags(_)
                | Switch::DropCategory(_)
                | Switch::AddTracker(_)
                | Switch::RemoveTracker(_) => {}
            }
        }
        match switch {
            Switch::Files(selected) => {
                self.selected.send_replace(selected);
            }
            Switch::Priorities(priorities) => {
                self.priorities.send_replace(priorities);
            }
            Switch::Sequential(on) => self.modes.send_modify(|m| m.sequential = on),
            Switch::EdgesFirst(on) => self.modes.send_modify(|m| m.edges_first = on),
            Switch::SuperSeed(on) => self.modes.send_modify(|m| m.super_seed = on),
            Switch::Category(_) | Switch::Tags(_) | Switch::DropCategory(_) => self.label(&switch),
            Switch::AddTracker(_) | Switch::RemoveTracker(_) => {
                if self.trackers.send_if_modified(|trackers| switch.edit(trackers))
                    && let Some((client, info_hash)) = running
                {
                    client.set_trackers(info_hash, &self.trackers.borrow());
                }
            }
        }
    }
}

impl Controls {
    /// Shows a change of category or tags; other switches show nothing here.
    fn label(&self, switch: &Switch) {
        self.labels.send_if_modified(|labels| switch.label(labels));
    }
}

impl Switch {
    /// Applies a change of category or tags to `labels`; whether that changed anything.
    /// Other switches change nothing there.
    fn label(&self, labels: &mut Labels) -> bool {
        let before = labels.clone();
        match self {
            Switch::Category(category) => labels.category = category.clone(),
            Switch::Tags(tags) => labels.tags = tags.clone(),
            Switch::DropCategory(name) if labels.category.as_ref() == Some(name) => labels.category = None,
            _ => {}
        }
        *labels != before
    }

    /// Applies a tracker edit to `trackers`; whether that changed anything. Other switches
    /// change nothing there.
    fn edit(&self, trackers: &mut Vec<String>) -> bool {
        match self {
            Switch::AddTracker(url) if !trackers.iter().any(|t| same_tracker(t, url)) => {
                trackers.push(url.clone());
                true
            }
            Switch::RemoveTracker(url) => {
                let before = trackers.len();
                trackers.retain(|t| !same_tracker(t, url));
                trackers.len() != before
            }
            _ => false,
        }
    }
}

/// Whether two tracker URLs name the same tracker, as the announcers tell them apart.
fn same_tracker(a: &str, b: &str) -> bool {
    match (url::Url::parse(a), url::Url::parse(b)) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}

/// The task that owns one torrent for its whole life in the session: resolves the source,
/// puts the torrent in the client and takes it out again on pause, unpause, remove, and
/// shutdown, and keeps the resume file current in between.
struct TorrentTask {
    /// its entry's
    id: TorrentId,
    client: BtClient,
    bus: EventBus,
    /// what the user gave, for naming a torrent that failed before it was known
    source: String,
    resume_dir: PathBuf,
    phase: watch::Sender<Phase>,
    controls: Controls,
    /// the session's active-download slots, see `Settings::max_active_downloads`
    slots: Arc<Slots>,
    /// known before resolving for a magnet or a resume file (read first thing, see `run`);
    /// names the resume file to delete if removal comes before the torrent is known
    info_hash: Option<InfoHash>,
    /// the resume file this came from, if it did: what a failed torrent is retried from
    /// when its info hash isn't known (the file doesn't parse)
    resume_path: Option<PathBuf>,
    /// stop once the torrent is known and wait for the user's `Start` (`Session::add_asking`)
    ask: bool,
    /// the info hashes the session's entries have to themselves, see `Claim`
    claimed: Claimed,
    settings: SettingsWatch,
    /// bytes uploaded in earlier stretches of this torrent's life, including earlier
    /// sessions (from the resume file); the running swarm's own count is added on top
    uploaded_before: u64,
    /// The peers of the last running stretch as it ended (of an earlier session's, their
    /// addresses): what a paused torrent shows, what the resume file of a stopped one keeps,
    /// and who the next stretch dials first.
    last_peers: Vec<PeerSnapshot>,
    /// the bitfield the resume file on disk holds, see `ResumeInputs::persisted`
    persisted: BitBox<u8, Msb0>,
    /// BEP 46, read by the resume saver and the session's entry
    feed: watch::Sender<Option<Feed>>,
    /// where a followed key's newer version goes, for the session to add
    updates: mpsc::UnboundedSender<FeedUpdate>,
    readds: mpsc::UnboundedSender<Readd>,
}

/// A newer version of a torrent that follows a DHT key (BEP 46), for the session to add.
struct FeedUpdate {
    previous: Arc<Torrent>,
    root: PathBuf,
    key: FeedKey,
    found: Found,
    /// the predecessor's feed, marked superseded only once the update has resolved: until
    /// then the predecessor is still the follower, so quitting early loses nothing
    previous_feed: watch::Sender<Option<Feed>>,
    /// the predecessor's file selection, priorities and modes, carried over
    selected: Vec<bool>,
    priorities: Vec<FilePriority>,
    modes: Modes,
    labels: Labels,
    /// told whether the update took over; dropped untold if it never resolved, for the
    /// predecessor to follow on
    taken: tokio::sync::oneshot::Sender<bool>,
}

type Claimed = Arc<Claims>;

/// Who has which info hash to themselves, see `Claim`.
#[derive(Default)]
struct Claims {
    /// the entry holding each, and whether it has been removed and is only cleaning up
    held: std::sync::Mutex<HashMap<InfoHash, (TorrentId, bool)>>,
    released: Notify,
    /// the entries showing a failure, see `FailedMark`
    failed: std::sync::Mutex<HashSet<TorrentId>>,
}

impl Claims {
    /// Whether the entry holding `info_hash` is one that failed.
    fn held_by_failed(&self, info_hash: InfoHash) -> bool {
        let holder = self.held.lock().unwrap().get(&info_hash).map(|(id, _)| *id);
        holder.is_some_and(|id| self.failed.lock().unwrap().contains(&id))
    }

    /// The entry is gone from the session; one that wants its torrent waits for it to finish.
    fn leaving(&self, id: TorrentId) {
        for (holder, leaving) in self.held.lock().unwrap().values_mut() {
            if *holder == id {
                *leaving = true;
            }
        }
    }
}

/// An info hash one entry has to itself: a second entry for the same torrent fails rather
/// than sharing (or truncating) its files and resume file. Let go when the entry's task ends.
struct Claim {
    claimed: Claimed,
    info_hash: InfoHash,
}

impl Claim {
    /// `None` if another entry holds it; one that was removed is waited out, so its files and
    /// resume file are dealt with before this entry touches them.
    async fn take(claimed: &Claimed, id: TorrentId, info_hash: InfoHash) -> Option<Self> {
        use std::collections::hash_map::Entry;
        loop {
            // registered before looking, so a release between the look and the wait isn't missed
            let released = claimed.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            match claimed.held.lock().unwrap().entry(info_hash) {
                Entry::Vacant(vacant) => {
                    vacant.insert((id, false));
                    return Some(Self {
                        claimed: claimed.clone(),
                        info_hash,
                    });
                }
                Entry::Occupied(held) if !held.get().1 => return None,
                Entry::Occupied(_) => {}
            }
            released.await;
        }
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.claimed.held.lock().unwrap().remove(&self.info_hash);
        self.claimed.released.notify_waiters();
    }
}

/// Marks an entry failed in `Claims` for as long as it's kept.
struct FailedMark {
    claimed: Claimed,
    id: TorrentId,
}

impl FailedMark {
    fn new(claimed: &Claimed, id: TorrentId) -> Self {
        claimed.failed.lock().unwrap().insert(id);
        Self {
            claimed: claimed.clone(),
            id,
        }
    }
}

impl Drop for FailedMark {
    fn drop(&mut self) {
        self.claimed.failed.lock().unwrap().remove(&self.id);
    }
}

/// A `.torrent` file's entry that, once the file was parsed, found its torrent held by a
/// failed entry: the session takes it as asking for that one again (see
/// `Session::retry_failed`), and `proceed` is told whether this entry is to go on with the
/// torrent. Dropped untold if the session dropped the entry, the failed one having been
/// rechecked in its place.
struct Readd {
    id: TorrentId,
    info_hash: InfoHash,
    proceed: tokio::sync::oneshot::Sender<bool>,
}

/// What of a failed torrent belongs to its entry, to clean up on removal and retry from.
enum Owned {
    /// it duplicates another entry's torrent, and everything on disk is that one's
    Nothing,
    Torrent {
        torrent: Arc<Torrent>,
        root: PathBuf,
    },
    /// it failed before the torrent was known; see `TorrentTask::info_hash` and `resume_path`
    Unresolved,
}

impl TorrentTask {
    async fn run<F, Fut>(mut self, resolve: F)
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = anyhow::Result<Resolved>>,
    {
        if self.info_hash.is_none()
            && let Some(path) = self.resume_path.clone()
        {
            let read = tokio::task::spawn_blocking(move || ResumeSummary::read(&path)).await;
            self.info_hash = read.ok().and_then(Result::ok).map(|summary| summary.info_hash);
            let known = self.info_hash;
            self.phase.send_modify(|phase| {
                if let Phase::Resolving { info_hash, .. } = phase {
                    *info_hash = known;
                }
            });
        }
        // a magnet or resume file names its torrent up front, so a duplicate fails at once
        let mut claim = None;
        if let Some(info_hash) = self.info_hash {
            claim = Claim::take(&self.claimed, self.id, info_hash).await;
            if claim.is_none() {
                self.info_hash = None;
                self.fail("this torrent is already added".to_string(), &Owned::Nothing)
                    .await;
                return;
            }
        }
        let mut resolve = std::pin::pin!(resolve(self.controls.cancel.clone()));
        // a pause or unpause asked for while still resolving, and the switches flipped, apply
        // once resolved, over what the resume file says
        let mut pause_asked = None;
        let mut switched = vec![];
        let resolved = loop {
            tokio::select! {
                resolved = &mut resolve => break resolved,
                command = self.controls.recv() => match command {
                    // a resume file is read in a moment, and has to go with the torrent;
                    // anything else has written nothing yet
                    Command::Act(Action::Remove { delete_files }) if self.resume_path.is_some() => {
                        tokio::select! {
                            resolved = &mut resolve => match resolved {
                                Ok(resolved) => self.remove_files(&resolved.torrent, &resolved.root, delete_files).await,
                                Err(_) => self.remove_unresolved(),
                            },
                            _ = self.controls.cancel.cancelled() => {}
                        }
                        return;
                    }
                    Command::Act(Action::Remove { .. } | Action::Shutdown) => return,
                    Command::Act(Action::Pause) => pause_asked = Some(true),
                    Command::Act(Action::Unpause) => pause_asked = Some(false),
                    Command::Set(switch) => {
                        // a category shows at once, on a magnet that may be a while yet
                        self.controls.label(&switch);
                        switched.push(switch);
                    }
                    Command::Mark(reached) => {
                        let _ = reached.send(());
                    }
                    Command::Act(Action::Move { reply, .. }) => {
                        refuse_move(reply, "It can be moved once its files are known.")
                    }
                    Command::Act(Action::Rename { reply, .. }) => {
                        refuse_move(reply, "Its files can be renamed once they are known.")
                    }
                    // there's nothing on disk to check yet, nor any ratio
                    // nor, before it's known, anything to start
                    Command::Act(Action::Recheck | Action::RatioReached | Action::Requeue | Action::Start { .. }) => {}
                },
            }
        };
        let mut resolved = resolved.map(|mut resolved| {
            if let Some(pause) = pause_asked {
                resolved.paused = pause.then_some(PauseReason::User);
            }
            switched.into_iter().for_each(|switch| resolved.switch(switch));
            self.controls.labels.send_replace(resolved.labels.clone());
            resolved
        });

        if self.ask
            && let Ok(found) = &mut resolved
        {
            // shown as it is, and left alone until the user says where it goes and which
            // files they want; nothing has been written, so going away costs nothing
            self.phase.send_replace(Phase::Choosing {
                torrent: Arc::new(found.torrent.clone()),
                root: found.root.clone(),
                selected: found.selected.clone(),
                priorities: found.priorities.clone(),
            });
            loop {
                match self.controls.recv().await {
                    Command::Act(Action::Start {
                        root,
                        selected,
                        priorities,
                    }) => {
                        found.root = root;
                        found.switch(Switch::Files(selected));
                        found.switch(Switch::Priorities(priorities));
                        break;
                    }
                    Command::Act(Action::Remove { .. } | Action::Shutdown) => return,
                    Command::Set(switch) => {
                        found.switch(switch);
                        self.controls.labels.send_replace(found.labels.clone());
                    }
                    Command::Act(Action::Move { reply, .. }) => {
                        refuse_move(reply, "Nothing is on disk yet; where it goes is chosen as it starts.")
                    }
                    Command::Act(Action::Rename { reply, .. }) => {
                        refuse_move(reply, "Its files can be renamed once it has started.")
                    }
                    Command::Mark(reached) => {
                        let _ = reached.send(());
                    }
                    Command::Act(_) => {}
                }
            }
        }

        let mut recheck_first = false;
        loop {
            let (error, owned) = match resolved {
                Err(e) => (format!("{e:#}"), Owned::Unresolved),
                Ok(resolved) => {
                    let info_hash = resolved.torrent.info_hash;
                    if claim.is_none() {
                        claim = Claim::take(&self.claimed, self.id, info_hash).await;
                        if claim.is_none() && self.claimed.held_by_failed(info_hash) {
                            match self.readd(info_hash).await {
                                Some(true) => claim = Claim::take(&self.claimed, self.id, info_hash).await,
                                Some(false) => {}
                                None => return,
                            }
                        }
                    }
                    if claim.is_none() {
                        self.info_hash = None;
                        (format!("{} is already added", resolved.torrent.name), Owned::Nothing)
                    } else {
                        match self.drive(resolved, recheck_first).await {
                            Some(failed) => failed,
                            None => return,
                        }
                    }
                }
            };
            let Some((path, recheck)) = self.fail(error, &owned).await else {
                return;
            };
            recheck_first = recheck;
            resolved = self.reload(path, recheck).await;
        }
    }

    /// Asks the session to retry the failed entry holding `info_hash`, see `Readd`: whether
    /// this entry is to go on with the torrent, or `None` if it's gone from the session.
    async fn readd(&mut self, info_hash: InfoHash) -> Option<bool> {
        let (proceed, answer) = tokio::sync::oneshot::channel();
        self.readds
            .send(Readd {
                id: self.id,
                info_hash,
                proceed,
            })
            .ok()?;
        tokio::select! {
            answer = answer => answer.ok(),
            _ = self.controls.cancel.cancelled() => None,
        }
    }

    /// Rereads a failed torrent's resume file to try it again. A retry by recheck leaves it
    /// paused if the file says so; one by unpause starts it.
    async fn reload(&mut self, path: PathBuf, recheck: bool) -> anyhow::Result<Resolved> {
        let _ = self.phase.send(Phase::Resolving {
            started: Instant::now(),
            info_hash: self.info_hash,
        });
        tracing::info!("retrying {}", path.display());
        let mut resolved = tokio::task::spawn_blocking(move || Resolved::read(&path)).await??;
        resolved.paused = resolved.paused.filter(|_| recheck);
        Ok(resolved)
    }

    /// Runs a resolved torrent until it's removed or the session shuts down, or until it
    /// fails, which is returned along with what of it is this entry's.
    async fn drive(&mut self, resolved: Resolved, recheck_first: bool) -> Option<(String, Owned)> {
        let Resolved {
            torrent,
            mut root,
            mut verified,
            mut resumed,
            mut paused,
            mut peers,
            selected,
            priorities,
            uploaded,
            modes,
            labels,
            added,
            feed,
        } = resolved;
        let mut torrent = Arc::new(torrent);
        self.feed.send_replace(feed);
        let mut _follower = self.follow(&torrent, &root, resumed);
        self.persisted = match resumed {
            true => verified.clone(),
            false => bitvec![u8, Msb0; 0; verified.len()].into_boxed_bitslice(),
        };
        self.bus.emit(Event::TorrentResolved {
            info_hash: torrent.info_hash,
            name: torrent.name.clone(),
            size: torrent.total_size,
            pieces: torrent.num_pieces(),
            piece_size: torrent.piece_size,
            files: torrent.files.len(),
        });
        self.controls.selected.send_replace(selected);
        self.controls.priorities.send_replace(priorities);
        self.controls.modes.send_replace(modes);
        self.controls.labels.send_replace(labels);
        if added.is_some() {
            self.controls.added.send_replace(added);
        }
        self.controls.trackers.send_replace(torrent.all_trackers());
        self.uploaded_before = uploaded;
        self.last_peers = peers.iter().copied().map(PeerSnapshot::of_address).collect();

        // the counters of the last running stretch, for the paused snapshot
        let mut last_stats = None;
        // a newly added torrent whose files are already there (its creator seeding it, a
        // download moved over from another client, an update starting from its
        // predecessor's) starts with a check, not from nothing
        let mut check = recheck_first
            || (!resumed && {
                let (torrent, root) = (torrent.clone(), root.clone());
                tokio::task::spawn_blocking(move || has_data_on_disk(&torrent, &root))
                    .await
                    .unwrap_or(false)
            });
        // a check just measured what's on disk, so whatever is missing can be laid down
        let mut checked = false;
        // asked for while the files were moving, and taken up once they're where they go
        let mut meanwhile = None;
        let action = loop {
            let action = if let Some(action) = meanwhile.take() {
                action
            } else if std::mem::take(&mut check) {
                // back to whichever of running or paused it was in, with what the disk holds
                match self.check(&torrent, &root, &mut verified).await {
                    Ok(pause_asked) => {
                        resumed = true;
                        checked = true;
                        if let Some(pause) = pause_asked {
                            paused = pause.then_some(PauseReason::User);
                        }
                        continue;
                    }
                    Err(action) => action,
                }
            } else if let Some(reason) = paused {
                self.wait_while_paused(&torrent, &root, &verified, last_stats.take(), reason)
                    .await
            } else {
                match self
                    .run_until_stopped(&torrent, &root, &mut verified, (&mut resumed, &mut checked), &mut peers)
                    .await
                {
                    Ok((action, stats)) => {
                        if matches!(action, Action::Pause | Action::RatioReached) {
                            last_stats = stats;
                        }
                        action
                    }
                    Err(e) => return Some((format!("{e:#}"), Owned::Torrent { torrent, root })),
                }
            };
            match action {
                Action::Pause => paused = Some(PauseReason::User),
                Action::RatioReached => paused = Some(PauseReason::RatioReached),
                Action::Unpause => paused = None,
                Action::Recheck => check = true,
                Action::Move { to, reply } => {
                    let was = root.clone();
                    let (outcome, asked) = self.relocate(&torrent, &mut root, &verified, paused, to).await;
                    let _ = reply.send(outcome);
                    meanwhile = asked;
                    if root != was {
                        _follower = self.follow(&torrent, &root, false);
                    }
                }
                Action::Rename { from, name, reply } => {
                    let outcome = self.rename(&mut torrent, &root, &verified, paused, &from, &name).await;
                    if outcome.is_ok() {
                        _follower = self.follow(&torrent, &root, false);
                    }
                    let _ = reply.send(outcome);
                }
                // it started long ago
                Action::Requeue | Action::Start { .. } => {}
                Action::Remove { .. } | Action::Shutdown => break action,
            }
        };

        if let Action::Remove { delete_files } = action {
            self.remove_files(&torrent, &root, delete_files).await;
            self.bus.emit(Event::TorrentRemoved {
                info_hash: torrent.info_hash,
                deleted_files: delete_files,
            });
        }
        None
    }

    /// What the session shows of a known torrent whatever it's doing.
    fn shown(&self, torrent: &Arc<Torrent>, root: &Path) -> Shown {
        Shown {
            torrent: torrent.clone(),
            root: root.to_path_buf(),
            selected: self.controls.selected.subscribe(),
            priorities: self.controls.priorities.subscribe(),
            modes: self.controls.modes.subscribe(),
            feed: self.feed.subscribe(),
            uploaded_before: self.uploaded_before,
        }
    }

    fn resume_inputs(&self) -> ResumeInputs {
        ResumeInputs {
            selected: self.controls.selected.subscribe(),
            priorities: self.controls.priorities.subscribe(),
            modes: self.controls.modes.subscribe(),
            uploaded_before: self.uploaded_before,
            persisted: self.persisted.clone(),
            feed: self.feed.subscribe(),
            trackers: self.controls.trackers.subscribe(),
            peers: self.last_peers.iter().map(|peer| peer.addr).collect(),
            labels: self.controls.labels.subscribe(),
            added: *self.controls.added.borrow(),
        }
    }

    /// Re-hashes the files off the runtime, publishing progress meanwhile. Only removal and
    /// shutdown interrupt it; the hashing itself runs to its end regardless. A pause or
    /// unpause asked for meanwhile is returned for the caller to apply afterwards; the
    /// switches are recorded for when the torrent restarts.
    async fn check(
        &mut self,
        torrent: &Arc<Torrent>,
        root: &Path,
        verified: &mut BitBox<u8, Msb0>,
    ) -> Result<Option<bool>, Action> {
        let (progress, checked) = watch::channel(0);
        let _ = self.phase.send(Phase::Checking {
            torrent: torrent.clone(),
            checked,
        });
        let hashing = {
            let torrent = torrent.clone();
            let root = root.to_path_buf();
            tokio::task::spawn_blocking(move || {
                crate::check::check_files(&torrent, &root, |n| {
                    let _ = progress.send(n);
                })
            })
        };
        tokio::pin!(hashing);
        let mut pause_asked = None;
        loop {
            tokio::select! {
                result = &mut hashing => {
                    match result {
                        Ok(bits) => {
                            tracing::info!("{}: {} of {} pieces are on disk", torrent.name, bits.count_ones(), bits.len());
                            self.bus.emit(Event::TorrentChecked {
                                info_hash: torrent.info_hash,
                                good: bits.count_ones(),
                                pieces: bits.len(),
                            });
                            *verified = bits;
                            // a piece found bad and fetched again must have its new data
                            // flushed before the resume file claims it once more
                            self.persisted &= verified.clone();
                        }
                        Err(e) => tracing::warn!("rechecking {} failed: {e}", torrent.name),
                    }
                    return Ok(pause_asked);
                }
                action = self.controls.next(None) => match action {
                    Some(Action::Pause) => pause_asked = Some(true),
                    Some(Action::Unpause) => pause_asked = Some(false),
                    Some(Action::Recheck) | None => {}
                    // the hashing is still reading the files where they are
                    Some(Action::Move { reply, .. }) => refuse_move(reply, "It can be moved once its files are checked."),
                    Some(Action::Rename { reply, .. }) => {
                        refuse_move(reply, "Its files can be renamed once they are checked.")
                    }
                    Some(action) => return Err(action),
                },
            }
        }
    }

    /// Renames a stopped torrent's file or folder at `from` to `name` (see `Torrent::rename`):
    /// on disk first, then in the torrent, which from then on reads and writes it there, and
    /// in its resume file. A rename the disk refuses leaves everything as it was. An error is
    /// a sentence to show the user.
    async fn rename(
        &mut self,
        torrent: &mut Arc<Torrent>,
        root: &Path,
        verified: &BitBox<u8, Msb0>,
        paused: Option<PauseReason>,
        from: &Path,
        name: &str,
    ) -> Result<(), String> {
        let mut renamed = Torrent::clone(torrent);
        let to = renamed.rename(from, name)?;
        if to == from {
            return Ok(());
        }
        let on_disk = {
            let (root, from, to) = (root.to_path_buf(), from.to_path_buf(), to.clone());
            tokio::task::spawn_blocking(move || crate::storage::rename(&root, &from, &to))
        };
        let couldnt = |why: String| format!("Couldn't rename {} to {name}: {why}.", from.display());
        match on_disk.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(couldnt(e.to_string())),
            Err(e) => return Err(couldnt(e.to_string())),
        }
        tracing::info!("{}: {} is {} now", torrent.name, from.display(), to.display());
        *torrent = Arc::new(renamed);
        // whoever asked is told once this returns, and looks: what the session shows of the
        // torrent has the new names by then, before the torrent is running again
        self.phase.send_modify(|phase| phase.show(torrent));
        // a save that fails is tried again by whatever the torrent does next, as any is
        self.save_stopped(torrent, root, verified, paused).await;
        Ok(())
    }

    /// Moves a stopped torrent's files from `root` to `to` off the runtime (see
    /// `storage::relocate`), publishing progress meanwhile, and points the torrent and its
    /// resume file there. A copy across volumes is only deleted from where it was once the
    /// resume file names the new place, so whatever happens on the way, the torrent is left
    /// pointing at a whole copy of its data. Returns how it went, in the words to show the user,
    /// and what was asked for meanwhile: a pause, unpause or recheck to apply afterwards, or a
    /// removal or shutdown, which calls off a copy still under way.
    async fn relocate(
        &mut self,
        torrent: &Arc<Torrent>,
        root: &mut PathBuf,
        verified: &BitBox<u8, Msb0>,
        paused: Option<PauseReason>,
        to: PathBuf,
    ) -> (Result<(), String>, Option<Action>) {
        let from = root.clone();
        let (progress, moved) = watch::channel((0, 0));
        let _ = self.phase.send(Phase::Moving {
            torrent: torrent.clone(),
            from: from.clone(),
            to: to.clone(),
            moved,
        });
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let work = {
            let (torrent, from, to, cancelled) = (torrent.clone(), from.clone(), to.clone(), cancelled.clone());
            tokio::task::spawn_blocking(move || {
                crate::storage::relocate(&torrent, &from, &to, &cancelled, |n, of| {
                    progress.send_replace((n, of));
                })
            })
        };
        tokio::pin!(work);
        let mut asked = None;
        let stopping = |asked: &Option<Action>| matches!(asked, Some(Action::Remove { .. } | Action::Shutdown));
        let result = loop {
            tokio::select! {
                result = &mut work => break result,
                action = self.controls.next(None), if !stopping(&asked) => match action {
                    Some(action @ (Action::Remove { .. } | Action::Shutdown)) => {
                        cancelled.store(true, std::sync::atomic::Ordering::Relaxed);
                        asked = Some(action);
                    }
                    Some(Action::Move { reply, .. }) => refuse_move(reply, "It's being moved already."),
                    Some(Action::Rename { reply, .. }) => {
                        refuse_move(reply, "Its files can be renamed once it has been moved.")
                    }
                    Some(action @ (Action::Pause | Action::Unpause | Action::Recheck)) => asked = Some(action),
                    Some(Action::RatioReached | Action::Requeue | Action::Start { .. }) | None => {}
                },
            }
        };
        let couldnt = |why: String| {
            format!(
                "Couldn't move it to {}: {why}. It's still in {}.",
                to.display(),
                from.display()
            )
        };
        let how = match result {
            Ok(Ok(how)) => how,
            Ok(Err(e)) => return (Err(couldnt(format!("{e:#}"))), asked),
            Err(e) => return (Err(couldnt(e.to_string())), asked),
        };
        *root = to.clone();
        tracing::info!(
            "{}: moved from {} to {} ({how:?})",
            torrent.name,
            from.display(),
            to.display()
        );
        self.bus.emit(Event::TorrentMoved {
            info_hash: torrent.info_hash,
            from: from.display().to_string(),
            to: to.display().to_string(),
        });
        let saved = self.save_stopped(torrent, root, verified, paused).await;
        if how != crate::storage::Relocated::Copied {
            return (Ok(()), asked);
        }
        let old = from.join(torrent.top_level());
        if !saved {
            return (
                Err(format!(
                    "It's in {} now, but that couldn't be noted down yet, so the old copy at {} is kept.",
                    to.display(),
                    old.display()
                )),
                asked,
            );
        }
        let deleted = {
            let old = old.clone();
            tokio::task::spawn_blocking(move || crate::storage::remove_data(&old))
                .await
                .unwrap_or_else(|e| Err(std::io::Error::other(e)))
        };
        let outcome = deleted.map_err(|e| {
            format!(
                "It's in {} now, but the old copy at {} couldn't be deleted: {e}.",
                to.display(),
                old.display()
            )
        });
        (outcome, asked)
    }

    /// Writes the resume file of a torrent that isn't running, marked paused if it is; returns
    /// whether that worked.
    async fn save_stopped(
        &mut self,
        torrent: &Arc<Torrent>,
        root: &Path,
        verified: &BitBox<u8, Msb0>,
        paused: Option<PauseReason>,
    ) -> bool {
        let inputs = self.resume_inputs();
        let saved = crate::resume::save_stopped(
            torrent,
            root,
            &self.resume_dir,
            inputs,
            verified,
            paused.map(|reason| reason == PauseReason::RatioReached),
        )
        .await;
        if let Some(persisted) = &saved {
            self.persisted = persisted.clone();
        }
        saved.is_some()
    }

    /// Publishes the failure and stays around so the torrent can still be removed, and its
    /// resume file (and data, if asked) with it; a task that simply returned here would leave
    /// the entry unremovable and the resume file to resurrect it at the next start.
    ///
    /// With a resume file to go back to, unpause or recheck tries again (say the drive the
    /// files are on wasn't mounted yet): returns the file, and whether it was a recheck.
    async fn fail(&mut self, error: String, owned: &Owned) -> Option<(PathBuf, bool)> {
        let _failed = FailedMark::new(&self.claimed, self.id);
        tracing::warn!("{}: {error}", self.source);
        self.bus.emit(Event::TorrentFailed {
            source: self.source.clone(),
            error: error.clone(),
        });
        let holds = match owned {
            Owned::Nothing => None,
            Owned::Torrent { torrent, .. } => Some(torrent.info_hash),
            Owned::Unresolved => self.info_hash,
        };
        let _ = self.phase.send(Phase::Failed { error, holds });
        let retry_from = match owned {
            Owned::Nothing => None,
            Owned::Torrent { torrent, .. } => Some(self.resume_dir.join(ResumeData::file_name(&torrent.info_hash))),
            Owned::Unresolved => self.resume_path.clone().or_else(|| {
                self.info_hash
                    .map(|info_hash| self.resume_dir.join(ResumeData::file_name(&info_hash)))
            }),
        };
        loop {
            match self.controls.next(None).await {
                Some(Action::Remove { delete_files }) => {
                    match owned {
                        Owned::Nothing => {}
                        Owned::Torrent { torrent, root } => self.remove_files(torrent, root, delete_files).await,
                        Owned::Unresolved => self.remove_unresolved(),
                    }
                    return None;
                }
                Some(Action::Shutdown) => return None,
                Some(action @ (Action::Unpause | Action::Recheck)) => {
                    if let Some(path) = retry_from.as_ref().filter(|path| path.exists()) {
                        return Some((path.clone(), matches!(action, Action::Recheck)));
                    }
                }
                Some(Action::Move { reply, .. }) => refuse_move(reply, "It can be moved once it runs again."),
                Some(Action::Rename { reply, .. }) => {
                    refuse_move(reply, "Its files can be renamed once it runs again.")
                }
                Some(Action::Pause | Action::RatioReached | Action::Requeue | Action::Start { .. }) | None => {}
            }
        }
    }

    /// The resume file of a torrent that failed before it was known goes with it. One that
    /// doesn't even parse is moved aside instead, out of the way of the next start but kept
    /// for whoever wants to look at it.
    fn remove_unresolved(&self) {
        if let Some(info_hash) = self.info_hash {
            let _ = std::fs::remove_file(self.resume_dir.join(ResumeData::file_name(&info_hash)));
        } else if let Some(path) = self.resume_path.as_ref().filter(|path| path.exists()) {
            let aside = path.with_extension(format!("{}.bad", crate::resume::EXTENSION));
            match std::fs::rename(path, &aside) {
                Ok(()) => tracing::info!("moved {} aside to {}", path.display(), aside.display()),
                Err(e) => tracing::warn!("couldn't move {} aside: {e}", path.display()),
            }
        }
    }

    /// The resume file, and with `delete_files` the data, which can be a big tree and is
    /// deleted on the blocking pool.
    async fn remove_files(&self, torrent: &Torrent, root: &Path, delete_files: bool) {
        let _ = std::fs::remove_file(self.resume_dir.join(ResumeData::file_name(&torrent.info_hash)));
        if delete_files {
            let data = root.join(torrent.top_level());
            let deleted = tokio::task::spawn_blocking(move || {
                let deleted = if data.is_dir() {
                    std::fs::remove_dir_all(&data)
                } else {
                    std::fs::remove_file(&data)
                };
                if let Err(e) = deleted {
                    tracing::warn!("couldn't delete {}: {e}", data.display());
                }
            });
            let _ = deleted.await;
        }
    }

    /// Puts the torrent in the client and keeps its resume file current until something
    /// stops it, then takes it out again. `verified` is updated to what's on disk by then.
    /// Returns the last stats of the stretch, if it got as far as running.
    async fn run_until_stopped(
        &mut self,
        torrent: &Arc<Torrent>,
        root: &Path,
        verified: &mut BitBox<u8, Msb0>,
        (resumed, checked): (&mut bool, &mut bool),
        peers: &mut Vec<std::net::SocketAddr>,
    ) -> anyhow::Result<(Action, Option<TorrentSwarmStats>)> {
        // held while something wanted is missing, so seeding never counts
        let mut slot = match self.wanted_missing(torrent, verified) {
            false => None,
            true => match self.wait_for_slot(torrent, root, verified, !*resumed).await {
                Ok(permit) => permit,
                Err(action) => return Ok((action, None)),
            },
        };
        // one paused before it ever ran has no files to pick up, and one just checked has had
        // what's missing measured: either is laid down like a new torrent, provided its root is
        // there (and not on a drive that isn't mounted)
        let adding = {
            let (client, mut torrent, root) = (self.client.clone(), (**torrent).clone(), root.to_path_buf());
            let trackers = self.controls.trackers.borrow().clone();
            if trackers != torrent.all_trackers() {
                torrent.announce_tiers = trackers.into_iter().map(|t| vec![t]).collect();
            }
            let (resumed, checked, verified) = (*resumed, *checked, verified.clone());
            tokio::task::spawn_blocking(move || {
                let nothing_to_pick_up = (checked || verified.not_any()) && root.is_dir();
                if resumed && !nothing_to_pick_up {
                    client.add_torrent_resumed(torrent, &root, verified)
                } else {
                    client.add_torrent_checked(torrent, &root, verified)
                }
            })
        };
        adding.await??;
        // whatever happens next, the files exist
        (*resumed, *checked) = (true, false);
        let info_hash = &torrent.info_hash;
        self.client.add_peers(info_hash, std::mem::take(peers));
        let selected = self.controls.selected.borrow().clone();
        if selected.iter().any(|s| !s) {
            self.client.select_files(info_hash, selected);
        }
        let priorities = self.controls.priorities.borrow().clone();
        if priorities.iter().any(|p| *p != FilePriority::Normal) {
            self.client.set_file_priorities(info_hash, priorities);
        }
        let modes = *self.controls.modes.borrow();
        if modes.sequential {
            self.client.set_sequential(info_hash, true);
        }
        if modes.edges_first {
            self.client.set_edges_first(info_hash, true);
        }
        if modes.super_seed {
            self.client.set_super_seed(info_hash, true);
        }
        let Some(stats) = self.client.stats(torrent) else {
            self.client.remove_torrent(info_hash);
            anyhow::bail!("torrent was added but reported no stats");
        };
        let connected = self.client.peers(torrent).unwrap_or_else(|| watch::channel(vec![]).1);
        let reach = self
            .client
            .reach(torrent)
            .unwrap_or_else(|| watch::channel(Reach::default()).1);
        let trackers = self
            .client
            .trackers(torrent)
            .unwrap_or_else(|| watch::channel(vec![]).1);
        let stop_saving = self.controls.cancel.child_token();
        let saver = tokio::spawn(keep_saving(
            torrent.clone(),
            root.to_path_buf(),
            stats.clone(),
            self.resume_inputs(),
            self.resume_dir.clone(),
            stop_saving.clone(),
        ));
        let _ = self.phase.send(Phase::Downloading {
            shown: self.shown(torrent, root),
            stats: stats.clone(),
            peers: connected.clone(),
            reach,
            trackers,
        });
        self.bus.emit(Event::TorrentStarted {
            info_hash: *info_hash,
            verified: verified.count_ones(),
            pieces: verified.len(),
        });

        let mut ratio_stats = stats.clone();
        // one that starts complete finished some other time
        let mut completion_told = ratio_stats.borrow().completed;
        let action = loop {
            // the swarm stopped itself: Unpause retries once the disk has room again
            if let Some(e) = ratio_stats.borrow().storage_error.clone() {
                break Err(anyhow::anyhow!("couldn't write the files: {e}"));
            }
            if ratio_stats.borrow().completed {
                drop(slot.take());
                if !completion_told {
                    completion_told = true;
                    self.bus.emit(Event::TorrentCompleted { info_hash: *info_hash });
                }
            } else if slot.is_none() {
                // more files were selected: downloading again takes a slot like any download,
                // and without a free one the torrent waits its turn
                match self.slots.try_acquire() {
                    Some(permit) => slot = Some(permit),
                    None => break Ok(Action::Requeue),
                }
            }
            // a torrent that comes back already over its ratio stops before waiting for
            // anything to change
            if self.seeded_enough(torrent, &ratio_stats.borrow_and_update()) {
                break Ok(Action::RatioReached);
            }
            tokio::select! {
                action = self.controls.next(Some((&self.client, info_hash))) => match action {
                    Some(Action::Unpause) | None => {}
                    Some(action) => break Ok(action),
                },
                // the stats change on every verified piece and uploaded block, the settings
                // when the user edits the limit; either can be what tips the ratio over
                changed = ratio_stats.changed() => {
                    // the swarm's end closes its stats; one the session didn't stop died
                    if changed.is_err() {
                        break match self.controls.cancel.is_cancelled() {
                            true => Ok(Action::Shutdown),
                            false => Err(anyhow::anyhow!("the torrent stopped running unexpectedly")),
                        };
                    }
                    if self.seeded_enough(torrent, &ratio_stats.borrow()) {
                        break Ok(Action::RatioReached);
                    }
                }
                _ = self.settings.changed() => {
                    if self.seeded_enough(torrent, &stats.borrow()) {
                        break Ok(Action::RatioReached);
                    }
                }
            }
        };
        // who it was connected to, before the connections close: a web seed is no peer to dial
        self.last_peers = connected
            .borrow()
            .iter()
            .filter(|peer| peer.web_seed.is_none())
            .map(|peer| PeerSnapshot {
                download_bps: 0.0,
                outstanding: 0,
                ..peer.clone()
            })
            .collect();
        *peers = self.last_peers.iter().map(|peer| peer.addr).collect();
        // the torrent leaves the client; the saver gets its final write in before anything
        // is deleted, or the deletion would race it
        self.client.remove_torrent(info_hash);
        // its connections are closed by now; it goes once the pieces that had fully arrived
        // are checked, and they're part of what's saved
        let mut running = stats.clone();
        let _ = tokio::time::timeout(Duration::from_secs(15), async {
            while running.changed().await.is_ok() {}
        })
        .await;
        stop_saving.cancel();
        if let Ok(persisted) = saver.await {
            self.persisted = persisted;
        }
        let last = stats.borrow().clone();
        *verified = last.verified.clone();
        self.uploaded_before += last.uploaded;
        Ok((action?, Some(last)))
    }

    /// Whether a piece of the selected files isn't verified yet: what makes it a download.
    fn wanted_missing(&self, torrent: &Torrent, verified: &BitSlice<u8, Msb0>) -> bool {
        let wanted = torrent.wanted_pieces(&self.controls.selected.borrow());
        wanted.iter_ones().any(|piece| !verified[piece])
    }

    /// Waits for an active-download slot, showing the torrent as queued meanwhile and keeping
    /// its resume file up to date with the switches: a torrent can wait a long while, and
    /// one that has never run would otherwise be gone at the next start. `None` if a
    /// selection change leaves nothing to download, for it to seed without one.
    ///
    /// `new` is a torrent the session hasn't had before: its root is made, so that the next
    /// start finds the folder there with nothing in it yet rather than a drive that isn't
    /// mounted.
    async fn wait_for_slot(
        &mut self,
        torrent: &Arc<Torrent>,
        root: &Path,
        verified: &BitBox<u8, Msb0>,
        new: bool,
    ) -> Result<Option<SlotPermit>, Action> {
        let slots = self.slots.clone();
        let acquire = slots.acquire();
        tokio::pin!(acquire);
        self.bus.emit(Event::TorrentQueued {
            info_hash: torrent.info_hash,
        });
        loop {
            if !self.wanted_missing(torrent, verified) {
                return Ok(None);
            }
            // again after a selection change, which changes what's wanted
            let wanted = torrent.wanted_pieces(&self.controls.selected.borrow());
            let _ = self.phase.send(Phase::Queued {
                shown: self.shown(torrent, root),
                stats: TorrentSwarmStats::for_verified(torrent, verified.clone(), wanted),
            });
            // only one that does wait: with a slot free it runs at once, and running is what
            // writes its file
            tokio::select! {
                biased;
                permit = &mut acquire => return Ok(Some(permit)),
                _ = std::future::ready(()) => {}
            }
            if new && let Err(e) = tokio::fs::create_dir_all(root).await {
                tracing::warn!("couldn't make {}: {e}", root.display());
            }
            self.save_stopped(torrent, root, verified, None).await;
            tokio::select! {
                permit = &mut acquire => return Ok(Some(permit)),
                action = self.controls.next(None) => match action {
                    Some(Action::Unpause) | None => {}
                    Some(action) => return Err(action),
                },
            }
        }
    }

    /// Polls the key the torrent follows (BEP 46), if it follows one, until it names a newer
    /// version, which goes to the session to add; once that resolves, this torrent is marked
    /// superseded and only seeds. One that fails to resolve is asked for again at a later
    /// poll. Stops when the returned guard is dropped.
    fn follow(&self, torrent: &Arc<Torrent>, root: &Path, soon: bool) -> Option<tokio_util::sync::DropGuard> {
        let feed = self.feed.borrow().clone().filter(|f| f.superseded.is_none())?;
        let stop = CancellationToken::new();
        let (dht, feed_tx, updates, bus) = (
            self.client.dht(),
            self.feed.clone(),
            self.updates.clone(),
            self.bus.clone(),
        );
        let (torrent, root) = (torrent.clone(), root.to_path_buf());
        let tuning = self.settings.borrow().tuning.feeds;
        let (selected, priorities, modes, labels) = (
            self.controls.selected.subscribe(),
            self.controls.priorities.subscribe(),
            self.controls.modes.subscribe(),
            self.controls.labels.subscribe(),
        );
        let follow = async move {
            let set = {
                let feed_tx = feed_tx.clone();
                move |feed| {
                    feed_tx.send_replace(Some(feed));
                }
            };
            let hand_off = |found: Found| {
                let update = found.version.info_hash;
                tracing::info!(
                    "{}: its BEP 46 key {} is at seq {} now, naming {update}; adding that",
                    torrent.name,
                    feed.key.public_hex(),
                    found.seq,
                );
                bus.emit(Event::TorrentUpdateFound {
                    info_hash: torrent.info_hash,
                    update,
                    seq: found.seq,
                });
                let (taken_tx, taken) = tokio::sync::oneshot::channel();
                let sent = updates.send(FeedUpdate {
                    previous: torrent.clone(),
                    root: root.clone(),
                    key: feed.key.clone(),
                    found,
                    previous_feed: feed_tx.clone(),
                    selected: selected.borrow().clone(),
                    priorities: priorities.borrow().clone(),
                    modes: *modes.borrow(),
                    labels: labels.borrow().clone(),
                    taken: taken_tx,
                });
                let name = torrent.name.clone();
                async move {
                    let took = sent.is_ok() && taken.await.unwrap_or(false);
                    if !took {
                        tracing::info!("{name}: its update {update} didn't resolve; asking the key again later");
                    }
                    took
                }
            };
            let schedule = crate::feed::Schedule::standard(!soon, &tuning);
            let info_hash = torrent.info_hash;
            crate::feed::follow(dht, feed_tx.subscribe(), set, info_hash, schedule, hand_off).await;
        };
        tokio::spawn(stop.clone().run_until_cancelled_owned(follow));
        Some(stop.drop_guard())
    }

    /// Complete, with a ratio limit set, and uploaded that many times its size over its life.
    fn seeded_enough(&self, torrent: &Torrent, stats: &TorrentSwarmStats) -> bool {
        let limit = self.settings.borrow().seed_ratio_limit;
        if !stats.completed || limit <= 0.0 || torrent.total_size == 0 {
            return false;
        }
        let uploaded = self.uploaded_before + stats.uploaded;
        let reached = uploaded as f64 / torrent.total_size as f64 >= limit;
        if reached {
            tracing::info!("{} seeded to ratio {limit}, stopping", torrent.name);
        }
        reached
    }

    /// Shows the torrent paused, with the counters of the stretch that just ended if there
    /// was one, and keeps its resume file marked paused (so a restart brings it back paused)
    /// and up to date with the switches, until another action comes.
    async fn wait_while_paused(
        &mut self,
        torrent: &Arc<Torrent>,
        root: &Path,
        verified: &BitBox<u8, Msb0>,
        last_stats: Option<TorrentSwarmStats>,
        reason: PauseReason,
    ) -> Action {
        let mut stats = last_stats.unwrap_or_else(|| {
            let wanted = torrent.wanted_pieces(&self.controls.selected.borrow());
            TorrentSwarmStats::for_verified(torrent, verified.clone(), wanted)
        });
        // already folded into `uploaded_before`
        stats.uploaded = 0;
        self.bus.emit(Event::TorrentPaused {
            info_hash: torrent.info_hash,
        });
        let mut feed = self.feed.subscribe();
        loop {
            let _ = self.phase.send(Phase::Paused {
                shown: self.shown(torrent, root),
                stats: stats.clone(),
                reason,
                peers: self.last_peers.clone(),
            });
            let saved = self.save_stopped(torrent, root, verified, Some(reason)).await;
            let resave = self.settings.borrow().tuning.saving.resave;
            tokio::select! {
                action = self.controls.next(None) => match action {
                    Some(Action::Pause) | None => {}
                    Some(Action::Shutdown) if !saved => {
                        self.save_stopped(torrent, root, verified, Some(reason)).await;
                        return Action::Shutdown;
                    }
                    Some(action) => return action,
                },
                // the key moved on while paused
                Ok(()) = feed.changed() => {}
                _ = tokio::time::sleep(resave), if !saved => {}
            }
        }
    }
}

/// What the session shows of a known torrent whatever it's doing. The receivers follow the
/// user's switches as they flip.
#[derive(Clone)]
struct Shown {
    torrent: Arc<Torrent>,
    root: PathBuf,
    selected: watch::Receiver<Vec<bool>>,
    priorities: watch::Receiver<Vec<FilePriority>>,
    modes: watch::Receiver<Modes>,
    feed: watch::Receiver<Option<Feed>>,
    /// see `TorrentTask::uploaded_before`
    uploaded_before: u64,
}

impl Shown {
    fn progress(&self, stats: &TorrentSwarmStats, rates: &Rates, lists: Lists) -> Progress {
        let torrent = &self.torrent;
        let selected = self.selected.borrow();
        let priorities = self.priorities.borrow();
        let modes = *self.modes.borrow();
        Progress {
            info_hash: torrent.info_hash.to_string(),
            name: torrent.name.clone(),
            root: self.root.display().to_string(),
            files: match lists {
                Lists::Full => file_infos(torrent, &selected, &priorities, Some(&stats.verified)),
                Lists::Left => vec![],
            },
            total_size: torrent.total_size,
            downloaded: stats.downloaded,
            wasted: stats.wasted,
            uploaded: self.uploaded_before + stats.uploaded,
            left: stats.left as u64,
            verified_pieces: stats.verified_cnt(),
            total_pieces: stats.total_pieces(),
            completed: stats.completed,
            download_bps: rates.download_bps,
            upload_bps: rates.upload_bps,
            time_left: None,
            peers: vec![],
            reach: None,
            sequential: modes.sequential,
            edges_first: modes.edges_first,
            super_seed: modes.super_seed,
            private: torrent.private,
            trackers: vec![],
            feed: self.feed.borrow().clone(),
        }
    }
}

/// Whether a torrent's state comes with its lists: the files, the peers and the trackers,
/// which are most of what there is to build and to send, and which only someone looking at
/// that torrent wants.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lists {
    Full,
    Left,
}

/// What a torrent's task publishes; `Session::torrents` turns this into a `TorrentState`.
#[derive(Clone)]
enum Phase {
    Resolving {
        started: Instant,
        /// once known, for a resume file `Session::resume` left to the task to read
        info_hash: Option<InfoHash>,
    },
    Downloading {
        shown: Shown,
        stats: watch::Receiver<TorrentSwarmStats>,
        peers: watch::Receiver<Vec<PeerSnapshot>>,
        reach: watch::Receiver<Reach>,
        trackers: watch::Receiver<Vec<TrackerStatus>>,
    },
    Paused {
        shown: Shown,
        /// the last stats before the swarm was stopped
        stats: TorrentSwarmStats,
        reason: PauseReason,
        /// see `TorrentTask::last_peers`
        peers: Vec<PeerSnapshot>,
    },
    Queued {
        shown: Shown,
        stats: TorrentSwarmStats,
    },
    Choosing {
        torrent: Arc<Torrent>,
        root: PathBuf,
        selected: Vec<bool>,
        priorities: Vec<FilePriority>,
    },
    Checking {
        torrent: Arc<Torrent>,
        /// pieces hashed so far
        checked: watch::Receiver<usize>,
    },
    Moving {
        torrent: Arc<Torrent>,
        from: PathBuf,
        to: PathBuf,
        /// bytes copied so far, of how many; nothing is counted for a rename
        moved: watch::Receiver<(u64, u64)>,
    },
    Failed {
        error: String,
        /// the info hash it has to itself, if it got as far as knowing it and isn't a duplicate
        holds: Option<InfoHash>,
    },
}

impl Phase {
    fn torrent(&self) -> Option<&Arc<Torrent>> {
        match self {
            Phase::Downloading { shown, .. } | Phase::Paused { shown, .. } | Phase::Queued { shown, .. } => {
                Some(&shown.torrent)
            }
            Phase::Checking { torrent, .. } | Phase::Choosing { torrent, .. } | Phase::Moving { torrent, .. } => {
                Some(torrent)
            }
            Phase::Resolving { .. } | Phase::Failed { .. } => None,
        }
    }

    /// The torrent is `torrent` from now on, whatever it's doing: its files were renamed.
    fn show(&mut self, torrent: &Arc<Torrent>) {
        match self {
            Phase::Downloading { shown, .. } | Phase::Paused { shown, .. } | Phase::Queued { shown, .. } => {
                shown.torrent = torrent.clone()
            }
            Phase::Checking { torrent: old, .. }
            | Phase::Choosing { torrent: old, .. }
            | Phase::Moving { torrent: old, .. } => *old = torrent.clone(),
            Phase::Resolving { .. } | Phase::Failed { .. } => {}
        }
    }
}

/// The whole session at a glance, for a status bar.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SessionStatus {
    /// summed over every torrent
    pub download_bps: f64,
    pub upload_bps: f64,
    /// nodes in the DHT routing table; `None` with no node (off, or not up yet)
    pub dht_nodes: Option<usize>,
    pub listen_port: u16,
    /// as its name alone: "off", "searching", "mapped" or "unavailable"
    #[serde(serialize_with = "json::mapping_state")]
    pub port_mapping: MappingState,
    /// our public address: what the gateway says, else what peers and trackers report
    /// (BEP 10 `yourip`, BEP 24) once two of them agree
    pub external_ip: Option<std::net::IpAddr>,
    /// the interface all traffic is bound to and whether it's up; `None` when none is chosen
    pub interface: Option<InterfaceStatus>,
    /// the proxy in use and what goes through it, as `host:port`; `None` without one
    pub proxy: Option<ProxyStatus>,
    pub blocklist: BlocklistStatus,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ProxyStatus {
    pub address: String,
    pub trackers: bool,
    pub peers: bool,
}

/// The session's side of one torrent; the task that actually runs it holds the other side.
struct Entry {
    source: String,
    /// known up front for a magnet and `resume_all`'s resume files, so `resumable` can leave
    /// running torrents out; see `Entry::info_hash` for the rest
    info_hash: Option<InfoHash>,
    phase: watch::Receiver<Phase>,
    /// the torrent's tracker list, once it's known
    trackers: watch::Receiver<Vec<String>>,
    labels: watch::Receiver<Labels>,
    added: watch::Receiver<Option<u64>>,
    commands: mpsc::UnboundedSender<Command>,
    rates: Rates,
    /// how the download has gone lately, for `Progress::time_left`
    pace: Pace,
    /// per-peer rate samples, dropped for peers that went away
    peer_rates: HashMap<std::net::SocketAddr, Rates>,
}

pub struct Session {
    /// `Option` only so `shutdown` can take it and stop it with a bounded timeout; a plain drop
    /// waits on in-flight tasks indefinitely, which is how a UI ends up unquittable.
    rt: Option<Runtime>,
    handle: Handle,
    identity: Arc<Identity>,
    client: BtClient,
    /// every torrent's task is a child of this; cancelling it stops them all, files kept
    shutdown: CancellationToken,
    torrents: BTreeMap<TorrentId, Entry>,
    next_id: TorrentId,
    /// where resume files are written, `<data dir>/resume`
    resume_dir: PathBuf,
    /// the DHT node, kept so it lives as long as the session; none if it was turned off
    dht: Option<Dht>,
    /// active-download slots, `Settings::max_active_downloads` of them
    slots: Arc<Slots>,
    claimed: Claimed,
    /// every torrent's task that may still be running, so shutdown can wait for their last
    /// resume writes
    tasks: Vec<JoinHandle<()>>,
    events: EventBus,
    /// where the settings are saved
    config_dir: PathBuf,
    settings: watch::Sender<Settings>,
    blocklist: watch::Receiver<BlocklistStatus>,
    /// the exclusive lock on `<data dir>/lock`, held until shutdown
    lock: Option<DataDirLock>,
    /// newer versions of torrents that follow a DHT key, added by `torrents`
    updates: (mpsc::UnboundedSender<FeedUpdate>, mpsc::UnboundedReceiver<FeedUpdate>),
    /// handled by `torrents` too
    readds: (mpsc::UnboundedSender<Readd>, mpsc::UnboundedReceiver<Readd>),
}

/// `Session::new`'s error when another session, in this process or another (the GUI and the
/// command line share their directories), already uses the data directory. Two sessions would
/// download into the same files, write the same resume files, and share one DHT database.
#[derive(Debug)]
pub struct AlreadyRunning {
    pub data_dir: PathBuf,
}

impl std::fmt::Display for AlreadyRunning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "another downloader (the app or the command line) is already using {}; quit it first",
            self.data_dir.display()
        )
    }
}

impl std::error::Error for AlreadyRunning {}

/// The lock on a data directory, let go when dropped.
struct DataDirLock(File);

impl Drop for DataDirLock {
    fn drop(&mut self) {
        // Closing the file isn't enough: a child process being spawned at that moment holds a
        // copy of it until it execs, and the lock would stay taken for as long.
        let _ = self.0.unlock();
    }
}

/// Takes the exclusive advisory lock on `<data dir>/lock`, which goes with the process if it
/// dies. A file system that can't lock at all only gets a warning: refusing to start there
/// would be worse than the risk the lock guards against.
fn lock_data_dir(data_dir: &Path) -> anyhow::Result<Option<DataDirLock>> {
    let path = data_dir.join("lock");
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(DataDirLock(file))),
        Err(TryLockError::WouldBlock) => Err(AlreadyRunning {
            data_dir: data_dir.to_path_buf(),
        }
        .into()),
        Err(TryLockError::Error(e)) => {
            tracing::warn!("couldn't lock {}, carrying on without: {e}", path.display());
            Ok(None)
        }
    }
}

/// What a session needs to start.
pub struct SessionConfig {
    /// `None` for a fresh one of whichever client the settings name (`Settings::client_id`)
    pub peer_id: Option<[u8; 20]>,
    /// where the session keeps its own files: resume data, the DHT database, and the
    /// settings. `Dirs::of_user` is the usual answer.
    pub dirs: Dirs,
    /// the settings to start with; `Settings::load(&dirs.config)` for what the user saved
    pub settings: Settings,
}

/// Every peer connection is a socket and every open file a descriptor, and with no peer cap a
/// busy session holds thousands. macOS hands an app launched from Finder a soft limit of 256,
/// so lift the soft limit to the hard one (as far as the kernel's per-process maximum allows).
fn raise_fd_limit() {
    match rlimit::increase_nofile_limit(u64::MAX) {
        Ok(n) => tracing::info!("file descriptor limit {n}"),
        Err(e) => tracing::warn!("couldn't raise the file descriptor limit: {e}"),
    }
}

impl Session {
    /// Creates a session with its own tokio runtime. Progress goes to `<data dir>/resume/<info
    /// hash>.resume` for every torrent; finding those files again and handing them to
    /// [`Session::resume`] is the caller's job, see `Session::resume_dir` and
    /// `list_resume_files`.
    ///
    /// Only one session at a time can use a data directory: another one there, in this process
    /// or another, makes this fail with [`AlreadyRunning`].
    pub fn new(config: SessionConfig) -> anyhow::Result<Self> {
        raise_fd_limit();
        let resume_dir = config.dirs.data.join("resume");
        std::fs::create_dir_all(&resume_dir)?;
        let lock = lock_data_dir(&config.dirs.data)?;
        let rt = Runtime::new()?;
        let shutdown = CancellationToken::new();
        let client = config.settings.client_id();
        let net = {
            let _on_runtime = rt.enter();
            let net = match &config.settings.interface {
                Some(name) => Net::on(name.clone(), shutdown.clone()),
                None => Net::any(),
            };
            net.through(config.settings.proxy.clone()).named(&client.user_agent)
        };
        // no DHT node behind a proxy: its datagrams can't go through one
        let run_dht = config.settings.dht && !net.hides_address();
        // found here and nowhere written back: the setting stays "any", and the next start
        // finds another
        let port = match config.settings.listen_port {
            0 if !net.hides_address() => crate::net::free_port(),
            port => port,
        };
        let (settings_tx, settings_rx) = watch::channel(config.settings.clone());
        let blocklist = Blocklist::default();
        let identity = Identity {
            peer_id: config.peer_id.unwrap_or_else(|| client.peer_id()),
            client,
            serving: std::net::SocketAddrV4::new(std::net::Ipv4Addr::UNSPECIFIED, port).into(),
            dht: run_dht,
            encryption: config.settings.encryption,
            net: net.clone(),
            blocklist: blocklist.clone(),
            settings: settings_rx.clone(),
        };
        let blocklist_status = {
            let _on_runtime = rt.enter();
            crate::blocklist::maintain(blocklist, settings_rx.clone(), shutdown.clone())
        };
        let events = EventBus::new();
        // the client and the DHT node start on whatever runtime is current
        let (client, dht) = {
            let _on_runtime = rt.enter();
            let dht = run_dht.then(|| {
                if let Err(e) = std::fs::create_dir_all(&config.dirs.state) {
                    tracing::warn!("couldn't create {}: {e}", config.dirs.state.display());
                }
                Dht::start(
                    config.dirs.state.join("dht.db"),
                    identity.dht_port(),
                    config.settings.dht_read_only,
                    events.clone(),
                    net,
                )
            });
            let watch = dht.as_ref().map_or_else(Dht::none, Dht::watch);
            (
                BtClient::new_with_shutdown(identity.clone(), shutdown.clone(), watch, events.clone()),
                dht,
            )
        };
        Ok(Self {
            events,
            slots: Slots::new(slot_count(&config.settings)),
            claimed: Claimed::default(),
            tasks: vec![],
            handle: rt.handle().clone(),
            rt: Some(rt),
            identity: Arc::new(identity),
            client,
            shutdown,
            torrents: BTreeMap::new(),
            next_id: 1,
            resume_dir,
            dht,
            config_dir: config.dirs.config,
            settings: settings_tx,
            blocklist: blocklist_status,
            lock,
            updates: mpsc::unbounded_channel(),
            readds: mpsc::unbounded_channel(),
        })
    }

    /// Everything the session does, as it happens; see `events::Event`. Subscribers get
    /// what's emitted from the moment they subscribe.
    pub fn subscribe(&self) -> Events {
        self.events.subscribe()
    }

    pub fn events(&self) -> EventBus {
        self.events.clone()
    }

    pub fn settings(&self) -> Settings {
        self.settings.borrow().clone()
    }

    /// Saves and applies new settings. The connection cap and rate limits take effect at
    /// once; others (the listen port, the DHT switch) at the next start, which is the caller's
    /// to arrange: returns whether any of those changed (see `Settings::restart_needed`).
    pub fn update_settings(&mut self, settings: Settings) -> anyhow::Result<bool> {
        if let Some(name) = &settings.interface {
            anyhow::ensure!(
                crate::net::SUPPORTED,
                "binding to an interface ({name}) isn't supported on this platform"
            );
        }
        if let Some(client) = &settings.client {
            client.check().map_err(anyhow::Error::msg)?;
        }
        settings.check_categories().map_err(anyhow::Error::msg)?;
        settings.tuning.check().map_err(anyhow::Error::msg)?;
        settings.save(&self.config_dir)?;
        let restart = settings.restart_needed(&self.settings.borrow());
        self.slots.set_limit(slot_count(&settings));
        let _ = self.settings.send(settings);
        Ok(restart)
    }

    /// BEP 46: points `signing`'s DHT item under `salt` at `version`, so whoever follows the
    /// key moves on to it. Waits for the DHT node (up to `wait`), so it blocks; not to be called
    /// on an async runtime.
    pub fn publish_update(
        &self,
        signing: &midwest_mainline::dht::item::SigningKey,
        salt: &[u8],
        version: &crate::feed::Version,
        wait: Duration,
    ) -> anyhow::Result<crate::feed::Published> {
        let dht = self.client.dht();
        self.handle.block_on(async {
            let clients = tokio::time::timeout(wait, crate::feed::clients(dht))
                .await
                .map_err(|_| anyhow::anyhow!("the DHT node wasn't up after {}s", wait.as_secs()))??;
            crate::feed::publish(&clients, signing, salt, version).await
        })
    }

    /// Where this session writes resume files.
    pub fn resume_dir(&self) -> &Path {
        &self.resume_dir
    }

    /// Starts downloading `source`, which may be a path to a `.torrent` or a magnet URI, into
    /// `root` (see `BtClient::add_torrent` for the layout under it). Returns immediately;
    /// watch [`Session::torrents`] for what happens next. Adding a torrent that's already in
    /// the session shows up as a failed entry, not a second copy.
    ///
    /// A magnet or `.torrent` for a torrent whose entry has failed is taken as asking for it
    /// again, see `retry_failed`; a `.torrent` once it has been parsed, and if the failed
    /// entry is rechecked, the id returned for the `.torrent` goes away.
    pub fn add(&mut self, source: impl Into<String>, root: impl Into<PathBuf>) -> TorrentId {
        self.add_with(source.into(), root.into(), false)
    }

    /// `add`, except that the torrent stops once it's known (a magnet has its metadata) and
    /// waits as [`TorrentState::Choosing`] for [`Session::start`]: the way for a front end to
    /// show the files and ask which are wanted, and where, before anything is downloaded or
    /// created on disk. `root` is only the suggestion shown. A torrent still waiting when the
    /// session ends is forgotten.
    pub fn add_asking(&mut self, source: impl Into<String>, root: impl Into<PathBuf>) -> TorrentId {
        self.add_with(source.into(), root.into(), true)
    }

    /// Starts a torrent that's `Choosing`, into `root`, with one flag and one priority per
    /// file as for `select_files` and `set_file_priorities` (a list of another length leaves
    /// every file selected, or normal). Other torrents ignore it.
    pub fn start(
        &mut self,
        id: TorrentId,
        root: impl Into<PathBuf>,
        selected: Vec<bool>,
        priorities: Vec<FilePriority>,
    ) {
        self.command(
            id,
            Command::Act(Action::Start {
                root: root.into(),
                selected,
                priorities,
            }),
        );
    }

    /// `add` (or with `ask`, `add_asking`) for the contents of a `.torrent` rather than a path
    /// to one: for a caller on another machine, who has the file but can't name it here. An
    /// error is bytes that aren't a torrent; nothing is added then.
    pub fn add_metainfo(&mut self, bytes: &[u8], root: impl Into<PathBuf>, ask: bool) -> anyhow::Result<TorrentId> {
        let torrent = crate::parse_torrent(bytes)?;
        let info_hash = torrent.info_hash;
        if let Some(retried) = self.retry_failed(info_hash) {
            return Ok(retried);
        }
        let root = root.into();
        Ok(
            self.launch(torrent.name.clone(), Some(info_hash), None, ask, |_cancel| async move {
                Ok(Resolved::new(Loaded { torrent, peers: vec![] }, root))
            }),
        )
    }

    fn add_with(&mut self, source: String, root: PathBuf, ask: bool) -> TorrentId {
        if let Ok(Some(key)) = crate::magnet::parse_feed(&source) {
            return self.add_feed(source, key, root, ask);
        }
        let magnet = crate::magnet::parse_magnet(&source).ok();
        let info_hash = magnet.as_ref().map(|m| m.info_hash);
        if let Some(retried) = info_hash.and_then(|info_hash| self.retry_failed(info_hash)) {
            return retried;
        }
        let loader = self.loader();
        self.launch(source.clone(), info_hash, None, ask, |cancel| async move {
            let mut resolved = Resolved::new(loader.load(&source, cancel).await?, root);
            if let Some(magnet) = magnet {
                resolved.selected = magnet.selection(resolved.torrent.files.len());
            }
            Ok(resolved)
        })
    }

    /// `add` for a BEP 46 magnet: the torrent is whatever the key's DHT item names (or the
    /// magnet's own `xt` while the DHT has nothing), and it follows the key from then on.
    fn add_feed(&mut self, source: String, key: FeedKey, root: PathBuf, ask: bool) -> TorrentId {
        let fallback = crate::magnet::parse_magnet(&source).ok().map(|m| crate::feed::Version {
            info_hash: m.info_hash,
            info_hash_v2: m.info_hash_v2,
        });
        let loader = self.loader();
        let patience = self.settings.borrow().tuning.feeds.resolve_patience;
        // the key decides which torrent this is, so nothing is claimed before it has
        self.launch(source.clone(), None, None, ask, move |cancel| async move {
            let (found, version) =
                crate::feed::resolve(loader.dht.clone(), &key, fallback, patience, cancel.clone()).await?;
            let magnet_uri = crate::magnet::with_version(&source, &version);
            let magnet = crate::magnet::parse_magnet(&magnet_uri)?;
            let mut resolved = Resolved::new(loader.load(&magnet_uri, cancel).await?, root);
            resolved.selected = magnet.selection(resolved.torrent.files.len());
            resolved.feed = Some(Feed {
                key,
                seq: found.map(|f| f.seq),
                superseded: None,
            });
            Ok(resolved)
        })
    }

    /// Adds the newer version a followed key named, next to its predecessor (in a directory of
    /// its own if the names clash), starting from whichever of the predecessor's files it
    /// shares. Nothing happens if the session has it already, unless as a failed entry,
    /// which is retried like a magnet for it would be.
    fn add_update(&mut self, update: FeedUpdate) -> Option<TorrentId> {
        let FeedUpdate {
            previous,
            root,
            key,
            found,
            previous_feed,
            selected,
            priorities,
            modes,
            labels,
            taken,
        } = update;
        let supersede = move |seq| {
            previous_feed.send_modify(|feed| {
                if let Some(feed) = feed {
                    feed.superseded = Some(seq);
                }
            });
            let _ = taken.send(true);
        };
        let info_hash = found.version.info_hash;
        let retried = self.retry_failed(info_hash);
        if retried.is_some() || self.torrents.values().any(|e| e.info_hash() == Some(info_hash)) {
            tracing::info!("{info_hash}, the BEP 46 update of {}, is here already", previous.name);
            supersede(found.seq);
            return retried;
        }
        let source = crate::feed::magnet_uri(
            &key,
            Some(&found.version),
            Some(&previous.name),
            &previous.all_trackers(),
        );
        let feed = Feed {
            key,
            seq: Some(found.seq),
            superseded: None,
        };
        let loader = self.loader();
        Some(
            self.launch(source.clone(), Some(info_hash), None, false, move |cancel| async move {
                let Loaded { torrent, peers } = loader.load(&source, cancel).await?;
                let seq = found.seq;
                // the files it shares with its predecessor are found by the check that a
                // torrent with data on disk starts with
                let (torrent, root, previous) = tokio::task::spawn_blocking(move || {
                    let root = place_update(&previous, &root, &torrent, seq)?;
                    anyhow::Ok((torrent, root, previous))
                })
                .await??;
                supersede(seq);
                Ok(Resolved {
                    selected: carried(&previous, &selected, &torrent, true),
                    priorities: carried(&previous, &priorities, &torrent, FilePriority::Normal),
                    modes,
                    labels,
                    feed: Some(feed),
                    ..Resolved::new(Loaded { torrent, peers }, root)
                })
            }),
        )
    }

    /// Picks a download back up from a resume file (see `ResumeData`), in the root it was
    /// started in. A torrent that was paused when its file was last written comes back paused.
    /// One that fails, even for a file that doesn't parse, stays listed as failed, and unpause
    /// or recheck tries the file again. The file is read by the torrent's task, not here.
    pub fn resume(&mut self, path: impl AsRef<Path>) -> TorrentId {
        self.resume_known(path.as_ref().to_path_buf(), None)
    }

    /// `resume` for a file whose info hash has been read already, if it could be; the task
    /// reads it again if not.
    fn resume_known(&mut self, path: PathBuf, info_hash: Option<InfoHash>) -> TorrentId {
        self.launch(
            path.display().to_string(),
            info_hash,
            Some(path.clone()),
            false,
            |_cancel| async move { tokio::task::spawn_blocking(move || Resolved::read(&path)).await? },
        )
    }

    fn loader(&self) -> Loader {
        Loader {
            identity: self.identity.clone(),
            dht: self.client.dht(),
            utp: self.client.utp(),
            bus: self.events.clone(),
        }
    }

    /// Resumes every torrent that has a resume file in this session's resume dir and isn't
    /// already in the session. What a client does at startup. A file that doesn't parse
    /// becomes a failed entry with the reason, rather than the torrent silently vanishing.
    pub fn resume_all(&mut self) -> Vec<TorrentId> {
        let sources = self.sources();
        let running: HashSet<InfoHash> = self.torrents.values().filter_map(Entry::info_hash).collect();
        let (readable, broken): (Vec<_>, Vec<_>) = scan_resume_files(&self.resume_dir)
            .into_iter()
            .partition(|(_, read)| read.is_ok());
        let mut readable: Vec<ResumeSummary> = readable
            .into_iter()
            .filter_map(|(_, read)| read.ok())
            .filter(|summary| {
                !running.contains(&summary.info_hash) && !sources.contains(&summary.path.display().to_string())
            })
            .collect();
        readable.sort_by(|a, b| a.name.cmp(&b.name));
        let mut ids: Vec<TorrentId> = readable
            .into_iter()
            .map(|summary| self.resume_known(summary.path, Some(summary.info_hash)))
            .collect();
        for (path, _) in broken {
            if !sources.contains(&path.display().to_string()) {
                ids.push(self.resume_known(path, None));
            }
        }
        ids
    }

    /// The resume files in this session's resume dir for torrents it isn't running.
    pub fn resumable(&self) -> Vec<ResumeSummary> {
        let sources = self.sources();
        let running: HashSet<InfoHash> = self.torrents.values().filter_map(Entry::info_hash).collect();
        list_resume_files(&self.resume_dir)
            .into_iter()
            .filter(|f| !running.contains(&f.info_hash) && !sources.contains(&f.path.display().to_string()))
            .collect()
    }

    /// What the entries were added from; for a resume file whose task hasn't read it yet,
    /// the only sign it's in the session.
    fn sources(&self) -> HashSet<String> {
        self.torrents.values().map(|e| e.source.clone()).collect()
    }

    /// Stops a torrent's connections and announces, keeping its files and progress. Only a
    /// torrent that's downloading or seeding can be paused; anything else is left alone.
    pub fn pause(&mut self, id: TorrentId) {
        self.command(id, Command::Act(Action::Pause));
    }

    pub fn unpause(&mut self, id: TorrentId) {
        self.command(id, Command::Act(Action::Unpause));
    }

    /// Re-hashes the torrent's files and continues from what's actually on disk, in the
    /// state (downloading or paused) it was in. For when the resume data can't be trusted.
    pub fn recheck(&mut self, id: TorrentId) {
        self.command(id, Command::Act(Action::Recheck));
    }

    /// Moves a torrent's files to the folder `to` and carries on from there, in whichever of
    /// downloading, seeding, paused or queued it was in, with what it had: nothing is
    /// rechecked. The torrent stops while its files move, which on one volume is a rename and
    /// over at once; across volumes they're copied, shown as `TorrentState::Moving` with the
    /// bytes so far, and deleted where they were only once the copy is whole and the resume
    /// file names it. A move that fails leaves the torrent where it was.
    ///
    /// The returned future says how it went, an error being a sentence to show the user. It
    /// needs no runtime of its own.
    pub fn move_to<P: Into<PathBuf>>(
        &mut self,
        id: TorrentId,
        to: P,
    ) -> impl Future<Output = Result<(), String>> + Send + 'static + use<P> {
        let (reply, answer) = tokio::sync::oneshot::channel();
        self.command(id, Command::Act(Action::Move { to: to.into(), reply }));
        async move {
            answer
                .await
                .unwrap_or_else(|_| Err("It was removed before it could be moved.".to_string()))
        }
    }

    /// Renames one of a torrent's files, or a folder of them, or its top level: what is at
    /// `from`, relative to the folder the torrent is in and as it is named now, gets `name`
    /// and stays in the folder it's in. The torrent stops for the moment that takes and
    /// carries on with what it had, reading and writing under the new name, which its resume
    /// file keeps; nothing is rechecked. What the torrent itself calls the file doesn't
    /// change, so peers and web seeds notice nothing.
    ///
    /// Refused when `name` isn't a single name, when another of the torrent's files or
    /// anything else on disk has it already, or while the torrent's files aren't known,
    /// checked or where they're going. The returned future says how it went, an error being
    /// a sentence to show the user. It needs no runtime of its own.
    pub fn rename<P: Into<PathBuf>>(
        &mut self,
        id: TorrentId,
        from: P,
        name: String,
    ) -> impl Future<Output = Result<(), String>> + Send + 'static + use<P> {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let from = from.into();
        self.command(id, Command::Act(Action::Rename { from, name, reply }));
        async move {
            answer
                .await
                .unwrap_or_else(|_| Err("It was removed before it could be renamed.".to_string()))
        }
    }

    /// The magnet link of a torrent that's known, with its trackers as they are now; `None`
    /// for one that isn't known yet, or isn't there.
    ///
    /// A private torrent has none (BEP 27). That it's private is said in its metadata, which
    /// a magnet link is the lack of: whoever opened one would ask the DHT and any peer for the
    /// hash before learning they mustn't, and the link would hand on the owner's own tracker
    /// URL, passkey and all.
    pub fn magnet(&self, id: TorrentId) -> Option<String> {
        let entry = self.torrents.get(&id)?;
        let phase = entry.phase.borrow();
        let torrent = phase.torrent().filter(|torrent| !torrent.private)?;
        Some(crate::magnet::magnet_of(torrent, &entry.trackers.borrow()))
    }

    /// Downloads only the selected files from now on: one flag per file in the order
    /// `Progress::files` lists them. Pieces shared with a selected file are still fetched.
    pub fn select_files(&mut self, id: TorrentId, selected: Vec<bool>) {
        self.command(id, Command::Set(Switch::Files(selected)));
    }

    /// One priority per file in the order `Progress::files` lists them: the pieces of
    /// higher-priority files are fetched first, the rarest first among them. Remembered
    /// across restarts.
    pub fn set_file_priorities(&mut self, id: TorrentId, priorities: Vec<FilePriority>) {
        self.command(id, Command::Set(Switch::Priorities(priorities)));
    }

    /// Fetches pieces in order rather than rarest first, so a file can be played while it
    /// downloads. Remembered across restarts.
    pub fn set_sequential(&mut self, id: TorrentId, on: bool) {
        self.command(id, Command::Set(Switch::Sequential(on)));
    }

    /// Fetches the first and last pieces of each file before the rest of it (within the
    /// files' priorities, see docs/adr/0005-edges-first.md): a media file keeps its index at
    /// one end or the other, and a player can't show what has arrived without it. Remembered
    /// across restarts.
    pub fn set_edges_first(&mut self, id: TorrentId, on: bool) {
        self.command(id, Command::Set(Switch::EdgesFirst(on)));
    }

    /// BEP 16 super-seeding: once the torrent is complete, each newly connected peer is shown
    /// one piece at a time, and the next only after it passed the last one on. For the first
    /// seeder of a torrent, it spreads the pieces with less of its own upload. Unknown ids are
    /// ignored.
    pub fn set_super_seed(&mut self, id: TorrentId, on: bool) {
        self.command(id, Command::Set(Switch::SuperSeed(on)));
    }

    /// Puts a torrent in a category, or with `None` in none, whatever the torrent is doing;
    /// kept in its resume file. Any name will do (see `labels::name` for what a name is):
    /// `Settings::categories` gives the ones with a folder of their own, which is where a
    /// torrent *added* with the category goes by default. This moves nothing. An error is a
    /// sentence for the user, about the name; unknown ids are ignored.
    pub fn set_category(&mut self, id: TorrentId, category: Option<&str>) -> Result<(), String> {
        let category = category.map(crate::labels::name).transpose()?;
        self.command(id, Command::Set(Switch::Category(category)));
        Ok(())
    }

    /// Replaces a torrent's tags: any number of names, each kept once. Kept in its resume
    /// file. An error is a sentence for the user, about a name.
    pub fn set_tags<S: AsRef<str>>(&mut self, id: TorrentId, tags: impl IntoIterator<Item = S>) -> Result<(), String> {
        let tags = crate::labels::names(tags)?;
        self.command(id, Command::Set(Switch::Tags(tags)));
        Ok(())
    }

    /// A torrent's category and tags; as they were asked for last, a moment before its
    /// resume file has them.
    pub fn labels(&self, id: TorrentId) -> Option<Labels> {
        self.torrents.get(&id).map(|entry| entry.labels.borrow().clone())
    }

    /// When a torrent was added, in seconds since the Unix epoch. None for one picked back up
    /// whose resume file hasn't been read yet, or was written before this was kept.
    pub fn added(&self, id: TorrentId) -> Option<u64> {
        self.torrents.get(&id).and_then(|entry| *entry.added.borrow())
    }

    /// Every category there is: the ones the settings define, and any other a torrent has,
    /// by name.
    pub fn categories(&self) -> Vec<CategoryInfo> {
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for entry in self.torrents.values() {
            if let Some(category) = &entry.labels.borrow().category {
                *counts.entry(category.clone()).or_default() += 1;
            }
        }
        let settings = self.settings.borrow();
        let names: BTreeSet<&String> = settings.categories.keys().chain(counts.keys()).collect();
        names
            .into_iter()
            .map(|name| CategoryInfo {
                name: name.clone(),
                dir: settings.categories.get(name).and_then(|category| category.dir.clone()),
                torrents: counts.get(name).copied().unwrap_or(0),
            })
            .collect()
    }

    /// Defines a category, or changes the folder of one: `dir` is where torrents added with
    /// it go by default, `None` for the download directory. Saved with the settings.
    pub fn define_category(&mut self, name: &str, dir: Option<PathBuf>) -> anyhow::Result<()> {
        let name = crate::labels::name(name).map_err(anyhow::Error::msg)?;
        let mut settings = self.settings();
        settings.categories.insert(name, Category { dir });
        self.update_settings(settings).map(|_| ())
    }

    /// Deletes a category: out of the settings, and every torrent in it is in none from
    /// then on. Their files stay where they are.
    ///
    /// The settings have it gone at once. The torrents are taken out of it by their own
    /// tasks, a moment later: the returned future is done once they all have, and `labels`
    /// and `categories` say so. It needs no runtime of its own, and isn't to be waited on
    /// with the session locked.
    pub fn remove_category(&mut self, name: &str) -> anyhow::Result<impl Future<Output = ()> + Send + 'static + use<>> {
        let mut settings = self.settings();
        if settings.categories.remove(name).is_some() {
            self.update_settings(settings)?;
        }
        // a task waiting for the answer this gives reads no commands until it has it
        self.take_in();
        let marks: Vec<_> = self
            .torrents
            .values()
            .filter_map(|entry| {
                let (mark, reached) = tokio::sync::oneshot::channel();
                let drop = Command::Set(Switch::DropCategory(name.to_string()));
                entry.commands.send(drop).ok()?;
                entry.commands.send(Command::Mark(mark)).ok()?;
                Some(reached)
            })
            .collect();
        Ok(async move {
            for reached in marks {
                // an error is a task that went away, its torrent with it
                let _ = reached.await;
            }
        })
    }

    /// Adds a tracker to a torrent's list. A running torrent announces to it at once, and
    /// the list is kept in the resume file. Refused for a private torrent (BEP 27, see
    /// `TrackerRefusal::Private`), one not known yet, a URL that isn't an HTTP(S) or UDP
    /// tracker, and one already listed.
    pub fn add_tracker(&mut self, id: TorrentId, url: &str) -> Result<(), TrackerRefusal> {
        let entry = self.torrents.get(&id).ok_or(TrackerRefusal::NotKnown)?;
        let url = crate::announcer::tracker_url(url).map_err(TrackerRefusal::NotATracker)?;
        if entry.phase.borrow().torrent().ok_or(TrackerRefusal::NotKnown)?.private {
            return Err(TrackerRefusal::Private);
        }
        if entry.trackers.borrow().iter().any(|t| same_tracker(t, url.as_str())) {
            return Err(TrackerRefusal::AlreadyListed);
        }
        self.command(id, Command::Set(Switch::AddTracker(url.to_string())));
        Ok(())
    }

    /// Takes a tracker off a torrent's list, however many times it's listed. A running
    /// torrent stops announcing to it, with a `stopped` announce if it had told it we'd
    /// started. Unknown ids and URLs are ignored.
    pub fn remove_tracker(&mut self, id: TorrentId, url: &str) {
        self.command(id, Command::Set(Switch::RemoveTracker(url.to_string())));
    }

    /// Asks a running torrent's tracker `tracker`, or with `None` every one of its trackers,
    /// for an announce now. A tracker announced to less than `settings::REANNOUNCE_MIN` ago,
    /// or than its own `min interval`, isn't asked (`TrackerInfo::reannounce` says when it
    /// can be); refused if that leaves none.
    pub fn reannounce(&mut self, id: TorrentId, tracker: Option<&str>) -> Result<(), TrackerRefusal> {
        let entry = self.torrents.get(&id).ok_or(TrackerRefusal::NotKnown)?;
        let info_hash = match &*entry.phase.borrow() {
            Phase::Downloading { shown, .. } => shown.torrent.info_hash,
            phase if phase.torrent().is_some() => return Err(TrackerRefusal::NotRunning),
            _ => return Err(TrackerRefusal::NotKnown),
        };
        let tracker = match tracker {
            Some(url) => Some(url::Url::parse(url).map_err(|_| TrackerRefusal::NoSuchTracker)?),
            None => None,
        };
        self.client
            .reannounce(&info_hash, tracker.as_ref())
            .map_err(|refused| match refused {
                crate::announcer::Refused::TooSoon(at) => {
                    TrackerRefusal::TooSoon(at.saturating_duration_since(tokio::time::Instant::now()))
                }
                crate::announcer::Refused::NoSuchTracker => TrackerRefusal::NoSuchTracker,
            })
    }

    /// Removes a torrent: its connections close and its resume file is deleted, and with
    /// `delete_files` so is everything it downloaded. The entry is gone from
    /// [`Session::torrents`] immediately; the deletion itself finishes in the background.
    /// Unknown ids are ignored.
    pub fn remove(&mut self, id: TorrentId, delete_files: bool) {
        if let Some(entry) = self.torrents.remove(&id) {
            self.claimed.leaving(id);
            let _ = entry.commands.send(Command::Act(Action::Remove { delete_files }));
        }
    }

    /// Takes a failed entry holding `info_hash`, if there is one, as asked for again: one with
    /// a resume file is rechecked (downloading whatever went missing, in its own root) and its
    /// id returned; one without is dropped, its files left alone, to make way for a new one.
    fn retry_failed(&mut self, info_hash: InfoHash) -> Option<TorrentId> {
        let failed = self.failed_holder(info_hash)?;
        if self.resume_dir.join(ResumeData::file_name(&info_hash)).exists() {
            self.recheck(failed);
            return Some(failed);
        }
        if let Some(entry) = self.torrents.remove(&failed) {
            self.claimed.leaving(failed);
            let _ = entry.commands.send(Command::Act(Action::Shutdown));
        }
        None
    }

    /// See `Readd`.
    fn readd(&mut self, readd: Readd) {
        let Readd { id, info_hash, proceed } = readd;
        if !self.torrents.contains_key(&id) {
            return;
        }
        if self.failed_holder(info_hash).is_none() {
            let _ = proceed.send(false);
            return;
        }
        if self.retry_failed(info_hash).is_some() {
            if let Some(entry) = self.torrents.remove(&id) {
                let _ = entry.commands.send(Command::Act(Action::Shutdown));
            }
            return;
        }
        let _ = proceed.send(true);
    }

    /// The failed entry that has `info_hash` to itself, if one does.
    fn failed_holder(&self, info_hash: InfoHash) -> Option<TorrentId> {
        self.torrents
            .iter()
            .find_map(|(id, entry)| match &*entry.phase.borrow() {
                Phase::Failed { holds, .. } if *holds == Some(info_hash) => Some(*id),
                _ => None,
            })
    }

    fn command(&mut self, id: TorrentId, command: Command) {
        if let Some(entry) = self.torrents.get(&id) {
            let _ = entry.commands.send(command);
        }
    }

    /// Shared tail of `add`/`resume`: `resolve` produces the torrent, where its files go,
    /// which pieces are already had, and whether the target files are expected to exist. The
    /// task it spawns owns the torrent for the rest of its life, including its removal.
    fn launch<F, Fut>(
        &mut self,
        source: String,
        info_hash: Option<InfoHash>,
        resume_path: Option<PathBuf>,
        ask: bool,
        resolve: F,
    ) -> TorrentId
    where
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<Resolved>> + Send + 'static,
    {
        let id = self.next_id;
        self.next_id += 1;

        let (phase_tx, phase_rx) = watch::channel(Phase::Resolving {
            started: Instant::now(),
            info_hash,
        });
        let (commands_tx, commands_rx) = mpsc::unbounded_channel();
        let (trackers_tx, trackers_rx) = watch::channel(vec![]);
        let (labels_tx, labels_rx) = watch::channel(Labels::default());
        // a resume file says when its torrent was added; anything else is added now
        let now = SystemTime::now().duration_since(UNIX_EPOCH).ok();
        let added = if resume_path.is_none() {
            now.map(|now| now.as_secs())
        } else {
            None
        };
        let (added_tx, added_rx) = watch::channel(added);
        self.torrents.insert(
            id,
            Entry {
                source: source.clone(),
                info_hash,
                phase: phase_rx,
                trackers: trackers_rx,
                labels: labels_rx,
                added: added_rx,
                commands: commands_tx,
                rates: Rates::new(),
                pace: Pace::new(),
                peer_rates: HashMap::new(),
            },
        );

        let task = TorrentTask {
            id,
            client: self.client.clone(),
            bus: self.events.clone(),
            source,
            resume_dir: self.resume_dir.clone(),
            phase: phase_tx,
            controls: Controls {
                commands: commands_rx,
                cancel: self.shutdown.child_token(),
                selected: watch::channel(vec![]).0,
                priorities: watch::channel(vec![]).0,
                modes: watch::channel(Modes::default()).0,
                trackers: trackers_tx,
                labels: labels_tx,
                added: added_tx,
            },
            slots: self.slots.clone(),
            info_hash,
            resume_path,
            ask,
            claimed: self.claimed.clone(),
            settings: self.settings.subscribe(),
            uploaded_before: 0,
            last_peers: vec![],
            persisted: BitBox::default(),
            feed: watch::channel(None).0,
            updates: self.updates.0.clone(),
            readds: self.readds.0.clone(),
        };
        // a session that runs for weeks sees many torrents come and go
        self.tasks.retain(|task| !task.is_finished());
        self.tasks.push(self.handle.spawn(task.run(resolve)));
        id
    }

    /// Totals and the network's state; call after `torrents`, which is what refreshes the
    /// rates.
    pub fn status(&self) -> SessionStatus {
        let (download_bps, upload_bps) = self
            .torrents
            .values()
            .map(|e| (e.rates.download_bps, e.rates.upload_bps))
            .fold((0.0, 0.0), |(d, u), (dd, uu)| (d + dd, u + uu));
        let port_mapping = self.client.port_mapping().borrow().clone();
        let gateway_ip = match port_mapping {
            MappingState::Mapped { external_ip } => external_ip,
            _ => None,
        };
        SessionStatus {
            download_bps,
            upload_bps,
            dht_nodes: self.client.dht().borrow().as_ref().map(|dht| dht.node_count()),
            listen_port: self.identity.serving.port(),
            port_mapping: port_mapping.clone(),
            external_ip: gateway_ip.or_else(|| self.client.external_address()),
            interface: self.identity.net.status(),
            proxy: self.identity.net.proxy().map(|proxy| ProxyStatus {
                address: proxy.address(),
                trackers: proxy.trackers,
                peers: proxy.peers,
            }),
            blocklist: self.blocklist.borrow().clone(),
        }
    }

    /// The current state of every torrent, ready to render, each with its files, peers and
    /// trackers: as much to build and to send as the torrents have of those, so what a front
    /// end asks for many times a second is `summaries`, and `torrent` for the one it shows.
    ///
    /// Also where the newer versions that followed DHT keys found (BEP 46) join the session.
    pub fn torrents(&mut self) -> Vec<(TorrentId, TorrentState)> {
        self.listed(Lists::Full)
    }

    /// `torrents` with every torrent's lists (`Progress::files`, `peers`, `trackers`) left
    /// empty: what a list of torrents shows, at a cost that doesn't grow with their swarms.
    /// A torrent waiting for its files to be chosen still has its files.
    pub fn summaries(&mut self) -> Vec<(TorrentId, TorrentState)> {
        self.listed(Lists::Left)
    }

    /// One torrent's state in full, as `torrents` has it.
    pub fn torrent(&mut self, id: TorrentId) -> Option<TorrentState> {
        self.take_in();
        self.torrents.get_mut(&id).map(|entry| entry.state(Lists::Full))
    }

    fn listed(&mut self, lists: Lists) -> Vec<(TorrentId, TorrentState)> {
        self.take_in();
        self.torrents
            .iter_mut()
            .map(|(id, entry)| (*id, entry.state(lists)))
            .collect()
    }

    /// Adds what the torrents' own tasks found to add since anyone last looked.
    fn take_in(&mut self) {
        while let Ok(update) = self.updates.1.try_recv() {
            self.add_update(update);
        }
        while let Ok(readd) = self.readds.1.try_recv() {
            self.readd(readd);
        }
    }

    /// Stops everything, keeping files and resume data, and shuts the runtime down. Every
    /// torrent's last resume write is waited for, then the trackers get a moment for their
    /// `stopped` announces; both waits are bounded so a hung disk or an unreachable tracker
    /// can't stall process exit. Releases the data directory for the next session.
    pub fn shutdown(&mut self) {
        self.shutdown.cancel();
        self.torrents.clear();
        let tuning = self.settings.borrow().tuning.saving;
        if let Some(rt) = self.rt.take() {
            let tasks = std::mem::take(&mut self.tasks);
            rt.block_on(async {
                if tokio::time::timeout(tuning.shutdown_saves, futures::future::join_all(tasks))
                    .await
                    .is_err()
                {
                    tracing::warn!("gave up waiting for the torrents to save their progress");
                }
            });
            // the node has no goodbye to say, and its tasks would keep the wait below going
            self.dht.take();
            let metrics = rt.metrics();
            rt.block_on(async {
                let deadline = Instant::now() + tuning.shutdown_goodbyes;
                while metrics.num_alive_tasks() > 0 && Instant::now() < deadline {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            });
            rt.shutdown_timeout(Duration::from_millis(500));
        }
        self.lock.take();
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl Entry {
    /// Known up front for a magnet, for a resume file once its task has read it, and for
    /// anything else once it's running.
    fn info_hash(&self) -> Option<InfoHash> {
        self.info_hash.or_else(|| match &*self.phase.borrow() {
            Phase::Failed { holds, .. } => *holds,
            Phase::Resolving { info_hash, .. } => *info_hash,
            phase => phase.torrent().map(|t| t.info_hash),
        })
    }

    fn state(&mut self, lists: Lists) -> TorrentState {
        let phase = self.phase.borrow_and_update().clone();
        match phase {
            Phase::Failed { error, .. } => TorrentState::Failed {
                source: self.source.clone(),
                error,
            },
            Phase::Resolving { started, .. } => TorrentState::Resolving {
                source: self.source.clone(),
                elapsed: started.elapsed(),
            },
            Phase::Choosing {
                torrent,
                root,
                selected,
                priorities,
            } => TorrentState::Choosing {
                info_hash: torrent.info_hash.to_string(),
                name: torrent.name.clone(),
                root: root.display().to_string(),
                files: file_infos(&torrent, &selected, &priorities, None),
                total_size: torrent.total_size,
            },
            Phase::Checking { torrent, checked } => TorrentState::Checking {
                name: torrent.name.clone(),
                checked_pieces: *checked.borrow(),
                total_pieces: torrent.num_pieces(),
            },
            Phase::Moving {
                torrent,
                from,
                to,
                moved,
            } => {
                let (moved_bytes, total_bytes) = *moved.borrow();
                TorrentState::Moving {
                    info_hash: torrent.info_hash.to_string(),
                    name: torrent.name.clone(),
                    root: from.display().to_string(),
                    to: to.display().to_string(),
                    moved_bytes,
                    total_bytes,
                }
            }
            Phase::Downloading {
                shown,
                stats,
                peers,
                reach,
                trackers,
            } => {
                let stats = stats.borrow().clone();
                self.rates.update(stats.downloaded, stats.uploaded);
                self.pace.record(stats.left as u64);
                let mut progress = shown.progress(&stats, &self.rates, lists);
                progress.time_left = self.pace.time_left(stats.left as u64, self.rates.download_bps);
                progress.reach = Some(*reach.borrow());
                if lists == Lists::Full {
                    progress.peers = self.peers(&peers.borrow());
                    progress.trackers = trackers.borrow().iter().map(tracker_info).collect();
                }
                TorrentState::Downloading(progress)
            }
            Phase::Paused {
                shown,
                stats,
                reason,
                peers,
            } => {
                let mut progress = self.idle(&shown, &stats, lists);
                // `idle` forgot every rate, so these come out as moving nothing
                if lists == Lists::Full {
                    progress.peers = self.peers(&peers);
                }
                self.peer_rates.clear();
                TorrentState::Paused { progress, reason }
            }
            Phase::Queued { shown, stats } => TorrentState::Queued(self.idle(&shown, &stats, lists)),
        }
    }

    /// The progress of a torrent that isn't running, which moves nothing.
    fn idle(&mut self, shown: &Shown, stats: &TorrentSwarmStats, lists: Lists) -> Progress {
        self.rates = Rates::new();
        self.pace = Pace::new();
        self.peer_rates.clear();
        shown.progress(stats, &self.rates, lists)
    }

    fn peers(&mut self, snapshots: &[PeerSnapshot]) -> Vec<PeerInfo> {
        let here: HashSet<_> = snapshots.iter().map(|p| p.addr).collect();
        self.peer_rates.retain(|addr, _| here.contains(addr));
        snapshots
            .iter()
            .map(|p| {
                // A peer is first looked at whenever someone first asks for the peers, which
                // may be long after it connected: its rates start from what it has moved by
                // now, at the speed the swarm has measured it at, and not from nothing (all
                // it ever sent, over the half second to the next look).
                let rates = self
                    .peer_rates
                    .entry(p.addr)
                    .or_insert_with(|| Rates::from(p.downloaded, p.uploaded, p.download_bps));
                rates.update(p.downloaded, p.uploaded);
                PeerInfo {
                    addr: p.web_seed.clone().unwrap_or_else(|| p.addr.to_string()),
                    client: p.client.clone(),
                    progress: p.progress,
                    downloaded: p.downloaded,
                    uploaded: p.uploaded,
                    download_bps: rates.download_bps,
                    upload_bps: rates.upload_bps,
                    choked_us: p.choked_us,
                    choked_them: p.choked_them,
                    interested_us: p.interested_us,
                    interested_them: p.interested_them,
                    encrypted: p.encrypted,
                    transport: p.transport,
                    utp: p.transport == PeerTransport::Utp,
                }
            })
            .collect()
    }
}

fn has_data_on_disk(torrent: &Torrent, root: &Path) -> bool {
    torrent
        .files
        .iter()
        .any(|file| !file.attr.pad && std::fs::metadata(root.join(&file.path)).is_ok_and(|m| m.len() > 0))
}

/// An update's per-file choices (selection, priority): the predecessor's for a file at the
/// same path, and `new` for one it didn't have.
fn carried<T: Copy>(previous: &Torrent, chosen: &[T], torrent: &Torrent, new: T) -> Vec<T> {
    let before: HashMap<&Path, T> = previous
        .files
        .iter()
        .zip(chosen)
        .map(|(file, choice)| (file.path.as_path(), *choice))
        .collect();
    torrent
        .files
        .iter()
        .map(|file| before.get(file.path.as_path()).copied().unwrap_or(new))
        .collect()
}

/// Where a BEP 46 update of `previous` (whose files are under `root`) goes: `root` too, unless
/// that already holds something by its name (its predecessor's files, most likely, which the
/// update would write its own pieces over while they seed). Then a directory of its own
/// beside them, `<name> (seq N)`. The predecessor's files the update has too, same path and
/// size, are copied over (a clone on APFS and the like) and, if there were any, the rest laid
/// down empty, for a check to sort out what is still good.
fn place_update(previous: &Torrent, root: &Path, torrent: &Torrent, seq: i64) -> std::io::Result<PathBuf> {
    let top = torrent.top_level();
    let mut new_root = root.to_path_buf();
    let mut attempt = 1;
    while new_root.join(&top).exists() {
        let suffix = if attempt == 1 {
            format!("(seq {seq})")
        } else {
            format!("(seq {seq}, {attempt})")
        };
        new_root = root.join(format!("{} {suffix}", top.display()));
        attempt += 1;
    }

    let real = |t: &Torrent| -> HashMap<PathBuf, u64> {
        t.files
            .iter()
            .filter(|file| !file.attr.virtual_file())
            .map(|file| (file.path.clone(), file.len))
            .collect()
    };
    let before = real(previous);
    let wanted = real(torrent);
    let mut reused = false;
    for (path, size) in &wanted {
        let from = root.join(path);
        if before.get(path) == Some(size) && std::fs::metadata(&from).is_ok_and(|m| m.len() == *size) {
            let to = new_root.join(path);
            if let Some(dir) = to.parent() {
                std::fs::create_dir_all(dir)?;
            }
            std::fs::copy(&from, &to)?;
            reused = true;
        }
    }
    if reused {
        for (path, size) in &wanted {
            let to = new_root.join(path);
            if !to.exists() {
                if let Some(dir) = to.parent() {
                    std::fs::create_dir_all(dir)?;
                }
                std::fs::File::create(&to)?.set_len(*size)?;
            }
        }
        tracing::info!(
            "{}: starting from the files it shares with {}, in {}",
            torrent.name,
            previous.name,
            new_root.display()
        );
    }
    Ok(new_root)
}

fn tracker_info(status: &TrackerStatus) -> TrackerInfo {
    let now = tokio::time::Instant::now();
    TrackerInfo {
        url: status.url.clone(),
        tracker: status.tracker.clone(),
        from_peers: status.from_peers,
        reannounce: match status.reannounce_from {
            None => Reannounce::Never,
            Some(at) if at <= now => Reannounce::Allowed,
            Some(at) => Reannounce::After {
                secs: (at - now).as_secs_f64().ceil() as u64,
            },
        },
        state: status.state.clone(),
        peers: status.peers,
        next_announce_secs: status
            .next_announce
            .map(|at| at.saturating_duration_since(tokio::time::Instant::now()).as_secs()),
        seeders: status.swarm.seeders,
        leechers: status.swarm.leechers,
        downloaded: status.swarm.downloaded,
    }
}

/// `max_active_downloads` as a slot count, with 0 read as no limit.
fn slot_count(settings: &Settings) -> usize {
    match settings.max_active_downloads {
        0 => usize::MAX,
        n => n,
    }
}

/// The active-download slots. Unlike a semaphore's permits the limit can drop below the
/// slots in use: a running download keeps its slot, and nobody gets a new one until enough
/// have been given back. Waiters are served in the order they came.
struct Slots {
    state: std::sync::Mutex<SlotState>,
    changed: Notify,
}

struct SlotState {
    limit: usize,
    taken: usize,
    next_ticket: u64,
    /// tickets of the tasks waiting, the lowest first in line
    waiting: BTreeSet<u64>,
}

impl Slots {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(SlotState {
                limit,
                taken: 0,
                next_ticket: 0,
                waiting: BTreeSet::new(),
            }),
            changed: Notify::new(),
        })
    }

    fn set_limit(&self, limit: usize) {
        self.state.lock().unwrap().limit = limit;
        self.changed.notify_waiters();
    }

    async fn acquire(self: &Arc<Self>) -> SlotPermit {
        let mut ticket = {
            let mut state = self.state.lock().unwrap();
            let ticket = state.next_ticket;
            state.next_ticket += 1;
            state.waiting.insert(ticket);
            Ticket {
                slots: self.clone(),
                ticket,
                served: false,
            }
        };
        loop {
            // registered before looking, so a change between the look and the wait isn't missed
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut state = self.state.lock().unwrap();
                if state.taken < state.limit && state.waiting.first() == Some(&ticket.ticket) {
                    state.waiting.remove(&ticket.ticket);
                    state.taken += 1;
                    drop(state);
                    ticket.served = true;
                    // the next in line may fit as well
                    self.changed.notify_waiters();
                    return SlotPermit { slots: self.clone() };
                }
            }
            changed.await;
        }
    }

    /// A slot if one is free and nobody is waiting for it.
    fn try_acquire(self: &Arc<Self>) -> Option<SlotPermit> {
        let mut state = self.state.lock().unwrap();
        if state.taken < state.limit && state.waiting.is_empty() {
            state.taken += 1;
            return Some(SlotPermit { slots: self.clone() });
        }
        None
    }

    #[cfg(test)]
    fn taken(&self) -> usize {
        self.state.lock().unwrap().taken
    }
}

/// A place in the line for a slot; leaving it (the wait was abandoned) lets the next one up.
struct Ticket {
    slots: Arc<Slots>,
    ticket: u64,
    served: bool,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if self.served {
            return;
        }
        self.slots.state.lock().unwrap().waiting.remove(&self.ticket);
        self.slots.changed.notify_waiters();
    }
}

/// One active-download slot, given back on drop.
struct SlotPermit {
    slots: Arc<Slots>,
}

impl Drop for SlotPermit {
    fn drop(&mut self) {
        self.slots.state.lock().unwrap().taken -= 1;
        self.slots.changed.notify_waiters();
    }
}

/// Rolling transfer-rate estimate: what a front end shows as a speed.
///
/// Pieces arrive in bursts, and a count over half a second swings between nothing and several
/// times the going rate, which is no figure to read. Each count is folded into a running
/// average that leans on the last few seconds (`RATE_MEMORY`): steady under bursts, and at a
/// new speed within a few seconds of the transfer changing.
struct Rates {
    last_sample: Instant,
    last_downloaded: u64,
    last_uploaded: u64,
    download_bps: f64,
    upload_bps: f64,
}

/// How far back a rate looks: a count this old weighs about a third of a new one.
const RATE_MEMORY: Duration = Duration::from_secs(3);

impl Rates {
    fn new() -> Self {
        Self::from(0, 0, 0.0)
    }

    /// Of something that has moved `downloaded` and `uploaded` already, and is known to be
    /// downloading at `download_bps`.
    fn from(downloaded: u64, uploaded: u64, download_bps: f64) -> Self {
        Self {
            last_sample: Instant::now(),
            last_downloaded: downloaded,
            last_uploaded: uploaded,
            download_bps,
            upload_bps: 0.0,
        }
    }

    /// Recomputes at most every 500ms. A UI calls this once per frame (~60/s), and a window
    /// that short would divide a handful of bytes by ~16ms and produce a wildly jumpy figure.
    fn update(&mut self, downloaded: u64, uploaded: u64) {
        let elapsed = self.last_sample.elapsed();
        if elapsed < Duration::from_millis(500) {
            return;
        }
        self.sample(downloaded, uploaded, elapsed);
        self.last_sample = Instant::now();
    }

    /// Folds in the totals as they stand `elapsed` after the last ones.
    fn sample(&mut self, downloaded: u64, uploaded: u64, elapsed: Duration) {
        let weight = 1.0 - (-elapsed.as_secs_f64() / RATE_MEMORY.as_secs_f64()).exp();
        let fold = |average: &mut f64, bytes: u64| {
            let now = bytes as f64 / elapsed.as_secs_f64();
            *average = match *average {
                // from nothing there's no average to lean on: the first count is the rate
                was if was == 0.0 => now,
                was => was + weight * (now - was),
            };
            // an average only ever nears nothing; a transfer that stopped has stopped
            if now == 0.0 && *average < 1024.0 {
                *average = 0.0;
            }
        };
        fold(&mut self.download_bps, downloaded.saturating_sub(self.last_downloaded));
        fold(&mut self.upload_bps, uploaded.saturating_sub(self.last_uploaded));
        self.last_downloaded = downloaded;
        self.last_uploaded = uploaded;
    }
}

/// How the front-end types serialize where the derived shape isn't the one a UI wants.
mod json {
    use super::*;
    use serde::Serializer;
    use serde::ser::SerializeMap;

    pub fn millis<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(d.as_millis() as u64)
    }

    pub fn tracker_state<S: Serializer>(state: &TrackerState, s: S) -> Result<S::Ok, S::Error> {
        let (name, error) = match state {
            TrackerState::Pending => ("pending", None),
            TrackerState::Working => ("working", None),
            TrackerState::Failed(why) => ("failed", Some(why)),
            TrackerState::Refused(why) => ("refused", Some(why)),
        };
        let mut map = s.serialize_map(Some(2))?;
        map.serialize_entry("state", name)?;
        map.serialize_entry("error", &error)?;
        map.end()
    }

    pub fn mapping_state<S: Serializer>(state: &MappingState, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(match state {
            MappingState::Off => "off",
            MappingState::Searching => "searching",
            MappingState::Mapped { .. } => "mapped",
            MappingState::Unavailable => "unavailable",
        })
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn blank_progress() -> Progress {
        Progress {
            info_hash: String::new(),
            name: String::new(),
            root: String::new(),
            files: vec![],
            total_size: 0,
            downloaded: 0,
            wasted: 0,
            uploaded: 0,
            left: 0,
            verified_pieces: 0,
            total_pieces: 0,
            completed: false,
            download_bps: 0.0,
            upload_bps: 0.0,
            time_left: None,
            peers: vec![],
            reach: None,
            sequential: false,
            edges_first: false,
            super_seed: false,
            private: false,
            trackers: vec![],
            feed: None,
        }
    }

    #[test]
    fn fraction_is_clamped_and_total() {
        let mut p = blank_progress();
        // a zero-piece torrent must not divide by zero
        assert_eq!(p.fraction(), 0.0);

        p.total_pieces = 4;
        p.verified_pieces = 1;
        assert_eq!(p.fraction(), 0.25);

        p.verified_pieces = 4;
        assert_eq!(p.fraction(), 1.0);
    }

    /// The JSON the GUI's `api.ts` reads.
    #[test]
    fn states_serialize_the_way_the_gui_reads_them() {
        fn json(value: &impl Serialize) -> serde_json::Value {
            serde_json::to_value(value).unwrap()
        }
        let resolving = TorrentState::Resolving {
            source: "s".into(),
            elapsed: Duration::from_millis(1500),
        };
        assert_eq!(
            json(&resolving),
            serde_json::json!({"kind": "resolving", "source": "s", "elapsed_ms": 1500})
        );
        let paused = json(&TorrentState::Paused {
            progress: Progress {
                name: "n".into(),
                ..blank_progress()
            },
            reason: PauseReason::RatioReached,
        });
        assert_eq!(
            (&paused["kind"], &paused["reason"], &paused["name"]),
            (&"paused".into(), &"ratio_reached".into(), &"n".into())
        );
        assert_eq!(json(&PauseReason::User), "user");
        let moving = TorrentState::Moving {
            info_hash: "ab".into(),
            name: "n".into(),
            root: "/a".into(),
            to: "/b".into(),
            moved_bytes: 1,
            total_bytes: 2,
        };
        assert_eq!(
            json(&moving),
            serde_json::json!({"kind": "moving", "info_hash": "ab", "name": "n", "root": "/a", "to": "/b", "moved_bytes": 1, "total_bytes": 2})
        );
        let tracker = TrackerInfo {
            url: "udp://t".into(),
            tracker: Some("udp://t".into()),
            from_peers: false,
            reannounce: Reannounce::After { secs: 42 },
            state: TrackerState::Failed("timed out".into()),
            peers: 0,
            next_announce_secs: None,
            seeders: Some(3),
            leechers: None,
            downloaded: None,
        };
        let t = json(&tracker);
        assert_eq!(
            (&t["state"], &t["error"], &t["seeders"]),
            (&"failed".into(), &"timed out".into(), &3.into())
        );
        assert_eq!(
            (&t["tracker"], &t["reannounce"]),
            (&"udp://t".into(), &serde_json::json!({"kind": "after", "secs": 42}))
        );
        assert_eq!(json(&Reannounce::Allowed), serde_json::json!({"kind": "allowed"}));
        let working_info = TrackerInfo {
            state: TrackerState::Working,
            ..tracker
        };
        let working = json(&working_info);
        assert_eq!(
            (&working["state"], &working["error"]),
            (&"working".into(), &serde_json::Value::Null)
        );
        let refused = json(&TrackerInfo {
            state: TrackerState::Refused("not a tracker".into()),
            ..working_info
        });
        assert_eq!(
            (&refused["state"], &refused["error"]),
            (&"refused".into(), &"not a tracker".into())
        );
        let feed = Feed {
            key: FeedKey {
                public: [0xab; 32],
                salt: b"v".to_vec(),
            },
            seq: Some(2),
            superseded: None,
        };
        assert_eq!(
            json(&feed),
            serde_json::json!({"key": "ab".repeat(32), "salt": "76", "seq": 2, "superseded": null})
        );
        let status = SessionStatus {
            download_bps: 0.0,
            upload_bps: 0.0,
            dht_nodes: None,
            listen_port: 1,
            port_mapping: MappingState::Mapped { external_ip: None },
            external_ip: Some("203.0.113.9".parse().unwrap()),
            interface: None,
            proxy: None,
            blocklist: BlocklistStatus {
                file: Some(crate::blocklist::FileStatus {
                    path: "/lists/level1.p2p".into(),
                    state: crate::blocklist::FileState::Loaded { ranges: 3, skipped: 1 },
                }),
                addresses: 2,
            },
        };
        let s = json(&status);
        assert_eq!(
            (&s["port_mapping"], &s["external_ip"]),
            (&"mapped".into(), &"203.0.113.9".into())
        );
        assert_eq!(
            s["blocklist"],
            serde_json::json!({
                "file": {"path": "/lists/level1.p2p", "state": "loaded", "ranges": 3, "skipped": 1},
                "addresses": 2,
            })
        );
    }

    /// Hand-builds a tiny single-file `.torrent` (no peers will ever have it, which is fine:
    /// these tests are about the session's bookkeeping, not transfer).
    fn write_torrent_file(dir: &Path) -> PathBuf {
        write_torrent_named(dir, "session", 7)
    }

    /// A `.torrent` for `<name>.bin`, 40 bytes of `fill` in 16-byte pieces.
    fn write_torrent_named(dir: &Path, name: &str, fill: u8) -> PathBuf {
        use sha1::Digest;
        let content = [fill; 40];
        let pieces: Vec<u8> = content
            .chunks(16)
            .flat_map(|c| sha1::Sha1::digest(c).to_vec())
            .collect();
        let mut info = format!(
            "d6:lengthi40e4:name{}:{name}.bin12:piece lengthi16e6:pieces60:",
            name.len() + 4
        )
        .into_bytes();
        info.extend_from_slice(&pieces);
        info.push(b'e');
        let file = crate::metadata::build_torrent_file(&info, &["wss://unused.test/announce".to_string()]);
        let path = dir.join(format!("{name}.torrent"));
        std::fs::write(&path, file).unwrap();
        path
    }

    /// With one slot the second torrent waits; pausing the first lets it in, and the first
    /// then queues behind it on unpause. Raising the limit lets both run.
    #[test]
    fn downloads_beyond_the_limit_queue_up() {
        let dir = scratch("queue");
        let root = dir.join("downloads");
        let mut config = test_config(&dir);
        config.settings.max_active_downloads = 1;
        let mut session = Session::new(config).unwrap();

        let a = session.add(write_torrent_named(&dir, "a", 1).display().to_string(), &root);
        wait_for(&mut session, a, |s| matches!(s, Some(TorrentState::Downloading(_))));
        let b = session.add(write_torrent_named(&dir, "b", 2).display().to_string(), &root);
        wait_for(&mut session, b, |s| matches!(s, Some(TorrentState::Queued(_))));

        session.pause(a);
        wait_for(&mut session, b, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.unpause(a);
        wait_for(&mut session, a, |s| matches!(s, Some(TorrentState::Queued(_))));

        let mut settings = session.settings();
        settings.max_active_downloads = 2;
        session.update_settings(settings).unwrap();
        wait_for(&mut session, a, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_session_left_to_pick_its_port_listens_on_the_one_it_reports() {
        let dir = scratch("any-port");
        let mut session = Session::new(test_config(&dir)).unwrap();
        let port = session.status().listen_port;
        assert_ne!(port, 0);
        assert_eq!(session.settings().listen_port, 0, "the setting stays \"any\"");
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).is_err() {
            assert!(Instant::now() < deadline, "nothing listens on port {port}");
            std::thread::sleep(Duration::from_millis(20));
        }
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Any free port, no DHT node, no asking a router: the tests must not touch the network.
    fn test_config(dir: &Path) -> SessionConfig {
        SessionConfig {
            peer_id: Some(*b"-DL0100-session-tst."),
            dirs: Dirs::under(dir),
            settings: Settings {
                listen_port: 0,
                dht: false,
                port_mapping: false,
                ..Settings::default()
            },
        }
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("downloader-session-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Polls `torrents()` until `pred` holds for the entry with `id`, or gives up.
    fn wait_for(session: &mut Session, id: TorrentId, pred: impl Fn(Option<&TorrentState>) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let torrents = session.torrents();
            let state = torrents.iter().find(|(i, _)| *i == id).map(|(_, s)| s);
            if pred(state) {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting; last state: {state:?}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn add_lays_files_down_and_remove_deletes_them_and_the_resume_file() {
        let dir = scratch("remove");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        let resume_dir = dir.join("resume");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));

        let data = root.join("session.bin");
        assert_eq!(
            std::fs::metadata(&data).unwrap().len(),
            40,
            "target file is created and sized"
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::fs::read_dir(&resume_dir).map(|d| d.count()).unwrap_or(0) == 0 {
            assert!(Instant::now() < deadline, "resume file was never written");
            std::thread::sleep(Duration::from_millis(20));
        }

        // a second add of the same torrent is refused, not duplicated, and leaves the first alone
        let dup = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, dup, |s| matches!(s, Some(TorrentState::Failed { .. })));
        let Some((_, TorrentState::Failed { error, .. })) = session.torrents().into_iter().find(|(i, _)| *i == dup)
        else {
            panic!()
        };
        assert!(error.contains("already added"), "{error}");
        assert_eq!(std::fs::metadata(&data).unwrap().len(), 40);
        session.remove(dup, true);

        session.remove(id, true);
        wait_for(&mut session, id, |s| s.is_none());
        let deadline = Instant::now() + Duration::from_secs(5);
        while data.exists() || std::fs::read_dir(&resume_dir).map(|d| d.count()).unwrap_or(0) > 0 {
            assert!(
                Instant::now() < deadline,
                "data or resume file still there after remove"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Pausing takes the torrent out of the client but keeps its files; the resume file says
    /// paused, so a fresh session brings it back paused, and unpausing starts it again.
    #[test]
    fn pause_survives_a_restart_and_unpause_starts_again() {
        let dir = scratch("pause");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));

        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        assert!(root.join("session.bin").exists(), "pausing keeps the files");
        let Some((_, TorrentState::Paused { progress, reason })) =
            session.torrents().into_iter().find(|(i, _)| *i == id)
        else {
            panic!()
        };
        assert_eq!(reason, PauseReason::User);
        assert_eq!((progress.total_pieces, progress.download_bps), (3, 0.0));
        assert_eq!(
            progress.files.len(),
            1,
            "the paused snapshot is the real one, not a blank"
        );
        let files = session.resumable();
        assert!(files.is_empty(), "a paused torrent is still in the session: {files:?}");
        session.shutdown();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let files = session.resumable();
        assert_eq!(files.len(), 1);
        assert!(files[0].paused);
        let ids = session.resume_all();
        assert_eq!(ids.len(), 1);
        wait_for(&mut session, ids[0], |s| matches!(s, Some(TorrentState::Paused { .. })));
        assert!(session.resumable().is_empty(), "resumed torrents aren't offered again");

        session.unpause(ids[0]);
        wait_for(&mut session, ids[0], |s| {
            matches!(s, Some(TorrentState::Downloading(_)))
        });
        session.shutdown();

        let session = Session::new(test_config(&dir)).unwrap();
        assert!(!session.resumable()[0].paused, "unpausing clears the flag");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// With the DHT and port mapping off, the status says so.
    #[test]
    fn status_reports_the_network_state() {
        let dir = scratch("status");
        let mut session = Session::new(test_config(&dir)).unwrap();
        session.torrents();
        let status = session.status();
        assert_eq!(status.dht_nodes, None);
        assert_eq!(status.port_mapping, MappingState::Off);
        assert_eq!((status.download_bps, status.upload_bps), (0.0, 0.0));
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The torrent starts with nothing verified; writing the real content to its file and
    /// rechecking finds every piece, and the torrent goes back to being paused, complete.
    #[test]
    fn recheck_finds_what_is_on_disk() {
        let dir = scratch("recheck");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));

        std::fs::write(root.join("session.bin"), [7u8; 40]).unwrap();
        session.recheck(id);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Paused { progress: p, .. }) if p.completed),
        );
        session.shutdown();

        let session = Session::new(test_config(&dir)).unwrap();
        assert_eq!(
            session.resumable()[0].verified_pieces,
            3,
            "the resume file has the new bitfield"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A summary is the torrent without its lists; asked for by itself, it has them.
    #[test]
    fn summaries_leave_out_the_lists_a_single_torrent_has() {
        let dir = scratch("summaries");
        let torrent_file = write_torrent_file(&dir);
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), dir.join("downloads"));
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));

        let summaries = session.summaries();
        let [(listed, TorrentState::Downloading(summary))] = &summaries[..] else {
            panic!("expected the one running torrent, got {summaries:?}");
        };
        assert_eq!(*listed, id);
        assert!(summary.files.is_empty() && summary.peers.is_empty() && summary.trackers.is_empty());

        let Some(TorrentState::Downloading(full)) = session.torrent(id) else {
            panic!("the torrent by itself");
        };
        assert!(!full.files.is_empty() && !full.trackers.is_empty());
        assert_eq!((&full.name, full.total_size), (&summary.name, summary.total_size));
        assert_eq!(session.torrents()[0].1.progress().unwrap().files, full.files);
        assert!(session.torrent(id + 1).is_none());
    }

    /// A peer first looked at long after it connected isn't shown as having sent everything
    /// it ever did in the half second since.
    #[test]
    fn a_peer_first_looked_at_late_starts_at_its_measured_rate() {
        let mut rates = Rates::from(900_000_000, 5_000_000, 2_000_000.0);
        assert_eq!(rates.download_bps, 2_000_000.0);
        rates.sample(900_500_000, 5_000_000, Duration::from_millis(500));
        assert!(
            rates.download_bps < 2_000_000.0 && rates.download_bps > 1_000_000.0,
            "{}",
            rates.download_bps
        );
        assert_eq!(rates.upload_bps, 0.0);
    }

    /// A torrent that failed still takes commands: removing it deletes its resume file (and
    /// data if asked) instead of leaving a file that brings it back at the next start.
    #[test]
    fn a_failed_torrent_can_still_be_removed() {
        let dir = scratch("failed-remove");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        let resume_dir = dir.join("resume");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        // the data vanishes under a paused torrent; unpausing can't open it
        std::fs::remove_dir_all(&root).unwrap();
        session.unpause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Failed { .. })));
        assert_eq!(std::fs::read_dir(&resume_dir).unwrap().count(), 1);

        session.remove(id, true);
        wait_for(&mut session, id, |s| s.is_none());
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::fs::read_dir(&resume_dir).map(|d| d.count()).unwrap_or(0) > 0 {
            assert!(
                Instant::now() < deadline,
                "the failed torrent's resume file survived removal"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// `add_asking` shows the torrent and waits: nothing is created until `start` says where
    /// it goes and which files are wanted, and a torrent removed instead leaves nothing.
    #[test]
    fn a_torrent_added_asking_waits_for_the_users_choice() {
        let dir = scratch("asking");
        let torrent_file = write_torrent_file(&dir);
        let suggested = dir.join("suggested");
        let chosen = dir.join("chosen");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add_asking(torrent_file.display().to_string(), &suggested);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Choosing { .. })));
        let (_, state) = session.torrents().into_iter().find(|(i, _)| *i == id).unwrap();
        let TorrentState::Choosing { root, files, .. } = state else {
            unreachable!()
        };
        assert_eq!(root, suggested.display().to_string());
        assert!(!files.is_empty() && files.iter().all(|file| file.selected));
        // it stays put, and nothing has touched the disk
        std::thread::sleep(Duration::from_millis(100));
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Choosing { .. })));
        assert!(!suggested.exists() && !chosen.exists());
        assert_eq!(std::fs::read_dir(dir.join("resume")).unwrap().count(), 0);

        let skipped = vec![false; files.len()];
        session.start(id, &chosen, skipped, vec![FilePriority::High; files.len()]);
        wait_for(&mut session, id, |s| {
            s.and_then(TorrentState::progress).is_some_and(|p| {
                p.root == chosen.display().to_string()
                    && p.files
                        .iter()
                        .all(|file| !file.selected && file.priority == FilePriority::High)
            })
        });
        assert!(chosen.exists() && !suggested.exists());

        // another, turned down: gone without a trace
        let other = scratch("asking-other");
        let unwanted = session.add_asking(
            write_torrent_named(&other, "other", 9).display().to_string(),
            &suggested,
        );
        wait_for(&mut session, unwanted, |s| {
            matches!(s, Some(TorrentState::Choosing { .. }))
        });
        session.remove(unwanted, true);
        wait_for(&mut session, unwanted, |s| s.is_none());
        assert!(!suggested.exists());
        assert_eq!(std::fs::read_dir(dir.join("resume")).unwrap().count(), 1);

        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
        std::fs::remove_dir_all(other).unwrap();
    }

    /// A pause asked for while a torrent is still resolving doesn't kill the resolve; it
    /// applies once resolved.
    #[test]
    fn pause_while_resolving_applies_afterwards() {
        let dir = scratch("pause-resolving");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        // straight away, before the task has had a chance to parse the file
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        session.unpause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A pause whose resume write fails is written again, at the latest on the way out, so
    /// the torrent doesn't come back running at the next start.
    #[test]
    fn a_pause_that_could_not_be_saved_is_saved_on_shutdown() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("pause-unsaved");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        let resume_dir = dir.join("resume");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::fs::read_dir(&resume_dir).unwrap().count() == 0 {
            assert!(Instant::now() < deadline, "resume file was never written");
            std::thread::sleep(Duration::from_millis(20));
        }
        let set_mode = |mode| std::fs::set_permissions(&resume_dir, std::fs::Permissions::from_mode(mode)).unwrap();
        set_mode(0o500);
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        std::thread::sleep(Duration::from_millis(200));
        set_mode(0o700);
        session.shutdown();
        assert!(list_resume_files(&resume_dir)[0].paused, "the pause was lost");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A torrent paused before it ever ran has a resume file but no files; after a restart it
    /// still starts when unpaused. Its root has to be there, though: one on a drive that isn't
    /// mounted stays failed rather than being laid down on the wrong disk.
    #[test]
    fn a_torrent_paused_before_it_ran_starts_after_a_restart() {
        let dir = scratch("paused-unstarted");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        let torrent = crate::parse_torrent(&std::fs::read(&torrent_file).unwrap()).unwrap();
        let mut data = ResumeData::from_torrent(&torrent, &root, &bitvec![u8, Msb0; 0; 3]);
        data.paused = true;
        let path = dir.join("resume").join(ResumeData::file_name(&torrent.info_hash));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        data.write(&path).unwrap();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.resume(&path);
        // whether or not its task has read the file yet
        assert!(session.resumable().is_empty());
        assert!(session.resume_all().is_empty(), "resumed once");
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        session.unpause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Failed { .. })));

        std::fs::create_dir_all(&root).unwrap();
        session.unpause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        assert_eq!(std::fs::metadata(root.join("session.bin")).unwrap().len(), 40);
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A speed is steady while the bytes come in bursts, follows a real change within a few
    /// seconds, and is nothing once nothing moves.
    #[test]
    fn a_rate_is_steady_under_bursts_and_follows_a_real_change() {
        let second = Duration::from_secs(1);
        let mut rates = Rates::new();
        let mut total = 0;
        // a megabyte a second on average, arriving as two megabytes every other second
        let mut seen = vec![];
        for tick in 0..40 {
            total += if tick % 2 == 0 { 2_000_000 } else { 0 };
            rates.sample(total, 0, second);
            seen.push(rates.download_bps);
        }
        let settled = &seen[10..];
        let (low, high) = settled
            .iter()
            .fold((f64::MAX, 0.0f64), |(l, h), r| (l.min(*r), h.max(*r)));
        assert!(low > 600_000.0 && high < 1_400_000.0, "between {low} and {high}");
        assert!(
            high / low < 2.0,
            "where the counts themselves go from nothing to 2 MB/s"
        );

        // four times as fast, steadily: most of the way there in five seconds
        for _ in 0..5 {
            total += 4_000_000;
            rates.sample(total, 0, second);
        }
        assert!(rates.download_bps > 3_000_000.0, "{}", rates.download_bps);

        // and stopped: down fast, and to nothing rather than a trickle that never ends
        for _ in 0..5 {
            rates.sample(total, 0, second);
        }
        assert!(rates.download_bps < 1_000_000.0, "{}", rates.download_bps);
        for _ in 0..30 {
            rates.sample(total, 0, second);
        }
        assert_eq!(rates.download_bps, 0.0);

        // from nothing the first count is the rate, with no climb up to it
        total += 500_000;
        rates.sample(total, 0, second);
        assert_eq!(rates.download_bps, 500_000.0);
    }

    /// A known torrent's magnet link opens as that torrent: its hash, its name, and the
    /// trackers it has now.
    #[test]
    fn a_torrents_magnet_link_names_it_and_its_trackers() {
        let dir = scratch("magnet");
        let torrent_file = write_torrent_file(&dir);
        let torrent = crate::parse_torrent(&std::fs::read(&torrent_file).unwrap()).unwrap();
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), dir.join("downloads"));
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session
            .add_tracker(id, "udp://added.example.org:1337/announce")
            .unwrap();
        let listed = |session: &Session| {
            let link = crate::parse_magnet(&session.magnet(id).unwrap()).unwrap();
            assert_eq!(link.info_hash, torrent.info_hash);
            assert_eq!(link.display_name.as_deref(), Some(torrent.name.as_str()));
            link.trackers
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while !listed(&session).iter().any(|t| t.contains("added.example.org")) {
            assert!(Instant::now() < deadline, "the added tracker never reached the link");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(listed(&session).len(), torrent.all_trackers().len() + 1);
        assert_eq!(session.magnet(id + 1), None);
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The peers a torrent had are kept when it's paused: shown as they were, written to the
    /// resume file, and dialled first when it runs again, in this session or the next.
    #[test]
    fn a_paused_torrent_keeps_its_peers_and_dials_them_again() {
        use std::io::{Read, Write};
        let dir = scratch("paused-peers");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        // a peer that shakes hands and then only listens
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = listener.local_addr().unwrap();
        let (dialled, dials) = std::sync::mpsc::channel();
        let (hung_up, hang_ups) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut theirs = [0u8; 68];
                if stream.read_exact(&mut theirs).is_err() {
                    continue;
                }
                let mut ours = theirs;
                ours[48..].copy_from_slice(b"-TS0001-a.test.peer.");
                if stream.write_all(&ours).is_err() || dialled.send(()).is_err() {
                    return;
                }
                let hung_up = hung_up.clone();
                std::thread::spawn(move || {
                    while matches!(stream.read(&mut [0u8; 1024]), Ok(n) if n > 0) {}
                    let _ = hung_up.send(());
                });
            }
        });
        let config = || {
            let mut config = test_config(&dir);
            config.settings.encryption = crate::config::Encryption::plaintext();
            config
        };
        let known = |session: &mut Session, id| {
            let torrents = session.torrents();
            match torrents.iter().find(|(i, _)| *i == id) {
                Some((_, TorrentState::Paused { progress, .. } | TorrentState::Downloading(progress))) => {
                    progress.peers.iter().map(|p| p.addr.clone()).collect()
                }
                _ => vec![],
            }
        };
        let connected = |session: &mut Session, id| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while !matches!(session.torrents().iter().find(|(i, _)| *i == id), Some((_, TorrentState::Downloading(p))) if p.peers.len() == 1)
            {
                assert!(Instant::now() < deadline, "the peer never connected");
                std::thread::sleep(Duration::from_millis(20));
            }
        };

        // a resume file is how a torrent comes by a peer without a tracker
        let torrent = crate::parse_torrent(&std::fs::read(&torrent_file).unwrap()).unwrap();
        let data = ResumeData {
            peers: vec![peer],
            ..ResumeData::from_torrent(&torrent, &root, &bitvec![u8, Msb0; 0; 3])
        };
        let path = dir.join("resume").join(ResumeData::file_name(&torrent.info_hash));
        std::fs::create_dir_all(&root).unwrap();
        let mut session = Session::new(config()).unwrap();
        data.write(&path).unwrap();
        let id = session.resume(&path);
        connected(&mut session, id);
        dials.recv_timeout(Duration::from_secs(5)).unwrap();

        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        // paused is nobody connected: the list is what's remembered of them
        hang_ups
            .recv_timeout(Duration::from_secs(5))
            .expect("the peer is still connected to a paused torrent");
        let torrents = session.torrents();
        let Some((_, TorrentState::Paused { progress, .. })) = torrents.iter().find(|(i, _)| *i == id) else {
            unreachable!()
        };
        assert_eq!(progress.peers.len(), 1);
        assert_eq!(progress.peers[0].addr, peer.to_string());
        assert!(
            progress.peers[0].client.contains("TS"),
            "as it was: {:?}",
            progress.peers[0]
        );
        session.shutdown();
        assert_eq!(ResumeData::read(&path).unwrap().peers, vec![peer]);

        // the next session knows the address, and dials it once the torrent runs
        let mut session = Session::new(config()).unwrap();
        let id = session.resume(&path);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        assert_eq!(known(&mut session, id), vec![peer.to_string()]);
        assert!(dials.try_recv().is_err(), "nobody is dialled while it's paused");
        session.unpause(id);
        connected(&mut session, id);
        dials.recv_timeout(Duration::from_secs(5)).unwrap();
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Adding the magnet of a torrent that failed asks for it again rather than adding a
    /// second failed entry: one with a resume file is rechecked, one without makes way.
    #[test]
    fn a_magnet_for_a_failed_torrent_tries_it_again() {
        let dir = scratch("readd-failed");
        let torrent_file = write_torrent_file(&dir);
        let torrent = crate::parse_torrent(&std::fs::read(&torrent_file).unwrap()).unwrap();
        let magnet = format!("magnet:?xt=urn:btih:{}", torrent.info_hash);
        let root = dir.join("downloads");
        std::fs::create_dir_all(&root).unwrap();
        let mut session = Session::new(test_config(&dir)).unwrap();
        let failed = |session: &mut Session, id| {
            wait_for(session, id, |s| matches!(s, Some(TorrentState::Failed { .. })));
        };

        // no resume file: can't even lay its files down under a root that is a file
        let blocked = dir.join("blocked");
        std::fs::write(&blocked, b"").unwrap();
        let first = session.add(torrent_file.display().to_string(), &blocked);
        failed(&mut session, first);
        let second = session.add(&magnet, &root);
        assert_ne!(second, first);
        wait_for(&mut session, first, |s| s.is_none());
        // with no tracker and no DHT it has nowhere to look, and fails before long
        wait_for(&mut session, second, |s| {
            matches!(s, Some(TorrentState::Resolving { .. } | TorrentState::Failed { .. }))
        });
        session.remove(second, false);
        // the removal goes on in the background and deletes the resume file the magnet would
        // have had, which is the one written next: a new session starts once it's done
        session.shutdown();
        let mut session = Session::new(test_config(&dir)).unwrap();

        // with one, its data deleted
        let data = ResumeData::from_torrent(&torrent, &root, &bitvec![u8, Msb0; 1; 3]);
        let path = dir.join("resume").join(ResumeData::file_name(&torrent.info_hash));
        data.write(&path).unwrap();
        let third = session.resume(&path);
        failed(&mut session, third);
        assert_eq!(session.add(&magnet, &root), third);
        wait_for(&mut session, third, |s| matches!(s, Some(TorrentState::Downloading(_))));
        assert_eq!(session.torrents().len(), 1);
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Adding the `.torrent` of a torrent that failed does what its magnet would, once the
    /// file is parsed: one without a resume file makes way, one with is rechecked and the new
    /// entry dropped.
    #[test]
    fn a_torrent_file_for_a_failed_torrent_tries_it_again() {
        let dir = scratch("readd-failed-file");
        let torrent_file = write_torrent_file(&dir).display().to_string();
        let torrent = crate::parse_torrent(&std::fs::read(&torrent_file).unwrap()).unwrap();
        let root = dir.join("downloads");
        std::fs::create_dir_all(&root).unwrap();
        let mut session = Session::new(test_config(&dir)).unwrap();

        let blocked = dir.join("blocked");
        std::fs::write(&blocked, b"").unwrap();
        let first = session.add(&torrent_file, &blocked);
        wait_for(&mut session, first, |s| matches!(s, Some(TorrentState::Failed { .. })));
        let second = session.add(&torrent_file, &root);
        wait_for(&mut session, second, |s| {
            matches!(s, Some(TorrentState::Downloading(_)))
        });
        assert_eq!(session.torrents().len(), 1, "the failed one made way");
        session.remove(second, true);
        let path = dir.join("resume").join(ResumeData::file_name(&torrent.info_hash));
        let deadline = Instant::now() + Duration::from_secs(5);
        while path.exists() || root.join("session.bin").exists() {
            assert!(Instant::now() < deadline, "the removal didn't finish");
            std::thread::sleep(Duration::from_millis(20));
        }

        let data = ResumeData::from_torrent(&torrent, &root, &bitvec![u8, Msb0; 1; 3]);
        data.write(&path).unwrap();
        let third = session.resume(&path);
        wait_for(&mut session, third, |s| matches!(s, Some(TorrentState::Failed { .. })));
        let fourth = session.add(&torrent_file, &root);
        wait_for(&mut session, fourth, |s| s.is_none());
        wait_for(&mut session, third, |s| matches!(s, Some(TorrentState::Downloading(_))));
        assert_eq!(session.torrents().len(), 1);
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A torrent whose data was deleted (its resume file kept) fails saying a recheck brings
    /// it back, and one does: the files are laid down again and it downloads from what's left.
    #[test]
    fn a_recheck_downloads_deleted_data_again() {
        let dir = scratch("deleted-data");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        std::fs::create_dir_all(&root).unwrap();
        let torrent = crate::parse_torrent(&std::fs::read(&torrent_file).unwrap()).unwrap();
        let data = ResumeData::from_torrent(&torrent, &root, &bitvec![u8, Msb0; 1; 3]);
        let path = dir.join("resume").join(ResumeData::file_name(&torrent.info_hash));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        data.write(&path).unwrap();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.resume(&path);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Failed { .. })));
        let Some((_, TorrentState::Failed { error, .. })) = session.torrents().into_iter().find(|(i, _)| *i == id)
        else {
            panic!()
        };
        assert!(error.contains("a recheck downloads"), "{error}");
        session.recheck(id);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.verified_pieces == 0),
        );
        assert_eq!(std::fs::metadata(root.join("session.bin")).unwrap().len(), 40);

        // only some of it lost: what survived is kept
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        std::fs::write(root.join("session.bin"), [7u8; 16]).unwrap();
        session.recheck(id);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Paused { progress: p, .. }) if p.verified_pieces == 1),
        );
        session.unpause(id);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.verified_pieces == 1),
        );
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// An unpause that comes while a paused torrent's resume file is being read starts it.
    #[test]
    fn unpause_while_resolving_wins_over_the_resume_file() {
        let dir = scratch("unpause-resolving");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        session.shutdown();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let ids = session.resume_all();
        session.unpause(ids[0]);
        wait_for(&mut session, ids[0], |s| {
            matches!(s, Some(TorrentState::Downloading(_)))
        });
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A complete torrent whose lifetime upload total is over the ratio limit stops seeding
    /// as soon as it starts, paused by the limit rather than the user, which it still is after
    /// a restart; raising the limit lets it seed again.
    #[test]
    fn seeding_stops_at_the_ratio_limit() {
        let dir = scratch("ratio");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("session.bin"), [7u8; 40]).unwrap();
        let torrent = crate::parse_torrent(&std::fs::read(&torrent_file).unwrap()).unwrap();
        let mut data = ResumeData::from_torrent(&torrent, &root, &bitvec![u8, Msb0; 1; 3]);
        data.uploaded = 80;
        let resume_dir = dir.join("resume");
        std::fs::create_dir_all(&resume_dir).unwrap();
        let path = resume_dir.join(ResumeData::file_name(&torrent.info_hash));
        data.write(&path).unwrap();

        let config = || {
            let mut config = test_config(&dir);
            config.settings.seed_ratio_limit = 1.5;
            config
        };
        let mut session = Session::new(config()).unwrap();
        let id = session.resume(&path);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        let Some((_, TorrentState::Paused { progress, reason })) =
            session.torrents().into_iter().find(|(i, _)| *i == id)
        else {
            panic!()
        };
        assert_eq!((progress.uploaded, progress.ratio()), (80, 2.0));
        assert_eq!(reason, PauseReason::RatioReached);
        session.shutdown();

        let mut session = Session::new(config()).unwrap();
        let id = session.resume_all()[0];
        wait_for(&mut session, id, |s| {
            matches!(
                s,
                Some(TorrentState::Paused {
                    reason: PauseReason::RatioReached,
                    ..
                })
            )
        });

        let mut settings = session.settings();
        settings.seed_ratio_limit = 3.0;
        session.update_settings(settings).unwrap();
        session.unpause(id);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.completed),
        );
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Tunables that couldn't be run with are refused whole, and nothing of them is kept;
    /// ones that can are saved and are the settings from then on.
    #[test]
    fn tunables_out_of_range_are_refused_and_good_ones_are_kept() {
        let dir = scratch("tuning");
        let mut session = Session::new(test_config(&dir)).unwrap();
        let before = session.settings();

        let mut settings = before.clone();
        settings.tuning.connections.half_open = 16;
        settings.tuning.sharing.upload_slots = 0;
        let e = session.update_settings(settings).unwrap_err();
        assert!(e.to_string().contains("tuning.sharing.upload_slots is 0"), "{e}");
        assert_eq!(session.settings(), before);

        let mut settings = before.clone();
        settings.tuning.connections.half_open = 16;
        assert!(
            !session.update_settings(settings.clone()).unwrap(),
            "no restart for this one"
        );
        assert_eq!(session.settings(), settings);
        assert_eq!(Settings::load(&dir).unwrap().tuning.connections.half_open, 16);
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Removed before its resume file has even been read: the file goes anyway, and the data
    /// with it if asked, or the torrent would be back at the next start.
    #[test]
    fn removal_while_reading_the_resume_file_takes_it() {
        let dir = scratch("remove-resuming");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        let resume_dir = dir.join("resume");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.shutdown();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let ids = session.resume_all();
        session.remove(ids[0], true);
        let deadline = Instant::now() + Duration::from_secs(5);
        while root.join("session.bin").exists() || std::fs::read_dir(&resume_dir).unwrap().count() > 0 {
            assert!(
                Instant::now() < deadline,
                "the resume file or the data survived removal"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// `resume` returns at once, whatever the file is like to read: here a pipe that gives
    /// nothing for a second, then junk.
    #[test]
    fn resume_leaves_reading_the_file_to_the_task() {
        let dir = scratch("resume-slow");
        let fifo = dir.join("slow.resume");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        std::thread::spawn({
            let fifo = fifo.clone();
            move || {
                std::thread::sleep(Duration::from_secs(1));
                // one writer for each time the file is opened for reading
                while let Ok(mut pipe) = File::options().write(true).open(&fifo) {
                    let _ = std::io::Write::write_all(&mut pipe, b"junk");
                }
            }
        });

        let mut session = Session::new(test_config(&dir)).unwrap();
        let started = Instant::now();
        let id = session.resume(&fifo);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "{:?}",
            started.elapsed()
        );
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Failed { .. })));
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Removing a torrent and adding it straight back (to download it afresh, say) gets a new
    /// entry once the old one has cleaned up, not "already added".
    #[test]
    fn a_removed_torrent_can_be_added_again_at_once() {
        let dir = scratch("readd");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.remove(id, true);
        let again = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, again, |s| {
            matches!(s, Some(TorrentState::Downloading(_) | TorrentState::Failed { .. }))
        });
        let Some((_, state)) = session.torrents().into_iter().find(|(i, _)| *i == again) else {
            panic!()
        };
        assert!(matches!(state, TorrentState::Downloading(_)), "{state:?}");
        // a duplicate of one that stays is still refused
        let dup = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, dup, |s| matches!(s, Some(TorrentState::Failed { .. })));
        session.remove(dup, false);
        let third = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, third, |s| matches!(s, Some(TorrentState::Failed { .. })));
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Removing without deleting files leaves the data behind and takes only the resume file.
    #[test]
    fn remove_can_keep_the_files() {
        let dir = scratch("keep");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        let resume_dir = dir.join("resume");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.remove(id, false);
        wait_for(&mut session, id, |s| s.is_none());
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::fs::read_dir(&resume_dir).map(|d| d.count()).unwrap_or(0) > 0 {
            assert!(Instant::now() < deadline, "resume file still there after remove");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(root.join("session.bin").exists(), "the data stays");
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Shrinking the limit below what's taken keeps the running ones going and lets nobody
    /// new in until it's back under; growing it again, or lifting it, adds exactly that much.
    #[tokio::test]
    async fn slots_follow_the_limit_both_ways() {
        let slots = Slots::new(2);
        let a = slots.acquire().await;
        let b = slots.acquire().await;
        let try_acquire = |slots: &Arc<Slots>| {
            let slots = slots.clone();
            tokio::spawn(async move { slots.acquire().await })
        };
        let settle = || tokio::time::sleep(Duration::from_millis(20));

        slots.set_limit(1);
        let c = try_acquire(&slots);
        drop(a);
        settle().await;
        assert!(!c.is_finished(), "one taken, one allowed");
        // flapping the limit must not leak or swallow slots
        for _ in 0..5 {
            slots.set_limit(usize::MAX);
            slots.set_limit(1);
        }
        drop(b);
        let c = c.await.unwrap();
        assert_eq!(slots.taken(), 1);

        let d = try_acquire(&slots);
        let e = try_acquire(&slots);
        settle().await;
        assert!(!d.is_finished() && !e.is_finished());
        slots.set_limit(2);
        let d = d.await.unwrap();
        settle().await;
        assert!(!e.is_finished(), "first come first served, and only one more fits");
        slots.set_limit(usize::MAX);
        let e = e.await.unwrap();
        assert_eq!(slots.taken(), 3);

        slots.set_limit(1);
        drop((c, d, e));
        assert_eq!(slots.taken(), 0);
        let f = slots.acquire().await;
        let g = try_acquire(&slots);
        let h = try_acquire(&slots);
        settle().await;
        // the one first in line giving up lets the next one have its turn
        g.abort();
        drop(f);
        drop(h.await.unwrap());
        assert_eq!(slots.taken(), 0);
    }

    /// A torrent with every piece of its selected files seeds without a slot; selecting more
    /// makes it a download again, which waits for a slot like any other.
    #[test]
    fn selecting_more_files_takes_a_slot_again() {
        use crate::torrent::fixtures;
        let dir = scratch("reselect");
        let root = dir.join("downloads");
        let files = [(&["a"][..], vec![1; 16384]), (&["b"][..], vec![2; 16384])];
        let torrent = crate::parse_torrent(&fixtures::torrent_file("pkg", &files, 16384, true)).unwrap();
        std::fs::create_dir_all(root.join("pkg")).unwrap();
        std::fs::write(root.join("pkg/a"), [1u8; 16384]).unwrap();
        File::create(root.join("pkg/b")).unwrap().set_len(16384).unwrap();
        let mut data = ResumeData::from_torrent(&torrent, &root, bits![u8, Msb0; 1, 0]);
        data.selected = vec![true, false];
        let path = dir.join("resume").join(ResumeData::file_name(&torrent.info_hash));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        data.write(&path).unwrap();

        let mut config = test_config(&dir);
        config.settings.max_active_downloads = 1;
        let mut session = Session::new(config).unwrap();
        let seeding = session.resume(&path);
        wait_for(
            &mut session,
            seeding,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.completed),
        );
        let other = session.add(write_torrent_file(&dir).display().to_string(), &root);
        wait_for(&mut session, other, |s| matches!(s, Some(TorrentState::Downloading(_))));

        session.select_files(seeding, vec![true, true]);
        wait_for(&mut session, seeding, |s| matches!(s, Some(TorrentState::Queued(_))));
        assert_eq!(session.slots.taken(), 1);
        session.pause(other);
        wait_for(
            &mut session,
            seeding,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if !p.completed),
        );
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// One data directory, one session: the second one is refused while the first runs, and
    /// gets in once it has shut down.
    #[test]
    fn a_second_session_on_the_same_data_dir_is_refused() {
        let dir = scratch("lock");
        let mut first = Session::new(test_config(&dir)).unwrap();
        let Err(e) = Session::new(test_config(&dir)) else {
            panic!("two sessions on one data dir");
        };
        assert!(e.is::<AlreadyRunning>(), "{e:#}");
        assert!(e.to_string().contains("already using"), "{e}");
        first.shutdown();
        Session::new(test_config(&dir)).unwrap().shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Shutdown frees the data directory even while a copy of the open lock file is around,
    /// as one is in a child process from when it's spawned until it execs.
    #[test]
    fn shutdown_frees_the_data_dir_while_a_copy_of_the_lock_file_is_open() {
        let dir = scratch("lock-copy");
        let mut first = Session::new(test_config(&dir)).unwrap();
        let _copy = first.lock.as_ref().unwrap().0.try_clone().unwrap();
        first.shutdown();
        Session::new(test_config(&dir)).unwrap().shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A torrent whose files are missing at startup (a drive not mounted yet) fails, keeps
    /// its resume file, and starts once the files are back and it's unpaused.
    #[test]
    fn a_failed_torrent_is_retried_from_its_resume_file() {
        let dir = scratch("retry");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        let elsewhere = dir.join("unmounted");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        session.shutdown();
        std::fs::rename(&root, &elsewhere).unwrap();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let ids = session.resume_all();
        wait_for(&mut session, ids[0], |s| matches!(s, Some(TorrentState::Paused { .. })));
        session.unpause(ids[0]);
        wait_for(&mut session, ids[0], |s| matches!(s, Some(TorrentState::Failed { .. })));
        // nothing to retry with yet: it fails again, and the resume file is still there
        session.unpause(ids[0]);
        wait_for(&mut session, ids[0], |s| matches!(s, Some(TorrentState::Failed { .. })));
        assert_eq!(std::fs::read_dir(dir.join("resume")).unwrap().count(), 1);
        assert!(!root.exists(), "a failed retry makes nothing where the drive should be");

        std::fs::rename(&elsewhere, &root).unwrap();
        session.unpause(ids[0]);
        wait_for(&mut session, ids[0], |s| {
            matches!(s, Some(TorrentState::Downloading(_)))
        });
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// What the resume file says about sequential mode, edges first, the files' priorities (and the file
    /// selection) comes back with the torrent. These go through `watch` senders that have no receiver yet at that
    /// point, where a plain `send` silently drops the value.
    #[test]
    fn a_resumed_torrent_keeps_its_modes() {
        let dir = scratch("sequential");
        let torrent_file = write_torrent_file(&dir);
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), dir.join("downloads"));
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.set_sequential(id, true);
        session.set_edges_first(id, true);
        session.set_super_seed(id, true);
        session.set_file_priorities(id, vec![FilePriority::High]);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.sequential && p.edges_first && p.super_seed && p.files[0].priority == FilePriority::High),
        );
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        session.shutdown();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let ids = session.resume_all();
        wait_for(
            &mut session,
            ids[0],
            |s| matches!(s, Some(TorrentState::Paused { progress: p, .. }) if p.sequential && p.edges_first && p.super_seed && p.files[0].priority == FilePriority::High),
        );
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Waits until the resume file at `path` holds `labels`.
    fn labels_saved(path: &Path, labels: &Labels) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ResumeData::read(path).is_ok_and(|data| data.labels == *labels) {
            assert!(
                Instant::now() < deadline,
                "{:?}",
                ResumeData::read(path).map(|d| d.labels)
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// A torrent's category and tags are in its resume file a moment after they're set,
    /// whether it's running or paused, and come back with it; deleting the category takes
    /// the torrent out of it.
    #[test]
    fn a_resumed_torrent_keeps_its_category_and_tags() {
        let dir = scratch("labels");
        let torrent_file = write_torrent_file(&dir);
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), dir.join("downloads"));
        // before it's known, as an add with a category sets it
        session.set_category(id, Some(" Films ")).unwrap();
        assert!(session.set_category(id, Some("  ")).is_err());
        assert!(session.set_tags(id, ["fine", "not\nfine"]).is_err());
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.set_tags(id, ["to watch", "new", "new"]).unwrap();
        let mut labels = Labels {
            category: Some("Films".to_string()),
            tags: ["new", "to watch"].map(String::from).into(),
        };
        let torrent = crate::parse_torrent(&std::fs::read(&torrent_file).unwrap()).unwrap();
        let path = dir.join("resume").join(ResumeData::file_name(&torrent.info_hash));
        labels_saved(&path, &labels);
        assert_eq!(session.labels(id), Some(labels.clone()));

        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        session.set_tags(id, ["seen"]).unwrap();
        labels.tags = ["seen".to_string()].into();
        labels_saved(&path, &labels);
        session.shutdown();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let ids = session.resume_all();
        wait_for(&mut session, ids[0], |s| matches!(s, Some(TorrentState::Paused { .. })));
        assert_eq!(session.labels(ids[0]), Some(labels.clone()));
        // no setting says anything about it, and it's a category all the same
        assert_eq!(
            session.categories(),
            [CategoryInfo {
                name: "Films".to_string(),
                dir: None,
                torrents: 1
            }]
        );

        session.define_category("Films", Some(dir.join("films"))).unwrap();
        session.define_category("Music", None).unwrap();
        assert!(session.define_category("Odd", Some(PathBuf::from("relative"))).is_err());
        let listed = session.categories();
        assert_eq!(listed.len(), 2);
        assert_eq!(
            (listed[0].dir.clone(), listed[0].torrents),
            (Some(dir.join("films")), 1)
        );
        assert_eq!(session.settings().dir_for(Some("Films")), dir.join("films"));
        assert_eq!(
            session.settings().dir_for(Some("Music")),
            session.settings().download_dir
        );
        assert_eq!(
            Settings::load(&dir).unwrap().categories.len(),
            2,
            "saved with the settings"
        );

        futures::executor::block_on(session.remove_category("Films").unwrap());
        labels.category = None;
        assert_eq!(
            session.labels(ids[0]),
            Some(labels.clone()),
            "by the time it says it's done"
        );
        assert_eq!(session.categories().len(), 1);
        labels_saved(&path, &labels);
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A torrent is added when the session first has it, and that stays when it was added
    /// however often it's picked back up: the resume file says, not the clock.
    #[test]
    fn a_torrent_keeps_when_it_was_added() {
        let dir = scratch("added");
        let torrent_file = write_torrent_file(&dir);
        let now = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let before = now();
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), dir.join("downloads"));
        // at once, before the torrent's file has been read
        let added = session.added(id).unwrap();
        assert!((before..=now()).contains(&added), "{added}");
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.shutdown();

        let path = std::fs::read_dir(dir.join("resume"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let mut data = ResumeData::read(&path).unwrap();
        assert_eq!(data.added, Some(added));
        // as if that had been years ago
        data.added = Some(1_500_000_000);
        data.write(&path).unwrap();
        let mut session = Session::new(test_config(&dir)).unwrap();
        let ids = session.resume_all();
        wait_for(&mut session, ids[0], |s| {
            matches!(s, Some(TorrentState::Downloading(_)))
        });
        assert_eq!(session.added(ids[0]), Some(1_500_000_000));
        session.shutdown();
        assert_eq!(ResumeData::read(&path).unwrap().added, Some(1_500_000_000));

        // a file from before this was kept: nobody knows, and nothing is made up
        data.added = None;
        data.write(&path).unwrap();
        let mut session = Session::new(test_config(&dir)).unwrap();
        let ids = session.resume_all();
        wait_for(&mut session, ids[0], |s| {
            matches!(s, Some(TorrentState::Downloading(_)))
        });
        assert_eq!(session.added(ids[0]), None);
        session.shutdown();
        assert_eq!(ResumeData::read(&path).unwrap().added, None);
    }

    /// A torrent waiting its turn is sorted like any other, and is still sorted, and still
    /// there, after a restart.
    #[test]
    fn a_queued_torrent_keeps_its_category_and_tags() {
        let dir = scratch("labels-queued");
        let config = || {
            let mut config = test_config(&dir);
            config.settings.max_active_downloads = 1;
            config
        };
        let mut session = Session::new(config()).unwrap();
        let first = session.add(
            write_torrent_named(&dir, "first", 1).display().to_string(),
            dir.join("downloads"),
        );
        wait_for(&mut session, first, |s| matches!(s, Some(TorrentState::Downloading(_))));
        let second = session.add(
            write_torrent_named(&dir, "second", 2).display().to_string(),
            dir.join("downloads"),
        );
        wait_for(&mut session, second, |s| matches!(s, Some(TorrentState::Queued(_))));
        session.set_category(second, Some("Films")).unwrap();
        session.set_tags(second, ["new"]).unwrap();
        let labels = Labels {
            category: Some("Films".to_string()),
            tags: ["new".to_string()].into(),
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while session.labels(second) != Some(labels.clone()) {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        session.shutdown();

        let mut session = Session::new(config()).unwrap();
        let ids = session.resume_all();
        assert_eq!(ids.len(), 2, "the queued one has a resume file too");
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ids.iter().any(|id| session.labels(*id) == Some(labels.clone())) {
            assert!(Instant::now() < deadline, "{:?}", session.categories());
            std::thread::sleep(Duration::from_millis(10));
        }
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The trackers of the torrent `id`, as its progress shows them, once `pred` holds.
    fn trackers_once(session: &mut Session, id: TorrentId, pred: impl Fn(&[TrackerInfo]) -> bool) -> Vec<TrackerInfo> {
        wait_for(
            session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if pred(&p.trackers)),
        );
        match session.torrents().into_iter().find(|(i, _)| *i == id) {
            Some((_, TorrentState::Downloading(p))) => p.trackers,
            other => panic!("{other:?}"),
        }
    }

    /// A tracker added to a running torrent gets a row and is announced to, a removed one
    /// goes, and the edited list is what the resume file holds and what a restart announces
    /// to. Asking again too soon is refused with how long to wait.
    #[test]
    fn edited_trackers_survive_a_restart() {
        const ADDED: &str = "http://127.0.0.1:1/announce";
        const LISTED: &str = "wss://unused.test/announce";
        let dir = scratch("trackers");
        let torrent_file = write_torrent_file(&dir);
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), dir.join("downloads"));
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));

        session.add_tracker(id, ADDED).unwrap();
        // announced to (and refused by) the closed port, which takes it out of pending
        let has = |trackers: &[TrackerInfo], url: &str| trackers.iter().any(|t| t.tracker.as_deref() == Some(url));
        let trackers = trackers_once(&mut session, id, |t| {
            t.iter()
                .any(|t| t.tracker.as_deref() == Some(ADDED) && t.state != TrackerState::Pending)
        });
        assert!(has(&trackers, LISTED));
        assert_eq!(session.add_tracker(id, ADDED), Err(TrackerRefusal::AlreadyListed));
        assert!(matches!(
            session.add_tracker(id, "wss://other.test/announce"),
            Err(TrackerRefusal::NotATracker(_))
        ));
        assert!(matches!(
            session.reannounce(id, Some(ADDED)),
            Err(TrackerRefusal::TooSoon(wait)) if wait > Duration::from_secs(50)
        ));
        let added = trackers.iter().find(|t| t.tracker.as_deref() == Some(ADDED)).unwrap();
        assert!(matches!(added.reannounce, Reannounce::After { secs } if secs > 50));

        session.remove_tracker(id, LISTED);
        trackers_once(&mut session, id, |t| !has(t, LISTED));
        let Some((_, TorrentState::Downloading(progress))) = session.torrents().into_iter().find(|(i, _)| *i == id)
        else {
            panic!()
        };
        let path = dir.join("resume").join(format!("{}.resume", progress.info_hash));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ResumeData::read(&path).is_ok_and(|d| d.trackers == [ADDED]) {
            assert!(
                Instant::now() < deadline,
                "{:?}",
                ResumeData::read(&path).map(|d| d.trackers)
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        session.shutdown();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let ids = session.resume_all();
        let trackers = trackers_once(&mut session, ids[0], |t| has(t, ADDED));
        assert!(!has(&trackers, LISTED));
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// BEP 27: no tracker can be added to a private torrent, though one it has can be taken
    /// off.
    #[test]
    fn a_private_torrent_takes_no_new_trackers() {
        use sha1::Digest;
        let dir = scratch("private-trackers");
        let content = [3u8; 16];
        let mut info = b"d6:lengthi16e4:name11:private.bin12:piece lengthi16e6:pieces20:".to_vec();
        info.extend_from_slice(&sha1::Sha1::digest(content));
        info.extend_from_slice(b"7:privatei1ee");
        let tracker = "http://127.0.0.1:1/announce".to_string();
        let file = crate::metadata::build_torrent_file(&info, std::slice::from_ref(&tracker));
        let torrent_file = dir.join("private.torrent");
        std::fs::write(&torrent_file, file).unwrap();
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), dir.join("downloads"));
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.private),
        );
        assert_eq!(session.magnet(id), None, "and has no magnet link to give");

        assert_eq!(
            session.add_tracker(id, "http://127.0.0.2:1/announce"),
            Err(TrackerRefusal::Private)
        );
        session.remove_tracker(id, &tracker);
        trackers_once(&mut session, id, |t| t.is_empty());
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Switches flipped while paused show at once and reach the resume file, which stays
    /// marked paused.
    #[test]
    fn switches_flipped_while_paused_are_saved() {
        let dir = scratch("paused-switches");
        let torrent_file = write_torrent_file(&dir);
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), dir.join("downloads"));
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));

        session.set_sequential(id, true);
        session.select_files(id, vec![false]);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Paused { progress: p, .. }) if p.sequential && !p.files[0].selected),
        );
        let path = list_resume_files(&dir.join("resume"))[0].path.clone();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ResumeData::read(&path).is_ok_and(|d| d.paused && d.modes.sequential && d.selected == [false]) {
            assert!(Instant::now() < deadline, "{:?}", ResumeData::read(&path));
            std::thread::sleep(Duration::from_millis(20));
        }
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The DHT key a torrent follows (BEP 46) is in its resume file, and still is after a
    /// restart, a pause, and a shutdown; Progress shows it.
    #[test]
    fn a_followed_key_survives_a_restart() {
        let dir = scratch("feed");
        let torrent_file = write_torrent_file(&dir);
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), dir.join("downloads"));
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.shutdown();

        let path = list_resume_files(&dir.join("resume"))[0].path.clone();
        let feed = Feed {
            key: FeedKey {
                public: [4; 32],
                salt: b"x".to_vec(),
            },
            seq: Some(7),
            superseded: None,
        };
        let mut data = ResumeData::read(&path).unwrap();
        data.feed = Some(feed.clone());
        data.write(&path).unwrap();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.resume_all()[0];
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.feed.as_ref() == Some(&feed)),
        );
        session.pause(id);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Paused { progress: p, .. }) if p.feed.as_ref() == Some(&feed)),
        );
        session.shutdown();
        assert_eq!(ResumeData::read(&path).unwrap().feed, Some(feed));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_key_only_magnet_needs_the_dht() {
        let dir = scratch("feed-no-dht");
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(
            format!("magnet:?xs=urn:btpk:{}", "ab".repeat(32)),
            dir.join("downloads"),
        );
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Failed { error, .. }) if error.contains("needs the DHT")),
        );
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// What a predecessor following a key hands the session when the key names `info_hash`,
    /// with the predecessor's feed and where it hears back whether the update took.
    fn feed_update(
        previous: &Arc<Torrent>,
        root: PathBuf,
        info_hash: InfoHash,
    ) -> (
        FeedUpdate,
        watch::Sender<Option<Feed>>,
        tokio::sync::oneshot::Receiver<bool>,
    ) {
        let signing = midwest_mainline::dht::item::SigningKey::from_bytes(&[1; 32]);
        let version = crate::feed::Version::v1(info_hash);
        let value = crate::feed::item_value(&version);
        let previous_feed = watch::channel(Some(Feed {
            key: FeedKey::of(&signing, b""),
            seq: Some(1),
            superseded: None,
        }))
        .0;
        let (taken, told) = tokio::sync::oneshot::channel();
        let update = FeedUpdate {
            previous: previous.clone(),
            root,
            key: FeedKey::of(&signing, b""),
            found: Found {
                seq: 2,
                version,
                item: midwest_mainline::dht::item::MutableItem {
                    key: signing.verifying_key().to_bytes(),
                    salt: vec![],
                    seq: 2,
                    sig: midwest_mainline::dht::item::sign(&signing, b"", 2, &value),
                    value,
                },
            },
            previous_feed: previous_feed.clone(),
            selected: vec![true; previous.files.len()],
            priorities: vec![FilePriority::Normal; previous.files.len()],
            modes: Modes::default(),
            labels: Labels {
                category: Some("Distros".to_string()),
                tags: Default::default(),
            },
            taken,
        };
        (update, previous_feed, told)
    }

    /// A newer version a key names joins the session as an entry of its own, once; its
    /// predecessor is superseded only once the newer one has resolved
    #[test]
    fn an_update_is_added_unless_already_there() {
        let dir = scratch("update");
        let torrent_file = write_torrent_file(&dir);
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), dir.join("downloads"));
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        let previous = Arc::new(crate::parse_torrent(&std::fs::read(&torrent_file).unwrap()).unwrap());

        let (update, here_already, told) = feed_update(&previous, dir.join("downloads"), previous.info_hash);
        session.updates.0.send(update).unwrap();
        assert_eq!(session.torrents().len(), 1, "the session has that one already");
        assert_eq!(here_already.borrow().as_ref().unwrap().superseded, Some(2));
        assert_eq!(told.blocking_recv(), Ok(true));

        let (update, unresolved, mut told) = feed_update(&previous, dir.join("downloads"), InfoHash([5; 20]));
        session.updates.0.send(update).unwrap();
        let torrents = session.torrents();
        assert_eq!(torrents.len(), 2);
        let (_, added) = &torrents[1];
        let source = match added {
            TorrentState::Resolving { source, .. } | TorrentState::Failed { source, .. } => source,
            other => panic!("{other:?}"),
        };
        assert!(source.contains(&format!("xt=urn:btih:{}", "05".repeat(20))), "{source}");
        assert!(source.contains("xs=urn:btpk:"), "{source}");
        std::thread::sleep(Duration::from_millis(300));
        assert!(matches!(session.torrents()[1].1, TorrentState::Resolving { .. }));
        assert_eq!(
            unresolved.borrow().as_ref().unwrap().superseded,
            None,
            "while the update resolves, its predecessor is still the follower"
        );
        assert!(told.try_recv().is_err());
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// An update that never resolves leaves its predecessor following the key, told so; when
    /// the key names it again it's tried afresh, not added as a second failed entry.
    #[test]
    fn an_update_that_fails_leaves_its_predecessor_following() {
        let dir = scratch("update-fails");
        let mut session = Session::new(test_config(&dir)).unwrap();
        // no trackers and no DHT: its metadata can't be fetched
        let info = crate::torrent::fixtures::info("pkg", &[(&["f"][..], vec![1; 3])], 16384, true);
        let previous = Arc::new(crate::parse_torrent(&crate::metadata::build_torrent_file(&info, &[])).unwrap());

        let (update, following, told) = feed_update(&previous, dir.join("downloads"), InfoHash([5; 20]));
        session.updates.0.send(update).unwrap();
        let failed = session.torrents()[0].0;
        wait_for(&mut session, failed, |s| matches!(s, Some(TorrentState::Failed { .. })));
        assert!(told.blocking_recv().is_err(), "the predecessor hears it didn't take");
        assert_eq!(following.borrow().as_ref().unwrap().superseded, None);

        let (update, _following, _told) = feed_update(&previous, dir.join("downloads"), InfoHash([5; 20]));
        session.updates.0.send(update).unwrap();
        let torrents = session.torrents();
        assert_eq!(torrents.len(), 1, "{torrents:?}");
        assert_ne!(torrents[0].0, failed);
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_update_keeps_its_predecessors_choice_of_files() {
        let mut previous =
            crate::parse_torrent(&std::fs::read(write_torrent_file(&scratch("carry"))).unwrap()).unwrap();
        let mut next = previous.clone();
        let template = previous.files[0].clone();
        let file = |path: &str| {
            let mut file = template.clone();
            file.path = PathBuf::from(path);
            file
        };
        previous.files = vec![file("a"), file("b"), file("c")];
        next.files = vec![file("c"), file("new"), file("a")];
        assert_eq!(
            carried(&previous, &[true, true, false], &next, true),
            [false, true, true]
        );
        use FilePriority::*;
        assert_eq!(
            carried(&previous, &[High, Normal, Low], &next, Normal),
            [Low, Normal, High]
        );
    }

    /// An update whose name is taken goes beside it, starting from the files it shares
    #[test]
    fn an_update_starts_from_its_predecessors_files() {
        use crate::torrent::fixtures;
        let dir = scratch("place-update");
        let torrent = |files: &[(&[&str], Vec<u8>)]| {
            let info = fixtures::info("pkg", &fixtures::sorted(files), 16384, false);
            crate::parse_torrent(&crate::metadata::build_torrent_file(&info, &[])).unwrap()
        };
        let old = torrent(&[(&["same"], vec![1; 10]), (&["gone"], vec![2; 5])]);
        let new = torrent(&[(&["same"], vec![1; 10]), (&["added"], vec![3; 7])]);
        for file in &old.files {
            std::fs::create_dir_all(dir.join(&file.path).parent().unwrap()).unwrap();
            std::fs::write(dir.join(&file.path), vec![9; file.len as usize]).unwrap();
        }

        let root = place_update(&old, &dir, &new, 2).unwrap();
        assert!(has_data_on_disk(&new, &root), "so it starts with a check");
        assert_eq!(root, dir.join("pkg (seq 2)"));
        assert_eq!(
            std::fs::read(root.join("pkg/same")).unwrap(),
            [9; 10],
            "copied as it was"
        );
        assert_eq!(std::fs::metadata(root.join("pkg/added")).unwrap().len(), 7);
        assert!(!root.join("pkg/gone").exists());
        assert_eq!(
            std::fs::read(dir.join("pkg/same")).unwrap(),
            [9; 10],
            "the old one untouched"
        );

        let again = place_update(&old, &dir, &new, 2).unwrap();
        assert_eq!(again, dir.join("pkg (seq 2, 2)"), "never on top of anything");

        let unrelated = crate::parse_torrent(&crate::metadata::build_torrent_file(
            &fixtures::info("other", &[(&["f"], vec![1; 3])], 16384, false),
            &[],
        ))
        .unwrap();
        assert_eq!(place_update(&old, &dir, &unrelated, 3).unwrap(), dir);
        assert!(!has_data_on_disk(&unrelated, &dir), "nothing laid down for it");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A resume file that doesn't parse shows up as a failed entry saying why, instead of
    /// the torrent quietly vanishing; removing it moves the file aside rather than deleting it.
    #[test]
    fn a_broken_resume_file_is_listed_as_failed() {
        let dir = scratch("broken");
        let resume_dir = dir.join("resume");
        std::fs::create_dir_all(&resume_dir).unwrap();
        let broken = resume_dir.join("0123.resume");
        std::fs::write(&broken, b"d4:junke").unwrap();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let ids = session.resume_all();
        assert_eq!(ids.len(), 1);
        wait_for(&mut session, ids[0], |s| matches!(s, Some(TorrentState::Failed { .. })));
        let Some((_, TorrentState::Failed { error, source })) = session.torrents().into_iter().next() else {
            panic!()
        };
        assert!(error.contains("0123.resume"), "{error}");
        assert_eq!(source, broken.display().to_string());
        assert!(session.resume_all().is_empty(), "listed once");

        session.remove(ids[0], true);
        let deadline = Instant::now() + Duration::from_secs(5);
        while broken.exists() {
            assert!(Instant::now() < deadline, "the broken file wasn't moved aside");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(std::fs::read(resume_dir.join("0123.resume.bad")).unwrap(), b"d4:junke");
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Adding a torrent the session has paused is refused like adding a running one, and
    /// removing the refused entry leaves the paused one's files and resume file alone.
    #[test]
    fn a_duplicate_of_a_paused_torrent_is_refused() {
        let dir = scratch("dup-paused");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        std::fs::write(root.join("session.bin"), [7u8; 40]).unwrap();

        let dup = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, dup, |s| matches!(s, Some(TorrentState::Failed { .. })));
        session.remove(dup, true);
        wait_for(&mut session, dup, |s| s.is_none());
        session.recheck(id);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Paused { progress: p, .. }) if p.completed),
        );
        session.shutdown();
        assert_eq!(Session::new(test_config(&dir)).unwrap().resumable().len(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn shutdown_keeps_files_and_resume_data() {
        let dir = scratch("shutdown");
        let torrent_file = write_torrent_file(&dir);
        let root = dir.join("downloads");
        let resume_dir = dir.join("resume");

        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.shutdown();

        assert!(root.join("session.bin").exists());
        assert_eq!(std::fs::read_dir(&resume_dir).unwrap().count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A `.torrent` for the folder `<name>/` holding `a.bin` (16 bytes of 1) and `b.bin` (24
    /// of 2), in 16-byte pieces; returns it and the content laid out under `root`, complete.
    fn write_folder_torrent(dir: &Path, root: &Path, name: &str) -> PathBuf {
        use sha1::Digest;
        let (a, b) = ([1u8; 16], [2u8; 24]);
        let content = [&a[..], &b[..]].concat();
        let pieces: Vec<u8> = content
            .chunks(16)
            .flat_map(|c| sha1::Sha1::digest(c).to_vec())
            .collect();
        let mut info = format!(
            "d5:filesld6:lengthi16e4:pathl5:a.bineed6:lengthi24e4:pathl5:b.bineee4:name{}:{name}12:piece lengthi16e6:pieces60:",
            name.len()
        )
        .into_bytes();
        info.extend_from_slice(&pieces);
        info.push(b'e');
        let file = crate::metadata::build_torrent_file(&info, &["wss://unused.test/announce".to_string()]);
        let path = dir.join(format!("{name}.torrent"));
        std::fs::write(&path, file).unwrap();
        std::fs::create_dir_all(root.join(name)).unwrap();
        std::fs::write(root.join(name).join("a.bin"), a).unwrap();
        std::fs::write(root.join(name).join("b.bin"), b).unwrap();
        path
    }

    fn state_of(session: &mut Session, id: TorrentId) -> TorrentState {
        session.torrents().into_iter().find(|(i, _)| *i == id).unwrap().1
    }

    fn checks(events: &mut Events) -> usize {
        events
            .drain()
            .iter()
            .filter(|e| matches!(e.event, Event::TorrentChecked { .. }))
            .count()
    }

    /// A seeding torrent moved on one volume goes on seeding from the new folder, its files
    /// renamed there and nothing rechecked, and comes back there after a restart.
    #[test]
    fn a_moved_torrent_seeds_from_its_new_folder_without_a_recheck() {
        let dir = scratch("move-seeding");
        let (root, elsewhere) = (dir.join("downloads"), dir.join("elsewhere"));
        std::fs::create_dir_all(&elsewhere).unwrap();
        let torrent_file = write_folder_torrent(&dir, &root, "data");
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.completed),
        );

        let mut events = session.subscribe();
        let moved = session.move_to(id, &elsewhere);
        assert_eq!(futures::executor::block_on(moved), Ok(()));
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.completed),
        );
        assert_eq!(
            state_of(&mut session, id).progress().unwrap().root,
            elsewhere.display().to_string()
        );
        assert!(!root.join("data").exists());
        assert_eq!(std::fs::read(elsewhere.join("data/b.bin")).unwrap(), [2; 24]);
        let seen = events.drain();
        assert!(
            seen.iter()
                .any(|e| matches!(&e.event, Event::TorrentMoved { to, .. } if *to == elsewhere.display().to_string()))
        );
        assert!(
            !seen.iter().any(|e| matches!(e.event, Event::TorrentChecked { .. })),
            "nothing was rechecked"
        );
        session.shutdown();

        let mut session = Session::new(test_config(&dir)).unwrap();
        assert_eq!(session.resumable()[0].root, elsewhere);
        let mut events = session.subscribe();
        let ids = session.resume_all();
        wait_for(
            &mut session,
            ids[0],
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.completed),
        );
        assert_eq!(checks(&mut events), 0);
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A file, a folder and the top level of a seeding torrent are renamed on disk and it goes
    /// on seeding from them, nothing rechecked, here and after a restart. A name that's
    /// taken, on disk or by another of its files, is refused and nothing moves.
    #[test]
    fn renamed_files_are_seeded_from_their_new_names_without_a_recheck() {
        let dir = scratch("rename-seeding");
        let root = dir.join("downloads");
        let torrent_file = write_folder_torrent(&dir, &root, "data");
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        let seeding = |s: Option<&TorrentState>| matches!(s, Some(TorrentState::Downloading(p)) if p.completed);
        wait_for(&mut session, id, seeding);
        let files = |session: &mut Session| -> Vec<String> {
            let progress = state_of(session, id).progress().unwrap().clone();
            progress.files.iter().map(|file| file.path.clone()).collect()
        };
        assert_eq!(files(&mut session), ["data/a.bin", "data/b.bin"]);

        let mut events = session.subscribe();
        let rename = |session: &mut Session, from: &str, name: &str| {
            futures::executor::block_on(session.rename(id, from, name.to_string()))
        };
        assert_eq!(rename(&mut session, "data/b.bin", "second.bin"), Ok(()));
        assert_eq!(rename(&mut session, "data", "Renamed"), Ok(()));
        wait_for(&mut session, id, seeding);
        assert_eq!(files(&mut session), ["Renamed/a.bin", "Renamed/second.bin"]);
        assert!(!root.join("data").exists());
        assert_eq!(std::fs::read(root.join("Renamed/second.bin")).unwrap(), [2; 24]);

        // another of its files has the name; then something else on disk does
        let taken = rename(&mut session, "Renamed/a.bin", "second.bin").unwrap_err();
        assert!(taken.contains("another of this torrent's files"), "{taken}");
        std::fs::write(root.join("Renamed/stray.bin"), b"not the torrent's").unwrap();
        let taken = rename(&mut session, "Renamed/a.bin", "stray.bin").unwrap_err();
        assert!(taken.contains("is there already"), "{taken}");
        assert!(rename(&mut session, "Renamed/a.bin", "../a.bin").is_err());
        wait_for(&mut session, id, seeding);
        assert_eq!(files(&mut session), ["Renamed/a.bin", "Renamed/second.bin"]);
        assert_eq!(
            std::fs::read(root.join("Renamed/stray.bin")).unwrap(),
            b"not the torrent's"
        );
        assert_eq!(checks(&mut events), 0, "nothing was rechecked");
        session.shutdown();

        let mut session = Session::new(test_config(&dir)).unwrap();
        let mut events = session.subscribe();
        let ids = session.resume_all();
        wait_for(&mut session, ids[0], seeding);
        let progress = state_of(&mut session, ids[0]).progress().unwrap().clone();
        let paths: Vec<_> = progress.files.iter().map(|file| file.path.as_str()).collect();
        assert_eq!(paths, ["Renamed/a.bin", "Renamed/second.bin"]);
        assert_eq!(checks(&mut events), 0);
        // removing it with its files takes the renamed folder, not one of the old name
        session.remove(ids[0], true);
        let gone = Instant::now() + Duration::from_secs(5);
        while root.join("Renamed/a.bin").exists() {
            assert!(Instant::now() < gone, "the renamed files are still there");
            std::thread::sleep(Duration::from_millis(20));
        }
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Paused and half there, across volumes: the files are copied, the originals deleted,
    /// and the torrent is still paused with the piece it had, here and after a restart.
    #[test]
    fn a_half_finished_paused_torrent_moved_across_volumes_keeps_its_progress() {
        let dir = scratch("move-across");
        let (root, elsewhere) = (dir.join("downloads"), dir.join("elsewhere"));
        std::fs::create_dir_all(&elsewhere).unwrap();
        crate::storage::COPIED_INTO.lock().unwrap().push(elsewhere.clone());
        let torrent_file = write_folder_torrent(&dir, &root, "half");
        // the second and third pieces are b.bin's; only the first is had
        std::fs::write(root.join("half/b.bin"), [0u8; 24]).unwrap();
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Downloading(_))));
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));

        let mut events = session.subscribe();
        assert_eq!(futures::executor::block_on(session.move_to(id, &elsewhere)), Ok(()));
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Paused { progress, .. }) if progress.root == elsewhere.display().to_string()),
        );
        let state = state_of(&mut session, id);
        assert_eq!(state.progress().unwrap().verified_pieces, 1);
        assert!(!root.join("half").exists(), "the original goes once the copy is whole");
        assert_eq!(std::fs::read(elsewhere.join("half/a.bin")).unwrap(), [1; 16]);
        assert_eq!(checks(&mut events), 0);
        session.shutdown();

        let session = Session::new(test_config(&dir)).unwrap();
        let resumable = &session.resumable()[0];
        assert_eq!(
            (&resumable.root, resumable.verified_pieces, resumable.paused),
            (&elsewhere, 1, true)
        );
        drop(session);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A copy that fails part-way (a file it can't read) leaves nothing in the new folder and
    /// the torrent seeding from where it was, and says so.
    #[test]
    fn a_move_that_fails_part_way_leaves_the_torrent_where_it_was() {
        if !crate::test_support::file_modes_bind_us() {
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("move-fails");
        let (root, elsewhere) = (dir.join("downloads"), dir.join("elsewhere"));
        std::fs::create_dir_all(&elsewhere).unwrap();
        crate::storage::COPIED_INTO.lock().unwrap().push(elsewhere.clone());
        let torrent_file = write_folder_torrent(&dir, &root, "stuck");
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add(torrent_file.display().to_string(), &root);
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.completed),
        );

        // Paused for the move: a running torrent starts again the moment the move has failed,
        // and would find the file unreadable still and fail for that.
        session.pause(id);
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Paused { .. })));
        let unreadable = root.join("stuck/b.bin");
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();
        let moved = futures::executor::block_on(session.move_to(id, &elsewhere));
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o644)).unwrap();
        session.unpause(id);
        let error = moved.unwrap_err();
        assert!(
            error.starts_with(&format!("Couldn't move it to {}", elsewhere.display())),
            "{error}"
        );
        assert!(
            error.ends_with(&format!("It's still in {}.", root.display())),
            "{error}"
        );
        assert_eq!(
            std::fs::read_dir(&elsewhere).unwrap().count(),
            0,
            "no partial copy is left"
        );
        wait_for(
            &mut session,
            id,
            |s| matches!(s, Some(TorrentState::Downloading(p)) if p.completed && p.root == root.display().to_string()),
        );
        session.shutdown();
        let session = Session::new(test_config(&dir)).unwrap();
        assert_eq!(session.resumable()[0].root, root);
        drop(session);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A torrent that isn't known yet has nothing to move, and says so.
    #[test]
    fn a_torrent_waiting_for_its_choice_of_files_cannot_be_moved() {
        let dir = scratch("move-choosing");
        let torrent_file = write_torrent_file(&dir);
        let mut session = Session::new(test_config(&dir)).unwrap();
        let id = session.add_asking(torrent_file.display().to_string(), dir.join("downloads"));
        wait_for(&mut session, id, |s| matches!(s, Some(TorrentState::Choosing { .. })));
        let error = futures::executor::block_on(session.move_to(id, &dir)).unwrap_err();
        assert!(error.contains("chosen as it starts"), "{error}");
        assert!(futures::executor::block_on(session.move_to(12345, &dir)).is_err());
        session.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }
}
