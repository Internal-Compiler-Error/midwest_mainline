//! What a front end can do to a running [`Session`], defined once for every front end: the
//! desktop app's commands and the daemon's HTTP API (`api`) are both thin wrappers over
//! [`Control`], and the shapes they hand out ([`TorrentRow`], [`LogChunk`]) are the same.

use crate::{
    FilePriority, LogBuffer, ResumeSummary, Session, SessionStatus, Settings, TorrentId, TorrentState, TrackerRefusal,
};
use serde::Serialize;
use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard};

/// One torrent as a front end lists it: its id and its state, side by side in one object.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TorrentRow {
    pub id: TorrentId,
    #[serde(flatten)]
    pub state: TorrentState,
}

/// The log lines after the `seen` a reader passed, and the count to pass next time.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LogChunk {
    pub seen: u64,
    pub lines: Vec<String>,
}

/// A session shared between threads, with the log lines gathered while it runs.
pub struct Control {
    session: Mutex<Session>,
    logs: LogBuffer,
}

impl Control {
    pub fn new(session: Session, logs: LogBuffer) -> Self {
        Self {
            session: Mutex::new(session),
            logs,
        }
    }

    fn session(&self) -> MutexGuard<'_, Session> {
        self.session.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Totals and the network's state, as of the last `torrents`.
    pub fn status(&self) -> SessionStatus {
        self.session().status()
    }

    /// `status` with the rates brought up to date first, for a caller that may not be
    /// listing the torrents as well.
    pub fn fresh_status(&self) -> SessionStatus {
        let mut session = self.session();
        session.torrents();
        session.status()
    }

    pub fn torrents(&self) -> Vec<TorrentRow> {
        self.session()
            .torrents()
            .into_iter()
            .map(|(id, state)| TorrentRow { id, state })
            .collect()
    }

    /// The torrents without their lists (see `Session::summaries`): what a list of them shows.
    pub fn summaries(&self) -> Vec<TorrentRow> {
        self.session()
            .summaries()
            .into_iter()
            .map(|(id, state)| TorrentRow { id, state })
            .collect()
    }

    pub fn torrent(&self, id: TorrentId) -> Option<TorrentRow> {
        let state = self.session().torrent(id)?;
        Some(TorrentRow { id, state })
    }

    /// A magnet link or a path to a `.torrent` on this machine; see `Session::add`.
    pub fn add(&self, source: String, root: PathBuf) -> TorrentId {
        self.session().add(source, root)
    }

    /// See `Session::add_asking`.
    pub fn add_asking(&self, source: String, root: PathBuf) -> TorrentId {
        self.session().add_asking(source, root)
    }

    /// See `Session::add_metainfo`.
    pub fn add_metainfo(&self, bytes: &[u8], root: PathBuf, ask: bool) -> anyhow::Result<TorrentId> {
        self.session().add_metainfo(bytes, root, ask)
    }

    /// The answer to an `add_asking`: where the torrent goes and which files are wanted.
    pub fn start(&self, id: TorrentId, root: PathBuf, selected: Vec<bool>, priorities: Vec<FilePriority>) {
        self.session().start(id, root, selected, priorities);
    }

    /// Picks a torrent back up from its resume file.
    pub fn resume(&self, path: PathBuf) -> TorrentId {
        self.session().resume(path)
    }

    pub fn resumable(&self) -> Vec<ResumeSummary> {
        self.session().resumable()
    }

    pub fn remove(&self, id: TorrentId, delete_files: bool) {
        self.session().remove(id, delete_files);
    }

    pub fn pause(&self, id: TorrentId) {
        self.session().pause(id);
    }

    pub fn unpause(&self, id: TorrentId) {
        self.session().unpause(id);
    }

    pub fn recheck(&self, id: TorrentId) {
        self.session().recheck(id);
    }

    pub fn select_files(&self, id: TorrentId, selected: Vec<bool>) {
        self.session().select_files(id, selected);
    }

    pub fn set_file_priorities(&self, id: TorrentId, priorities: Vec<FilePriority>) {
        self.session().set_file_priorities(id, priorities);
    }

    /// Moves a torrent's files to `to`; the future says how it went, an error being a
    /// sentence for the user. The session isn't held while it's waited on.
    pub fn move_to(
        &self,
        id: TorrentId,
        to: PathBuf,
    ) -> impl Future<Output = Result<(), String>> + Send + 'static + use<> {
        self.session().move_to(id, to)
    }

    pub fn add_tracker(&self, id: TorrentId, url: &str) -> Result<(), TrackerRefusal> {
        self.session().add_tracker(id, url)
    }

    pub fn remove_tracker(&self, id: TorrentId, url: &str) {
        self.session().remove_tracker(id, url);
    }

    pub fn magnet(&self, id: TorrentId) -> Option<String> {
        self.session().magnet(id)
    }

    /// One tracker, or with none every one.
    pub fn reannounce(&self, id: TorrentId, tracker: Option<&str>) -> Result<(), TrackerRefusal> {
        self.session().reannounce(id, tracker)
    }

    pub fn set_sequential(&self, id: TorrentId, on: bool) {
        self.session().set_sequential(id, on);
    }

    pub fn set_super_seed(&self, id: TorrentId, on: bool) {
        self.session().set_super_seed(id, on);
    }

    pub fn settings(&self) -> Settings {
        self.session().settings()
    }

    /// Saves and applies `settings`; returns whether a restart is needed for all of them to
    /// take effect.
    pub fn update_settings(&self, settings: Settings) -> anyhow::Result<bool> {
        self.session().update_settings(settings)
    }

    pub fn logs_since(&self, seen: u64) -> LogChunk {
        let (seen, lines) = self.logs.lines_since(seen);
        LogChunk { seen, lines }
    }

    pub fn clear_logs(&self) {
        self.logs.clear();
    }

    /// See `Session::shutdown`; from a thread that isn't running an async runtime.
    pub fn shutdown(&self) {
        self.session().shutdown();
    }
}
