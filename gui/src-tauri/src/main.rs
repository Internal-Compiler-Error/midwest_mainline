//! Desktop front end for the `downloader` library: a Tauri shell around `Session`. The
//! Svelte side (`gui/src`) renders what `torrents` reports and forwards what the user does
//! to `add_torrent`/`resume_torrent`/`remove_torrent`; no download logic lives here. Each
//! command is the library's `Control` operation of the same name, the one the daemon's HTTP
//! API runs too, so the app and the API can't drift apart. The one
//! thing the library leaves to the UI is *finding* resume files: `Session::resume_dir` says
//! where they are, shared with the CLI.

#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod chooser;
mod countries;
mod opened;
mod shell;
mod tray;

use downloader::control::{Control, LogChunk, TorrentRow};
use downloader::{
    CategoryInfo, Dirs, Events, FilePriority, LogBuffer, ResumeSummary, Session, SessionConfig, SessionStatus,
    Settings, Telemetry, TorrentId,
};
use opened::Opened;
use shell::Shell;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tauri::{Emitter, Manager, RunEvent, State};
use tokio::sync::Notify;

struct App {
    control: Control,
    /// the tracing setup, kept so that OTLP export flushes on exit
    _telemetry: Telemetry,
    /// the bus subscription, taken before the first torrent starts so nothing is missed;
    /// `forward_events` takes it out
    events: Mutex<Option<Events>>,
    /// the page has its listener up (see `events_ready`); until then the forwarder holds back
    page_ready: Arc<Notify>,
}

// Every command here is `(async)`, which runs it on Tauri's thread pool. Without it a command
// runs on the main thread, the one that draws the window and puts up native dialogs: the
// page polls `status` and `torrents` four times a second, each waiting on the session's
// lock, and a file chooser asked for meanwhile waits its turn behind them.
#[tauri::command(async)]
fn status(app: State<App>) -> SessionStatus {
    app.control.status()
}

/// Every torrent, without its files, peers and trackers: what the list shows, asked for four
/// times a second whatever the swarms are like.
#[tauri::command(async)]
fn torrents(app: State<App>) -> Vec<TorrentRow> {
    app.control.summaries()
}

/// One torrent with its lists, for the details panel; null once it's gone.
#[tauri::command(async)]
fn torrent(app: State<App>, id: TorrentId) -> Option<TorrentRow> {
    app.control.torrent(id)
}

#[tauri::command(async)]
fn add_torrent(app: State<App>, source: String, root: String) -> TorrentId {
    app.control.add(source, root.into())
}

/// Adds a torrent that waits, once it's known, for `start_torrent`: the add dialog shows its
/// files in between. `root` is the folder the dialog suggests.
#[tauri::command(async)]
fn add_torrent_asking(app: State<App>, source: String, root: String) -> TorrentId {
    app.control.add_asking(source, root.into())
}

/// The add dialog's answer: where the torrent goes, which files are wanted and how soon.
#[tauri::command(async)]
fn start_torrent(app: State<App>, id: TorrentId, root: String, selected: Vec<bool>, priorities: Vec<FilePriority>) {
    app.control.start(id, root.into(), selected, priorities);
}

#[tauri::command(async)]
fn resume_torrent(app: State<App>, path: String) -> TorrentId {
    app.control.resume(path.into())
}

#[tauri::command(async)]
fn remove_torrent(app: State<App>, id: TorrentId, delete_files: bool) {
    app.control.remove(id, delete_files);
}

#[tauri::command(async)]
fn select_files(app: State<App>, id: TorrentId, selected: Vec<bool>) {
    app.control.select_files(id, selected);
}

#[tauri::command(async)]
fn set_file_priorities(app: State<App>, id: TorrentId, priorities: Vec<FilePriority>) {
    app.control.set_file_priorities(id, priorities);
}

#[tauri::command(async)]
fn pause_torrent(app: State<App>, id: TorrentId) {
    app.control.pause(id);
}

#[tauri::command(async)]
fn unpause_torrent(app: State<App>, id: TorrentId) {
    app.control.unpause(id);
}

#[tauri::command(async)]
fn recheck_torrent(app: State<App>, id: TorrentId) {
    app.control.recheck(id);
}

/// Moves a torrent's files to `to` and keeps it going from there; resolves once they're
/// there, or fails with a sentence for the user. The session's lock is let go before the wait,
/// which for a copy across volumes is as long as the copy.
#[tauri::command(async)]
async fn move_torrent(app: State<'_, App>, id: TorrentId, to: String) -> Result<(), String> {
    let moved = app.control.move_to(id, to.into());
    moved.await
}

/// Renames a torrent's file or folder at `path` (relative to the folder the torrent is in)
/// to `name`; resolves once it's renamed, or fails with a sentence for the user.
#[tauri::command(async)]
async fn rename_file(app: State<'_, App>, id: TorrentId, path: String, name: String) -> Result<(), String> {
    let renamed = app.control.rename(id, path.into(), name);
    renamed.await
}

#[tauri::command(async)]
fn set_sequential(app: State<App>, id: TorrentId, on: bool) {
    app.control.set_sequential(id, on);
}

#[tauri::command(async)]
fn set_edges_first(app: State<App>, id: TorrentId, on: bool) {
    app.control.set_edges_first(id, on);
}

#[tauri::command(async)]
fn set_super_seed(app: State<App>, id: TorrentId, on: bool) {
    app.control.set_super_seed(id, on);
}

/// Refused with the sentence to show: a private torrent, a URL that isn't a tracker, one
/// already listed.
#[tauri::command(async)]
fn add_tracker(app: State<App>, id: TorrentId, url: String) -> Result<(), String> {
    app.control.add_tracker(id, &url).map_err(|e| e.to_string())
}

#[tauri::command(async)]
fn remove_tracker(app: State<App>, id: TorrentId, url: String) {
    app.control.remove_tracker(id, &url);
}

/// One tracker, or with none every one; refused with the sentence to show, which for a
/// tracker asked too soon says when it can be.
#[tauri::command(async)]
fn reannounce(app: State<App>, id: TorrentId, tracker: Option<String>) -> Result<(), String> {
    app.control
        .reannounce(id, tracker.as_deref())
        .map_err(|e| e.to_string())
}

/// A torrent's magnet link, once the torrent is known
/// Puts a torrent in a category, or with none given in none; refused, with the sentence to
/// show, for a name that isn't one.
#[tauri::command(async)]
fn set_category(app: State<App>, id: TorrentId, category: Option<String>) -> Result<(), String> {
    app.control.set_category(id, category.as_deref())
}

/// Replaces a torrent's tags; refused like `set_category`.
#[tauri::command(async)]
fn set_tags(app: State<App>, id: TorrentId, tags: Vec<String>) -> Result<(), String> {
    app.control.set_tags(id, &tags)
}

/// Every category: the ones with a folder or made by hand, and any other a torrent has.
#[tauri::command(async)]
fn categories(app: State<App>) -> Vec<CategoryInfo> {
    app.control.categories()
}

/// Makes a category, or changes its folder (none given is the download folder).
#[tauri::command(async)]
fn define_category(app: State<App>, name: String, dir: Option<String>) -> Result<(), String> {
    app.control
        .define_category(&name, dir.map(PathBuf::from))
        .map_err(|e| format!("{e:#}"))
}

/// Deletes a category; the torrents in it are in none by the time this answers, their files
/// where they were. The session's lock is let go before the wait.
#[tauri::command(async)]
async fn remove_category(app: State<'_, App>, name: String) -> Result<(), String> {
    let removed = app.control.remove_category(&name).map_err(|e| format!("{e:#}"))?;
    removed.await;
    Ok(())
}

#[tauri::command(async)]
fn magnet_link(app: State<App>, id: TorrentId) -> Option<String> {
    app.control.magnet(id)
}

#[tauri::command(async)]
fn resumable(app: State<App>) -> Vec<ResumeSummary> {
    app.control.resumable()
}

#[tauri::command(async)]
fn logs_since(app: State<App>, seen: u64) -> LogChunk {
    app.control.logs_since(seen)
}

#[tauri::command(async)]
fn clear_logs(app: State<App>) {
    app.control.clear_logs();
}

/// A front-end exception, logged where they can be seen (see `gui/src/main.ts`).
#[tauri::command(async)]
fn report_error(message: String) {
    tracing::error!("front end: {message}");
}

/// The page is listening on the `events` channel; what happened since startup can flow.
#[tauri::command(async)]
fn events_ready(app: State<App>) {
    app.page_ready.notify_one();
}

/// The links and files handed to the app since the page last asked (see `opened`).
#[tauri::command(async)]
fn take_opened(opened: State<Opened>) -> Vec<String> {
    opened.take()
}

/// What the run driver wants on screen from the start, so its screenshot shows something a
/// click would otherwise have to open: `settings` (the dialog), `trackers` (that tab of the
/// details panel). From `DOWNLOADER_SHOW`, comma separated.
#[tauri::command(async)]
fn shown_at_start() -> Vec<String> {
    std::env::var("DOWNLOADER_SHOW")
        .map(|show| show.split(',').map(str::to_string).collect())
        .unwrap_or_default()
}

/// The network interfaces the settings dialog offers to bind to.
#[tauri::command(async)]
fn interfaces() -> Vec<downloader::net::InterfaceInfo> {
    downloader::net::interfaces()
}

/// What the client can call itself: its own name, and the clients it can pass for.
#[tauri::command]
fn client_ids() -> downloader::ClientIds {
    downloader::ClientIds::known()
}

/// Every tunable under the settings' `tuning`: what it is, its unit, default and range, and
/// when a change to it applies. The Advanced settings are drawn from this.
#[tauri::command]
fn tunables() -> Vec<downloader::tuning::Tunable> {
    downloader::Tuning::schema()
}

#[tauri::command(async)]
fn settings(app: State<App>) -> Settings {
    app.control.settings()
}

/// Returns whether a restart is needed for everything to take effect. Off the main thread,
/// like the other commands that touch files: a plain command runs on the UI's event loop.
#[tauri::command(async)]
fn update_settings(app: State<App>, settings: Settings) -> Result<bool, String> {
    app.control.update_settings(settings).map_err(|e| format!("{e:#}"))
}

/// How long to gather library events before handing them to the webview as one batch: a
/// busy swarm emits hundreds a second, and one IPC message per event would swamp it.
const EVENT_BATCH_EVERY: Duration = Duration::from_millis(100);

/// Pumps the library's event bus into the webview as batches on the `events` channel; the
/// Svelte side (`lib/bus.svelte.ts`) accumulates them into its charts. Nothing is sent
/// before the page says it's listening (an emit with no listener is dropped); the bus
/// buffers what happens meanwhile, including every resumed torrent's start.
fn forward_events(app: tauri::AppHandle) {
    let state = app.state::<App>();
    let Some(mut events) = state.events.lock().unwrap().take() else {
        return;
    };
    let page_ready = state.page_ready.clone();
    tauri::async_runtime::spawn(async move {
        page_ready.notified().await;
        while let Some(first) = events.next().await {
            tokio::time::sleep(EVENT_BATCH_EVERY).await;
            let mut batch = vec![first];
            batch.extend(events.drain());
            if app.emit("events", &batch).is_err() {
                break;
            }
        }
    });
}

/// Brings the client up: the saved settings, the session, and everything it had last time.
/// Runs once the single-instance check has let this copy live, since a session takes the
/// listen port and the data directory.
fn start(logs: LogBuffer, telemetry: Telemetry) -> App {
    let dirs = Dirs::of_user();
    // the session refuses to save over a file it couldn't read, so nothing of it is lost
    let saved = Settings::load(&dirs.config).unwrap_or_else(|e| {
        tracing::error!("{e:#}; running with the default settings");
        rfd::MessageDialog::new()
            .set_level(rfd::MessageLevel::Warning)
            .set_title("Baikor")
            .set_description(format!(
                "{e:#}\n\nThe app runs with the default settings, and won't save any until the file can be read."
            ))
            .show();
        Settings::default()
    });
    let mut session = match Session::new(SessionConfig {
        peer_id: None,
        settings: saved,
        dirs,
    }) {
        Ok(session) => session,
        Err(e) => {
            rfd::MessageDialog::new()
                .set_level(rfd::MessageLevel::Error)
                .set_title("Baikor")
                .set_description(format!("{e:#}"))
                .show();
            std::process::exit(1);
        }
    };
    let events = session.subscribe();
    // everything from last time comes back, paused ones paused
    session.resume_all();
    // for scripted runs (the run driver's): added to the default folder with nobody asked
    if let Ok(source) = std::env::var("DOWNLOADER_ADD") {
        let root = session.settings().download_dir;
        session.add(source, root);
    }
    App {
        control: Control::new(session, logs),
        _telemetry: telemetry,
        events: Mutex::new(Some(events)),
        page_ready: Arc::new(Notify::new()),
    }
}

fn sources_from_args(args: impl IntoIterator<Item = String>, cwd: &Path) -> Vec<String> {
    args.into_iter()
        .skip(1)
        .filter_map(|arg| opened::source_from_arg(&arg, cwd))
        .collect()
}

fn main() {
    // installed before anything that logs; the console panel shows what lands here
    let logs = LogBuffer::new(5_000);
    let telemetry = Telemetry::install(Box::new(logs.layer())).expect("failed to install tracing");

    let mut builder = tauri::Builder::default();
    // One running copy per data directory: a second launch gives what it was asked to open
    // to the first and exits. A launch that names its own data directory is a separate
    // client on purpose (the run driver's, beside the user's own) and stays out of that.
    // Registered first, so the hand-off happens before any other plugin starts.
    if std::env::var_os("DOWNLOADER_DATA_DIR").is_none() {
        builder = builder.plugin(tauri_plugin_single_instance::init(|app, args, cwd| {
            opened::deliver(app, sources_from_args(args, Path::new(&cwd)));
        }));
    }

    #[cfg(feature = "e2e")]
    let builder = builder
        .plugin(tauri_plugin_wdio::init())
        .plugin(tauri_plugin_wdio_webdriver::init());

    builder
        // registers `magnet:` with the system (see `plugins.deep-link` in tauri.conf.json)
        .plugin(tauri_plugin_deep_link::init())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_notification::init())
        .manage(Opened::default())
        .manage(countries::Countries::new(Dirs::of_user().cache))
        .invoke_handler(tauri::generate_handler![
            chooser::choose,
            chooser::cancel_chooser,
            countries::countries_load,
            countries::countries_of,
            torrents,
            torrent,
            status,
            add_torrent,
            add_torrent_asking,
            start_torrent,
            resume_torrent,
            remove_torrent,
            pause_torrent,
            unpause_torrent,
            recheck_torrent,
            magnet_link,
            set_category,
            set_tags,
            categories,
            define_category,
            remove_category,
            move_torrent,
            rename_file,
            set_sequential,
            set_edges_first,
            set_super_seed,
            select_files,
            set_file_priorities,
            add_tracker,
            remove_tracker,
            reannounce,
            resumable,
            logs_since,
            clear_logs,
            report_error,
            events_ready,
            take_opened,
            settings,
            shell::shell_settings,
            shell::update_shell_settings,
            interfaces,
            client_ids,
            tunables,
            shown_at_start,
            update_settings,
        ])
        // the run driver opens a given bottom pane (console, insights) for its
        // screenshots, and the diagnostics the panes belong to; they're the same remembered
        // choices the footer buttons make
        .on_page_load(|webview, payload| {
            // likewise for the run driver: presses the buttons labelled so, one after another
            // as each turns up, so a screenshot can show what a click leads to
            if payload.event() == tauri::webview::PageLoadEvent::Finished
                && let Ok(labels) = std::env::var("DOWNLOADER_CLICK")
            {
                let labels: Vec<&str> = labels.split(',').collect();
                let _ = webview.eval(format!(
                    "(async () => {{ for (const label of {labels:?}) {{ for (let i = 0; i < 100; i++) {{ \
                     const button = [...document.querySelectorAll('button')].find((b) => b.textContent.trim() === label && !b.disabled); \
                     if (button) {{ button.click(); break }} await new Promise((r) => setTimeout(r, 200)) }} }} }})()"
                ));
            }
            if payload.event() == tauri::webview::PageLoadEvent::Finished
                && let Ok(pane) = std::env::var("DOWNLOADER_PANE")
            {
                let _ = webview.eval(format!(
                    "if (localStorage.getItem('pane') !== {pane:?} || localStorage.getItem('diagnostics') !== 'on') {{ \
                     localStorage.setItem('pane', {pane:?}); localStorage.setItem('diagnostics', 'on'); location.reload() }}"
                ));
            }
        })
        .on_window_event(shell::on_window_event)
        .setup(move |app| {
            // The window is up before its page is, and white until then unless told otherwise:
            // the plain scheme's colour for the system's light or dark, which the page takes
            // over from (index.html) with whichever colour it last had.
            if let Some(window) = app.get_webview_window("main") {
                let shade = if matches!(window.theme(), Ok(tauri::Theme::Dark)) { 10 } else { 255 };
                let _ = window.set_background_color(Some(tauri::window::Color(shade, shade, shade, 255)));
            }
            chooser::warm(app.handle());
            app.manage(Shell::load(&Dirs::of_user().config));
            app.manage(start(logs, telemetry));
            forward_events(app.handle().clone());
            tray::install(app.handle())?;
            let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
            let given = sources_from_args(std::env::args(), &cwd);
            if !given.is_empty() {
                opened::deliver(app.handle(), given);
            }
            // a window launched from a script opens behind whatever is in front, and WebKit
            // stops painting a fully covered window, so a screenshot of it comes out blank;
            // the run driver sets this to keep the window on top while it captures
            if std::env::var_os("DOWNLOADER_WINDOW_ON_TOP").is_some()
                && let Some(window) = app.get_webview_window("main")
            {
                let _ = window.set_always_on_top(true);
            }
            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("error while building the tauri application")
        .run(|app, event| {
            match event {
                // The session owns a tokio runtime, which must be stopped from a plain thread:
                // here, on the main thread, on the way out. `Exit` and not `ExitRequested`,
                // which Cmd-Q on macOS never sends.
                RunEvent::Exit => {
                    if let Some(app) = app.try_state::<App>() {
                        app.control.shutdown();
                    }
                }
                // the Dock icon clicked while the window is hidden
                #[cfg(target_os = "macos")]
                RunEvent::Reopen {
                    has_visible_windows: false,
                    ..
                } => shell::show_window(app),
                #[cfg(any(target_os = "macos", target_os = "ios"))]
                RunEvent::Opened { urls } => {
                    opened::deliver(app, urls.iter().filter_map(opened::source_from_url).collect());
                }
                _ => {}
            }
        });
}

#[cfg(test)]
mod test {
    /// The page tests draw the Advanced settings from a copy of what `tunables` answers, kept
    /// beside them: a page test has no session to ask. This is what notices the copy falling
    /// behind the library.
    #[test]
    fn the_page_tests_copy_of_the_tunables_is_current() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../ui-tests/tunables.json");
        let current = serde_json::to_string_pretty(&downloader::Tuning::schema()).unwrap() + "\n";
        if std::env::var_os("UPDATE_FIXTURES").is_some() {
            std::fs::write(path, &current).unwrap();
        }
        assert!(
            std::fs::read_to_string(path).is_ok_and(|kept| kept == current),
            "{path} isn't what the library describes; write it again with \
             `UPDATE_FIXTURES=1 cargo test -p baikor the_page_tests_copy`"
        );
    }
}
