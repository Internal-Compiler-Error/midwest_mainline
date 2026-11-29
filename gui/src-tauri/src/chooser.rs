//! The file and folder choosers: Open .torrent, and the Browse buttons for where downloads go.
//!
//! On macOS these don't go through the dialog plugin. AppKit builds an open panel out of a
//! view served by another process, and making one costs about a third of a second on the main
//! thread every time and over a second the first time, which is the wait between a click and
//! the chooser showing. So one panel is made when the app starts ([`warm`]) and every chooser
//! after that is that same panel, set up for what's asked and shown again.

use serde::Deserialize;
use tauri::WebviewWindow;

#[derive(Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// one `.torrent` file
    Torrent,
    /// a folder, which may be made in the chooser
    Folder,
    /// a blocklist, a file of any name (lists come as `.p2p`, `.txt`, `.cidr`, or nothing)
    Blocklist,
}

impl Kind {
    fn message(self) -> &'static str {
        match self {
            Kind::Torrent => "Open a .torrent file",
            Kind::Folder => "Download into…",
            Kind::Blocklist => "Choose a blocklist",
        }
    }
}

/// Where a chooser opens: `start` if it's a folder, else the folder of the file it names.
fn start_folder(start: Option<String>) -> Option<String> {
    let path = std::path::PathBuf::from(start?);
    if path.is_dir() {
        return Some(path.to_string_lossy().into_owned());
    }
    path.parent()
        .filter(|parent| parent.is_dir())
        .map(|parent| parent.to_string_lossy().into_owned())
}

/// Asks for a file or a folder in a chooser on `window`, starting in `start` where that's a
/// folder. `None` when it's cancelled.
#[tauri::command(async)]
pub async fn choose(window: WebviewWindow, kind: Kind, start: Option<String>) -> Option<String> {
    let (chosen, answer) = tokio::sync::oneshot::channel();
    platform::show(&window, kind, start, chosen);
    answer.await.ok().flatten()
}

/// Dismisses the chooser as its Cancel button would, on macOS and Linux. Nothing in the app
/// needs it; the tests do, to get past a chooser no page can reach.
#[tauri::command(async)]
pub fn cancel_chooser(app: tauri::AppHandle) {
    platform::cancel(&app);
}

pub use platform::warm;

#[cfg(target_os = "macos")]
mod platform {
    use super::Kind;
    use block2::RcBlock;
    use objc2::MainThreadMarker;
    use objc2::rc::Retained;
    use objc2_app_kit::{NSModalResponse, NSModalResponseOK, NSOpenPanel, NSWindow};
    use objc2_foundation::{NSArray, NSString, NSURL};
    use std::cell::{Cell, RefCell};
    use tauri::WebviewWindow;
    use tokio::sync::oneshot::Sender;

    thread_local! {
        /// the one panel, on the main thread, which is the only thread AppKit lets touch it
        static PANEL: RefCell<Option<Retained<NSOpenPanel>>> = const { RefCell::new(None) };
    }

    fn panel(main: MainThreadMarker) -> Retained<NSOpenPanel> {
        PANEL.with(|kept| {
            kept.borrow_mut()
                .get_or_insert_with(|| NSOpenPanel::openPanel(main))
                .clone()
        })
    }

    /// Makes the panel ahead of the first chooser, so that one doesn't wait for it either.
    pub fn warm(app: &tauri::AppHandle) {
        let _ = app.run_on_main_thread(|| {
            if let Some(main) = MainThreadMarker::new() {
                panel(main);
            }
        });
    }

    pub fn cancel(app: &tauri::AppHandle) {
        let _ = app.run_on_main_thread(|| {
            if let Some(main) = MainThreadMarker::new() {
                #[allow(unused_unsafe)]
                unsafe {
                    panel(main).cancel(None)
                };
            }
        });
    }

    pub fn show(window: &WebviewWindow, kind: Kind, start: Option<String>, chosen: Sender<Option<String>>) {
        // a pointer isn't `Send`; the window it points at is only touched on the main thread
        let Ok(parent) = window.ns_window().map(|w| w as usize) else {
            return;
        };
        let _ = window.run_on_main_thread(move || {
            let Some(main) = MainThreadMarker::new() else { return };
            let panel = panel(main);
            #[allow(unused_unsafe, deprecated)]
            unsafe {
                panel.setCanChooseFiles(kind != Kind::Folder);
                panel.setCanChooseDirectories(kind == Kind::Folder);
                panel.setCanCreateDirectories(kind == Kind::Folder);
                panel.setAllowsMultipleSelection(false);
                panel.setMessage(Some(&NSString::from_str(kind.message())));
                // by extension: the content-type way needs the system to know the type, and
                // nothing has told it what a .torrent is
                let torrents = NSArray::from_retained_slice(&[NSString::from_str("torrent")]);
                panel.setAllowedFileTypes((kind == Kind::Torrent).then_some(&*torrents));
                if let Some(start) = super::start_folder(start) {
                    let url = NSURL::fileURLWithPath_isDirectory(&NSString::from_str(&start), true);
                    panel.setDirectoryURL(Some(&url));
                }
            }
            let shown = panel.clone();
            let chosen = Cell::new(Some(chosen));
            let answered = RcBlock::new(move |response: NSModalResponse| {
                #[allow(unused_unsafe)]
                let path = (response == NSModalResponseOK)
                    .then(|| unsafe { shown.URL() }.and_then(|url| unsafe { url.path() }))
                    .flatten()
                    .map(|path| path.to_string());
                if let Some(chosen) = chosen.take() {
                    let _ = chosen.send(path);
                }
            });
            // Safety: `parent` is the window's own NSWindow, alive while the window is, and
            // this runs on the main thread.
            unsafe {
                let parent = &*(parent as *const NSWindow);
                panel.beginSheetModalForWindow_completionHandler(parent, &answered);
            }
        });
    }
}

#[cfg(not(target_os = "macos"))]
mod platform {
    use super::Kind;
    use tauri::WebviewWindow;
    use tauri_plugin_dialog::DialogExt;
    use tokio::sync::oneshot::Sender;

    pub fn warm(_app: &tauri::AppHandle) {}

    /// The dialog plugin keeps no handle on the chooser it shows, but GTK does: it is one of
    /// this process's own windows, and answering Cancel for it is what its button does. A
    /// chooser drawn by a desktop portal (inside a Flatpak, or with `GTK_USE_PORTAL=1`) is
    /// another process's window and out of reach.
    #[cfg(target_os = "linux")]
    pub fn cancel(app: &tauri::AppHandle) {
        use gtk::prelude::*;
        let _ = app.run_on_main_thread(|| {
            for window in gtk::Window::list_toplevels() {
                if let Ok(chooser) = window.downcast::<gtk::FileChooserDialog>() {
                    chooser.response(gtk::ResponseType::Cancel);
                }
            }
        });
    }

    /// Windows' chooser gives nothing to dismiss it by.
    #[cfg(not(target_os = "linux"))]
    pub fn cancel(_app: &tauri::AppHandle) {}

    pub fn show(window: &WebviewWindow, kind: Kind, start: Option<String>, chosen: Sender<Option<String>>) {
        let mut dialog = window.dialog().file().set_parent(window).set_title(kind.message());
        if let Some(start) = super::start_folder(start) {
            dialog = dialog.set_directory(start);
        }
        let answered = move |picked: Option<tauri_plugin_dialog::FilePath>| {
            let path = picked.and_then(|p| p.into_path().ok());
            let _ = chosen.send(path.map(|p| p.to_string_lossy().into_owned()));
        };
        match kind {
            Kind::Torrent => dialog.add_filter("torrent", &["torrent"]).pick_file(answered),
            Kind::Blocklist => dialog.pick_file(answered),
            Kind::Folder => dialog.set_can_create_directories(true).pick_folder(answered),
        }
    }
}
