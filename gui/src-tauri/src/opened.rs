//! Magnet links and `.torrent` files the system hands the app: a link clicked in a browser, a
//! file double-clicked in the file manager, or either given to a second launch. They wait here
//! until the page takes them and asks where each should go, as it does for a pasted link.
//!
//! How they arrive depends on the platform. macOS delivers both as URLs in `RunEvent::Opened`;
//! Linux and Windows start the registered program with them as arguments, which the
//! single-instance plugin passes on to the copy already running.

use std::path::Path;
use std::sync::Mutex;
use tauri::{AppHandle, Emitter, Manager, Url};

#[derive(Default)]
pub struct Opened(Mutex<Vec<String>>);

impl Opened {
    pub fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

/// What `Session::add` takes, from a `magnet:` or `file:` URL; `None` for anything else.
pub fn source_from_url(url: &Url) -> Option<String> {
    match url.scheme() {
        "magnet" => Some(url.as_str().to_string()),
        "file" => {
            let path = url.to_file_path().ok()?;
            is_torrent_file(&path).then(|| path.to_string_lossy().into_owned())
        }
        _ => None,
    }
}

/// The same from a command-line argument, which may be a link, a `file:` URL (what a Linux
/// desktop entry's `%u` gives) or a path, relative ones being relative to `cwd`. Options and
/// whatever else the system adds (`-psn_…` on macOS) are `None`.
pub fn source_from_arg(arg: &str, cwd: &Path) -> Option<String> {
    if let Ok(url) = Url::parse(arg)
        && matches!(url.scheme(), "magnet" | "file")
    {
        return source_from_url(&url);
    }
    let path = cwd.join(arg);
    (!arg.starts_with('-') && is_torrent_file(&path)).then(|| path.to_string_lossy().into_owned())
}

fn is_torrent_file(path: &Path) -> bool {
    path.extension().is_some_and(|ext| ext.eq_ignore_ascii_case("torrent"))
}

/// Queues the sources for the page and brings the window forward, since the user just asked
/// for the app from somewhere else (with nothing to open, that's all a second launch wants).
/// The page hears `opened` and calls `take_opened`; one that isn't up yet takes them when it
/// starts.
pub fn deliver(app: &AppHandle, sources: Vec<String>) {
    if !sources.is_empty() {
        app.state::<Opened>().0.lock().unwrap().extend(sources);
        let _ = app.emit("opened", ());
    }
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.unminimize();
        let _ = window.show();
        let _ = window.set_focus();
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn urls_become_sources() {
        let magnet = "magnet:?xt=urn:btih:f45add9d1a5185d8588df7dd6cd89993dd0174fa&dn=arch%20linux.iso";
        assert_eq!(source_from_url(&Url::parse(magnet).unwrap()).as_deref(), Some(magnet));
        let file = Url::parse("file:///Users/me/My%20Downloads/a.TORRENT").unwrap();
        assert_eq!(
            source_from_url(&file).as_deref(),
            Some("/Users/me/My Downloads/a.TORRENT")
        );
        assert_eq!(source_from_url(&Url::parse("file:///etc/passwd").unwrap()), None);
        assert_eq!(
            source_from_url(&Url::parse("https://example.com/a.torrent").unwrap()),
            None
        );
    }

    #[test]
    fn arguments_become_sources() {
        let cwd = Path::new("/home/me");
        let magnet = "magnet:?xt=urn:btih:f45add9d1a5185d8588df7dd6cd89993dd0174fa";
        assert_eq!(source_from_arg(magnet, cwd).as_deref(), Some(magnet));
        assert_eq!(source_from_arg("a.torrent", cwd).as_deref(), Some("/home/me/a.torrent"));
        assert_eq!(
            source_from_arg("/tmp/b.torrent", cwd).as_deref(),
            Some("/tmp/b.torrent")
        );
        assert_eq!(
            source_from_arg("file:///tmp/c%20d.torrent", cwd).as_deref(),
            Some("/tmp/c d.torrent")
        );
        assert_eq!(source_from_arg("-psn_0_12345", cwd), None);
        assert_eq!(source_from_arg("--flag.torrent", cwd), None);
        assert_eq!(source_from_arg("notes.txt", cwd), None);
    }
}
