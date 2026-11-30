//! Where the client keeps its own files. Downloads go wherever the user says per torrent;
//! this is for the rest, each kind in the directory the platform has for it.

use std::path::{Path, PathBuf};
use std::sync::Once;

/// The name of the client's directory inside each of the platform's.
const APP: &str = "baikor";

/// The client's own directories, by what is kept in each. On Linux these are the four of the
/// XDG Base Directory Specification. macOS has two: `~/Library/Application Support` takes
/// the place of the first three, and `~/Library/Caches` is the cache.
///
/// | | holds | Linux | macOS |
/// | --- | --- | --- | --- |
/// | `config` | `settings.json`, the app's `gui.json` | `$XDG_CONFIG_HOME/baikor` (`~/.config`) | `~/Library/Application Support/baikor` |
/// | `data` | `resume/`, `lock` | `$XDG_DATA_HOME/baikor` (`~/.local/share`) | the same |
/// | `state` | `dht.db`, `api-token` | `$XDG_STATE_HOME/baikor` (`~/.local/state`) | the same |
/// | `cache` | the app's country database | `$XDG_CACHE_HOME/baikor` (`~/.cache`) | `~/Library/Caches/baikor` |
#[derive(Clone, Debug, PartialEq)]
pub struct Dirs {
    /// what the user chose, and might edit, copy to another machine or keep under version
    /// control
    pub config: PathBuf,
    /// what can't be had again: the resume files are the list of the user's torrents. The lock
    /// that keeps a second session away is here as well, beside what it guards.
    pub data: PathBuf,
    /// what the client made for itself on this machine and wants back at the next start, but
    /// can make again. The control API's token is here and not in `config`, so that a secret
    /// never lands in a directory people publish.
    pub state: PathBuf,
    /// what was fetched and can be fetched again; the system may empty it
    pub cache: PathBuf,
}

impl Dirs {
    /// The user's directories. `$DOWNLOADER_DATA_DIR` puts everything in that one directory,
    /// which is how a client is kept apart from the user's own (a test's, a server's). Where
    /// the platform names no home directory at all, it's the current directory.
    ///
    /// Files an older version left in the data directory are moved to where they go now.
    pub fn of_user() -> Self {
        if let Some(dir) = std::env::var_os("DOWNLOADER_DATA_DIR") {
            return Self::under(dir);
        }
        let Some(data) = dirs::data_local_dir().map(|dir| dir.join(APP)) else {
            return Self::under(".");
        };
        let or_data = |dir: Option<PathBuf>| dir.map_or_else(|| data.clone(), |dir| dir.join(APP));
        let dirs = Dirs {
            config: or_data(dirs::config_dir()),
            state: or_data(dirs::state_dir()),
            cache: or_data(dirs::cache_dir()),
            data,
        };
        static MOVED: Once = Once::new();
        MOVED.call_once(|| dirs.take_from_data_dir());
        dirs
    }

    /// Everything in one directory.
    pub fn under(root: impl Into<PathBuf>) -> Self {
        let root = root.into();
        Dirs {
            config: root.clone(),
            data: root.clone(),
            state: root.clone(),
            cache: root,
        }
    }

    /// Until the directories were told apart, every file was in `data`. Moves each one that
    /// is still there to its directory, unless that directory has one already.
    fn take_from_data_dir(&self) {
        let moves = [
            ("settings.json", &self.config),
            ("gui.json", &self.config),
            ("api-token", &self.state),
            ("dht.db", &self.state),
            ("dbip-country-lite.mmdb", &self.cache),
        ];
        for (name, to) in moves {
            let (old, new) = (self.data.join(name), to.join(name));
            if *to == self.data || !old.exists() || new.exists() {
                continue;
            }
            match move_file(&old, &new) {
                Ok(()) => tracing::info!("moved {} to {}", old.display(), new.display()),
                Err(e) => tracing::warn!("couldn't move {} to {}: {e}", old.display(), new.display()),
            }
        }
    }
}

/// Renames `old` to `new`, or copies it (with its permissions) where the two are on different
/// file systems and a rename can't be done.
fn move_file(old: &Path, new: &Path) -> std::io::Result<()> {
    if let Some(dir) = new.parent() {
        std::fs::create_dir_all(dir)?;
    }
    if std::fs::rename(old, new).is_ok() {
        return Ok(());
    }
    // copied under another name first, so that a copy cut short is never taken for the file
    let partial = new.with_extension("partial");
    std::fs::copy(old, &partial)?;
    std::fs::rename(&partial, new)?;
    std::fs::remove_file(old)
}

/// Where a new torrent goes unless the user picks somewhere else: the platform's Downloads
/// folder, else the current directory.
pub fn default_download_dir() -> PathBuf {
    dirs::download_dir()
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("."))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_of_the_one_directory_layout_move_to_their_directories() {
        let root = std::env::temp_dir().join(format!("downloader-paths-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let dirs = Dirs {
            config: root.join("config"),
            data: root.join("data"),
            state: root.join("state"),
            cache: root.join("cache"),
        };
        std::fs::create_dir_all(dirs.data.join("resume")).unwrap();
        for name in ["settings.json", "api-token", "dht.db", "dbip-country-lite.mmdb", "lock"] {
            std::fs::write(dirs.data.join(name), name).unwrap();
        }
        // a file already in its directory is the one in use, and the old one is left alone
        std::fs::create_dir_all(&dirs.config).unwrap();
        std::fs::write(dirs.config.join("gui.json"), "new").unwrap();
        std::fs::write(dirs.data.join("gui.json"), "old").unwrap();

        dirs.take_from_data_dir();

        let read = |path: PathBuf| std::fs::read_to_string(path).unwrap();
        assert_eq!(read(dirs.config.join("settings.json")), "settings.json");
        assert_eq!(read(dirs.state.join("api-token")), "api-token");
        assert_eq!(read(dirs.state.join("dht.db")), "dht.db");
        assert_eq!(
            read(dirs.cache.join("dbip-country-lite.mmdb")),
            "dbip-country-lite.mmdb"
        );
        assert_eq!(read(dirs.config.join("gui.json")), "new");
        assert_eq!(read(dirs.data.join("gui.json")), "old");
        let mut left: Vec<_> = std::fs::read_dir(&dirs.data)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(left, ["gui.json", "lock", "resume"]);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn one_directory_for_everything_moves_nothing() {
        let root = std::env::temp_dir().join(format!("downloader-paths-one-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("settings.json"), "{}").unwrap();
        let dirs = Dirs::under(&root);
        dirs.take_from_data_dir();
        assert!(root.join("settings.json").exists());
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
        std::fs::remove_dir_all(root).unwrap();
    }
}
