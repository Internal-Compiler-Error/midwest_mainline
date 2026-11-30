//! The app around the session: what closing the window does, and bringing the window back.
//!
//! A client that seeds has to outlive its window, so closing the window only hides it unless
//! the user has asked for closing to quit. Transfers go on, the menu-bar (tray) icon shows
//! them, and quitting is said outright: the icon's Quit, or Cmd-Q on macOS, where the Dock
//! icon brings the window back as well. The one setting is the app's and not the session's
//! (the CLI has no window), so it's kept in `gui.json` beside the session's `settings.json`.

use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use tauri::{AppHandle, Manager, State, Window, WindowEvent};

#[derive(Serialize, Deserialize, Clone, Copy, Default, Debug, PartialEq)]
#[serde(default)]
pub struct ShellSettings {
    /// closing the window quits the app, where otherwise it hides and transfers go on
    pub quit_on_close: bool,
}

pub struct Shell {
    path: PathBuf,
    quit_on_close: AtomicBool,
}

impl Shell {
    pub fn load(config_dir: &Path) -> Self {
        let path = config_dir.join("gui.json");
        let settings = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|e| {
                tracing::error!("{}: {e}; closing the window hides it", path.display());
                ShellSettings::default()
            }),
            Err(e) if e.kind() == io::ErrorKind::NotFound => ShellSettings::default(),
            Err(e) => {
                tracing::error!("{}: {e}; closing the window hides it", path.display());
                ShellSettings::default()
            }
        };
        Shell {
            path,
            quit_on_close: AtomicBool::new(settings.quit_on_close),
        }
    }

    fn settings(&self) -> ShellSettings {
        ShellSettings {
            quit_on_close: self.quit_on_close.load(Ordering::Relaxed),
        }
    }

    fn save(&self, settings: ShellSettings) -> io::Result<()> {
        if let Some(dir) = self.path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        // written whole beside it and renamed over it, so a crash mid-write can't leave half a file
        let partial = self.path.with_extension("json.partial");
        std::fs::write(&partial, serde_json::to_vec_pretty(&settings)?)?;
        std::fs::rename(&partial, &self.path)?;
        self.quit_on_close.store(settings.quit_on_close, Ordering::Relaxed);
        Ok(())
    }
}

#[tauri::command(async)]
pub fn shell_settings(shell: State<Shell>) -> ShellSettings {
    shell.settings()
}

#[tauri::command(async)]
pub fn update_shell_settings(shell: State<Shell>, settings: ShellSettings) -> Result<(), String> {
    shell
        .save(settings)
        .map_err(|e| format!("{}: {e}", shell.path.display()))
}

pub fn show_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.unminimize();
        let _ = window.show();
        let _ = window.set_focus();
    }
}

/// Hides the window where it would close, unless closing is to quit.
pub fn on_window_event(window: &Window, event: &WindowEvent) {
    if let WindowEvent::CloseRequested { api, .. } = event
        && window
            .try_state::<Shell>()
            .is_none_or(|shell| !shell.quit_on_close.load(Ordering::Relaxed))
    {
        api.prevent_close();
        let _ = window.hide();
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn saved_settings_are_read_back() {
        let dir = std::env::temp_dir().join(format!("downloader-shell-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(Shell::load(&dir).settings(), ShellSettings::default());

        let on = ShellSettings { quit_on_close: true };
        Shell::load(&dir).save(on).unwrap();
        assert_eq!(Shell::load(&dir).settings(), on);

        // a file from a later version with more in it still says what it says about this
        std::fs::write(dir.join("gui.json"), r#"{"quit_on_close": true, "later": 1}"#).unwrap();
        assert_eq!(Shell::load(&dir).settings(), on);
        std::fs::write(dir.join("gui.json"), "not json").unwrap();
        assert_eq!(Shell::load(&dir).settings(), ShellSettings::default());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
