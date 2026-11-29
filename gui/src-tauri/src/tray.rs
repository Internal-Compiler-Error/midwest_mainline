//! The icon in the menu bar (macOS) or the tray (elsewhere): the total rates beside it, there
//! with the window closed too, and a menu to bring the window back, pause or resume
//! everything, or quit.

use crate::{App, shell};
use downloader::TorrentState;
use std::time::Duration;
use tauri::menu::{Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::{TrayIcon, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Manager};

/// How often the rates are read. The page's four times a second would keep the menu bar,
/// which is in view whatever else is, forever on the move.
const EVERY: Duration = Duration::from_secs(1);

pub fn install(app: &AppHandle) -> tauri::Result<()> {
    let show = MenuItem::with_id(app, "show", "Show Window", true, None::<&str>)?;
    let pause = MenuItem::with_id(app, "pause", "Pause All", false, None::<&str>)?;
    let resume = MenuItem::with_id(app, "resume", "Resume All", false, None::<&str>)?;
    let quit_label = format!("Quit {}", app.package_info().name);
    let quit = MenuItem::with_id(app, "quit", quit_label, true, None::<&str>)?;
    let menu = Menu::with_items(
        app,
        &[
            &show,
            &PredefinedMenuItem::separator(app)?,
            &pause,
            &resume,
            &PredefinedMenuItem::separator(app)?,
            &quit,
        ],
    )?;
    let mut tray = TrayIconBuilder::with_id("main")
        .menu(&menu)
        .on_menu_event(|app, event| match event.id().as_ref() {
            "show" => shell::show_window(app),
            "pause" => pause_all(app),
            "resume" => resume_all(app),
            // the session is shut down on the way out (`RunEvent::Exit` in main.rs)
            "quit" => app.exit(0),
            _ => {}
        })
        // Windows' way back to a window from the tray (macOS and Linux open the menu)
        .on_tray_icon_event(|tray, event| {
            if let TrayIconEvent::DoubleClick { .. } = event {
                shell::show_window(tray.app_handle());
            }
        });
    // drawn in the menu bar's own colour, light or dark, as a template; the app's icon
    // elsewhere, since a tray is no help in telling a single colour from its background
    if cfg!(target_os = "macos") {
        tray = tray
            .icon(tauri::include_image!("icons/tray.png"))
            .icon_as_template(true);
    } else if let Some(icon) = app.default_window_icon() {
        tray = tray.icon(icon.clone());
    }
    let tray = tray.build(app)?;
    #[cfg(target_os = "macos")]
    fixed_width_title(&tray);

    let app = app.clone();
    std::thread::spawn(move || follow(&app, &tray, &pause, &resume));
    Ok(())
}

/// Keeps the rates and which of Pause All and Resume All has anything to do current, changing
/// only what changed.
fn follow(app: &AppHandle, tray: &TrayIcon, pause: &MenuItem<tauri::Wry>, resume: &MenuItem<tauri::Wry>) {
    let mut shown = None;
    loop {
        let control = &app.state::<App>().control;
        // the rates are as of the last listing
        let torrents = control.summaries();
        let status = control.status();
        let text = rates_text(status.download_bps, status.upload_bps);
        let can = (
            torrents.iter().any(|t| can_pause(&t.state)),
            torrents.iter().any(|t| can_resume(&t.state)),
        );
        if shown.as_ref() != Some(&(text.clone(), can)) {
            let _ = tray.set_title(Some(&text));
            #[cfg(not(target_os = "macos"))]
            let _ = tray.set_tooltip(Some(format!("{}\n{text}", app.package_info().name)));
            let _ = pause.set_enabled(can.0);
            let _ = resume.set_enabled(can.1);
            shown = Some((text, can));
        }
        std::thread::sleep(EVERY);
    }
}

/// What the page's pause-all and resume-all buttons act on, the same here.
fn can_pause(t: &TorrentState) -> bool {
    matches!(t, TorrentState::Downloading(_) | TorrentState::Queued(_))
}

fn can_resume(t: &TorrentState) -> bool {
    matches!(t, TorrentState::Paused { .. })
}

fn pause_all(app: &AppHandle) {
    let control = &app.state::<App>().control;
    for torrent in control.summaries() {
        if can_pause(&torrent.state) {
            control.pause(torrent.id);
        }
    }
}

fn resume_all(app: &AppHandle) {
    let control = &app.state::<App>().control;
    for torrent in control.summaries() {
        if can_resume(&torrent.state) {
            control.unpause(torrent.id);
        }
    }
}

/// The menu bar's text is proportional, so the title would widen and narrow as the figures
/// change, nudging every icon to its left each second. In the system's monospaced face, with
/// the figures padded to one length (`rates_text`), it stays put.
#[cfg(target_os = "macos")]
fn fixed_width_title(tray: &TrayIcon) {
    use objc2::MainThreadMarker;
    use objc2_app_kit::{NSFont, NSFontWeightRegular};

    let _ = tray.with_inner_tray_icon(|inner| {
        let (Some(item), Some(main)) = (inner.ns_status_item(), MainThreadMarker::new()) else {
            return;
        };
        if let Some(button) = item.button(main) {
            // a size down from the menu bar's own: monospaced figures are wide, and the menu
            // bar's room is shared (on a notched screen what doesn't fit is hidden)
            let size = NSFont::smallSystemFontSize();
            // Safety: a constant AppKit defines, read on the main thread
            let font = NSFont::monospacedSystemFontOfSize_weight(size, unsafe { NSFontWeightRegular });
            button.setFont(Some(&font));
        }
    });
}

/// The longest a rate can be: "1024 KiB/s".
const RATE_WIDTH: usize = 10;

/// Both rates, each padded to the longest it can be so the text is always one length.
pub fn rates_text(download_bps: f64, upload_bps: f64) -> String {
    format!(
        "↓{:>RATE_WIDTH$} ↑{:>RATE_WIDTH$}",
        rate(download_bps),
        rate(upload_bps)
    )
}

/// A rate as the window's status bar shows it (`rate` in gui/src/lib/format.ts): binary
/// units, the largest that leaves a figure of at least 1, to three significant figures.
fn rate(bps: f64) -> String {
    const UNITS: [&str; 4] = ["B/s", "KiB/s", "MiB/s", "GiB/s"];
    let bps = bps.max(0.0);
    let mut scale = 1.0;
    let mut unit = 0;
    while unit < UNITS.len() - 1 && bps >= scale * 1024.0 {
        scale *= 1024.0;
        unit += 1;
    }
    let v = bps / scale;
    if unit == 0 {
        return format!("{v:.0} {}", UNITS[0]);
    }
    // the fewest decimals that still give three figures, counted after rounding: 9.996 is
    // "10.0", not "10.00"
    let figure = (0..=2)
        .rev()
        .map(|decimals| format!("{v:.decimals$}"))
        .find(|f| f.len() <= 4)
        .unwrap_or_else(|| format!("{v:.0}"));
    format!("{figure} {}", UNITS[unit])
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn rates_read_to_three_figures() {
        let cases = [
            (0.0, "0 B/s"),
            (-3.0, "0 B/s"),
            (512.4, "512 B/s"),
            (1023.6, "1024 B/s"),
            (1024.0, "1.00 KiB/s"),
            (1536.0, "1.50 KiB/s"),
            (12.34 * 1024.0, "12.3 KiB/s"),
            (9.996 * 1024.0, "10.0 KiB/s"),
            (99.97 * 1024.0, "100 KiB/s"),
            (512.0 * 1024.0, "512 KiB/s"),
            (1023.9 * 1024.0, "1024 KiB/s"),
            (1.234 * 1024.0 * 1024.0, "1.23 MiB/s"),
            (2.5 * 1024.0 * 1024.0 * 1024.0, "2.50 GiB/s"),
            (4096.0 * 1024.0 * 1024.0 * 1024.0, "4096 GiB/s"),
        ];
        for (bps, text) in cases {
            assert_eq!(rate(bps), text, "{bps} B/s");
        }
    }

    #[test]
    fn rates_text_is_always_one_length() {
        let mut bps = 0.0;
        let width = rates_text(0.0, 0.0).chars().count();
        while bps < 1e12 {
            assert_eq!(rates_text(bps, bps * 0.37).chars().count(), width, "{bps} B/s");
            bps = bps * 1.01 + 1.0;
        }
        assert_eq!(rates_text(0.0, 1.234 * 1024.0 * 1024.0), "↓     0 B/s ↑1.23 MiB/s");
    }
}
