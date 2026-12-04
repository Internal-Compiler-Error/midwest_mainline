//! Test-only checks of what the host lets a test do. A test that needs something the host
//! lacks returns early, saying why, rather than fail on the host instead of the code.

/// Whether this host has IPv6 on loopback. A container without IPv6 has none.
pub(crate) fn ipv6_loopback() -> bool {
    let works = std::net::TcpListener::bind((std::net::Ipv6Addr::LOCALHOST, 0)).is_ok();
    if !works {
        eprintln!("skipped: this host has no IPv6 on loopback");
    }
    works
}

/// Whether a file with mode 0o000 is unreadable to this process. It isn't to root (or to
/// anything with `CAP_DAC_OVERRIDE`), so tests that fail a read that way can't run as root.
pub(crate) fn file_modes_bind_us() -> bool {
    use std::os::unix::fs::PermissionsExt;
    // once per process: tests run in parallel, and a second probe of the one file would find
    // it at 0o000
    static BINDS: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let binds = *BINDS.get_or_init(|| {
        let path = std::env::temp_dir().join(format!("downloader-mode-probe-{}", std::process::id()));
        std::fs::write(&path, b"x").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        let binds = std::fs::File::open(&path).is_err();
        std::fs::remove_file(&path).unwrap();
        binds
    });
    if !binds {
        eprintln!("skipped: this process reads files whatever their mode (root?)");
    }
    binds
}
