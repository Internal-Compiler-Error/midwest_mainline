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

