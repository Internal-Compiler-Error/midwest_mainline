//! Addresses we never talk to: the ranges of a blocklist file (`Settings::blocklist`) and the
//! addresses listed in the settings (`Settings::blocked_addresses`).
//!
//! The check sits where peers come and go, once per direction: `stream::connect` won't dial a
//! blocked address, `bt_client::welcome` closes an inbound connection from one before reading
//! a byte, and the swarm drops them from whatever discovery hands it (trackers, the DHT, PEX,
//! LSD) before they're dialled or remembered. A list that changes while peers are connected
//! disconnects the ones it now covers.
//!
//! A file is read in either of the formats lists are published in, one entry per line:
//!
//! - P2P plaintext, `description:first-last` (`Some Org:1.2.3.0-1.2.3.255`)
//! - CIDR, `1.2.3.0/24` or `2001:db8::/32`, or a single address
//!
//! Blank lines and lines starting with `#`, `//` or `;` are comments. A line that's none of
//! these is skipped and counted. Lists run to hundreds of thousands of ranges, so they're kept
//! sorted and merged, and a lookup is a binary search.

use crate::config::SettingsWatch;
use serde::Serialize;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/// Inclusive ranges of addresses, sorted and merged so that none overlap or touch.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Ranges {
    v4: Vec<(u32, u32)>,
    v6: Vec<(u128, u128)>,
}

impl Ranges {
    /// Merges `entries` into sorted ranges; overlapping and adjacent ones become one.
    pub fn new(entries: impl IntoIterator<Item = Entry>) -> Self {
        let (mut v4, mut v6) = (Vec::new(), Vec::new());
        for entry in entries {
            match entry {
                Entry::V4(first, last) => v4.push((first, last)),
                Entry::V6(first, last) => v6.push((first, last)),
            }
        }
        Self {
            v4: merge(v4),
            v6: merge(v6),
        }
    }

    /// These and `more` together.
    fn with(&self, more: impl IntoIterator<Item = Entry>) -> Self {
        let entries = self.v4.iter().map(|&(a, b)| Entry::V4(a, b));
        let entries = entries.chain(self.v6.iter().map(|&(a, b)| Entry::V6(a, b)));
        Self::new(entries.chain(more))
    }

    /// An IPv4-mapped IPv6 address (`::ffff:1.2.3.4`) is the IPv4 address it carries.
    pub fn contains(&self, ip: IpAddr) -> bool {
        match ip {
            IpAddr::V4(v4) => covers(&self.v4, u32::from(v4)),
            IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => covers(&self.v4, u32::from(v4)),
                None => covers(&self.v6, u128::from(v6)),
            },
        }
    }

    /// Ranges held after merging.
    pub fn len(&self) -> usize {
        self.v4.len() + self.v6.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn merge<T: Ord + Copy + Successor>(mut ranges: Vec<(T, T)>) -> Vec<(T, T)> {
    ranges.sort_unstable();
    let mut merged: Vec<(T, T)> = Vec::with_capacity(ranges.len());
    for (first, last) in ranges {
        match merged.last_mut() {
            Some(prev) if prev.1.successor().is_none_or(|next| first <= next) => prev.1 = prev.1.max(last),
            _ => merged.push((first, last)),
        }
    }
    merged.shrink_to_fit();
    merged
}

trait Successor: Sized {
    /// the next value up; `None` at the top, where nothing comes after
    fn successor(self) -> Option<Self>;
}

impl Successor for u32 {
    fn successor(self) -> Option<Self> {
        self.checked_add(1)
    }
}

impl Successor for u128 {
    fn successor(self) -> Option<Self> {
        self.checked_add(1)
    }
}

fn covers<T: Ord + Copy>(ranges: &[(T, T)], x: T) -> bool {
    let after = ranges.partition_point(|&(first, _)| first <= x);
    after > 0 && ranges[after - 1].1 >= x
}

/// One line's worth: an inclusive range of one family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entry {
    V4(u32, u32),
    V6(u128, u128),
}

impl From<IpAddr> for Entry {
    fn from(ip: IpAddr) -> Self {
        match ip {
            IpAddr::V4(v4) => Entry::V4(v4.into(), v4.into()),
            IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => Entry::V4(v4.into(), v4.into()),
                None => Entry::V6(v6.into(), v6.into()),
            },
        }
    }
}

/// What a file held.
#[derive(Debug, Default)]
pub struct Parsed {
    pub ranges: Ranges,
    /// lines that gave a range
    pub entries: usize,
    /// lines that were neither a range nor a comment
    pub skipped: usize,
}

/// Reads a blocklist in the formats the module describes.
pub fn parse(text: &str) -> Parsed {
    let (mut entries, mut skipped) = (Vec::new(), 0);
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with("//") || line.starts_with(';') {
            continue;
        }
        match parse_line(line) {
            Some(entry) => entries.push(entry),
            None => skipped += 1,
        }
    }
    Parsed {
        entries: entries.len(),
        ranges: Ranges::new(entries),
        skipped,
    }
}

fn parse_line(line: &str) -> Option<Entry> {
    if let Some(entry) = parse_entry(line) {
        return Some(entry);
    }
    // P2P: the description runs to a colon and may hold colons itself, and an IPv6 range has
    // them too, so each colon is tried as the end of the description, leftmost first. Only a
    // range will do: what follows a colon inside an IPv6 address is often an address too.
    if let Some(entry) = line.match_indices(':').find_map(|(at, _)| parse_range(&line[at + 1..])) {
        return Some(entry);
    }
    // a comment after the entry
    let (entry, _) = line.split_once(" #")?;
    parse_entry(entry)
}

/// `first-last`, `address/prefix`, or one address.
fn parse_entry(s: &str) -> Option<Entry> {
    let s = s.trim();
    if s.contains('-') {
        return parse_range(s);
    }
    if let Some((ip, prefix)) = s.split_once('/') {
        let prefix: u32 = prefix.trim().parse().ok()?;
        return match parse_ip(ip.trim())? {
            IpAddr::V4(ip) if prefix <= 32 => {
                let host = u32::MAX.checked_shr(prefix).unwrap_or(0);
                let first = u32::from(ip) & !host;
                Some(Entry::V4(first, first | host))
            }
            IpAddr::V6(ip) if prefix <= 128 => {
                let host = u128::MAX.checked_shr(prefix).unwrap_or(0);
                let first = u128::from(ip) & !host;
                Some(Entry::V6(first, first | host))
            }
            _ => None,
        };
    }
    parse_ip(s).map(Entry::from)
}

/// `first-last`, both of one family.
fn parse_range(s: &str) -> Option<Entry> {
    let (first, last) = s.split_once('-')?;
    match (parse_ip(first.trim())?, parse_ip(last.trim())?) {
        (IpAddr::V4(a), IpAddr::V4(b)) if a <= b => Some(Entry::V4(a.into(), b.into())),
        (IpAddr::V6(a), IpAddr::V6(b)) if a <= b => Some(Entry::V6(a.into(), b.into())),
        _ => None,
    }
}

/// An address, IPv4 with leading zeros too (`001.002.003.004`, common in published lists,
/// which the standard parser refuses as possibly octal; they're decimal here).
fn parse_ip(s: &str) -> Option<IpAddr> {
    if let Ok(ip) = s.parse() {
        return Some(ip);
    }
    let mut octets = [0u8; 4];
    let mut parts = s.split('.');
    for octet in &mut octets {
        let part = parts.next()?;
        if part.is_empty() || part.len() > 3 || !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        *octet = part.parse().ok()?;
    }
    parts.next().is_none().then(|| IpAddr::V4(Ipv4Addr::from(octets)))
}

/// Reads and parses a blocklist file. Blocking.
pub fn load(path: &Path) -> std::io::Result<Parsed> {
    let bytes = std::fs::read(path)?;
    // descriptions are in whatever encoding the list's author had; only the addresses matter
    Ok(parse(&String::from_utf8_lossy(&bytes)))
}

/// What's blocked now, shared by everything that dials or accepts. Cheap to clone.
#[derive(Clone)]
pub struct Blocklist(Arc<watch::Sender<Arc<Ranges>>>);

impl Default for Blocklist {
    fn default() -> Self {
        Self(Arc::new(watch::Sender::new(Arc::default())))
    }
}

impl std::fmt::Debug for Blocklist {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Blocklist({} ranges)", self.0.borrow().len())
    }
}

impl Blocklist {
    pub fn of(ranges: Ranges) -> Self {
        let list = Self::default();
        list.set(ranges);
        list
    }

    pub fn blocks(&self, ip: IpAddr) -> bool {
        self.0.borrow().contains(ip)
    }

    pub fn set(&self, ranges: Ranges) {
        self.0.send_replace(Arc::new(ranges));
    }

    /// Sees each change, for whoever has to act on one (disconnecting peers it now covers).
    pub(crate) fn subscribe(&self) -> watch::Receiver<Arc<Ranges>> {
        self.0.subscribe()
    }
}

/// Where the blocklist stands, for a status bar and the settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct BlocklistStatus {
    /// the file's, `None` without one
    pub file: Option<FileStatus>,
    /// how many addresses the settings list
    pub addresses: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FileStatus {
    pub path: PathBuf,
    #[serde(flatten)]
    pub state: FileState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "lowercase")]
pub enum FileState {
    Loading,
    Loaded {
        /// lines that gave a range
        ranges: usize,
        /// lines that didn't, and were left out
        skipped: usize,
    },
    /// the file couldn't be read; it blocks nothing until it can
    Failed {
        error: String,
    },
}

/// Keeps `blocklist` to what the settings say: at every change of settings, reads the file
/// (off the runtime's workers) unless it's the one already read and unmodified since, and
/// adds the listed addresses to its ranges.
pub(crate) fn maintain(
    blocklist: Blocklist,
    mut settings: SettingsWatch,
    shutdown: CancellationToken,
) -> watch::Receiver<BlocklistStatus> {
    let (status_tx, status) = watch::channel(BlocklistStatus::default());
    tokio::spawn(async move {
        // the file last read, when it had last been modified then, and its ranges
        let mut read: Option<(PathBuf, Option<SystemTime>, Ranges)> = None;
        loop {
            let (file, addresses) = {
                let s = settings.borrow_and_update();
                (s.blocklist.clone(), s.blocked_addresses.clone())
            };
            let modified = match &file {
                Some(path) => tokio::fs::metadata(path).await.and_then(|m| m.modified()).ok(),
                None => None,
            };
            let unchanged = |path: &PathBuf| {
                read.as_ref()
                    .is_some_and(|(had, then, _)| had == path && then.is_some() && *then == modified)
            };
            let state = match &file {
                None => {
                    read = None;
                    None
                }
                Some(path) if unchanged(path) => status_tx.borrow().file.as_ref().map(|f| f.state.clone()),
                Some(path) => {
                    status_tx.send_modify(|s| {
                        s.file = Some(FileStatus {
                            path: path.clone(),
                            state: FileState::Loading,
                        })
                    });
                    let loading = path.clone();
                    let Ok(loaded) = tokio::task::spawn_blocking(move || load(&loading)).await else {
                        return;
                    };
                    match loaded {
                        Ok(parsed) => {
                            tracing::info!(
                                "blocklist: {} ranges from {} ({} lines skipped)",
                                parsed.entries,
                                path.display(),
                                parsed.skipped
                            );
                            read = Some((path.clone(), modified, parsed.ranges));
                            Some(FileState::Loaded {
                                ranges: parsed.entries,
                                skipped: parsed.skipped,
                            })
                        }
                        // tried again at the next change of settings, such as the save after
                        // the file is put back
                        Err(e) => {
                            tracing::warn!("blocklist {} can't be read ({e}); it blocks nothing", path.display());
                            read = None;
                            Some(FileState::Failed { error: e.to_string() })
                        }
                    }
                }
            };
            let from_file = read.as_ref().map(|(_, _, r)| r.clone()).unwrap_or_default();
            let count = addresses.len();
            let combined = tokio::task::spawn_blocking(move || from_file.with(addresses.into_iter().map(Entry::from)));
            let Ok(combined) = combined.await else { return };
            blocklist.set(combined);
            let file = file.zip(state).map(|(path, state)| FileStatus { path, state });
            status_tx.send_replace(BlocklistStatus { file, addresses: count });
            tokio::select! {
                _ = shutdown.cancelled() => return,
                changed = settings.changed() => if changed.is_err() { return },
            }
        }
    });
    status
}

#[cfg(test)]
mod test {
    use super::*;
    use std::net::SocketAddr;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn reads_p2p_lines_with_colons_in_their_description() {
        let parsed = parse(
            "# a comment\n\
             \n\
             Some Org:1.2.3.0-1.2.3.255\n\
             Org: with: colons:10.0.0.1 - 10.0.0.9\n\
             Zeros:001.002.004.000-001.002.004.255\n\
             Six:2001:db8::-2001:db8::ffff\n",
        );
        assert_eq!((parsed.entries, parsed.skipped), (4, 0));
        for blocked in ["1.2.3.0", "1.2.3.255", "10.0.0.5", "1.2.4.7", "2001:db8::abcd"] {
            assert!(parsed.ranges.contains(ip(blocked)), "{blocked}");
        }
        for open in ["1.2.2.255", "10.0.0.10", "1.2.5.0", "2001:db8::1:0"] {
            assert!(!parsed.ranges.contains(ip(open)), "{open}");
        }
    }

    #[test]
    fn reads_cidr_and_single_addresses() {
        let parsed = parse("192.168.0.0/16\n203.0.113.9\n2001:db8:1::/48\n::1\n0.0.0.0/0 # everything\n// c\n; c\n");
        assert_eq!((parsed.entries, parsed.skipped), (5, 0));
        let narrow = parse("192.168.0.0/16\n203.0.113.9\n2001:db8:1::/48\n");
        assert!(narrow.ranges.contains(ip("192.168.255.255")));
        assert!(!narrow.ranges.contains(ip("192.169.0.0")));
        assert!(narrow.ranges.contains(ip("203.0.113.9")));
        assert!(!narrow.ranges.contains(ip("203.0.113.10")));
        assert!(narrow.ranges.contains(ip("2001:db8:1:ffff::1")));
        assert!(!narrow.ranges.contains(ip("2001:db8:2::")));
        assert!(parsed.ranges.contains(ip("8.8.8.8")), "a /0 is every address");
    }

    #[test]
    fn a_bad_line_is_skipped_and_counted() {
        let parsed = parse(
            "garbage\n\
             Backwards:1.2.3.9-1.2.3.1\n\
             Mixed:1.2.3.4-2001:db8::1\n\
             Too long:1.2.3.0/33\n\
             256.1.1.1\n\
             Fine:5.6.7.8-5.6.7.9\n",
        );
        assert_eq!((parsed.entries, parsed.skipped), (1, 5));
        assert!(parsed.ranges.contains(ip("5.6.7.9")));
    }

    #[test]
    fn overlapping_and_adjacent_ranges_merge() {
        let parsed = parse(
            "a:10.0.0.0-10.0.0.10\n\
             b:10.0.0.5-10.0.0.20\n\
             c:10.0.0.21-10.0.0.30\n\
             d:10.0.0.40-10.0.0.50\n\
             e:255.255.255.0-255.255.255.255\n\
             f:255.255.255.255-255.255.255.255\n\
             ::/0\n",
        );
        assert_eq!(parsed.entries, 7);
        assert_eq!(
            parsed.ranges.v4,
            vec![
                (
                    u32::from(Ipv4Addr::new(10, 0, 0, 0)),
                    u32::from(Ipv4Addr::new(10, 0, 0, 30))
                ),
                (
                    u32::from(Ipv4Addr::new(10, 0, 0, 40)),
                    u32::from(Ipv4Addr::new(10, 0, 0, 50))
                ),
                (u32::from(Ipv4Addr::new(255, 255, 255, 0)), u32::MAX),
            ]
        );
        assert_eq!(parsed.ranges.v6, vec![(0, u128::MAX)]);
        assert!(!parsed.ranges.contains(ip("10.0.0.31")));
    }

    #[test]
    fn a_mapped_address_matches_its_ipv4_range() {
        let ranges = parse("1.2.3.0/24\n").ranges;
        let mapped = IpAddr::V6(Ipv4Addr::new(1, 2, 3, 4).to_ipv6_mapped());
        assert!(ranges.contains(mapped));
        assert!(!ranges.contains(IpAddr::V6(Ipv4Addr::new(1, 2, 4, 4).to_ipv6_mapped())));
        let addr: SocketAddr = "[::ffff:1.2.3.200]:6881".parse().unwrap();
        assert!(ranges.contains(addr.ip()));
        // and a mapped address listed by hand blocks the IPv4 one
        let listed = Ranges::new([Entry::from(mapped)]);
        assert!(listed.contains(ip("1.2.3.4")));
    }

    /// Several hundred thousand ranges, the size of the big published lists: read in well
    /// under a second even unoptimised, and a lookup a binary search.
    #[test]
    fn a_large_list_loads_quickly() {
        let mut text = String::new();
        for i in 0..400_000u32 {
            let first = Ipv4Addr::from(i * 1000);
            let last = Ipv4Addr::from(i * 1000 + 499);
            text.push_str(&format!("Range {i}:{first}-{last}\n"));
        }
        let started = std::time::Instant::now();
        let parsed = parse(&text);
        let took = started.elapsed();
        assert_eq!(
            (parsed.entries, parsed.skipped, parsed.ranges.len()),
            (400_000, 0, 400_000)
        );
        assert!(took < std::time::Duration::from_secs(5), "{took:?}");

        let started = std::time::Instant::now();
        let mut hits = 0;
        for i in 0..100_000u32 {
            hits += usize::from(parsed.ranges.contains(IpAddr::V4(Ipv4Addr::from(i * 7919))));
        }
        assert!(hits > 0);
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
    }

    #[tokio::test]
    async fn follows_the_settings_and_reports_a_missing_file() {
        let dir = std::env::temp_dir().join(format!("downloader-blocklist-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("list.p2p");
        std::fs::write(&file, "Org:1.2.3.0-1.2.3.255\nnonsense\n").unwrap();

        let (settings_tx, settings) = watch::channel(crate::config::Settings {
            blocklist: Some(file.clone()),
            blocked_addresses: vec![ip("9.9.9.9")],
            ..Default::default()
        });
        let blocklist = Blocklist::default();
        let shutdown = CancellationToken::new();
        let mut status = maintain(blocklist.clone(), settings, shutdown.clone());
        async fn until(
            status: &mut watch::Receiver<BlocklistStatus>,
            done: impl Fn(&BlocklistStatus) -> bool,
        ) -> BlocklistStatus {
            let waited = tokio::time::timeout(std::time::Duration::from_secs(5), status.wait_for(done));
            waited.await.unwrap().unwrap().clone()
        }

        let loaded = until(&mut status, |s| {
            matches!(
                s.file,
                Some(FileStatus {
                    state: FileState::Loaded { .. },
                    ..
                })
            )
        })
        .await;
        assert_eq!(loaded.file.unwrap().state, FileState::Loaded { ranges: 1, skipped: 1 });
        assert_eq!(loaded.addresses, 1);
        assert!(blocklist.blocks(ip("1.2.3.4")));
        assert!(blocklist.blocks(ip("9.9.9.9")));

        // the file is read again at the next save once it has changed
        std::fs::write(&file, "Org:1.2.3.0-1.2.3.255\nOther:5.5.5.0-5.5.5.9\n").unwrap();
        let later = std::time::SystemTime::now() + std::time::Duration::from_secs(5);
        std::fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(later)
            .unwrap();
        settings_tx.send_modify(|s| s.upload_limit = 1);
        until(&mut status, |s| {
            matches!(
                s.file,
                Some(FileStatus {
                    state: FileState::Loaded { ranges: 2, .. },
                    ..
                })
            )
        })
        .await;
        assert!(blocklist.blocks(ip("5.5.5.5")));

        settings_tx.send_modify(|s| s.blocklist = Some(dir.join("gone.p2p")));
        let failed = until(&mut status, |s| {
            matches!(
                s.file,
                Some(FileStatus {
                    state: FileState::Failed { .. },
                    ..
                })
            )
        })
        .await;
        assert!(failed.file.unwrap().path.ends_with("gone.p2p"));
        assert!(
            !blocklist.blocks(ip("1.2.3.4")),
            "a file that can't be read blocks nothing"
        );
        assert!(blocklist.blocks(ip("9.9.9.9")), "the listed addresses still do");

        settings_tx.send_modify(|s| {
            s.blocklist = None;
            s.blocked_addresses.clear();
        });
        until(&mut status, |s| s.file.is_none() && s.addresses == 0).await;
        assert!(!blocklist.blocks(ip("9.9.9.9")));
        shutdown.cancel();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
