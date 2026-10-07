//! What one host may add to the store. Every announce of a new peer and every new BEP 44 item is
//! a row, and with [`Retention::Forever`](super::Retention::Forever) a row for good: one address
//! announcing random info hashes, at the query limit, would add two million a day. A host is an
//! IPv4 address or an IPv6 /64 (see `sybil_group`); the LAN isn't limited.
//!
//! A real client hardly ever adds a row to any one node: it announces each torrent to the 8 nodes
//! closest to the torrent's hash, out of millions. A seedbox with 100k torrents adds a handful
//! to any one node, and announcing them again refreshes its rows rather than adding any.

use std::collections::HashMap;
use std::net::IpAddr;
use std::time::Instant;

use super::routing_table::sybil_group;

/// Bounds on what the store takes from one host, and with [`Retention::Expire`](super::Retention::Expire) on what it holds
/// in all
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreLimits {
    /// rows (a peer in a swarm, a BEP 44 item) a host may add an hour, a burst of as many at
    /// once; announcing or putting again what it added before doesn't count
    pub new_per_host_hour: u32,
    /// rows of a host's the store holds at most; past that its new ones are refused, and its
    /// old ones stay
    pub per_host: u64,
    /// [`Retention::Expire`](super::Retention::Expire): swarms the store holds at most; a new one takes the place of the
    /// one announced to least recently
    pub swarms: u64,
    /// [`Retention::Expire`](super::Retention::Expire): peers a swarm holds at most; a new one takes the place of the one
    /// announced least recently
    pub peers_per_swarm: u64,
}

impl Default for StoreLimits {
    /// 100 an hour and 10,000 in all: hundreds of times what a big seedbox adds, while an
    /// address announcing random hashes adds 10,000 rows to a long-term index for good, not
    /// two million a day. 5,000 swarms of 500 peers: many times what a node is announced, and a
    /// flood of announces can't take more than a few hundred megabytes of disk (libtorrent
    /// keeps 2,000 swarms of 500 in memory)
    fn default() -> Self {
        Self {
            new_per_host_hour: 100,
            per_host: 10_000,
            swarms: 5_000,
            peers_per_swarm: 500,
        }
    }
}

/// Hosts the hourly quota tracks at most; one beyond them is refused until some fill up again
const MAX_HOSTS: usize = 100_000;

/// What a host's rows are counted under: its IPv4 address or IPv6 /64, or a LAN address itself
pub(crate) fn host_of(ip: &IpAddr) -> IpAddr {
    sybil_group(ip).unwrap_or(*ip)
}

/// Whether `ip`'s rows are counted against a quota at all
pub(crate) fn limited(ip: &IpAddr) -> bool {
    sybil_group(ip).is_some()
}

/// The hourly quota: a token bucket per host, holding an hour's worth and refilling over the hour
#[derive(Debug, Default)]
pub(crate) struct NewRows {
    hosts: HashMap<IpAddr, (f64, Instant)>,
}

impl NewRows {
    /// Whether `host` may add a row at `now`, `per_hour` being its quota; takes it if so
    pub(crate) fn take(&mut self, host: IpAddr, per_hour: u32, now: Instant) -> bool {
        let full = f64::from(per_hour);
        let refilled = |(tokens, at): (f64, Instant)| {
            (tokens + now.saturating_duration_since(at).as_secs_f64() * full / 3600.0).min(full)
        };
        if self.hosts.len() >= MAX_HOSTS && !self.hosts.contains_key(&host) {
            self.hosts.retain(|_, bucket| refilled(*bucket) < full);
            if self.hosts.len() >= MAX_HOSTS {
                return false;
            }
        }
        let bucket = self.hosts.entry(host).or_insert((full, now));
        let tokens = refilled(*bucket);
        if tokens < 1.0 {
            return false;
        }
        *bucket = (tokens - 1.0, now);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_host_adds_its_hours_worth_then_one_every_so_often() {
        let start = Instant::now();
        let mut quota = NewRows::default();
        let host: IpAddr = "8.8.8.8".parse().unwrap();
        assert_eq!((0..200).filter(|_| quota.take(host, 100, start)).count(), 100);
        assert!(
            quota.take("9.9.9.9".parse().unwrap(), 100, start),
            "others have their own"
        );
        assert!(!quota.take(host, 100, start + Duration::from_secs(35)));
        assert!(quota.take(host, 100, start + Duration::from_secs(37)), "one every 36 s");
        let later = start + Duration::from_secs(7200);
        assert_eq!((0..200).filter(|_| quota.take(host, 100, later)).count(), 100);
    }

    #[test]
    fn hosts_are_addresses_and_ipv6_64s() {
        let a: IpAddr = "2001:470:1:2::1".parse().unwrap();
        let b: IpAddr = "2001:470:1:2::2".parse().unwrap();
        assert_eq!(host_of(&a), host_of(&b));
        assert_eq!(
            host_of(&"8.8.8.8".parse().unwrap()),
            "8.8.8.8".parse::<IpAddr>().unwrap()
        );
        assert!(!limited(&"192.168.1.2".parse().unwrap()));
        assert_eq!(
            host_of(&"192.168.1.2".parse().unwrap()),
            "192.168.1.2".parse::<IpAddr>().unwrap()
        );
    }
}
