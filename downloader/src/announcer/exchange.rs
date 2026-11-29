//! BEP 28 (tracker exchange): which of a torrent's trackers its peers hear of, and what
//! becomes of the ones they tell us of. The messages themselves are `peer.rs`'s, the rounds
//! `torrent_swarm/tex.rs`'s.

use super::{Announcers, Listed, Protocol, TrackerState};
use sha1::{Digest, Sha1};
use tracing::info;
use url::Url;

/// How many trackers from peers a torrent announces to at a time.
const MAX_HELD: usize = 20;
/// How many it takes from peers for as long as it runs. Without it the ones that fail and are
/// dropped would keep making room, and a peer could have us announce to whoever it likes for
/// as long as it has URLs to name.
const MAX_TAKEN: usize = 100;
/// How many of a message's trackers are looked at.
pub(crate) const MAX_PER_MESSAGE: usize = 20;
const MAX_URL_LEN: usize = 256;
/// BEP 28 asks for fewer retries of a tracker a peer named: this many failed announces, with
/// none answered before, and it's dropped.
const TRIES: u32 = 2;

/// Whether a tracker is one to tell peers of, or to take from one. Only the plain shape
/// public trackers have, `/announce` on a host: a URL with anything more to it may carry a
/// passkey, which isn't ours to hand out, and taking such a URL from a peer would have us
/// send a request of its choosing to a host of its choosing.
pub(crate) fn exchangeable(url: &Url) -> bool {
    let plain = url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
        && url.as_str().len() <= MAX_URL_LEN;
    let path = match Protocol::of(url) {
        Ok(Protocol::Http) => url.path() == "/announce",
        // BEP 15 has no use for the path, and many are listed without one
        Ok(Protocol::Udp) => matches!(url.path(), "" | "/" | "/announce"),
        Err(_) => false,
    };
    plain && path
}

/// A tracker as a peer named it, if it's one to take.
pub(crate) fn named(text: &[u8]) -> Option<Url> {
    if text.len() > MAX_URL_LEN {
        return None;
    }
    let url = Url::parse(std::str::from_utf8(text).ok()?).ok()?;
    exchangeable(&url).then_some(url)
}

/// The handshake's `tr`: SHA-1 over the trackers, sorted and run together. `Url` has done the
/// normalising the BEP asks for (scheme and host in lower case), and an exchangeable URL's
/// path has no escapes to disagree over.
pub(crate) fn list_hash(sorted: &[String]) -> [u8; 20] {
    let mut hash = Sha1::new();
    for url in sorted {
        hash.update(url.as_bytes());
    }
    hash.finalize().into()
}

impl Announcers {
    /// BEP 28's verified trackers, sorted: those that have answered an announce since the
    /// torrent started, wherever they came from, and are `exchangeable`. None of a private
    /// torrent's (BEP 27).
    pub fn verified(&self) -> Vec<String> {
        if self.private {
            return vec![];
        }
        let board = self.board.borrow();
        let answered = |listed: &Listed| {
            board
                .iter()
                .any(|status| status.answered && listed.rows.iter().any(|row| row.key == status.key))
        };
        let mut verified: Vec<String> = self
            .trackers
            .iter()
            .filter(|listed| exchangeable(&listed.url) && answered(listed))
            .map(|listed| listed.url.to_string())
            .collect();
        verified.sort();
        verified
    }

    /// Trackers a peer told us of: announced to like the torrent's own from now on, on the
    /// board as from peers, but no part of the list `set_trackers` sets (so not kept in the
    /// resume file). Not for a private torrent, not past `MAX_HELD` and `MAX_TAKEN`, and not
    /// one that was dropped before or that the user took off the list.
    pub fn add_exchanged(&mut self, trackers: impl IntoIterator<Item = Url>) {
        if self.private {
            return;
        }
        let mut held = self.trackers.iter().filter(|listed| listed.from_peers).count();
        for url in trackers {
            if held >= MAX_HELD || self.taken >= MAX_TAKEN {
                break;
            }
            if !exchangeable(&url) || self.shunned.contains(&url) || self.trackers.iter().any(|l| l.url == url) {
                continue;
            }
            info!("a peer named the tracker {url}");
            held += 1;
            self.taken += 1;
            self.add(url, true);
        }
    }

    /// Drops the trackers from peers that never answered and have failed `TRIES` times, or
    /// said never to ask again (BEP 31), for good. That it said never is remembered: only
    /// the user's taking a tracker off the list forgets it.
    pub fn drop_dead_exchanged(&mut self) {
        let dead = {
            let board = self.board.borrow();
            let spent = |listed: &Listed| {
                board
                    .iter()
                    .filter(|status| listed.rows.iter().any(|row| row.key == status.key))
                    .all(|status| {
                        matches!(status.state, TrackerState::Refused(_)) || !status.answered && status.failures >= TRIES
                    })
            };
            let (dead, kept) = std::mem::take(&mut self.trackers)
                .into_iter()
                .partition(|listed| listed.from_peers && spent(listed));
            self.trackers = kept;
            dead
        };
        for listed in &dead {
            info!(
                "dropping the tracker {}, which a peer named and never worked",
                listed.url
            );
        }
        self.take_off(dead);
    }
}

#[cfg(test)]
mod test {
    use super::super::test::announcing;
    use super::super::{Announcing, TrackerStatus, spawn_announcers};
    use super::*;
    use tokio::sync::mpsc;

    fn url(text: &str) -> Url {
        Url::parse(text).unwrap()
    }

    fn listed(announcers: &Announcers) -> Vec<(String, bool)> {
        let mut rows: Vec<_> = announcers
            .board
            .borrow()
            .iter()
            .map(|status| (status.url.clone(), status.from_peers))
            .collect();
        rows.sort();
        rows
    }

    /// Books an announce's outcome for every row, the way an announcer would.
    fn book(announcers: &Announcers, tracker: &str, book: impl Fn(&mut TrackerStatus)) {
        announcers.board.send_modify(|rows| {
            rows.iter_mut()
                .filter(|status| status.tracker.as_deref() == Some(tracker))
                .for_each(&book)
        });
    }

    #[test]
    fn only_plain_announce_urls_are_exchanged() {
        for plain in [
            "http://tracker.example/announce",
            "https://tracker.example:8443/announce",
            "udp://tracker.example:6969",
            "udp://tracker.example:6969/announce",
        ] {
            assert!(named(plain.as_bytes()).is_some(), "{plain}");
        }
        let long = format!("http://{}.example/announce", "a".repeat(250));
        for other in [
            "http://tracker.example/announce?passkey=secret",
            "http://tracker.example/secret/announce",
            "http://tracker.example/announce.php",
            "http://user:secret@tracker.example/announce",
            "http://tracker.example/",
            "udp://tracker.example/announce",
            "wss://tracker.example/announce",
            "not a url",
            long.as_str(),
        ] {
            assert!(named(other.as_bytes()).is_none(), "{other}");
        }
        assert!(named(b"http://tracker.example/announce\xff").is_none());
    }

    #[test]
    fn the_list_hash_is_sha1_of_the_urls_run_together() {
        let list = ["http://a/announce".to_string(), "udp://b:1".to_string()];
        let whole: [u8; 20] = Sha1::digest(b"http://a/announceudp://b:1").into();
        assert_eq!(list_hash(&list), whole);
        assert_ne!(list_hash(&list), list_hash(&[]));
    }

    #[tokio::test]
    async fn verified_trackers_are_the_ones_that_answered() {
        let (events, _rx) = mpsc::channel(1);
        let own = "http://127.0.0.1:9/announce";
        let passkey = "http://127.0.0.1:9/secret/announce";
        let silent = "udp://127.0.0.1:9";
        let mut announcers = spawn_announcers(Announcing {
            trackers: vec![own.into(), passkey.into(), silent.into()],
            ..announcing(&events)
        });
        assert!(announcers.verified().is_empty(), "none has answered yet");

        announcers.add_exchanged([url("udp://127.0.0.1:9/announce")]);
        for answered in [own, passkey, "udp://127.0.0.1:9/announce"] {
            book(&announcers, answered, |status| status.answered = true);
        }
        assert_eq!(
            announcers.verified(),
            ["http://127.0.0.1:9/announce", "udp://127.0.0.1:9/announce"],
            "ours and a peer's alike, sorted; not the one with more to its URL"
        );
    }

    #[tokio::test]
    async fn a_private_torrent_exchanges_nothing() {
        let (events, _rx) = mpsc::channel(1);
        let own = "http://127.0.0.1:9/announce";
        let mut announcers = spawn_announcers(Announcing {
            trackers: vec![own.into()],
            private: true,
            ..announcing(&events)
        });
        book(&announcers, own, |status| status.answered = true);
        assert!(announcers.verified().is_empty());
        announcers.add_exchanged([url("udp://127.0.0.1:9")]);
        assert_eq!(listed(&announcers), [(own.to_string(), false)]);
    }

    #[tokio::test]
    async fn trackers_from_peers_are_apart_from_the_users_list() {
        let (events, _rx) = mpsc::channel(1);
        let own = "http://127.0.0.1:9/announce";
        let theirs = "udp://127.0.0.1:9";
        let mut announcers = spawn_announcers(Announcing {
            trackers: vec![own.into()],
            ..announcing(&events)
        });
        announcers.add_exchanged([url(theirs), url(own), url("http://127.0.0.1:9/secret/announce")]);
        assert_eq!(
            listed(&announcers),
            [(own.to_string(), false), (theirs.to_string(), true)]
        );

        // the user's list changing leaves it be
        let added = "udp://127.0.0.1:10";
        announcers.set_trackers(&[own.into(), added.into()]);
        assert_eq!(
            listed(&announcers),
            [
                (own.to_string(), false),
                (added.to_string(), false),
                (theirs.to_string(), true)
            ]
        );

        // the user adding it makes it theirs, and theirs to take off
        announcers.set_trackers(&[own.into(), theirs.into()]);
        assert_eq!(
            listed(&announcers),
            [(own.to_string(), false), (theirs.to_string(), false)]
        );
        announcers.set_trackers(&[own.into()]);
        assert_eq!(listed(&announcers), [(own.to_string(), false)]);

        // and what the user took off, no peer puts back
        announcers.add_exchanged([url(theirs), url(added)]);
        assert_eq!(listed(&announcers), [(own.to_string(), false)]);
    }

    #[tokio::test]
    async fn a_tracker_from_a_peer_that_never_works_is_dropped_for_good() {
        let (events, _rx) = mpsc::channel(1);
        let (dead, flaky) = ("udp://127.0.0.1:9", "udp://127.0.0.1:10");
        let mut announcers = spawn_announcers(announcing(&events));
        announcers.add_exchanged([url(dead), url(flaky)]);
        book(&announcers, dead, |status| status.failures = TRIES - 1);
        book(&announcers, flaky, |status| {
            status.answered = true;
            status.failures = TRIES;
        });
        announcers.drop_dead_exchanged();
        assert_eq!(
            listed(&announcers).len(),
            2,
            "one failure isn't enough, nor any number after an answer"
        );

        book(&announcers, dead, |status| status.failures = TRIES);
        announcers.drop_dead_exchanged();
        assert_eq!(listed(&announcers), [(flaky.to_string(), true)]);
        announcers.add_exchanged([url(dead)]);
        assert_eq!(listed(&announcers), [(flaky.to_string(), true)]);
    }

    /// BEP 31 holds for a tracker a peer named: once it has said never, no later announcers
    /// of the torrent ask it, whoever names it again.
    #[tokio::test]
    async fn a_tracker_from_a_peer_that_said_never_stays_refused() {
        let (events, _rx) = mpsc::channel(1);
        let never = url("udp://127.0.0.1:31");
        let torrent = announcing(&events);
        super::super::refuse(&never, torrent.info_hash, "not a tracker".into());
        let hash = torrent.info_hash;
        let mut announcers = spawn_announcers(torrent);
        announcers.add_exchanged([never.clone()]);
        announcers.drop_dead_exchanged();
        assert!(listed(&announcers).is_empty());
        assert!(super::super::refused(&never, hash).is_some());

        let mut later = spawn_announcers(announcing(&events));
        later.add_exchanged([never.clone()]);
        let refused = TrackerState::Refused("not a tracker".into());
        assert_eq!(
            later.board.borrow()[0].state,
            refused,
            "no announcer was started for it"
        );
    }

    #[tokio::test]
    async fn trackers_from_peers_are_bounded() {
        let (events, _rx) = mpsc::channel(1);
        let mut announcers = spawn_announcers(announcing(&events));
        let batch = |n: usize| (0..MAX_HELD + 5).map(move |i| url(&format!("udp://127.0.0.1:{}", 1000 + n * 100 + i)));
        announcers.add_exchanged(batch(0));
        assert_eq!(listed(&announcers).len(), MAX_HELD);

        // dead ones make room, but only so many are ever taken
        for round in 1..=MAX_TAKEN / MAX_HELD + 1 {
            announcers
                .board
                .send_modify(|rows| rows.iter_mut().for_each(|status| status.failures = TRIES));
            announcers.drop_dead_exchanged();
            assert!(listed(&announcers).is_empty());
            announcers.add_exchanged(batch(round));
        }
        assert!(listed(&announcers).is_empty());
        assert_eq!(announcers.taken, MAX_TAKEN);
    }
}
