//! A count of bytes held in memory that is one owner's and part of a client-wide total at
//! once, so a limit can be put on each.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// One owner's bytes, counted into the client's too. What is still counted when the owner
/// goes is taken off the client's.
pub(crate) struct Tally {
    own: AtomicUsize,
    all: Arc<AtomicUsize>,
}

impl Tally {
    /// Counting into `all`, the client's.
    pub(crate) fn new(all: Arc<AtomicUsize>) -> Self {
        Tally {
            own: AtomicUsize::new(0),
            all,
        }
    }

    pub(crate) fn add(&self, bytes: usize) {
        self.own.fetch_add(bytes, Ordering::Relaxed);
        self.all.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn sub(&self, bytes: usize) {
        self.own.fetch_sub(bytes, Ordering::Relaxed);
        self.all.fetch_sub(bytes, Ordering::Relaxed);
    }

    /// This owner's.
    pub(crate) fn own(&self) -> usize {
        self.own.load(Ordering::Relaxed)
    }

    /// Every owner's of the client.
    pub(crate) fn all(&self) -> usize {
        self.all.load(Ordering::Relaxed)
    }
}

impl Drop for Tally {
    fn drop(&mut self) {
        self.all.fetch_sub(self.own(), Ordering::Relaxed);
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn an_owner_that_goes_takes_its_count_off_the_total() {
        let all = Arc::new(AtomicUsize::new(0));
        let (a, b) = (Tally::new(all.clone()), Tally::new(all.clone()));
        a.add(10);
        b.add(5);
        a.sub(3);
        assert_eq!((a.own(), b.own(), a.all()), (7, 5, 12));
        drop(a);
        assert_eq!(b.all(), 5);
    }
}
