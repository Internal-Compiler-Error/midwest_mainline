//! A limit on how many of something are under way at once, where the limit may change while
//! some are: what a semaphore does for a fixed number.

use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;

pub(crate) struct Gate {
    inside: AtomicUsize,
    left: Notify,
}

/// A place inside a `Gate`, given back when dropped.
pub(crate) struct Pass<'a>(&'a Gate);

impl Gate {
    pub(crate) const fn new() -> Gate {
        Gate {
            inside: AtomicUsize::new(0),
            left: Notify::const_new(),
        }
    }

    /// A place inside, if fewer than `limit` are taken.
    pub(crate) fn try_enter(&self, limit: usize) -> Option<Pass<'_>> {
        self.inside
            .try_update(Ordering::AcqRel, Ordering::Acquire, |inside| {
                (inside < limit).then_some(inside + 1)
            })
            .ok()
            .map(|_| Pass(self))
    }

    /// Waits for a place inside. `limit` is asked each time one comes free, so a limit that
    /// was changed meanwhile is the one that counts.
    pub(crate) async fn enter(&self, limit: impl Fn() -> usize) -> Pass<'_> {
        loop {
            let mut left = std::pin::pin!(self.left.notified());
            // listening before looking, so a place that comes free in between isn't missed
            left.as_mut().enable();
            if let Some(pass) = self.try_enter(limit()) {
                // one leaving wakes one waiting; if the limit went up there's room for more
                if self.inside.load(Ordering::Acquire) < limit() {
                    self.left.notify_one();
                }
                return pass;
            }
            left.await;
        }
    }
}

impl Drop for Pass<'_> {
    fn drop(&mut self) {
        self.0.inside.fetch_sub(1, Ordering::AcqRel);
        self.0.left.notify_one();
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test]
    async fn no_more_than_the_limit_are_inside_and_a_place_given_back_is_taken() {
        let gate = Gate::new();
        let first = gate.try_enter(2).unwrap();
        let _second = gate.try_enter(2).unwrap();
        assert!(gate.try_enter(2).is_none());
        let waiting = gate.enter(|| 2);
        tokio::pin!(waiting);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut waiting)
                .await
                .is_err()
        );
        drop(first);
        tokio::time::timeout(Duration::from_secs(1), waiting).await.unwrap();
    }

    /// A limit raised while many wait lets them all in, though only one place came free.
    #[tokio::test]
    async fn a_raised_limit_lets_the_waiting_in() {
        static GATE: Gate = Gate::new();
        let limit = Arc::new(AtomicUsize::new(1));
        let held = GATE.try_enter(1).unwrap();
        let (entered, mut inside) = tokio::sync::mpsc::unbounded_channel();
        for _ in 0..3 {
            let (limit, entered) = (limit.clone(), entered.clone());
            tokio::spawn(async move {
                let pass = GATE.enter(|| limit.load(Ordering::Relaxed)).await;
                let _ = entered.send(());
                std::future::pending::<()>().await;
                drop(pass);
            });
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(inside.try_recv().is_err());
        limit.store(8, Ordering::Relaxed);
        drop(held);
        for _ in 0..3 {
            tokio::time::timeout(Duration::from_secs(1), inside.recv())
                .await
                .unwrap();
        }
    }

    /// A limit lowered below how many are inside lets nobody in until enough have left.
    #[tokio::test]
    async fn a_lowered_limit_holds_until_enough_have_left() {
        let gate = Gate::new();
        let a = gate.try_enter(2).unwrap();
        let b = gate.try_enter(2).unwrap();
        drop(a);
        assert!(gate.try_enter(1).is_none());
        drop(b);
        assert!(gate.try_enter(1).is_some());
    }
}
