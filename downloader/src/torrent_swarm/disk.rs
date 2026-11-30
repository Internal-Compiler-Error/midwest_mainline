//! Writing blocks as they arrive and checking a piece from disk once it's all there.
//!
//! Writes run on the blocking pool, as many at once as there are, since each knows its place
//! in the files. Two things about their timing matter, because a piece that fails its hash
//! convicts the peer that sent it (`piece_failed`), and it mustn't be for something we did:
//!
//! - A piece is read back only after every write of its blocks. Each piece counts the writes
//!   it has under way (`PieceWrites`), and its check starts when the count runs out.
//! - No place in a piece is written twice with a check between the two still to come. Within
//!   one download of a piece a block is taken once (`InFlight::store`); a piece given up
//!   part-way keeps what it has for whoever takes it next (`InFlightPieces::park`); and a
//!   piece is only downloaded afresh after a check, which is to say after all its writes.

use super::SwarmEvent;
use crate::storage::TorrentStorage;
use bytes::Bytes;
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;

/// Blocks of one piece that follow one another, to be written in one go.
#[derive(Debug, PartialEq)]
pub(super) struct Run {
    /// where in the piece the first block starts
    pub(super) begin: u32,
    pub(super) blocks: Vec<Bytes>,
}

impl Run {
    pub(super) fn len(&self) -> usize {
        self.blocks.iter().map(Bytes::len).sum()
    }
}

/// What a piece's check waits for: the writes of its blocks still under way, and the piece
/// itself for as long as blocks are still to come. Whoever takes the count to nothing, the
/// swarm handing the piece over or the last write finishing, starts the check; the count
/// can't come back from there, since a piece handed over has no more blocks to write.
pub(super) struct PieceWrites {
    /// writes under way, and one for the piece until it's handed over to be checked
    waiting_for: AtomicUsize,
    /// who to say the outcome to, set before the piece gives up its count
    check: OnceLock<Check>,
    /// why a write of its blocks failed, if one did
    failed: OnceLock<String>,
}

struct Check {
    senders: BTreeSet<SocketAddr>,
    span: tracing::Span,
}

impl PieceWrites {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(PieceWrites {
            waiting_for: AtomicUsize::new(1),
            check: OnceLock::new(),
            failed: OnceLock::new(),
        })
    }

    fn one_more(&self) {
        self.waiting_for.fetch_add(1, Ordering::Relaxed);
    }

    /// One fewer; true if that was the last.
    fn one_fewer(&self) -> bool {
        self.waiting_for.fetch_sub(1, Ordering::AcqRel) == 1
    }
}

/// Bytes of blocks that have arrived and aren't written yet: one torrent's, counted into the
/// client's too. What is still counted when the torrent goes is taken off the client's.
pub(super) struct Unwritten {
    own: AtomicUsize,
    all: Arc<AtomicUsize>,
}

impl Unwritten {
    /// Counting into `all`, the client's.
    pub(super) fn new(all: Arc<AtomicUsize>) -> Self {
        Unwritten {
            own: AtomicUsize::new(0),
            all,
        }
    }

    pub(super) fn add(&self, bytes: usize) {
        self.own.fetch_add(bytes, Ordering::Relaxed);
        self.all.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(super) fn sub(&self, bytes: usize) {
        self.own.fetch_sub(bytes, Ordering::Relaxed);
        self.all.fetch_sub(bytes, Ordering::Relaxed);
    }

    /// This torrent's.
    pub(super) fn own(&self) -> usize {
        self.own.load(Ordering::Relaxed)
    }

    /// Every torrent's of the client.
    pub(super) fn all(&self) -> usize {
        self.all.load(Ordering::Relaxed)
    }
}

impl Drop for Unwritten {
    fn drop(&mut self) {
        self.all.fetch_sub(self.own(), Ordering::Relaxed);
    }
}

/// A swarm's way to its files for what it downloads.
#[derive(Clone)]
pub(super) struct Disk {
    pub(super) storage: Arc<TorrentStorage>,
    pub(super) events: mpsc::WeakSender<SwarmEvent>,
    /// the swarm adds a block's bytes as it takes it, `write` takes them off
    pub(super) unwritten: Arc<Unwritten>,
}

impl Disk {
    /// Writes `runs` of `piece`'s blocks where they belong, off this thread.
    pub(super) fn write(&self, piece: u32, writes: &Arc<PieceWrites>, runs: Vec<Run>) {
        if runs.is_empty() {
            return;
        }
        let bytes: usize = runs.iter().map(Run::len).sum();
        writes.one_more();
        let (disk, writes) = (self.clone(), writes.clone());
        tokio::task::spawn_blocking(move || {
            let written = runs
                .iter()
                .try_for_each(|run| disk.storage.write_at(piece, run.begin, &run.blocks));
            drop(runs);
            disk.unwritten.sub(bytes);
            if let Err(e) = written {
                let error = format!("{e:#}");
                if writes.failed.set(error.clone()).is_ok()
                    && let Some(events) = disk.events.upgrade()
                {
                    let _ = events.blocking_send(SwarmEvent::WriteFailed(error));
                }
            }
            if writes.one_fewer() {
                disk.check(piece, &writes);
            }
        });
    }

    /// Every block of `piece` has been handed to `write`: it's read back and hashed once
    /// they're all written, and the swarm hears the outcome as a `PieceDone`.
    pub(super) fn finish(
        &self,
        piece: u32,
        writes: Arc<PieceWrites>,
        senders: BTreeSet<SocketAddr>,
        span: tracing::Span,
    ) {
        let _ = writes.check.set(Check { senders, span });
        if writes.one_fewer() {
            let disk = self.clone();
            tokio::task::spawn_blocking(move || disk.check(piece, &writes));
        }
    }

    /// Blocking: reads the piece and hashes it.
    fn check(&self, piece: u32, writes: &PieceWrites) {
        // the way back to the swarm is taken once there's something to say, and not held
        // through the hashing: held, it keeps the swarm's inbox open, and with a piece always
        // being hashed somewhere a swarm whose handles have all gone would never see it close
        let Some(check) = writes.check.get().filter(|_| self.events.strong_count() > 0) else {
            return;
        };
        let outcome = match writes.failed.get() {
            // it would fail its hash, and no peer's to blame
            Some(error) => Err(error.clone()),
            None => tracing::info_span!(parent: &check.span, "piece.check", piece)
                .in_scope(|| self.storage.check_piece(piece).map_err(|e| format!("{e:#}"))),
        };
        check.span.record(
            "outcome",
            match &outcome {
                Ok(true) => "verified".to_string(),
                Ok(false) => "hash mismatch".to_string(),
                Err(e) => format!("failed: {e}"),
            },
        );
        if let Some(events) = self.events.upgrade() {
            let _ = events.blocking_send(SwarmEvent::PieceDone {
                piece,
                senders: check.senders.clone(),
                outcome,
            });
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    /// The check starts with whoever is last, a write or the piece being handed over, and
    /// only once.
    #[test]
    fn the_last_to_finish_starts_the_check() {
        let writes = PieceWrites::new();
        writes.one_more();
        writes.one_more();
        assert!(!writes.one_fewer(), "a write done, another under way");
        assert!(!writes.one_fewer(), "both done, blocks still to come");
        assert!(writes.one_fewer(), "handed over with nothing under way");

        let writes = PieceWrites::new();
        writes.one_more();
        assert!(!writes.one_fewer(), "handed over, a write under way");
        assert!(writes.one_fewer(), "that write");
    }
}
