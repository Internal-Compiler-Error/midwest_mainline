//! A swarm's writes and piece checks, in the order the swarm asked for them.
//!
//! Blocks are written to their place in the files as they arrive, and a piece is checked by
//! reading it back once its last block is in. One queue carries both, and one job is taken
//! off it at a time, which is what makes that sound: a piece's check comes after every write
//! of its blocks, and blocks left queued by a download of a piece that was given up land
//! before those of the download that follows. A write landing out of turn would fail the
//! piece's hash, and a failed hash convicts the peer that sent it (`piece_failed`).

use super::SwarmEvent;
use crate::storage::TorrentStorage;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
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

pub(super) enum DiskJob {
    Write {
        piece: u32,
        runs: Vec<Run>,
    },
    /// every block of the piece has been handed over: read it back and hash it
    Check {
        piece: u32,
        senders: BTreeSet<SocketAddr>,
        span: tracing::Span,
    },
}

/// Works through `jobs` until the swarm is gone. `unwritten` is the bytes of the writes still
/// queued, which the swarm added when it queued them.
pub(super) async fn work(
    mut jobs: mpsc::UnboundedReceiver<DiskJob>,
    storage: Arc<TorrentStorage>,
    events: mpsc::WeakSender<SwarmEvent>,
    unwritten: Arc<AtomicUsize>,
) {
    // pieces a write failed for: checking them would find a bad hash that no peer sent
    let mut failed: BTreeMap<u32, String> = BTreeMap::new();
    while let Some(job) = jobs.recv().await {
        match job {
            DiskJob::Write { piece, runs } => {
                let bytes: usize = runs.iter().map(Run::len).sum();
                let storage = storage.clone();
                let written = tokio::task::spawn_blocking(move || {
                    runs.iter()
                        .try_for_each(|run| storage.write_at(piece, run.begin, &run.blocks))
                })
                .await;
                unwritten.fetch_sub(bytes, Ordering::Relaxed);
                let error = match written {
                    Ok(Ok(())) => continue,
                    Ok(Err(e)) => format!("{e:#}"),
                    Err(e) => e.to_string(),
                };
                if failed.insert(piece, error.clone()).is_none()
                    && let Some(events) = events.upgrade()
                {
                    let _ = events.send(SwarmEvent::WriteFailed(error)).await;
                }
            }
            DiskJob::Check { piece, senders, span } => {
                let Some(events) = events.upgrade() else {
                    return;
                };
                if let Some(error) = failed.remove(&piece) {
                    span.record("outcome", format!("write failed: {error}"));
                    let outcome = Err(error);
                    let _ = events
                        .send(SwarmEvent::PieceDone {
                            piece,
                            senders,
                            outcome,
                        })
                        .await;
                    continue;
                }
                let storage = storage.clone();
                // hashing runs beside the queue: the piece's blocks are all written by now
                tokio::task::spawn_blocking(move || {
                    let outcome = tracing::info_span!(parent: &span, "piece.check", piece)
                        .in_scope(|| storage.check_piece(piece).map_err(|e| format!("{e:#}")));
                    span.record(
                        "outcome",
                        match &outcome {
                            Ok(true) => "verified".to_string(),
                            Ok(false) => "hash mismatch".to_string(),
                            Err(e) => format!("read failed: {e}"),
                        },
                    );
                    let _ = events.blocking_send(SwarmEvent::PieceDone {
                        piece,
                        senders,
                        outcome,
                    });
                });
            }
        }
    }
}
