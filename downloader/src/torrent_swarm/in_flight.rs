//! The pieces being downloaded: each one's buffer, which blocks are in and from whom, and how
//! far each claimant (a peer or a web seed) has got in requesting the rest.

use super::disk::{PieceWrites, Run};
use crate::protocol::BLOCK_SIZE;
use crate::torrent::Torrent;
use crate::wire::{BlockRef, Piece};
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// One claimant's share of an in-flight piece: where it is in requesting the blocks.
struct Claim {
    /// index of the next block to request
    cursor: usize,
    /// walk the piece from the end: the second peer racing for a piece goes the other way,
    /// so the two meet in the middle and the bytes fetched twice are roughly halved
    reverse: bool,
    /// blocks the claimant rejected, to ask for again before moving on
    retry: Vec<usize>,
    /// how many of this piece's requests it has rejected
    rejects: u8,
    /// blocks still to request: not in yet, and in `retry` or ahead of `cursor`
    unrequested: usize,
}

impl Claim {
    fn from(cursor: usize, reverse: bool, unrequested: usize) -> Self {
        Claim {
            cursor,
            reverse,
            retry: Vec::new(),
            rejects: 0,
            unrequested,
        }
    }

    /// Whether the cursor has still to reach `block`, of a piece of `blocks`.
    fn ahead(&self, block: usize, blocks: usize) -> bool {
        if self.cursor >= blocks {
            false
        } else if self.reverse {
            block <= self.cursor
        } else {
            block >= self.cursor
        }
    }
}

/// What becomes of a claim when its claimant rejects one of its requests.
#[derive(Debug, PartialEq)]
pub(super) enum Rejected {
    /// the block will be asked for again
    Retry,
    /// it rejected too often; the claim should go
    GiveUp,
}

/// Who "delivered" a block of padding (BEP 47): nobody, it's zeros from the start.
const PADDING: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(std::net::Ipv4Addr::UNSPECIFIED, 0));

/// A piece we're in the middle of downloading. Normally one peer holds it; in endgame
/// (see `schedule`) several race for it, and each block records who delivered it so a
/// failed hash can still convict a lone sender.
pub(super) struct InFlight {
    /// The blocks that have arrived and aren't handed over to be written yet, each as it came
    /// off its connection: nothing is copied into place, and a piece holds no more of itself
    /// in memory than this (see `take_unwritten`).
    blocks: Vec<Option<Bytes>>,
    /// how many of `blocks` there are
    unwritten: usize,
    /// when the first of them came
    waiting_since: Option<Instant>,
    /// the writes of its blocks under way, which its check waits for
    pub(super) writes: Arc<PieceWrites>,
    /// the piece's length
    size: usize,
    /// where the piece ends as peers see it (`Torrent::wire_piece_len`); a request never runs
    /// past it
    wire_len: usize,
    /// per block, the claimant it arrived from
    received: Vec<Option<SocketAddr>>,
    /// the blocks of `received` still to come
    left: usize,
    claims: BTreeMap<SocketAddr, Claim>,
    /// from assignment to verification, for the traces
    pub(super) span: tracing::Span,
}

/// What became of a block handed to `InFlight::store`.
#[derive(Debug, PartialEq)]
pub(super) enum Stored {
    /// it's in; this many blocks are still to come
    Added { blocks_left: usize },
    /// someone else's copy came first
    Duplicate,
    /// it covers padding, which is in from the start (a web seed's run doesn't skip it)
    Padding,
    /// it doesn't fit a block of the piece
    Malformed,
}

impl InFlight {
    /// `piece`, claimed by `claimant` to request front to back; `shown_as` names the claimant in
    /// the traces. Blocks that are nothing but padding are in already: they're zeros, so there's
    /// nothing to request.
    pub(super) fn new(torrent: &Torrent, piece: u32, claimant: SocketAddr, shown_as: impl Display) -> Self {
        let size = torrent.nth_piece_size(piece).expect("piece index in range");
        let mut received = vec![None; size.div_ceil(BLOCK_SIZE)];
        for pad in torrent.padding_in_piece(piece) {
            let first = pad.start.div_ceil(BLOCK_SIZE);
            let end = if pad.end == size {
                received.len()
            } else {
                pad.end / BLOCK_SIZE
            };
            // a stretch of padding inside a single block has first > end, and covers nothing
            for slot in received.iter_mut().take(end).skip(first) {
                *slot = Some(PADDING);
            }
        }
        let left = received.iter().filter(|r| r.is_none()).count();
        Self {
            blocks: vec![None; received.len()],
            unwritten: 0,
            waiting_since: None,
            writes: PieceWrites::new(),
            size,
            wire_len: torrent.wire_piece_len(piece).expect("piece index in range"),
            received,
            left,
            claims: BTreeMap::from([(claimant, Claim::from(0, false, left))]),
            span: tracing::info_span!(
                "piece",
                info_hash = %torrent.info_hash,
                piece,
                size,
                peer = %shown_as,
                racers = 1,
                outcome = tracing::field::Empty,
            ),
        }
    }

    pub(super) fn racers(&self) -> usize {
        self.claims.len()
    }

    pub(super) fn claimed_by(&self, claimant: SocketAddr) -> bool {
        self.claims.contains_key(&claimant)
    }

    pub(super) fn claimants(&self) -> impl Iterator<Item = SocketAddr> + '_ {
        self.claims.keys().copied()
    }

    /// Torrent-relative bytes from the first block not in yet to the end of the last one.
    pub(super) fn missing_span(&self, piece_offset: u64) -> Option<(u64, u64)> {
        let first = self.received.iter().position(Option::is_none)?;
        let last = self.received.iter().rposition(Option::is_none)?;
        let end = ((last + 1) * BLOCK_SIZE).min(self.size);
        Some((piece_offset + (first * BLOCK_SIZE) as u64, piece_offset + end as u64))
    }

    fn request(&self, piece: u32, block: usize) -> BlockRef {
        let begin = block * BLOCK_SIZE;
        BlockRef {
            index: piece,
            begin: begin as u32,
            length: self.wire_len.saturating_sub(begin).min(BLOCK_SIZE) as u32,
        }
    }

    /// The next block `claimant` should ask for: the first one past its cursor that hasn't
    /// arrived from anyone yet.
    fn next_request(&mut self, piece: u32, claimant: SocketAddr) -> Option<BlockRef> {
        let claim = self.claims.get_mut(&claimant)?;
        while let Some(block) = claim.retry.pop() {
            if self.received[block].is_none() {
                claim.unrequested -= 1;
                return Some(self.request(piece, block));
            }
        }
        loop {
            let block = claim.cursor;
            if block >= self.received.len() {
                return None;
            }
            claim.cursor = if claim.reverse {
                block.wrapping_sub(1)
            } else {
                block + 1
            };
            if self.received[block].is_none() {
                claim.unrequested -= 1;
                return Some(self.request(piece, block));
            }
        }
    }

    /// Blocks `claimant` has still to request.
    pub(super) fn unrequested_blocks(&self, claimant: SocketAddr) -> usize {
        self.claims.get(&claimant).map_or(0, |claim| claim.unrequested)
    }

    /// `unrequested_blocks` the long way, to check the counter against.
    #[cfg(test)]
    fn recount(&self, claimant: SocketAddr) -> usize {
        let Some(claim) = self.claims.get(&claimant) else {
            return 0;
        };
        let retries = claim.retry.iter().filter(|&&b| self.received[b].is_none()).count();
        if claim.cursor >= self.received.len() {
            return retries;
        }
        let ahead = if claim.reverse {
            &self.received[..=claim.cursor]
        } else {
            &self.received[claim.cursor..]
        };
        retries + ahead.iter().filter(|r| r.is_none()).count()
    }

    /// `claimant` rejected its request for the block at `begin`. After `most` rejects of this
    /// piece's requests it gives the piece up: the first few are usually a full request queue,
    /// not a refusal.
    fn rejected(&mut self, claimant: SocketAddr, begin: u32, most: usize) -> Rejected {
        let Some(claim) = self.claims.get_mut(&claimant) else {
            return Rejected::GiveUp;
        };
        claim.rejects = claim.rejects.saturating_add(1);
        if claim.rejects as usize >= most {
            return Rejected::GiveUp;
        }
        let block = begin as usize / BLOCK_SIZE;
        // a block the cursor has yet to reach will be asked for anyway
        if block < self.received.len()
            && self.received[block].is_none()
            && !claim.ahead(block, self.received.len())
            && !claim.retry.contains(&block)
        {
            claim.retry.push(block);
            claim.unrequested += 1;
        }
        Rejected::Retry
    }

    pub(super) fn blocks_left(&self) -> usize {
        self.left
    }

    /// Puts a block from `from` in its place. Its length is the sender's word, so it's checked
    /// before anything is copied.
    pub(super) fn store(&mut self, from: SocketAddr, block: &Piece) -> Stored {
        let begin = block.begin as usize;
        let n = begin / BLOCK_SIZE;
        if !begin.is_multiple_of(BLOCK_SIZE) || n >= self.received.len() {
            return Stored::Malformed;
        }
        let len = self.block_len(n);
        if block.data.len() > len {
            return Stored::Malformed;
        }
        let slot = &mut self.received[n];
        match *slot {
            Some(PADDING) => return Stored::Padding,
            Some(_) => return Stored::Duplicate,
            None => *slot = Some(from),
        }
        self.left -= 1;
        let blocks = self.received.len();
        for claim in self.claims.values_mut() {
            if claim.ahead(n, blocks) || claim.retry.contains(&n) {
                claim.unrequested -= 1;
            }
        }
        self.blocks[n] = Some(block.data.clone());
        self.unwritten += 1;
        self.waiting_since.get_or_insert_with(Instant::now);
        Stored::Added { blocks_left: self.left }
    }

    /// How long block `n` is: a whole one, but for the piece's last.
    fn block_len(&self, n: usize) -> usize {
        (self.size - n * BLOCK_SIZE).min(BLOCK_SIZE)
    }

    pub(super) fn unwritten(&self) -> usize {
        self.unwritten
    }

    /// The blocks that arrived since the last call, as runs of blocks that follow one another,
    /// for writing; they're the disk's from here. A block short of its place ends its run:
    /// what follows it isn't where its bytes end.
    pub(super) fn take_unwritten(&mut self) -> Vec<Run> {
        let mut runs: Vec<Run> = vec![];
        let mut open = false;
        for (n, slot) in self.blocks.iter_mut().enumerate() {
            let Some(block) = slot.take() else {
                open = false;
                continue;
            };
            let whole = block.len() == BLOCK_SIZE;
            if open {
                runs.last_mut().expect("a run is open").blocks.push(block);
            } else {
                runs.push(Run {
                    begin: (n * BLOCK_SIZE) as u32,
                    blocks: vec![block],
                });
            }
            open = whole;
        }
        self.unwritten = 0;
        self.waiting_since = None;
        runs
    }

    /// Everyone who delivered a block of it.
    pub(super) fn senders(&self) -> BTreeSet<SocketAddr> {
        self.received
            .iter()
            .flatten()
            .copied()
            .filter(|&a| a != PADDING)
            .collect()
    }
}

/// Every in-flight piece, and per claimant the pieces it has a claim on (the inverse of each
/// piece's claims, so a peer's pieces are found without scanning everything in flight, once
/// per block) with their unrequested blocks summed, which the scheduler asks after per block.
/// Claims change only through here, which keeps the two in step.
#[derive(Default)]
pub(super) struct InFlightPieces {
    pieces: BTreeMap<u32, InFlight>,
    holdings: BTreeMap<SocketAddr, Holding>,
    /// Pieces given up part-way, kept for whoever takes them next (`resume`): their blocks
    /// are on disk, so only the rest has to be fetched, and no block is written a second time
    /// while a write of the first may still be under way.
    ///
    /// TODO(MID-25): these and the pieces in flight are gone at a restart, though their blocks
    /// are on disk; the resume file would have to say which.
    parked: BTreeMap<u32, InFlight>,
}

#[derive(Default)]
struct Holding {
    pieces: BTreeSet<u32>,
    /// the sum of `Claim::unrequested` over `pieces`
    unrequested: usize,
}

impl InFlightPieces {
    pub(super) fn len(&self) -> usize {
        self.pieces.len()
    }

    pub(super) fn contains(&self, piece: u32) -> bool {
        self.pieces.contains_key(&piece)
    }

    pub(super) fn get(&self, piece: u32) -> Option<&InFlight> {
        self.pieces.get(&piece)
    }

    /// `InFlight::take_unwritten` of `piece`, if it has as many blocks waiting as `at_least`,
    /// with what counts its writes.
    pub(super) fn take_unwritten(&mut self, piece: u32, at_least: usize) -> Option<(Arc<PieceWrites>, Vec<Run>)> {
        let f = self.pieces.get_mut(&piece)?;
        (f.unwritten() >= at_least.max(1)).then(|| (f.writes.clone(), f.take_unwritten()))
    }

    /// `InFlight::take_unwritten` of every piece whose blocks have waited `wait` or longer.
    pub(super) fn take_waited(&mut self, wait: Duration) -> Vec<(u32, Arc<PieceWrites>, Vec<Run>)> {
        let waited = |f: &&mut InFlight| f.waiting_since.is_some_and(|since| since.elapsed() >= wait);
        let pieces = self.pieces.iter_mut().map(|(&piece, f)| (piece, f));
        pieces
            .filter(|(_, f)| waited(f))
            .map(|(piece, f)| (piece, f.writes.clone(), f.take_unwritten()))
            .collect()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (u32, &InFlight)> {
        self.pieces.iter().map(|(&piece, f)| (piece, f))
    }

    fn hold(&mut self, claimant: SocketAddr, piece: u32, unrequested: usize) {
        let holding = self.holdings.entry(claimant).or_default();
        holding.pieces.insert(piece);
        holding.unrequested += unrequested;
    }

    fn unhold(&mut self, claimant: SocketAddr, piece: u32, unrequested: usize) {
        if let Some(holding) = self.holdings.get_mut(&claimant) {
            holding.pieces.remove(&piece);
            holding.unrequested -= unrequested;
            if holding.pieces.is_empty() {
                self.holdings.remove(&claimant);
            }
        }
    }

    pub(super) fn start(&mut self, piece: u32, in_flight: InFlight) {
        let claims: Vec<_> = in_flight.claims.iter().map(|(&a, c)| (a, c.unrequested)).collect();
        for (claimant, unrequested) in claims {
            self.hold(claimant, piece, unrequested);
        }
        self.pieces.insert(piece, in_flight);
    }

    /// Keeps `f`, a piece its last claimant has left (see `release`), for `resume`.
    pub(super) fn park(&mut self, piece: u32, f: InFlight) {
        self.parked.insert(piece, f);
    }

    /// Takes up `piece` where it was left, if it was parked, with `claimant` to request what's
    /// still missing.
    pub(super) fn resume(&mut self, piece: u32, claimant: SocketAddr) -> bool {
        let Some(mut f) = self.parked.remove(&piece) else {
            return false;
        };
        tracing::debug!(parent: &f.span, peer = %claimant, left = f.left, "taken up again");
        f.claims.insert(claimant, Claim::from(0, false, f.left));
        self.start(piece, f);
        true
    }

    /// An endgame racer joins `piece`, walking it the other way from the last one to join.
    pub(super) fn add_racer(&mut self, piece: u32, racer: SocketAddr) {
        let f = self.pieces.get_mut(&piece).expect("racing a piece in flight");
        let reverse = f.claims.len() % 2 == 1;
        let cursor = if reverse { f.received.len() - 1 } else { 0 };
        let unrequested = f.left;
        f.claims.insert(racer, Claim::from(cursor, reverse, unrequested));
        f.span.record("racers", f.claims.len());
        tracing::debug!(parent: &f.span, peer = %racer, "racer joined");
        self.hold(racer, piece, unrequested);
    }

    /// A claim on every block of `piece` not in yet, all requested at once: a web seed's.
    pub(super) fn claim_rest(&mut self, piece: u32, claimant: SocketAddr) {
        let f = self.pieces.get_mut(&piece).expect("claiming a piece in flight");
        let cursor = f.received.len();
        f.claims.insert(claimant, Claim::from(cursor, false, 0));
        f.span.record("racers", f.claims.len());
        self.hold(claimant, piece, 0);
    }

    pub(super) fn holds(&self, claimant: SocketAddr, piece: u32) -> bool {
        self.holdings
            .get(&claimant)
            .is_some_and(|held| held.pieces.contains(&piece))
    }

    pub(super) fn held_by(&self, claimant: SocketAddr) -> Vec<u32> {
        self.holdings
            .get(&claimant)
            .map(|held| held.pieces.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Blocks `claimant` has still to request, across its pieces.
    pub(super) fn backlog(&self, claimant: SocketAddr) -> usize {
        self.holdings.get(&claimant).map_or(0, |held| held.unrequested)
    }

    /// The next block `claimant` should ask for, from the first of its pieces that has one.
    pub(super) fn next_request(&mut self, claimant: SocketAddr) -> Option<BlockRef> {
        let held = self.holdings.get_mut(&claimant)?;
        let pieces = &mut self.pieces;
        let req = held
            .pieces
            .iter()
            .find_map(|&piece| pieces.get_mut(&piece)?.next_request(piece, claimant))?;
        held.unrequested -= 1;
        Some(req)
    }

    /// Puts a block from `from` into its piece (see `InFlight::store`); `None` if the piece
    /// isn't in flight. With it in, the other claimants have one block fewer to request.
    pub(super) fn store(&mut self, from: SocketAddr, block: &Piece) -> Option<Stored> {
        let f = self.pieces.get_mut(&block.index)?;
        let before: Vec<usize> = f.claims.values().map(|c| c.unrequested).collect();
        let stored = f.store(from, block);
        for ((claimant, claim), was) in f.claims.iter().zip(before) {
            if let Some(holding) = self.holdings.get_mut(claimant) {
                holding.unrequested -= was - claim.unrequested;
            }
        }
        Some(stored)
    }

    /// `claimant` rejected `request`: the block is asked for again later, unless it has
    /// rejected this piece too often, when the claim should be released.
    pub(super) fn rejected(&mut self, claimant: SocketAddr, request: BlockRef, most: usize) -> Rejected {
        let Some(f) = self.pieces.get_mut(&request.index) else {
            return Rejected::GiveUp;
        };
        let was = f.unrequested_blocks(claimant);
        let rejected = f.rejected(claimant, request.begin, most);
        if let Some(holding) = self.holdings.get_mut(&claimant) {
            holding.unrequested += f.unrequested_blocks(claimant) - was;
        }
        rejected
    }

    /// Takes `claimant` off `piece`. A piece left with no claimant isn't in flight any more,
    /// and is returned.
    pub(super) fn release(&mut self, piece: u32, claimant: SocketAddr) -> Option<InFlight> {
        let Some(f) = self.pieces.get_mut(&piece) else {
            self.unhold(claimant, piece, 0);
            return None;
        };
        let unrequested = f.claims.remove(&claimant).map_or(0, |c| c.unrequested);
        tracing::debug!(parent: &f.span, peer = %claimant, "claim released");
        let abandoned = f.claims.is_empty();
        if abandoned {
            f.span.record("outcome", "released");
        }
        self.unhold(claimant, piece, unrequested);
        if abandoned { self.pieces.remove(&piece) } else { None }
    }

    /// `piece` is complete: it leaves, and so do its claims.
    pub(super) fn finish(&mut self, piece: u32) -> Option<InFlight> {
        let f = self.pieces.remove(&piece)?;
        for (&claimant, claim) in &f.claims {
            self.unhold(claimant, piece, claim.unrequested);
        }
        Some(f)
    }

    /// Everything in flight, which is in flight no more.
    pub(super) fn take_all(&mut self) -> BTreeMap<u32, InFlight> {
        self.holdings.clear();
        self.parked.clear();
        std::mem::take(&mut self.pieces)
    }

    /// Checks every counter against a recount.
    #[cfg(test)]
    fn assert_counts(&self) {
        for (claimant, held) in &self.holdings {
            let mut sum = 0;
            for piece in &held.pieces {
                let f = &self.pieces[piece];
                assert_eq!(
                    f.unrequested_blocks(*claimant),
                    f.recount(*claimant),
                    "{claimant} on {piece}"
                );
                sum += f.recount(*claimant);
            }
            assert_eq!(held.unrequested, sum, "{claimant}'s backlog");
        }
    }
}

#[cfg(test)]
mod test {
    use super::super::test_support::{PIECE, single_file_torrent};
    use super::*;

    fn piece_block(begin: usize, data: Vec<u8>) -> Piece {
        Piece {
            index: 0,
            begin: begin as u32,
            data: data.into(),
        }
    }

    /// Blocks are handed over for writing once, as runs of neighbours whatever order they
    /// arrived in; one that's too long for its place, or past the piece's end, is refused,
    /// and a short one ends its run.
    #[test]
    fn arrived_blocks_are_handed_over_once_as_runs() {
        let torrent = single_file_torrent();
        let peer = addr(1);
        let mut piece = InFlight::new(&torrent, 0, peer, peer);
        let last = PIECE - 2 * BLOCK_SIZE;
        assert_eq!(
            piece.store(peer, &piece_block(0, vec![1; BLOCK_SIZE + 1])),
            Stored::Malformed
        );
        assert_eq!(
            piece.store(peer, &piece_block(3 * BLOCK_SIZE, vec![1; 1])),
            Stored::Malformed
        );
        assert_eq!(
            piece.store(peer, &piece_block(2 * BLOCK_SIZE, vec![3; last])),
            Stored::Added { blocks_left: 2 }
        );
        assert_eq!(
            piece.store(peer, &piece_block(0, vec![1; BLOCK_SIZE])),
            Stored::Added { blocks_left: 1 }
        );
        assert_eq!(piece.unwritten(), 2);
        let run = |begin: usize, blocks: &[Vec<u8>]| Run {
            begin: begin as u32,
            blocks: blocks.iter().cloned().map(Bytes::from).collect(),
        };
        assert_eq!(
            piece.take_unwritten(),
            [run(0, &[vec![1; BLOCK_SIZE]]), run(2 * BLOCK_SIZE, &[vec![3; last]])]
        );
        assert_eq!(piece.unwritten(), 0);
        assert_eq!(
            piece.store(peer, &piece_block(0, vec![9; BLOCK_SIZE])),
            Stored::Duplicate
        );
        assert_eq!(
            piece.store(peer, &piece_block(BLOCK_SIZE, vec![2; BLOCK_SIZE])),
            Stored::Added { blocks_left: 0 }
        );
        assert_eq!(piece.take_unwritten(), [run(BLOCK_SIZE, &[vec![2; BLOCK_SIZE]])]);
        assert!(piece.take_unwritten().is_empty());

        // neighbours make one run; a short block is the last of its run
        let mut piece = InFlight::new(&torrent, 1, peer, peer);
        piece.store(peer, &piece_block(0, vec![1; 100]));
        piece.store(peer, &piece_block(BLOCK_SIZE, vec![2; BLOCK_SIZE]));
        piece.store(peer, &piece_block(2 * BLOCK_SIZE, vec![3; last]));
        assert_eq!(
            piece.take_unwritten(),
            [
                run(0, &[vec![1; 100]]),
                run(BLOCK_SIZE, &[vec![2; BLOCK_SIZE], vec![3; last]])
            ]
        );
    }

    fn addr(n: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, n], 6881))
    }

    fn block(piece: u32, begin: usize, len: usize) -> Piece {
        Piece {
            index: piece,
            begin: begin as u32,
            data: vec![7; len].into(),
        }
    }

    #[test]
    fn racers_walk_a_piece_from_opposite_ends_and_skip_what_is_in() {
        let torrent = single_file_torrent();
        let mut pieces = InFlightPieces::default();
        pieces.start(0, InFlight::new(&torrent, 0, addr(1), addr(1)));
        pieces.add_racer(0, addr(2));
        let begins = |pieces: &mut InFlightPieces, who| {
            std::iter::from_fn(|| pieces.next_request(who))
                .map(|r| r.begin as usize)
                .collect::<Vec<_>>()
        };
        assert_eq!(pieces.get(0).unwrap().unrequested_blocks(addr(2)), 3);
        assert_eq!(begins(&mut pieces, addr(2)), [2 * BLOCK_SIZE, BLOCK_SIZE, 0]);

        assert_eq!(
            pieces.store(addr(2), &block(0, 2 * BLOCK_SIZE, PIECE - 2 * BLOCK_SIZE)),
            Some(Stored::Added { blocks_left: 2 })
        );
        assert_eq!(
            begins(&mut pieces, addr(1)),
            [0, BLOCK_SIZE],
            "the block already in isn't asked for"
        );
        assert_eq!(pieces.backlog(addr(1)), 0);
    }

    /// The unrequested-block counters agree with a recount through any mix of requests,
    /// rejects, arrivals and racers coming and going.
    #[test]
    fn backlog_counters_match_a_recount() {
        use rand::RngExt;
        use rand::seq::IndexedRandom;
        let torrent = single_file_torrent();
        let mut rng = rand::rng();
        for _ in 0..200 {
            let mut pieces = InFlightPieces::default();
            for piece in 0..3 {
                pieces.start(piece, InFlight::new(&torrent, piece, addr(1), addr(1)));
            }
            let mut asked: Vec<(SocketAddr, BlockRef)> = vec![];
            for _ in 0..40 {
                let who = addr(rng.random_range(1..=3));
                match rng.random_range(0..5) {
                    0 => {
                        let piece = rng.random_range(0..3);
                        if pieces.contains(piece) && !pieces.holds(who, piece) {
                            pieces.add_racer(piece, who);
                        }
                    }
                    1 => {
                        if let Some(req) = pieces.next_request(who) {
                            asked.push((who, req));
                        }
                    }
                    2 => {
                        if let Some(&(from, req)) = asked.choose(&mut rng) {
                            pieces.rejected(from, req, 3);
                        }
                    }
                    3 => {
                        if let Some(&(from, req)) = asked.choose(&mut rng) {
                            let piece = block(req.index, req.begin as usize, req.length as usize);
                            if pieces.store(from, &piece) == Some(Stored::Added { blocks_left: 0 }) {
                                pieces.finish(req.index);
                            }
                        }
                    }
                    _ => {
                        let piece = rng.random_range(0..3);
                        pieces.release(piece, who);
                    }
                }
                pieces.assert_counts();
            }
        }
    }

    #[test]
    fn a_block_is_stored_once_and_only_where_it_fits() {
        let torrent = single_file_torrent();
        let mut f = InFlight::new(&torrent, 0, addr(1), "test");
        assert_eq!(
            f.store(addr(1), &block(0, 1, BLOCK_SIZE)),
            Stored::Malformed,
            "not on a block boundary"
        );
        assert_eq!(
            f.store(addr(1), &block(0, 2 * BLOCK_SIZE, BLOCK_SIZE)),
            Stored::Malformed,
            "past the end"
        );
        assert_eq!(
            f.store(addr(1), &block(0, 0, BLOCK_SIZE)),
            Stored::Added { blocks_left: 2 }
        );
        assert_eq!(f.store(addr(2), &block(0, 0, BLOCK_SIZE)), Stored::Duplicate);
        assert_eq!(f.senders(), BTreeSet::from([addr(1)]));
    }

    #[test]
    fn claims_and_holdings_stay_in_step() {
        let torrent = single_file_torrent();
        let mut pieces = InFlightPieces::default();
        pieces.start(0, InFlight::new(&torrent, 0, addr(1), addr(1)));
        pieces.start(1, InFlight::new(&torrent, 1, addr(1), addr(1)));
        pieces.add_racer(1, addr(2));
        assert_eq!(pieces.held_by(addr(1)), [0, 1]);
        assert!(pieces.holds(addr(2), 1));

        assert!(pieces.release(1, addr(1)).is_none(), "addr(2) still races for it");
        assert_eq!(pieces.held_by(addr(1)), [0]);
        assert!(
            pieces.release(1, addr(2)).is_some(),
            "the last claimant leaving abandons it"
        );
        assert!(!pieces.contains(1));
        assert!(pieces.held_by(addr(2)).is_empty());

        assert!(pieces.finish(0).is_some());
        assert!(pieces.held_by(addr(1)).is_empty());
        assert_eq!(pieces.len(), 0);
    }

    /// A v2-only piece that ends with its file: the block across the file's end is asked for
    /// only up to it, as a peer would refuse more.
    #[test]
    fn a_request_stops_where_a_v2_file_ends() {
        let files: &[(&[&str], Vec<u8>)] = &[(&["a"], vec![1; 40_000]), (&["b"], vec![2; 10])];
        let torrent =
            crate::parse_torrent(&crate::torrent::fixtures::torrent_file("wire", files, 32_768, false)).unwrap();
        let mut pieces = InFlightPieces::default();
        pieces.start(1, InFlight::new(&torrent, 1, addr(1), "a"));
        let first = pieces.next_request(addr(1)).unwrap();
        assert_eq!((first.begin, first.length), (0, 40_000 - 32_768));
        assert_eq!(pieces.next_request(addr(1)), None, "the rest is padding");
    }
}
