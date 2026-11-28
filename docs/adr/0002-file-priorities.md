# 2. File priorities are strict tiers over the piece pick, rarity within a tier

Status: accepted (MID-8)

## Context

A torrent's files could be selected or skipped, not ranked. Users expect to mark some files
high so they finish first. `downloader/notes.md` recorded that priorities were left out because
the scheduler is rarest-first with UCB peer choice and "a priority order would fight both".

Reading the scheduler (`torrent_swarm/schedule.rs`), it has two levels, and they decide
different things:

1. **Who gets work.** `assign_pieces` orders the eligible sources (peers proven or on trial in
   the exploration subsample, and web seeds) by their UCB score on download rate, and goes
   round them, each source with room in its request window taking one piece per round until
   the in-flight budget (`Picker::budget`) is spent. Where the budget has fewer pieces than
   there are peers, only the best-scored that many take part. UCB scores *sources*, never
   pieces.
2. **Which piece a source takes.** `pick_piece_for` scans `missing` for the pieces that peer
   has and takes the rarest (lowest `availability`), ties broken at random; the lowest index
   when sequential. Web seeds start a run at the rarest piece and extend it over consecutive
   missing ones (`pick_piece_for_web`, `assign_web_run`).

Endgame starts once `missing` is empty: peers with room race the in-flight pieces furthest
from done.

The second level only ever chooses *among* pieces a source can serve. Whether a source gets
work, how much, and in what order the sources are served is settled by the first level, which
has nothing to do with pieces. So changing how pieces are ranked cannot leave a peer idle that
would otherwise have been busy, and cannot change how the in-flight budget is shared out. That
is the observation the decision rests on: the "fight" the note feared is with rarest-first
alone, not with UCB, and its cost is to swarm health, not to our throughput.

## Options

### A. Strict tiers

A piece's rank becomes `(priority, rarity)`, compared lexicographically: a source takes the
rarest piece of the highest priority it has; only if it has nothing of that priority does it
look at the next one.

- **Throughput:** unchanged. Every source still gets a piece whenever it has any missing piece
  at all, so no window goes unfilled that would have been filled. With every file at normal
  the rank is the old rank plus a constant, and the picks are exactly today's.
- **Swarm health:** rarity still decides within a tier, which is where nearly all picks are
  made in practice (high files are usually a small share of a torrent, and once they're done
  the picker is plain rarest-first again). Across tiers rarity is overridden: while high
  pieces remain, a rare normal piece waits behind a common high one at a peer that has both.
  We are slower to become a source of the rare normal pieces for that time; the rare ones are
  still taken first by any peer that has no high piece, and by everyone afterwards.
- **What the user gets:** the guarantee they asked for. A high file is downloaded before
  anything else at every peer that can serve it.

This is what libtorrent (and so qBittorrent and Deluge) do: its piece picker sorts by
priority first and availability second.

### B. A weight folded into the score

Rank by something like `availability / weight(priority)` (or `availability - bonus`).

- **Throughput:** unchanged, for the same reason as A.
- **Swarm health:** slightly better than A: a very rare normal piece can still beat a common
  high one.
- **What the user gets:** no ordering they can rely on. Whether a high file finishes first
  depends on how the weight compares with the swarm's availability spread, which varies from
  1 to thousands between swarms and over a swarm's life. The weight is a tuning knob with no
  principled value: too small and high means nothing in a well-seeded swarm, too big and it
  is A with extra arithmetic.

### C. A budgeted share of requests for high-priority pieces

Reserve a share (say 70%) of assignments, or of the in-flight budget, for high pieces; the
rest go rarest-first regardless of priority.

- **Throughput:** at best unchanged, and it needs care to stay so: a share reserved for high
  pieces that the ready peers don't have must be released or the window sits empty.
- **Swarm health:** the best of the three, the unreserved share staying pure rarest-first.
- **What the user gets:** a high file that is deliberately slower than it could be, by the
  share given away. It also needs accounting across peers that the per-peer pick doesn't
  have today, and the share is another knob.

## Decision

**A, strict tiers.** Three levels: low, normal (the default) and high. Skipping stays a
separate on/off choice, not a fourth priority.

The reason is that the cost the note worried about isn't paid where it was feared. UCB
decides who works and how much, and priority doesn't touch that, so overall speed is the same
under every option and identical to today with everything at normal. What's left to trade is
a little rarest-first discipline across tiers against an ordering the user can trust, and B
and C both give up the ordering for a small gain in a property that is temporary (only while
high pieces remain) and that rarity within the tier already mostly preserves.

### Details

- **A piece spanning files** takes the highest priority among the *selected* files it holds
  bytes of. A high file can't be complete without its boundary pieces, so they come with it;
  the cost is at most a piece's worth of the neighbouring files pulled forward at each end.
  A skipped file has no priority, and padding (BEP 47) none either.
- **Sequential download** orders by `(priority, index)`: the high files in order, then the
  normal ones in order. Streaming the file you marked high is exactly what someone asking for
  both wants.
- **Web seeds** start a run at the best piece by the same rank, and a run stops at the first
  piece of a lower priority than the one it started on, so a run started for a high file
  doesn't fetch the normal file after it ahead of the rest of the high ones.
- **Endgame** is unchanged and still per torrent: it starts when nothing at all is left to
  assign. The last pieces of a high file therefore wait on whoever holds them while the
  normal tier is being fetched, as the last pieces of a torrent did before endgame; stalled
  requests still time out (`BLOCK_REQUEST_TIMEOUT`) and go back to be picked again. Racing a
  tier's tail while lower tiers remain would need room kept free in the fast peers' windows
  (they are full of lower-tier work by then) or preempting their requests; that is a
  follow-up if measurement shows high files' tails dragging.
- **Pieces already assigned** keep their place: a change of priority reorders what is still
  to be assigned, and a peer's blocks are requested from the pieces it holds in index order.
  A peer is only given a piece when what it has queued is under one request window, so this
  delays a newly high piece by at most a window's worth of blocks at each peer.
- **The exploration subsample** is still sized by everything left to get: priority changes
  which pieces are fetched first, not how many.
- **Persistence:** the resume file holds a `priority` list, one integer per file (-1 low,
  0 normal, 1 high), written only when some file isn't normal. Files the list doesn't reach,
  and values it doesn't know, are normal.
- **Updates (BEP 46)** carry a file's priority over to the new version by path, as they do its
  selection.

## Consequences

- `Torrent::piece_priorities` gives each piece its rank from the selection and the files'
  priorities; the picker keeps that per piece and the scan compares `(priority, rarity)`.
  All-normal costs one extra compare per scanned piece.
- The GUI shows a priority control per selected file and per folder (a folder sets every file
  under it, and shows "mixed" when the selected files under it differ). Skipped files show
  none.
- Not measured here: the ticket's "a file marked high finishes before files left at normal,
  measured on a real swarm" needs a run against the Silo swarm.
