# 5. A file's first and last pieces are a tier under its priority

Date: 2026-11-29. Status: accepted.

## Context

A media file can't be played from the part of it that has arrived unless the player has its
index, and the index is at one end of the file or the other: an MP4's `moov` atom is at the
end unless the file was written for streaming, a Matroska file's cues are usually at the end
and its seek head at the start, an AVI's `idx1` is at the end. Rarest first gets to those
pieces when it gets to them; sequential download gets to the last one last. Either way a
file that is 90% here may not play.

## Decision

**A per-torrent switch, "edges first"** (`Session::set_edges_first`, `edges first` in the
resume file, `edges_first` in the API and `Progress`), off by default, beside sequential
download and independent of it.

**The edges are a tier inside the file priority** (ADR 2): a piece's rank is
`(priority, edge, rarity)`, and `(priority, edge, index)` when sequential. A source takes the
rarest edge piece of the highest priority it has, then that priority's other pieces, and only
then looks at a lower priority.

- Under the priority, not over it, because ADR 2 promised that a file marked high is fetched
  before anything else, and the middle of the film you want is worth more than the index of
  one you marked low. (qBittorrent goes the other way: its first and last pieces get the top
  priority of the whole torrent.) With every file at normal, which is nearly always, the two
  are the same.
- With the switch off no piece is an edge and the rank is ADR 2's, so the picks are exactly
  what they were.
- With sequential on too, a file's ends come first and then the rest in order, which is what
  playing it while it arrives needs.

**An edge is bytes, then the pieces that hold them**: the first and the last hundredth of
the file, a piece's worth at least (`Torrent::edge_pieces`, `EDGE_SHARE`). Counting pieces
instead would make the edge of a file that starts three bytes before a piece boundary those
three bytes. A hundredth is what qBittorrent takes and covers the indexes seen in practice
(a few megabytes for a long film); a piece at least, since small pieces would otherwise make
the edge of a small file a few kilobytes.

- Every selected file has edges, whatever its name. Telling media from the rest by
  extension is a list to maintain, and being wrong about a file costs only that two of its
  pieces come early.
- A piece is an edge if it is one for any selected file it holds bytes of; padding and
  skipped files have none.
- A file no longer than its two edges is all edge, so small files (subtitles beside a film,
  say) come whole before the middles of big ones. In a torrent of nothing but small files
  every piece is an edge and the order is plain rarest first again.

**Web seeds**: a run starts at the best piece by the same rank and stops at the first piece
of a lower tier, as it already did at a lower priority. Otherwise a run started on a file's
first piece would read on into its middle while its last piece waited.

## Consequences

- Rarity is overridden across the tier while edge pieces remain: one or two percent of the
  torrent, so less of a cost to the swarm than a high file is.
- The edges of *every* file of a priority come before the middle of any of them. With
  sequential on, a season pack fetches about 2% of the whole tier before the first episode's
  middle starts. Marking the file you are watching high puts its edges and middle first.
- Assigned first isn't finished first. As with priorities (ADR 2, "Endgame"), an edge piece
  given to a slow peer waits on it until its requests time out or the torrent's endgame
  begins; racing a tier's tail is still the follow-up it was there.
- The switch is per torrent and there is no default for new ones. If people turn it on for
  everything, that is a setting to add.
- Not measured on a real swarm.
