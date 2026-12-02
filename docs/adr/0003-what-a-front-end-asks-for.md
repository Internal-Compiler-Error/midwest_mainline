# 3. A front end asks for the list light, and for one torrent in full

Date: 2026-11-29. Status: accepted.

## Context

The app's page asked `torrents` four times a second and got every torrent whole: its files,
its connected peers and its trackers, whether or not anything on screen showed them. That was
simple, and it stopped being affordable:

- One torrent with 500 peers is about 133 kB of JSON a poll, half a megabyte a second, against
  half a kilobyte for what its row in the list shows. A torrent of 2,000 files is 270 kB a
  poll. All of it is built under the session's lock, serialised, sent, parsed and thrown away,
  for every torrent, selected or not.
- The page drew all of it too. A 500-peer table was about 10,000 elements; with rates moving
  at every poll the page ran at 20 frames a second, and showing such a torrent took a second.
- It leaked, by megabytes a second (below). The leak wasn't the polling's fault, but what it
  leaked was the polls' data, so the size of a poll was the size of the leak.

More is coming to the page (qBittorrent shows more per torrent than this does), and each
addition was going to be paid for by every torrent on every poll.

Measured in headless Chrome against the page tests' fake backend, and the leak in the app's
own WebKit process (`/proc/<pid>/smaps_rollup`): 1.1 GB, then 4 GB an hour later.

## Decision

**Two questions, two answers.** `Control::summaries` is every torrent without its lists
(`Progress::files`, `peers`, `trackers` left empty; a torrent waiting for its files to be
chosen keeps its files, there being one of those at a time and the dialog needing them).
`Control::torrent(id)` is one torrent in full, built alone (it used to build every torrent
and pick one). `Control::torrents` stays what it was. A front end asks for the summaries as
often as it likes and for the one torrent it's showing the details of.

- The app: the `torrents` command is the summaries, `torrent` the one. The page keeps the
  list (`TorrentSummary[]`) and the shown torrent (`TorrentRow`) apart, and its types make
  using a list row's peers a compile error.
- The HTTP API: `GET /torrents?lists=0`, beside `GET /torrents` as it was (ADR 1: additions
  stay in v1) and `GET /torrents/{id}`.
- A peer's rates are worked out when someone looks, and now nobody looks at a torrent's peers
  until its details are opened. A peer first seen then starts from the totals it has and the
  speed the swarm measures it at (`Rates::from`), where starting from nothing would show
  everything it ever sent as sent in the last half second.

**The page draws what's in view.** A `DataTable` draws the rows in its scrolled window and a
dozen either side, with spacer rows for the rest. It first did so only past 80 rows, shorter
tables being drawn whole to keep their fades and glides. But a private torrent's swarm is a
few dozen peers in a panel that shows seven: with 79 peers sorted by a rate, all drawn, the
page's thread was busy 52% of the time and held frames for 150 ms, against 12% with the rows
in view drawn (Chrome, twice each). So there is no number now: every table draws what's in
view, and rows fade and glide in a table whose rows are all drawn, which is one that fits or
nearly does. The details panel is one panel for
whichever torrent is shown (it was built anew per torrent), told whose rows a table's are
(`of`) so that another torrent's arrive at once and from the top.

**The page's own spring.** `Num`'s gliding figures used Svelte's `Spring`. Its `set` hangs a
callback on the promise of the run under way; a figure retargeted at every poll never comes
to rest, so the run never ends and the callbacks are kept for good. Each holds the error the
previous `set` was abandoned with, whose stack holds Svelte's batch, which holds what the
poll replaced: the whole list as it was. `lib/glide.svelte.ts` is the same arithmetic with no
promise, one animation loop for every number moving.

**A moving figure is shown ten times a second.** The spring is stepped every frame and its
figure redrawn every 100 ms. Some rate on the page is always changing, so figures redrawn
every frame are the page laid out and painted sixty times a second for good: in Chrome, with
500 peers showing and every rate moving, the main thread was busy 42% of the time at rest that
way and 12% this way (measured twice each, alternating).

**A budget, tested.** `ui-tests/budget.timed.ts` runs a session of 62 torrents, 500 peers on
the shown one, every figure changing at every poll: the page's heap after a forced collection
may grow 15 MB in 20 s (with the leak it grew 109 MB, and 32 MB once the list was light), the page may hold 4,500 elements, and
showing another busy torrent may not hold a frame for 400 ms. Loose on purpose: they catch a
change of kind.

After the leak's fix, the app's own WebKit process (a debug build under `tauri dev`, the
user's torrents) grew 17 MB in six minutes, 280 MB to 297 MB, and was level by the end. The
4 GB it had reached isn't a fair figure to set beside that: that process was an hour old, had
been hot-reloaded many times and had the Web Inspector attached with a recording in it. The
rates are the comparison: 5.9 MB/s kept by the page as it was (a production build, in Chrome,
after forced collections), and inside the budget below now. The app's CPU at rest was read at
34% of a processor before the figures' change and 5% after, but the second reading was the
same with the change undone, so something else had changed by then (the window, most likely)
and those two aren't evidence.

**Figures roll, once a second; a rate is a steady figure and a line.** Since this was
written, nothing glides and `lib/glide.svelte.ts` is gone with its spring: every figure is
said on a beat the page shares, once a second, a changed digit rolling in (`lib/Num.svelte`,
`lib/Rolling.svelte`), so the two sections above describe how the leak was first fixed and
not what the page does now. A rate is its average over three seconds, in a fixed shape (three digits, a point, one decimal,
a unit from KiB/s that it keeps until clearly out of it); beside it, the last minute as a line on a log scale
(`lib/Rate.svelte`, `lib/rates.svelte.ts`). That's a dozen elements a rate where a number was
one, which is why the element budget is 4,500 and not the 3,000 it began at. In the session
above with every rate changing at every poll, the page's main thread used 20.3% of its CPU
time before and 23.0% after (thread time, in Chrome, twice each). The digits roll by a
two-frame animation on an element that stays, which measured the same as not animating
(23.0% and 22.8%); as Svelte transitions, each a new element, the thread was busy 31% of
the time by the clock against 13% with no animation (a noisier measure, on a loaded machine).

## Consequences

- What a poll costs no longer depends on the swarms, only on how many torrents there are and
  on the one being looked at. New per-torrent detail belongs in `torrent(id)`; a new column in
  the list belongs in the summary and should be a figure, not a list.
- For a moment after another row is clicked the panel still shows the last torrent (one round
  trip to the backend), where it used to show the new one's name over empty lists.
- While the window is hidden the page polls every 2 s (the completion notice is all that
  needs it).
- Row `n` of a long table isn't in the page unless it's in view: tests and code that want a
  row scroll to it, or go by the keyboard, which draws the row it lands on.

## Not done, and what would call for it

- **Changes only.** qBittorrent's `sync/maindata` sends what changed since a request id. With
  summaries at half a kilobyte a torrent, the whole list is cheap up to a few thousand
  torrents; past that, or over a slow link to a daemon, this is next.
- **The event stream runs whether or not Diagnostics is showing** (a sample per peer per
  second, every pick). In memory it's flat (the page's stores for it are capped: 0.07 MB/s
  with 500 peers). What it costs in CPU hasn't been measured under conditions that held
  still; the one reading, on the running app, showed no difference with it ignored.
- **A release build of the app hasn't been measured**, nor the app's CPU at rest in its own
  window under conditions that held still.
- **The peers of the shown torrent come whole.** 500 peers are 133 kB a poll for that one
  torrent. A page of them, or changes only, when swarms of thousands show it up.
- **Svelte's `Spring` leak isn't reported upstream.**
