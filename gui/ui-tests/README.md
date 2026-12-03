# Page tests

The page alone, in headless Chrome, against a fake backend: every Tauri command the page
calls is answered from a state the spec wrote (`backend.ts`).

```sh
pnpm test:ui
pnpm test:ui --spec ui-tests/peers.spec.ts
UI_DEV=1 pnpm test:ui --spec ui-tests/peers.spec.ts
pnpm test:ui:timed
```

A run builds the page first (about ten seconds, into `node_modules/.ui-tests`, not the app's
`dist`) and serves that: the built page loads in a tenth of the time the dev server's takes,
and every test loads it. `UI_DEV=1` skips the build and uses the dev server, which only pays
for a short spec run by itself (and is what the timed spec always uses). Each run takes a free port, so runs in several checkouts at
once don't get in each other's way.

`test:ui` runs the `*.spec.ts` files, one for every two cores at a time (four at least). A spec that holds the page to a time is
named `*.timed.ts` and is `test:ui:timed`'s, run one at a time with nothing beside it: among
three other browsers its figures say how busy the machine was, not what the page costs.

## In WebKit

The app's window is WebKit (WebKitGTK on Linux, WKWebView on macOS), and everything above runs
in Chrome. Two faults got past it that way: a table that locked the page up while its rows
were scrolled, and finished animations that WebKit never let go of (ADR 3, "Two faults that
only WebKit shows"). One run holds the page to a budget in WebKitGTK itself:

```sh
pnpm test:webkit
pnpm test:webkit --hyprland
pnpm test:webkit --warm-up=60 --measure=120
```

It builds the page (into `node_modules/.webkit-budget`), puts the fake backend and a busy
download before the page's own script (`webkit/session.ts`: 500 peers, every figure changing
four times a second, peers coming and going, the event stream, the peers scrolled from end to
end without a pause), and opens that in WebKitGTK's MiniBrowser, which comes with the
library (`webkit2gtk-4.1` on Arch, `libwebkit2gtk-4.1-0` on Debian and Ubuntu; `MINIBROWSER`
names it anywhere else). `webkit/budget.ts` then watches from outside for eight minutes, and
fails when:

- the page stops saying it's alive for 15 seconds (it prints a line to its console every
  five), which is a page that is locked up;
- the page reports an error, calls a command the fake doesn't know, or stops building rows;
- the page's process (`WebKitWebProcess`, its `Pss_Anon` in `/proc/<pid>/smaps_rollup`) grows
  by more than 10 MB a minute between the third minute and the eighth. The first three
  minutes are the page filling what it keeps. As measured it is level after them, and grew
  50 MB a minute with the animations kept;
- that process passes 1.5 GB, at any time.

The browser is stopped however the run ends. Where the user's systemd is running, the browser
is also held to 2 GB by a scope of its own, so a page that grows faster than the run can
watch is stopped by the kernel and not by the machine running out.

The window has to be drawn: a page whose window is on a hidden workspace or minimised gets no
frames and changes nothing, which the run notices and fails on. So a window opens for the
eight minutes. `--hyprland` opens it floating and unfocused on a monitor other than the
focused one (`--workspace=<id>` to say where). With no display at all the run starts one with
`xvfb-run`, which `--xvfb` asks for where there is a display.

It takes eight minutes however fast the machine is, so it isn't run with the other suites:
CI runs it as a job of its own (`webkit` in `.github/workflows/rust.yml`, under `xvfb-run`).
By hand, run it after a change to what the page keeps or animates, or to the tables.

## These, or the end-to-end tests?

Two suites, for two questions.

- **Here**: does the page show a given state properly? Any state can be had by writing it
  down: three hundred peers with an IPv6 one among them, a tracker with a seven-digit count,
  a torrent in each of its eight states, an interface that's down. Layout at every window
  size, what a click sends to the backend, how a row reads.
- **`../e2e`**: does the app do the thing? The real window with the real session behind it:
  adding a torrent, saving settings, a tracker's answer reaching the screen. Those states
  have to be brought about for real, which is why there are few of them.

A view with rows, columns or a dialog wants a page test of its widest state at each of
`SIZES`. A new command or flow wants an end-to-end test.

## The fake

`install` in `backend.ts` is `window.__TAURI_INTERNALS__` as the page's Tauri API expects it,
put in place before any of the page's scripts run. `open(state)` loads the page against a
`State`; `fixtures.ts` has one of everything to start from. `calls('start_torrent')` is what
the page sent; `trouble()` is what went wrong, including any command the fake doesn't know,
which means it has fallen behind the app: add the command to `handlers`.

`tunables.json` is what the app answers `tunables` with, copied from the library, since the
Advanced settings are drawn from it. A test in `src-tauri` fails when the copy is behind, and
says how to write it again.

The fake answers with the shapes in `src/lib/api.ts`, so a field the Rust side renames is
caught by the type checker here only if `api.ts` was updated with it. The end-to-end tests are
what notice when it wasn't.

## Looking

A file named `*.scratch.ts` is ignored by git and by a full run; run it by name. One that
calls `browser.saveScreenshot` is the quick way to see a state at a window size:

```sh
E2E_SHOTS=/some/dir pnpm test:ui --spec ui-tests/look.scratch.ts
```
