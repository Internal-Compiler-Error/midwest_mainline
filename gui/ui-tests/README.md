# Page tests

The page alone, in headless Chrome, against a fake backend: every Tauri command the page
calls is answered from a state the spec wrote (`backend.ts`). Nothing is built first.

```sh
pnpm test:ui
pnpm test:ui --spec ui-tests/peers.spec.ts
pnpm test:ui:timed
```

`test:ui` runs the `*.spec.ts` files, four at a time. A spec that holds the page to a time is
named `*.timed.ts` and is `test:ui:timed`'s, run one at a time with nothing beside it: among
three other browsers its figures say how busy the machine was, not what the page costs.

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

The fake answers with the shapes in `src/lib/api.ts`, so a field the Rust side renames is
caught by the type checker here only if `api.ts` was updated with it. The end-to-end tests are
what notice when it wasn't.

## Looking

A file named `*.scratch.ts` is ignored by git and by a full run; run it by name. One that
calls `browser.saveScreenshot` is the quick way to see a state at a window size:

```sh
E2E_SHOTS=/some/dir pnpm test:ui --spec ui-tests/look.scratch.ts
```
