# End-to-end tests

WebdriverIO drives the real app: its window, with the real session behind it. Nothing is
mocked. A test clicks and types as a user would, calls the app's own commands where a native
dialog would otherwise be in the way, and reads back what the session did.

```sh
pnpm build:e2e   # the app with a WebDriver server in it, into target/e2e (minutes cold, seconds after)
pnpm test:e2e    # every spec; about ten seconds
pnpm test:e2e --spec e2e/settings.spec.ts
```

Rebuild after changing anything under `src/` or `src-tauri/`: the tests run the built app,
not the dev server.

## How it's put together

- **The test build.** `build:e2e` turns on the `e2e` cargo feature (two plugins from
  WebdriverIO's Tauri service: an embedded WebDriver server, which is how macOS's webview can
  be driven at all, and the bridge behind `browser.tauri.execute`), merges
  `src-tauri/tauri.e2e.conf.json` (their permissions), and sets `VITE_E2E` so the page loads
  the bridge's other half. No other build has any of it.
- **A client of its own.** `wdio.conf.ts` gives the app a scratch data directory and download
  folder, with the DHT, uTP and port mapping off, so a run touches neither the user's client
  nor the network beyond what a spec sets up (the tracker spec runs its own tracker).
- **`app.ts`**: `invoke` (the app's commands), `reset` (an empty session before each test),
  `choose` (dropdowns, by keyboard), and `layoutProblems`.
- **`torrents.ts`** writes the `.torrent` files the specs need: one with 241 files and very
  long names, one small enough to start.

## Layout checks

`layoutProblems(root)` is what would have caught the GUI's overflow bugs: content wider than
its box with nowhere to go, a dialog reaching outside the window, a control lying outside its
dialog. A spec for anything with rows, columns or a dialog should run it at each of `SIZES`
(the window's default, a mid size, and its minimum) on the widest, tallest state it has.

## Writing one

- Each spec file gets a fresh app; `beforeEach(reset)` gives each test an empty session.
- Native dialogs (the file and folder pickers) can't be driven. Add torrents with
  `invoke('add_torrent_asking', …)`, which is where the pickers lead anyway.
- A file named `*.scratch.ts` is scratch: ignored by git and left out of a full run. Run it
  by name with `--spec`. `browser.saveScreenshot` in one is the quick way to look at a view
  at an odd size.
- A state that's hard to bring about for real (hundreds of peers, a tracker's odd answer)
  belongs in the page tests, `../ui-tests`, which fake the backend.
- The app's window is kept on top while tests run. WebKit stops painting a covered window,
  and a page that isn't painting never shows what a test waits for.
