# downloader-gui

The desktop app for the `downloader` client: a Tauri 2 shell (`src-tauri/`, the
`downloader-gui` crate) around a Svelte 5 + TypeScript front end (`src/`).

Everything the app does goes through `downloader::Session`; `src-tauri/src/main.rs` exposes
it to the front end as Tauri commands.

```sh
pnpm install
pnpm tauri dev    # the app, with hot reload
pnpm check        # svelte-check and tsc
pnpm tauri build  # a release bundle
```
