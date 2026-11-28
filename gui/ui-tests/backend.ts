// A stand-in for the Rust side, for tests of the page alone: the page runs in a plain browser
// and every Tauri command it calls is answered from a state the test wrote. That makes any
// state showable (three hundred peers, an IPv6 one among them, a tracker with a seven-digit
// count) without a swarm that happens to be in it. What it can't show is whether the real
// session behaves; the end-to-end tests (../e2e) are for that.
import type { Peer, Settings, Status, TorrentRow } from '../src/lib/api'

export interface State {
  torrents: TorrentRow[]
  status: Status
  settings: Settings
  interfaces: { name: string; addresses: string[] }[]
  /** `DOWNLOADER_SHOW`: 'settings', 'trackers' */
  shown: string[]
  /** what the folder picker returns */
  picked: string | null
}

/** Runs in the page, before any of its scripts: `window.__TAURI_INTERNALS__` as the page's
 * Tauri API expects to find it, answering from `initial` (a `State`, as JSON). Self-contained,
 * since it's sent over as source. */
export function install(initial: string, opening: string) {
  const state = JSON.parse(initial)
  // each `open` starts from nothing remembered; a reload within one keeps what the page saved
  if (localStorage.getItem('__opening') !== opening) {
    localStorage.clear()
    localStorage.setItem('__opening', opening)
  }
  const calls: [string, unknown][] = []
  const unknown: string[] = []
  const callbacks = new Map<number, (payload: unknown) => void>()
  let nextCallback = 1
  let nextId = 1000
  const handlers: Record<string, (args: any) => unknown> = {
    torrents: () => state.torrents,
    status: () => state.status,
    settings: () => state.settings,
    interfaces: () => state.interfaces,
    shown_at_start: () => state.shown,
    take_opened: () => [],
    resumable: () => [],
    logs_since: () => ({ seen: 0, lines: [] }),
    traces: () => ({ seen: 0, spans: [], open: [] }),
    clear_logs: () => null,
    events_ready: () => null,
    report_error: ({ message }) => {
      ;(state.errors ??= []).push(message)
      return null
    },
    update_settings: ({ settings }) => {
      state.settings = settings
      return false
    },
    remove_torrent: ({ id }) => {
      state.torrents = state.torrents.filter((t: { id: number }) => t.id !== id)
      return null
    },
    add_torrent_asking: () => nextId++,
    start_torrent: () => null,
    pause_torrent: () => null,
    unpause_torrent: () => null,
    recheck_torrent: () => null,
    select_files: () => null,
    set_sequential: () => null,
    set_super_seed: () => null,
    'plugin:event|listen': ({ handler }) => handler,
    'plugin:event|unlisten': () => null,
    'plugin:dialog|open': () => state.picked,
    'plugin:notification|is_permission_granted': () => false,
    'plugin:opener|reveal_item_in_dir': () => null,
  }
  const page = window as unknown as Record<string, unknown>
  page.__TAURI_INTERNALS__ = {
    metadata: { currentWindow: { label: 'main' }, currentWebview: { label: 'main', windowLabel: 'main' } },
    transformCallback(callback: (payload: unknown) => void) {
      const id = nextCallback++
      callbacks.set(id, callback)
      return id
    },
    unregisterCallback: (id: number) => callbacks.delete(id),
    convertFileSrc: (path: string) => path,
    async invoke(command: string, args: unknown) {
      calls.push([command, args])
      const handler = handlers[command]
      if (!handler) {
        unknown.push(command)
        return null
      }
      // a copy, as a real answer is: the page changing what it got mustn't change the state
      const answer = handler(args ?? {})
      return answer === undefined || answer === null ? null : JSON.parse(JSON.stringify(answer))
    },
  }
  page.__TAURI_EVENT_PLUGIN_INTERNALS__ = { unregisterListener() {} }
  page.__backend = { state, calls, unknown }
}

type Backend = { state: State & { errors?: string[] }; calls: [string, unknown][]; unknown: string[] }
declare global {
  interface Window {
    __backend: Backend
  }
}

let installed: { remove: () => Promise<void> } | undefined
let openings = 0

/** Loads the page against `state`, in a window of `size`. */
export async function open(state: State, [width, height]: [number, number] = [1280, 900]) {
  await installed?.remove()
  installed = (await browser.addInitScript(install, JSON.stringify(state), `${Date.now()}-${openings++}`)) as unknown as typeof installed
  await browser.setViewport({ width, height })
  await browser.url('/')
  // the first load of a run waits for Vite to compile the page
  await $('button[title="settings"]').waitForDisplayed({ timeout: 30_000 })
}

/** A window of `size`, as the page sees it. */
export async function viewport([width, height]: [number, number]) {
  await browser.setViewport({ width, height })
  await browser.pause(100)
  // a dialog glides to its new size; measured on the way, it's neither one nor the other
  await browser.waitUntil(() =>
    browser.execute(() => document.getAnimations().every((a) => !(a instanceof CSSTransition) || a.playState !== 'running')),
  )
}

/** The arguments of every call the page has made to `command`. */
export function calls<T = unknown>(command: string): Promise<T[]> {
  return browser.execute(
    (command) => window.__backend.calls.filter(([c]) => c === command).map(([, args]) => args),
    command,
  ) as Promise<T[]>
}

/** What went wrong in the page, as the fake heard it: errors it reported, and commands the
 * fake doesn't know (which means the fake has fallen behind the app). */
export function trouble(): Promise<{ errors: string[]; unknown: string[] }> {
  return browser.execute(() => ({
    errors: window.__backend.state.errors ?? [],
    unknown: [...new Set(window.__backend.unknown)],
  }))
}

export type { Peer }
