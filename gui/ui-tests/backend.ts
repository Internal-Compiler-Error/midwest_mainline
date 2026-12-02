// A stand-in for the Rust side, for tests of the page alone: the page runs in a plain browser
// and every Tauri command it calls is answered from a state the test wrote. That makes any
// state showable (three hundred peers, an IPv6 one among them, a tracker with a seven-digit
// count) without a swarm that happens to be in it. What it can't show is whether the real
// session behaves; the end-to-end tests (../e2e) are for that.
import type { ClientIds, Peer, Settings, ShellSettings, Status, TorrentRow, Tunable } from '../src/lib/api'
import type { Event } from '../src/lib/events'

export interface State {
  torrents: TorrentRow[]
  status: Status
  settings: Settings
  shell: ShellSettings
  interfaces: { name: string; addresses: string[] }[]
  /** as the app answers `client_ids`: its own name and the clients it can pass for */
  clients: ClientIds
  /** as the app answers `tunables` */
  tunables: Tunable[]
  /** `DOWNLOADER_SHOW`: 'settings', 'trackers' */
  shown: string[]
  /** what the folder picker returns */
  picked: string | null
  /** the country database: each address's country, and how getting the database goes
   * ('fails', or how long it takes in milliseconds) */
  countries?: { of: Record<string, string>; load?: 'fails' | number }
  /** why `move_torrent` fails, if it's to */
  moveFails?: string
  /** why `rename_file` fails, if it's to */
  renameFails?: string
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
  /// the callback the page listens to each of the backend's events with
  const listeners = new Map<string, number>()
  let nextCallback = 1
  let nextId = 1000
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- each command has arguments of its own
  const handlers: Record<string, (args: any) => unknown> = {
    // as the app's: the list without each torrent's lists, and one torrent with them
    torrents: () =>
      state.torrents.map((t: { kind: string }) => (['downloading', 'paused', 'queued'].includes(t.kind) ? { ...t, files: [], peers: [], trackers: [] } : t)),
    torrent: ({ id }) => state.torrents.find((t: { id: number }) => t.id === id) ?? null,
    status: () => state.status,
    settings: () => state.settings,
    shell_settings: () => state.shell,
    update_shell_settings: ({ settings }) => {
      state.shell = settings
      return null
    },
    interfaces: () => state.interfaces,
    client_ids: () => state.clients,
    tunables: () => state.tunables,
    shown_at_start: () => state.shown,
    take_opened: () => [],
    resumable: () => [],
    logs_since: () => ({ seen: 0, lines: [] }),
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
    magnet_link: ({ id }) => {
      const torrent = state.torrents.find((t: { id: number }) => t.id === id)
      return torrent && 'info_hash' in torrent && !torrent.private ? `magnet:?xt=urn:btih:${torrent.info_hash}&dn=${encodeURIComponent(torrent.name)}` : null
    },
    move_torrent: () => {
      // as Tauri rejects, with the command's error as it is
      if (state.moveFails) throw state.moveFails
      return null
    },
    // as the session does: every file at the path or under it is at the new one from then on
    rename_file: ({ id, path, name }) => {
      if (state.renameFails) throw state.renameFails
      const to = [...path.split('/').slice(0, -1), name].join('/')
      const torrent = state.torrents.find((t: { id: number }) => t.id === id)
      for (const file of torrent.files) {
        if (file.path === path || file.path.startsWith(`${path}/`)) file.path = to + file.path.slice(path.length)
      }
      return null
    },
    // as the session does: a name is kept without the space around it, and an empty one refused
    set_category: ({ id, category }) => {
      if (category !== null && !category.trim()) throw "A name can't be empty."
      state.torrents.find((t: { id: number }) => t.id === id).category = category?.trim() ?? null
      return null
    },
    set_tags: ({ id, tags }) => {
      if (tags.some((tag: string) => !tag.trim())) throw "A name can't be empty."
      state.torrents.find((t: { id: number }) => t.id === id).tags = [...new Set(tags.map((tag: string) => tag.trim()))].sort()
      return null
    },
    categories: () => {
      const count = (name: string) => state.torrents.filter((t: { category: string | null }) => t.category === name).length
      const used = state.torrents.map((t: { category: string | null }) => t.category).filter((name: string | null) => name !== null)
      return [...new Set([...Object.keys(state.settings.categories), ...used])]
        .sort()
        .map((name) => ({ name, dir: state.settings.categories[name]?.dir ?? null, torrents: count(name) }))
    },
    define_category: ({ name, dir }) => {
      if (!name.trim()) throw "A name can't be empty."
      state.settings.categories[name.trim()] = { dir }
      return null
    },
    remove_category: ({ name }) => {
      delete state.settings.categories[name]
      for (const t of state.torrents) if (t.category === name) t.category = null
      return null
    },
    select_files: () => null,
    set_file_priorities: () => null,
    set_sequential: () => null,
    set_edges_first: () => null,
    set_super_seed: () => null,
    // as the session does: refused with the sentence the page shows
    add_tracker: ({ id, url }) => {
      const torrent = state.torrents.find((t: { id: number }) => t.id === id)
      if (torrent.private) throw 'This torrent is private: its peers come from the trackers it came with, and no other tracker can be added.'
      if (!/^(https?|udp):\/\//.test(url)) throw `That isn't a tracker this app can announce to: unsupported scheme.`
      if (torrent.trackers.some((t: { tracker: string | null }) => t.tracker === url)) throw 'That tracker is already in the list.'
      torrent.trackers.push({
        url,
        tracker: url,
        reannounce: { kind: 'allowed' },
        state: 'pending',
        error: null,
        peers: 0,
        next_announce_secs: null,
        seeders: null,
        leechers: null,
        downloaded: null,
      })
      return null
    },
    remove_tracker: ({ id, url }) => {
      const torrent = state.torrents.find((t: { id: number }) => t.id === id)
      torrent.trackers = torrent.trackers.filter((t: { tracker: string | null }) => t.tracker !== url)
      return null
    },
    reannounce: ({ id, tracker }) => {
      const torrent = state.torrents.find((t: { id: number }) => t.id === id)
      type Row = { tracker: string | null; reannounce: { kind: string; secs?: number } }
      const asked = torrent.trackers.filter((t: Row) => t.tracker !== null && (tracker === null || t.tracker === tracker))
      const allowed = asked.filter((t: Row) => t.reannounce.kind === 'allowed')
      if (allowed.length === 0) {
        const soonest = Math.min(...asked.map((t: Row) => t.reannounce.secs ?? Infinity))
        if (soonest === Infinity) throw "There's no tracker to announce to."
        throw `Announced to too recently; it can be asked again in ${soonest} s.`
      }
      for (const t of allowed) t.reannounce = { kind: 'after', secs: 60 }
      return null
    },
    'plugin:event|listen': ({ event, handler }) => {
      listeners.set(event, handler)
      return handler
    },
    'plugin:event|unlisten': () => null,
    choose: () => state.picked,
    countries_load: () => {
      const load = state.countries?.load
      if (load === 'fails') throw 'https://download.db-ip.com/free/dbip-country-lite-2026-11.mmdb.gz: no route to host'
      // built on the first of November 2026
      const loaded = { built: 1_793_491_200 }
      return typeof load === 'number' ? new Promise((done) => setTimeout(() => done(loaded), load)) : loaded
    },
    countries_of: ({ addrs }) => addrs.map((addr: string) => state.countries?.of[addr] ?? null),
    'plugin:opener|open_url': () => null,
    'plugin:webview|set_webview_zoom': () => null,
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
      const answer = await handler(args ?? {})
      return answer === undefined || answer === null ? null : JSON.parse(JSON.stringify(answer))
    },
  }
  page.__TAURI_EVENT_PLUGIN_INTERNALS__ = { unregisterListener() {} }
  const emit = (event: string, payload: unknown) => callbacks.get(listeners.get(event) ?? -1)?.({ event, id: 0, payload })
  page.__backend = { state, calls, unknown, emit }
}

type Backend = {
  state: State & { errors?: string[] }
  calls: [string, unknown][]
  unknown: string[]
  emit: (event: string, payload: unknown) => void
}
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
  // the first poll's torrents, and the details rising for the one that gets selected
  await browser.pause(350)
  await settled()
}

/** Loads the page again, as a restart of the app would, and waits for it to come to rest. */
export async function reload() {
  await browser.refresh()
  await $('button[title="settings"]').waitForDisplayed({ timeout: 30_000 })
  await browser.pause(350)
  await settled()
}

/** A window of `size`, as the page sees it. */
export async function viewport([width, height]: [number, number]) {
  await browser.setViewport({ width, height })
  await browser.pause(100)
  await settled()
}

/** Waits until nothing is on its way anywhere: a dialog glides to a new size, the details
 * rise into place, and measured on the way they're neither where they were nor where they're
 * going. (What turns for ever, a spinner, isn't waited for.) */
export async function settled() {
  await browser.waitUntil(
    () =>
      browser.execute(async () => {
        // What a change sets off is under way a frame after it, not at once: until then Svelte
        // holds a transition's place with an animation of no length, which is over as it's made.
        await new Promise(requestAnimationFrame)
        return document.getAnimations().every((a) => a.playState !== 'running' || a.effect?.getComputedTiming().iterations === Infinity)
      }),
    // hundreds of rows coming in at once, on a machine busy with something else, take a while
    { timeout: 20_000 },
  )
}

/** Sends the page a batch of the session's events, as the backend does. */
export function events(batch: Event[]) {
  return browser.execute((batch) => window.__backend.emit('events', batch.map((event, seq) => ({ seq, at_ms: Date.now(), ...event }))), batch)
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

/** The key that goes with a letter for a command, and with a click to add to what's picked:
 * Command on a Mac, Control elsewhere. Control with a click is a Mac's right click, and the
 * zoom keys are the platform's own. The browser is on the machine the specs run on. */
export const COMMAND = process.platform === 'darwin' ? '\uE03D' : '\uE009'
