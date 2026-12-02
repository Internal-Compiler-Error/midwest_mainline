// Which country each peer's address is in, for the flag the peer table shows when asked to.
// Off unless the user turns it on in the settings, and until then nothing is fetched and
// nothing looked up. Turned on, the shell gets DB-IP's country database (see countries.rs)
// and answers from it on this machine; what it says of each address is kept here, so a peer
// is asked about once however often the table is drawn.
//
// Whether it's on is a choice about the window, remembered in the page's storage like the
// colour scheme, and takes effect as it's made.
import { SvelteMap } from 'svelte/reactivity'
import * as api from './api'

/** The flags, by lower-case country code: flag-icons' drawings, each a file of its own that
 * the page fetches (from the app) when a peer from there first shows. Pictures and not the
 * flag emoji, which Windows has none of. */
const flags = Object.fromEntries(
  Object.entries(import.meta.glob<string>('/node_modules/flag-icons/flags/4x3/*.svg', { query: '?url', import: 'default', eager: true })).map(
    ([path, url]) => [path.slice(path.lastIndexOf('/') + 1, -'.svg'.length), url],
  ),
)

const KEY = 'peer-countries'
/** more addresses than any swarm shows at once; past it, start over and not grow for ever */
const MOST_KEPT = 20_000

let on = $state(localStorage.getItem(KEY) === 'on')
let phase = $state<'off' | 'loading' | 'ready' | 'failed'>('off')
let built = $state<Date | null>(null)
let error = $state('')
/** an address's country, as a lower-case ISO code; null when the database has none for it */
const known = new SvelteMap<string, string | null>()
// eslint-disable-next-line svelte/prefer-svelte-reactivity -- a note of what was asked for, which nothing is drawn from
const asked = new Set<string>()

async function load() {
  phase = 'loading'
  try {
    const loaded = await api.countriesLoad()
    if (!on) return
    built = new Date(loaded.built * 1000)
    // answers from before are another database's, or from when there was none
    known.clear()
    asked.clear()
    phase = 'ready'
  } catch (e) {
    if (!on) return
    error = String(e)
    phase = 'failed'
  }
}
if (on) load()

const names = new Intl.DisplayNames(undefined, { type: 'region' })

export const countries = {
  get on(): boolean {
    return on
  },
  set on(to: boolean) {
    on = to
    localStorage.setItem(KEY, to ? 'on' : 'off')
    if (to) load()
    else phase = 'off'
  },
  /** where the database is: being fetched, there to answer, or not to be had */
  get phase() {
    return phase
  },
  /** when the database in use was made */
  get built() {
    return built
  },
  get error() {
    return error
  },
  retry: load,
  /** The country of a peer's address as a lower-case ISO code; null when it has none known,
   * undefined while that isn't known yet. */
  of(addr: string): string | null | undefined {
    return known.get(addr)
  },
  /** Asks after the addresses not asked after yet. */
  want(addrs: string[]) {
    if (phase !== 'ready') return
    if (asked.size > MOST_KEPT) {
      asked.clear()
      known.clear()
    }
    const fresh = addrs.filter((addr) => !asked.has(addr))
    if (!fresh.length) return
    for (const addr of fresh) asked.add(addr)
    api.countriesOf(fresh).then((codes) => fresh.forEach((addr, i) => known.set(addr, codes[i] ?? null)))
  },
  /** what a country is called, in the user's language */
  name(code: string): string {
    try {
      return names.of(code.toUpperCase()) ?? code.toUpperCase()
    } catch {
      return code.toUpperCase()
    }
  },
  /** the address of a country's flag, if there's a picture of it */
  flag: (code: string): string | undefined => flags[code],
}
