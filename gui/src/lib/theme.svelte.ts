// Which colour scheme the window wears, and whether in its light or its dark form. The
// schemes are made from base16 files at build time (themes.vite.ts); the form is
// mode-watcher's, which follows the system unless told otherwise. Both are remembered in the
// page's storage, like the rest of the layout.
import { setMode, setTheme, theme as worn, userPrefersMode } from 'mode-watcher'
import { SCHEMES } from 'virtual:themes'

/** The schemes on offer: the app's own, then the others. */
export const THEMES = [{ id: 'default', name: 'Default', group: '', only: null }, ...SCHEMES]
/** the lists they're offered under, in order; the app's own comes first, under no heading */
export const GROUPS = THEMES.map((t) => t.group).filter((group, i, all) => all.indexOf(group) === i)

export const MODES = [
  ['system', 'Match the system'],
  ['light', 'Light'],
  ['dark', 'Dark'],
] as const
export type Mode = (typeof MODES)[number][0]

/** What `data-theme` says, and what's remembered, for the app's own scheme: nothing at all.
 * mode-watcher keeps both, the attribute and the memory (under `mode-watcher-theme`, which
 * index.html reads too, before the page is drawn, so the window never shows in the wrong
 * colours first); a second keeper of the attribute would only have it wiped. */
const NONE = ''

export const theme = {
  get current(): string {
    return THEMES.find((t) => t.id === worn.current)?.id ?? 'default'
  },
  set current(to: string) {
    setTheme(to === 'default' ? NONE : to)
    // a scheme that comes in one form is shown in that form
    const only = THEMES.find((t) => t.id === to)?.only
    if (only) setMode(only)
  },
  /** the one form the current scheme comes in, if it comes in one */
  get only(): 'light' | 'dark' | null {
    return THEMES.find((t) => t.id === theme.current)?.only ?? null
  },
  get mode(): Mode {
    return userPrefersMode.current
  },
  set mode(to: Mode) {
    setMode(to)
  },
}
