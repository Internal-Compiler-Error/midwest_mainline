// The colour schemes, made at build time from other people's definitions of them, so that
// nothing about a scheme's colours is written here:
//
// - schemes/base16: the programmers' schemes (Gruvbox, Solarized, ...), as base16 scheme
//   files from github.com/tinted-theming/schemes, each one the scheme's colours as its own
//   maintainers or the base16 project give them. This file only says which files make up
//   which scheme, and which of base16's sixteen slots plays which of the interface's roles.
// - schemes/tweakcn: themes designed for this very set of roles (they're shadcn's), as the
//   registry of github.com/jnsahaj/tweakcn publishes them. Those are taken as they are.
//
// A new scheme is a file dropped in and, for a base16 one, a line in `SCHEMES`.
//
// Two modules come out of it: `virtual:themes.css`, the schemes as CSS (`data-theme` on <html>
// names the scheme, the `dark` class picks its form), and `virtual:themes`, the list of them
// for the settings to offer.
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import type { Plugin } from 'vite'

/** id (what `data-theme` says), name, the scheme files of its light and dark forms (a scheme
 * published in one form only has that one for both), and the slot that leads: the colour of
 * its buttons and bars. Base16 has no slot for "the scheme's own colour", and its blue, the
 * usual stand-in, is right for the schemes that are blue at heart and wrong for the rest:
 * Gruvbox is its orange, Catppuccin its mauve, Nord its frost. */
const SCHEMES: [id: string, name: string, light: string | null, dark: string | null, lead: string][] = [
  ['gruvbox', 'Gruvbox', 'gruvbox-light', 'gruvbox-dark', '09'],
  ['solarized', 'Solarized', 'solarized-light', 'solarized-dark', '0D'],
  ['nord', 'Nord', 'nord-light', 'nord', '0C'],
  ['catppuccin', 'Catppuccin', 'catppuccin-latte', 'catppuccin-mocha', '0E'],
  ['dracula', 'Dracula', null, 'dracula', '0D'],
  ['tokyo-night', 'Tokyo Night', 'tokyo-night-light', 'tokyo-night-dark', '0D'],
  ['one', 'One', 'one-light', 'onedark', '0D'],
  ['rose-pine', 'Rosé Pine', 'rose-pine-dawn', 'rose-pine', '0D'],
]

/** Which base16 slot each of the interface's colours is, the lead colour apart. Base16 says
 * what its slots are for (00 the background, 01 a status bar's, 02 a selection's, 03 comments,
 * 05 the text; 08 red, 0A yellow, 0B green, 0C cyan, 0D blue, 0E purple), and this follows
 * it: bars and cards are 01, what's picked out is 02. */
const ROLES: Record<string, string> = {
  background: '00',
  foreground: '05',
  card: '01',
  'card-foreground': '05',
  popover: '01',
  'popover-foreground': '05',
  'primary-foreground': '00',
  secondary: '02',
  'secondary-foreground': '05',
  muted: '01',
  accent: '02',
  'accent-foreground': '05',
  destructive: '08',
  success: '0B',
  border: '02',
  input: '02',
  ring: '03',
  'chart-1': '0D',
  'chart-2': '0C',
  'chart-3': '0B',
  'chart-4': '0A',
  'chart-5': '0E',
}

const base16 = (scheme: string) => fileURLToPath(new URL(`./schemes/base16/${scheme}.yaml`, import.meta.url))
const TWEAKCN = fileURLToPath(new URL('./schemes/tweakcn/registry.json', import.meta.url))

/** A scheme file's sixteen colours by slot. The files are flat YAML, a `baseXX: "#rrggbb"`
 * to a line, which is all of YAML this needs to know. */
function palette(scheme: string): Map<string, string> {
  const slots = new Map<string, string>()
  for (const [, slot, colour] of readFileSync(base16(scheme), 'utf8').matchAll(/^\s*base([0-9A-F]{2}):\s*"(#[0-9a-fA-F]{6})"/gm)) {
    slots.set(slot, colour.toLowerCase())
  }
  if (slots.size !== 16) throw new Error(`${scheme}.yaml: ${slots.size} of base16's 16 colours found`)
  return slots
}

const block = (selector: string, lines: string[]) => `${selector} {\n${lines.map((line) => `\t${line};`).join('\n')}\n}\n`

function fromBase16(selector: string, scheme: string, lead: string): string {
  const slots = palette(scheme)
  const lines = Object.entries(ROLES).map(([role, slot]) => `--${role}: ${slots.get(slot)}`)
  lines.push(`--primary: ${slots.get(lead)}`)
  // The quieter text is the one role base16 has no dependable slot for: 04, "a status bar's
  // text", is a readable grey in some schemes and nearly the background in others. So it's
  // the scheme's own text, part of the way to its own background, which reads in all of them.
  lines.push(`--muted-foreground: color-mix(in oklab, ${slots.get('05')} 68%, ${slots.get('00')})`)
  return block(selector, lines)
}

type Preset = { name: string; title: string; cssVars: { light: Record<string, string>; dark: Record<string, string> } }
/** tweakcn's themes. One of them is a programmers' scheme that base16 has too, and is left
 * to base16, so that scheme is in the list once. */
const presets = (): Preset[] => (JSON.parse(readFileSync(TWEAKCN, 'utf8')).items as Preset[]).filter((p) => !SCHEMES.some(([id]) => id === p.name))

/** The colours of a tweakcn theme this interface has roles for. A theme there says more
 * (type, corner radius, shadows, spacing), which would make it a different interface and not
 * a differently coloured one; only its colours are taken. */
const COLOURS = [...Object.keys(ROLES), 'primary', 'muted-foreground'].filter((role) => role !== 'success')

function fromTweakcn(selector: string, vars: Record<string, string>): string {
  return block(
    selector,
    COLOURS.filter((role) => vars[role]).map((role) => `--${role}: ${vars[role]}`),
  )
}

function css(): string {
  const schemes = SCHEMES.map(([id, name, light, dark, lead]) => {
    const at = `[data-theme='${id}']`
    const rules = light && dark ? [fromBase16(at, light, lead), fromBase16(`${at}.dark`, dark, lead)] : [fromBase16(at, (light ?? dark)!, lead)]
    return `/* ${name} */\n${rules.join('')}`
  })
  const themes = presets().map(({ name, title, cssVars }) => {
    const at = `[data-theme='${name}']`
    return `/* ${title} (tweakcn) */\n${fromTweakcn(at, cssVars.light)}${fromTweakcn(`${at}.dark`, cssVars.dark)}`
  })
  return [...schemes, ...themes].join('\n')
}

/** What the page is told of each scheme: which list it's offered under, and `only`, the one
 * form it comes in where it comes in one. */
const listed = () => [
  ...SCHEMES.map(([id, name, light, dark]) => ({ id, name, group: 'Colour schemes', only: light && dark ? null : light ? 'light' : 'dark' })),
  ...presets().map(({ name, title }) => ({ id: name, name: title, group: 'Themes', only: null })),
]

export function themes(): Plugin {
  // a path of its own ending in .css, so that Vite treats what's loaded as a stylesheet
  const STYLES = '/__themes.css'
  const LIST = '\0virtual:themes'
  return {
    name: 'themes',
    resolveId(id) {
      if (id === 'virtual:themes.css') return STYLES
      if (id === 'virtual:themes') return LIST
    },
    load(id) {
      if (id !== STYLES && id !== LIST) return
      // a scheme file edited while the dev server runs shows at once
      this.addWatchFile(TWEAKCN)
      for (const [, , light, dark] of SCHEMES) for (const scheme of [light, dark]) if (scheme) this.addWatchFile(base16(scheme))
      return id === STYLES ? css() : `export const SCHEMES = ${JSON.stringify(listed())}`
    },
  }
}
