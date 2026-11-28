// The colour schemes, made at build time from other people's definitions of them, so that
// nothing about a scheme's colours is written here:
//
// - schemes/base16: the programmers' schemes (Gruvbox, Solarized, ...), as base16 scheme
//   files from github.com/tinted-theming/schemes, each one the scheme's colours as its own
//   maintainers or the base16 project give them. This file only says which files make up
//   which scheme, and which of base16's sixteen slots plays which of the interface's roles.
// - schemes/tweakcn: themes designed for this very set of roles (they're shadcn's), as the
//   registry of github.com/jnsahaj/tweakcn publishes them. Those are taken as they are, whole:
//   a theme there is type, corners and shadows as well as colours, and its fonts are carried
//   in the app (Fontsource packages), never fetched from anywhere.
//
// A new scheme is a file dropped in and, for a base16 one, a line in `SCHEMES`.
//
// Three modules come out of it: `virtual:themes.css`, the schemes as CSS (`data-theme` on
// <html> names the scheme, the `dark` class picks its form); `virtual:themes`, the list of
// them for the settings to offer; and `virtual:licences`, the licences of all of it and of
// the fonts, for the app to show.
import { existsSync, readFileSync, writeFileSync } from 'node:fs'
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

/** The fonts a theme may name that the machine is left to supply: CSS's generic families and
 * the ones systems come with, which themes list as fallbacks. Any other name has to be a
 * font this app carries, or the build stops: a theme quietly shown in the wrong type is
 * worse than no build. */
const SYSTEM = new Set([
  ...['serif', 'sans-serif', 'monospace', 'system-ui', 'ui-serif', 'ui-sans-serif', 'ui-monospace', '-apple-system', 'BlinkMacSystemFont'],
  ...['Georgia', 'Cambria', 'Times', 'Times New Roman', 'Arial', 'Helvetica Neue', 'Segoe UI', 'Noto Sans'],
  ...['Menlo', 'Monaco', 'Consolas', 'SFMono-Regular', 'Courier New', 'Liberation Mono'],
  ...['Apple Color Emoji', 'Segoe UI Emoji', 'Segoe UI Symbol', 'Noto Color Emoji'],
])

/** what a licence is called, by the short name packages give it */
const TERMS: Record<string, string> = { 'OFL-1.1': 'SIL Open Font Licence 1.1', 'UFL-1.0': 'Ubuntu Font Licence 1.0' }

type Font = { family: string; faces: string; licence: string; terms: string }
/** A font the app carries, by the name themes call it: a Fontsource package among the
 * dependencies, the variable one where the font has one and else its static weights. The
 * package's stylesheets are every script the font covers, each a file of its own that the
 * page fetches (from the app's own bundle) only when it shows text in that script, in that
 * font. `family` is the name the package registers the font under, which for a variable one
 * isn't the font's plain name; `faces` is its @font-face rules, with the files' addresses
 * made ones that resolve from anywhere and the .woff copies dropped: every webview this runs
 * in reads .woff2, and a file that's named gets bundled whether or not it's ever fetched.
 * `licence` is the package's LICENSE file: the font's own copyright line and its terms, and
 * `terms` is what those terms are called. */
function carried(name: string): Font | null {
  const slug = name.toLowerCase().replaceAll(' ', '-')
  for (const [scope, wanted] of [
    ['@fontsource-variable', ['index']],
    ['@fontsource', ['400', '500', '600', '700']],
  ] as const) {
    const dir = fileURLToPath(new URL(`./node_modules/${scope}/${slug}/`, import.meta.url))
    const sheets = wanted.filter((sheet) => existsSync(`${dir}${sheet}.css`)).map((sheet) => readFileSync(`${dir}${sheet}.css`, 'utf8'))
    if (!sheets.length) continue
    const family = /font-family:\s*'([^']+)'/.exec(sheets[0])?.[1]
    if (!family) throw new Error(`${scope}/${slug}: no font-family in its stylesheet`)
    const faces = sheets
      .join('\n')
      .replaceAll(/,\s*url\([^)]*\.woff\)\s*format\('woff'\)/g, '')
      .replaceAll('url(./files/', `url(${scope}/${slug}/files/`)
    const terms = JSON.parse(readFileSync(`${dir}package.json`, 'utf8')).license as string
    return { family, faces, licence: readFileSync(`${dir}LICENSE`, 'utf8').trim(), terms: TERMS[terms] ?? terms }
  }
  return null
}

/** A theme's font stack with each font the app carries under the name its package gives it,
 * and those fonts noted in `used`. */
function stack(theme: string, fonts: string, used: Map<string, Font>): string {
  return fonts
    .split(',')
    .map((part) => {
      const name = part.trim().replace(/^(['"])(.*)\1$/, '$2')
      if (SYSTEM.has(name)) return part.trim()
      const font = used.get(name) ?? carried(name)
      if (!font) throw new Error(`${theme} wants the font "${name}", which isn't a system font and has no Fontsource package installed`)
      used.set(name, font)
      return `'${font.family}'`
    })
    .join(', ')
}

/** A tweakcn theme, all of it: its colours, its type, how round its corners are, its shadows
 * and its spacing. The names are the ones this interface's stylesheet already goes by (both
 * are shadcn's), so they're passed through as they come, the font stacks apart. */
function fromTweakcn(selector: string, theme: string, vars: Record<string, string>, used: Map<string, Font>): string {
  return block(
    selector,
    Object.entries(vars).map(([name, value]) => `--${name}: ${name.startsWith('font-') ? stack(theme, value, used) : value}`),
  )
}

/** The stylesheet, and the fonts it turned out to need, by the names themes call them. */
function css(): { styles: string; used: Map<string, Font> } {
  const schemes = SCHEMES.map(([id, name, light, dark, lead]) => {
    const at = `[data-theme='${id}']`
    const rules = light && dark ? [fromBase16(at, light, lead), fromBase16(`${at}.dark`, dark, lead)] : [fromBase16(at, (light ?? dark)!, lead)]
    return `/* ${name} */\n${rules.join('')}`
  })
  const used = new Map<string, Font>()
  const themes = presets().map(({ name, title, cssVars }) => {
    const at = `[data-theme='${name}']`
    return `/* ${title} (tweakcn) */\n${fromTweakcn(at, title, cssVars.light, used)}${fromTweakcn(`${at}.dark`, title, cssVars.dark, used)}`
  })
  const fonts = [...used.values()].map((font) => font.faces)
  return { styles: [...fonts, ...schemes, ...themes].join('\n'), used }
}

const NOTICES = fileURLToPath(new URL('./src-tauri/FONT-AND-THEME-LICENCES.txt', import.meta.url))

type Licence = { name: string; group: string; terms: string; text: string }
/** The licences of what the app carries of other people's here: every font, and the two sets
 * of scheme definitions. */
function licences(used: Map<string, Font>): Licence[] {
  // the app's own face comes in by app.css, whether or not a theme asks for it too
  const fonts = new Map([...used, ['Inter', carried('Inter')!]])
  const scheme = (folder: string) => readFileSync(new URL(`./schemes/${folder}/LICENSE`, import.meta.url), 'utf8').trim()
  return [
    ...[...fonts].sort(([a], [b]) => a.localeCompare(b)).map(([name, font]) => ({ name, group: 'Fonts', terms: font.terms, text: font.licence })),
    { name: 'base16 schemes, from tinted-theming', group: 'Colour schemes and themes', terms: 'MIT Licence', text: scheme('base16') },
    { name: 'Themes, from tweakcn', group: 'Colour schemes and themes', terms: 'Apache Licence 2.0', text: scheme('tweakcn') },
    // the flags a peer's country is shown by (src/lib/countries.svelte.ts)
    { name: 'Flags, from flag-icons', group: 'Pictures', terms: 'MIT Licence', text: readFileSync(new URL('./node_modules/flag-icons/LICENSE', import.meta.url), 'utf8').trim() },
  ]
}

/** The same as one file to read. The fonts' licences ask that their text go wherever the
 * fonts do, so this ships in the app's bundle (it's among the resources in tauri.conf.json). */
function notices(all: Licence[]): string {
  const rule = '='.repeat(78)
  return [
    "This application includes the fonts, colour scheme definitions and pictures below, each\nunder its own licence. Made by gui/themes.vite.ts from the licence files of what is bundled; not\nedited by hand.\n",
    ...all.map(({ name, terms, text }) => `${rule}\n${name}: ${terms}\n${rule}\n\n${text}\n`),
  ].join('\n')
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
  const LICENCES = '\0virtual:licences'
  return {
    name: 'themes',
    resolveId(id) {
      if (id === 'virtual:themes.css') return STYLES
      if (id === 'virtual:themes') return LIST
      if (id === 'virtual:licences') return LICENCES
    },
    // The notices are kept in the repository and brought up to date by any build or dev
    // server: Tauri wants a resource to exist before the page has ever been built.
    buildStart() {
      const text = notices(licences(css().used))
      if (!existsSync(NOTICES) || readFileSync(NOTICES, 'utf8') !== text) writeFileSync(NOTICES, text)
    },
    load(id) {
      if (id === LICENCES) return `export const LICENCES = ${JSON.stringify(licences(css().used))}`
      if (id !== STYLES && id !== LIST) return
      // a scheme file edited while the dev server runs shows at once
      this.addWatchFile(TWEAKCN)
      for (const [, , light, dark] of SCHEMES) for (const scheme of [light, dark]) if (scheme) this.addWatchFile(base16(scheme))
      return id === STYLES ? css().styles : `export const SCHEMES = ${JSON.stringify(listed())}`
    },
  }
}
