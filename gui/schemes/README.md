# Colour schemes

Other people's definitions of the colour schemes the app offers, kept as their authors
publish them. `../themes.vite.ts` turns them into the app's stylesheet at build time; nothing
here is edited by hand.

| Folder | From | Licence |
| --- | --- | --- |
| `base16/` | [tinted-theming/schemes](https://github.com/tinted-theming/schemes), `base16/` on the `spec-0.11` branch | MIT (`base16/LICENSE`) |
| `tweakcn/` | [jnsahaj/tweakcn](https://github.com/jnsahaj/tweakcn), `public/r/registry.json` | Apache-2.0 (`tweakcn/LICENSE`) |

A base16 scheme is colours and nothing else. A tweakcn theme is taken whole: colours, fonts,
corner radius, shadows, letter spacing. Its fonts are not in this folder: each is a
[Fontsource](https://fontsource.org) package among `../package.json`'s dependencies
(`@fontsource-variable/*`, or `@fontsource/*` for a font with no variable version), bundled
into the app with every script it covers and never fetched from the network. The build stops
if a theme names a font that is neither a system font nor an installed package, so a new
registry that brings a new font needs its package added. The fonts are under the SIL Open Font
Licence, bar Ubuntu Mono, which is under the Ubuntu Font Licence; each package carries its
own.

Those licences ask that their text go wherever the fonts do. The build gathers them, with the
two licences in this folder, into `../src-tauri/FONT-AND-THEME-LICENCES.txt`, which is kept in
the repository and ships in the app's bundle as a resource.

To add a base16 scheme, drop its `.yaml` (and its light or dark twin) into `base16/` and add
a line to `SCHEMES` in `themes.vite.ts`. To update tweakcn's themes, replace `registry.json`
with the current one.
