// what themes.vite.ts makes at build time

declare module 'virtual:themes.css'

declare module 'virtual:themes' {
  /** The colour schemes beside the default one. `group` is the list a scheme is offered
   * under; `only` says which form it comes in when it comes in one, null when it has both a
   * light and a dark. */
  export const SCHEMES: { id: string; name: string; group: string; only: 'light' | 'dark' | null }[]
}

declare module 'virtual:licences' {
  /** The licences of the fonts and scheme definitions the app carries: whose it is, the list
   * it's shown under, what its terms are called, and the licence's text. */
  export const LICENCES: { name: string; group: string; terms: string; text: string }[]
}
