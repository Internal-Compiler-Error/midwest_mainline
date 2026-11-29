// Tests of the page alone, against a fake backend (ui-tests/backend.ts): the page is served
// by Vite and opened in headless Chrome, with every Tauri command answered from a state the
// spec wrote. `pnpm test:ui` runs them; nothing has to be built first. The end-to-end tests
// (wdio.conf.ts, e2e/) are the ones that run the real app.
import { createServer, type ViteDevServer } from 'vite'

// Its own port: 5173 is the dev server's, which `pnpm tauri dev` or the run driver may hold.
// Two runs at once (from two checkouts, say) need a port each, or one is served the other's
// page: `UI_TEST_PORT` gives a run its own.
const PORT = Number(process.env.UI_TEST_PORT ?? 5183)
// A spec that holds the page to a time (`*.timed.ts`) is a run of its own, `pnpm test:ui:timed`,
// one at a time: beside three other browsers on a machine with two cores, a frame takes several
// times what it does alone, and the time says how busy the machine was.
const TIMED = process.env.UI_TIMED === '1'
let server: ViteDevServer | undefined

export const config: WebdriverIO.Config = {
  runner: 'local',
  specs: [TIMED ? './ui-tests/**/*.timed.ts' : './ui-tests/**/*.spec.ts'],
  maxInstances: TIMED ? 1 : 4,
  baseUrl: `http://localhost:${PORT}`,
  capabilities: [
    {
      browserName: 'chrome',
      'goog:chromeOptions': { args: ['--headless=new', '--window-size=1280,900', '--force-dark-mode'] },
    },
  ],
  logLevel: 'warn',
  framework: 'mocha',
  reporters: ['spec'],
  mochaOpts: { ui: 'bdd', timeout: 60_000 },
  async onPrepare() {
    server = await createServer({ server: { port: PORT, strictPort: true }, logLevel: 'warn' })
    await server.listen()
  },
  async onComplete() {
    await server?.close()
  },
}
