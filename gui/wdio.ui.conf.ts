// Tests of the page alone, against a fake backend (ui-tests/backend.ts): the page is served
// by Vite and opened in headless Chrome, with every Tauri command answered from a state the
// spec wrote. `pnpm test:ui` runs them; nothing has to be built first. The end-to-end tests
// (wdio.conf.ts, e2e/) are the ones that run the real app.
import { createServer, type ViteDevServer } from 'vite'

// Its own port: 5173 is the dev server's, which `pnpm tauri dev` or the run driver may hold.
// Two runs at once (from two checkouts, say) need a port each, or one is served the other's
// page: `UI_TEST_PORT` gives a run its own.
const PORT = Number(process.env.UI_TEST_PORT ?? 5183)
let server: ViteDevServer | undefined

export const config: WebdriverIO.Config = {
  runner: 'local',
  specs: ['./ui-tests/**/*.spec.ts'],
  maxInstances: 4,
  // how long a wait for something to show may take: four browsers and Vite share a CI
  // runner's four cores, and the default five seconds has been too few there
  waitforTimeout: 15_000,
  baseUrl: `http://localhost:${PORT}`,
  capabilities: [
    {
      browserName: 'chrome',
      'goog:chromeOptions': {
        args: [
          '--headless=new',
          '--window-size=1280,900',
          '--force-dark-mode',
          // Chrome slows the timers and stops the frames of a window it takes to be in the
          // background, which one of four headless ones can be: a fade then never ends, and a
          // row waits for a beat that doesn't come
          '--disable-background-timer-throttling',
          '--disable-backgrounding-occluded-windows',
          '--disable-renderer-backgrounding',
        ],
      },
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
