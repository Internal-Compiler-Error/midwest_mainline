// Tests of the page alone, against a fake backend (ui-tests/backend.ts): the page is opened
// in headless Chrome, with every Tauri command answered from a state the spec wrote.
// `pnpm test:ui` runs them, building the page itself first. The end-to-end tests
// (wdio.conf.ts, e2e/) are the ones that run the real app.
import { createServer as createNetServer, type AddressInfo } from 'node:net'
import { availableParallelism } from 'node:os'
import { build, createServer, preview } from 'vite'

// A port of the run's own, whichever is free: two runs at once (from two checkouts, say) on
// one port and one is served the other's page, until that one finishes and takes it away.
// The workers read this file again, and find in the environment what was picked here.
process.env.UI_TEST_PORT ??= String(await freePort())
const PORT = Number(process.env.UI_TEST_PORT)

function freePort(): Promise<number> {
  return new Promise((found, failed) => {
    const probe = createNetServer().once('error', failed)
    probe.listen(0, () => {
      const { port } = probe.address() as AddressInfo
      probe.close(() => found(port))
    })
  })
}

// A spec that holds the page to a time (`*.timed.ts`) is a run of its own, `pnpm test:ui:timed`,
// one at a time: beside three other browsers on a machine with two cores, a frame takes several
// times what it does alone, and the time says how busy the machine was.
const TIMED = process.env.UI_TIMED === '1'
// The page as it ships, built once for the run (some ten seconds): the dev server's page loads
// in two seconds where the built one takes a fifth of one, and every spec loads it for each
// test. `UI_DEV=1` serves from the dev server instead, with no build to wait for, which is the
// quicker of the two only for a short spec run by itself. The timed spec stays on the dev
// server: it loads the page twice, and its limits were set against that page.
const DEV = TIMED || process.env.UI_DEV === '1'
// its own, so a run never serves (or replaces) the `dist` the app is built from
const BUILT = 'node_modules/.ui-tests/dist'
let server: { close: () => Promise<void> } | undefined

export const config: WebdriverIO.Config = {
  runner: 'local',
  specs: [TIMED ? './ui-tests/**/*.timed.ts' : './ui-tests/**/*.spec.ts'],
  // a browser and its driver keep about two cores busy
  maxInstances: TIMED ? 1 : Math.max(4, Math.floor(availableParallelism() / 2)),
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
    try {
      if (DEV) {
        const dev = await createServer({ server: { port: PORT, strictPort: true }, logLevel: 'warn' })
        await dev.listen()
        server = dev
      } else {
        await build({ build: { outDir: BUILT, emptyOutDir: true, chunkSizeWarningLimit: Infinity }, logLevel: 'warn' })
        server = await preview({ build: { outDir: BUILT }, preview: { port: PORT, strictPort: true }, logLevel: 'warn' })
      }
    } catch (e) {
      // the runner would log this and go on, to fail every spec on a page that isn't there
      console.error(e)
      process.exit(1)
    }
  },
  async onComplete() {
    await server?.close()
  },
}
