// End-to-end tests of the real app: WebdriverIO drives the window of a test build
// (`pnpm build:e2e`, the only build with a WebDriver server in it) with the real session
// behind it. `pnpm test:e2e` runs them; see e2e/README.md.
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

// One scratch home for the whole run, made by the launcher and inherited by its workers and
// by the app they start: its own data directory (so it's a client apart from the user's, see
// the single-instance rule in src-tauri/src/main.rs), nothing on the network that a test
// didn't ask for, and downloads that go nowhere near the user's folders.
if (!process.env.E2E_HOME) {
  const home = mkdtempSync(join(tmpdir(), 'downloader-e2e-'))
  mkdirSync(join(home, 'data'))
  mkdirSync(join(home, 'downloads'))
  writeFileSync(
    join(home, 'data', 'settings.json'),
    JSON.stringify({
      download_dir: join(home, 'downloads'),
      listen_port: 0,
      dht: false,
      utp: false,
      port_mapping: false,
      // the specs' stand-in peers speak the plain handshake
      encryption: 'disabled',
    }),
  )
  process.env.E2E_HOME = home
  process.env.DOWNLOADER_DATA_DIR = join(home, 'data')
  // WebKit stops painting a window that's fully covered, and a page that isn't painting
  // never shows the dialog a test is waiting for; the app keeps its window on top for this
  process.env.DOWNLOADER_WINDOW_ON_TOP = '1'
}

export const config: WebdriverIO.Config = {
  runner: 'local',
  specs: ['./e2e/**/*.spec.ts'],
  // scratch specs, run by name with --spec
  exclude: ['./e2e/**/zz-*.spec.ts'],
  // one app at a time: they'd share the data directory, which only one session may hold
  maxInstances: 1,
  capabilities: [{ browserName: 'tauri' }],
  services: [
    [
      'tauri',
      {
        appBinaryPath: '../target/e2e/debug/downloader-gui',
        driverProvider: 'embedded',
        captureBackendLogs: true,
        backendLogLevel: 'warn',
      },
    ],
  ],
  logLevel: 'warn',
  framework: 'mocha',
  reporters: ['spec'],
  mochaOpts: { ui: 'bdd', timeout: 60_000 },
}
