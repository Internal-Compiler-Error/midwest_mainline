// What the page may cost in WebKit, which is what the app's window is (WebKitGTK on Linux,
// WKWebView on macOS) and what the other page tests, Chrome's, don't run. The built page is
// opened in WebKitGTK's own MiniBrowser with the fake backend (../backend.ts) and a busy
// download (session.ts) put in before it, and watched from outside: the console for the
// page's word that it's alive, /proc for what its process holds. `pnpm test:webkit` runs it,
// in eight minutes; see ../README.md.
//
// Two faults are what it's for (docs/adr/0003-what-a-front-end-asks-for.md): a table that
// locked the page up while it was scrolled, and finished animations that WebKit kept. Chrome
// showed neither.
import { execFileSync, spawn } from 'node:child_process'
import { existsSync, mkdtempSync, openSync, readFileSync, readSync, readdirSync, rmSync, writeFileSync, closeSync } from 'node:fs'
import { createServer, type AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { basename, join } from 'node:path'
import { parseArgs } from 'node:util'
import { build, preview } from 'vite'
import { install } from '../backend'
import { downloading, peer, state, tracker } from '../fixtures'
import { BEAT_MS, MARK, session, type Beat } from './session'

const { values: options } = parseArgs({
  options: {
    /** seconds the page is left to fill what it keeps (a minute of every rate, and more) */
    'warm-up': { type: 'string', default: '180' },
    /** seconds, after those, over which its process may not grow */
    measure: { type: 'string', default: '300' },
    /** opens the window through Hyprland, floating and unfocused, on `workspace` or else on
     * the workspace showing on a monitor other than the focused one */
    hyprland: { type: 'boolean', default: false },
    workspace: { type: 'string' },
    /** opens the window on a display of its own (`xvfb-run`), as is done anyway where there's
     * no display */
    xvfb: { type: 'boolean', default: false },
  },
})
const WARM_UP_S = Number(options['warm-up'])
const MEASURE_S = Number(options.measure)
if (!(WARM_UP_S >= 0 && MEASURE_S >= 20)) {
  console.error('--warm-up and --measure are seconds, and --measure at least 20')
  process.exit(2)
}

/// The limits, loose: to catch a change of kind and not one of degree. As measured, the page
/// is level within 25 MB from its third minute on; with the animations kept it grew 50 MB a
/// minute, and the table that couldn't settle stopped the page within ten seconds.
const GROWTH_MB_A_MINUTE = 10
/// a page that doesn't answer for this long is locked up
const SILENCE_S = 15
/// no run is let past this: the fault this is here for took a machine down by its memory
const MOST_MB = 1500
const PEERS = 500

const BUILT = 'node_modules/.webkit-budget/dist'
const BROWSERS = [
  process.env.MINIBROWSER,
  '/usr/lib/webkit2gtk-4.1/MiniBrowser',
  '/usr/lib/x86_64-linux-gnu/webkit2gtk-4.1/MiniBrowser',
  '/usr/lib/aarch64-linux-gnu/webkit2gtk-4.1/MiniBrowser',
  '/usr/libexec/webkit2gtk-4.1/MiniBrowser',
]

class Failed extends Error {}

const sleep = (ms: number) => new Promise((done) => setTimeout(done, ms))
/// whether a shell command ends well
const works = (command: string) => {
  try {
    execFileSync('sh', ['-c', command], { stdio: 'ignore' })
    return true
  } catch {
    return false
  }
}

function freePort(): Promise<number> {
  return new Promise((found, failed) => {
    const probe = createServer().once('error', failed)
    probe.listen(0, '127.0.0.1', () => {
      const { port } = probe.address() as AddressInfo
      probe.close(() => found(port))
    })
  })
}

// --- the processes, as /proc has them ---

type Process = { pid: number; parent: number; command: string[] }

function processes(): Process[] {
  const all: Process[] = []
  for (const name of readdirSync('/proc')) {
    if (!/^\d+$/.test(name)) continue
    try {
      // the name, in brackets, may hold anything; the parent is the second field after it
      const stat = readFileSync(`/proc/${name}/stat`, 'utf8')
      const parent = Number(stat.slice(stat.lastIndexOf(')') + 2).split(' ')[1])
      const command = readFileSync(`/proc/${name}/cmdline`, 'utf8').split('\0')
      all.push({ pid: Number(name), parent, command })
    } catch {
      // gone between the listing and the reading
    }
  }
  return all
}

/// `root` and everything started under it
function family(root: number, all = processes()): Process[] {
  const found = all.filter((p) => p.pid === root)
  for (let i = 0; i < found.length; i++) found.push(...all.filter((p) => p.parent === found[i].pid))
  return found
}

/// Not by the kernel's name for a process, which stops at fifteen letters (`WebKitWebProces`).
const is = (p: Process, program: string) => basename(p.command[0] ?? '') === program

/// what a process holds that is its own and backed by no file, in MB
function anonymous(pid: number): number | null {
  try {
    const kb = /^Pss_Anon:\s+(\d+) kB/m.exec(readFileSync(`/proc/${pid}/smaps_rollup`, 'utf8'))
    return kb ? Number(kb[1]) / 1024 : null
  } catch {
    return null
  }
}

function stop(pids: number[], signal: NodeJS.Signals) {
  for (const pid of pids) {
    try {
      process.kill(pid, signal)
    } catch {
      // already gone
    }
  }
}

// --- the page ---

/// The built page with the fake backend and the session put in before its own script.
function page(html: string): string {
  const peers = Array.from({ length: PEERS }, (_, i) => peer(`10.1.${i >> 8}.${i & 255}:6881`))
  const trackers = Array.from({ length: 4 }, (_, i) => tracker(`udp://t${i}.example.org:1337/announce`))
  const initial = JSON.stringify(state({ torrents: [downloading(1, 'busy.iso', { peers, trackers })] }))
  const script = [
    // tsx names each function it compiles through a helper that the page doesn't have
    'var __name = (f) => f;',
    `(${install.toString()})(${JSON.stringify(initial)}, ${JSON.stringify(String(Date.now()))});`,
    `(${session.toString()})(${JSON.stringify(MARK)}, ${BEAT_MS})`,
  ]
    .join('\n')
    // what would end the script early, were it ever in a string of the state
    .replaceAll('</', '<\\/')
  const at = html.indexOf('<script type="module"')
  if (at < 0) throw new Failed("the built page has no module script to put the fake backend before: has Vite's output changed?")
  return `${html.slice(0, at)}<script>\n${script}\n</script>\n${html.slice(at)}`
}

// --- the window ---

/// Starts `script` where its window gets drawn. A window that isn't (a hidden workspace, a
/// minimised window) is given no frames, and the page behind it changes nothing.
function open(script: string) {
  if (options.hyprland) {
    type Monitor = { focused: boolean; activeWorkspace: { id: number } }
    const monitors = JSON.parse(execFileSync('hyprctl', ['monitors', '-j'], { encoding: 'utf8' })) as Monitor[]
    const workspace = options.workspace ?? (monitors.find((m) => !m.focused) ?? monitors[0]).activeWorkspace.id
    const rules = `{ float = true, no_initial_focus = true, workspace = "${workspace} silent", size = { 1280, 900 } }`
    execFileSync('hyprctl', ['eval', `hl.exec_cmd([==[sh ${script}]==], ${rules})`], { stdio: 'ignore' })
    return
  }
  const display = process.env.WAYLAND_DISPLAY || process.env.DISPLAY
  if (options.xvfb || !display) {
    if (!works('command -v xvfb-run')) throw new Failed('there is no display to open the window on, and no xvfb-run to make one')
    spawn('xvfb-run', ['-a', '-s', '-screen 0 1280x900x24', 'sh', script], { stdio: 'ignore', detached: true }).unref()
    return
  }
  spawn('sh', [script], { stdio: 'ignore', detached: true }).unref()
}

// --- the run ---

const median = (of: number[]) => [...of].sort((a, b) => a - b)[Math.floor(of.length / 2)]

async function run() {
  const browser = BROWSERS.find((path) => path && existsSync(path))
  if (!browser) throw new Failed(`WebKitGTK's MiniBrowser isn't at any of:\n  ${BROWSERS.filter(Boolean).join('\n  ')}\nMINIBROWSER names another place.`)

  console.log('building the page')
  await build({ build: { outDir: BUILT, emptyOutDir: true, chunkSizeWarningLimit: Infinity }, logLevel: 'warn' })
  writeFileSync(join(BUILT, 'index.html'), page(readFileSync(join(BUILT, 'index.html'), 'utf8')))
  const port = await freePort()
  const server = await preview({ build: { outDir: BUILT }, preview: { port, strictPort: true, host: '127.0.0.1' }, logLevel: 'warn' })
  // the address is this run's alone, and is what its browser is known by among any others
  const url = `http://127.0.0.1:${port}/?run=${process.pid}`

  const scratch = mkdtempSync(join(tmpdir(), 'baikor-webkit-'))
  const pidFile = join(scratch, 'pid')
  const logFile = join(scratch, 'console')
  writeFileSync(logFile, '')
  // The browser stops by itself two minutes after the run should have, whatever becomes of
  // this script, and where the user's systemd is there to hold it to it, it and its processes
  // get no more memory than the limit and a little.
  const lifetime = WARM_UP_S + MEASURE_S + 120
  const scope = `systemd-run --user --scope --quiet -p MemoryMax=${MOST_MB + 500}M -p MemorySwapMax=0`
  const capped = works(`${scope} true`) ? `${scope} ` : ''
  const script = join(scratch, 'open.sh')
  writeFileSync(
    script,
    [
      `echo $$ > '${pidFile}'`,
      `export XDG_DATA_HOME='${scratch}/data' XDG_CACHE_HOME='${scratch}/cache'`,
      `exec ${capped}timeout -k 5 ${lifetime} '${browser}' --enable-write-console-messages-to-stdout=true '${url}' > '${logFile}' 2>&1`,
    ].join('\n'),
  )

  /// every process of this run's browser, however it was started
  const ours = () => {
    const all = processes()
    const roots = all.filter((p) => p.command.includes(url) && (is(p, 'MiniBrowser') || is(p, 'timeout')))
    return [...new Set(roots.flatMap((root) => family(root.pid, all)).map((p) => p.pid))]
  }
  const close = async () => {
    stop(ours(), 'SIGTERM')
    for (let waited = 0; waited < 3000 && ours().length > 0; waited += 200) await sleep(200)
    stop(ours(), 'SIGKILL')
    await server.close()
    rmSync(scratch, { recursive: true, force: true })
  }
  for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP'] as const) {
    process.once(signal, () => void close().finally(() => process.exit(130)))
  }

  const log = openSync(logFile, 'r')
  let read = 0
  let pending = ''
  /// what the page and the browser have printed since the last look, line by line
  const lines = () => {
    const chunk = Buffer.alloc(1 << 20)
    const fresh: string[] = []
    for (let n; (n = readSync(log, chunk, 0, chunk.length, read)) > 0; read += n) pending += chunk.toString('utf8', 0, n)
    const whole = pending.split('\n')
    pending = whole.pop() ?? ''
    fresh.push(...whole)
    return fresh
  }
  /// the last of what was printed that isn't the page's word that it's alive, for a failure
  const said: string[] = []

  try {
    console.log(`opening it in ${browser}`)
    open(script)

    const samples: { at: number; mb: number }[] = []
    let beat: Beat | undefined
    let start = 0
    let lastBeat = Date.now()
    let stalled = 0
    let lastRows = { at: Date.now(), rows: 0 }
    let web: number | undefined
    let mb = 0
    let minute = 0
    const opened = Date.now()
    /// `quiet`: without the browser's last words, where they'd have nothing to do with it
    const fail = (why: string, quiet = false): never => {
      const tail = said.length && !quiet ? `\nThe last the browser printed:\n${said.map((line) => `  ${line.slice(0, 400)}`).join('\n')}` : ''
      throw new Failed(why + tail)
    }

    for (;;) {
      await sleep(1000)
      const now = Date.now()

      for (const line of lines()) {
        const at = line.indexOf(MARK)
        if (at < 0) {
          said.push(line)
          if (said.length > 12) said.shift()
          if (line.includes('effect_update_depth_exceeded')) fail('The page ran an update that set itself off again without end (effect_update_depth_exceeded).')
          continue
        }
        const next = JSON.parse(line.slice(at + MARK.length)) as Beat
        if (next.errors.length > 0) fail(`The page reported errors:\n  ${next.errors.join('\n  ')}`)
        if (next.unknown.length > 0) fail(`The page called commands the fake backend doesn't know: ${next.unknown.join(', ')}`)
        if (!next.scrolling && now - opened > 20_000) fail('The peers table never came up to be scrolled.')
        stalled = beat && next.frames === beat.frames ? stalled + 1 : 0
        if (stalled >= 2) fail("The page is given no frames to draw: its window isn't showing on any screen (a hidden workspace, a minimised window).")
        if (next.rows > lastRows.rows) lastRows = { at: now, rows: next.rows }
        if (!beat) start = now
        beat = next
        lastBeat = now
      }

      if (!beat) {
        if (now - opened > 40_000) fail(existsSync(pidFile) ? 'The page said nothing in its first 40 s.' : 'The browser was never started.')
        continue
      }
      if (now - lastBeat > SILENCE_S * 1000) {
        fail(`The page has been silent for ${SILENCE_S} s: it is locked up. It last said it was alive ${Math.round((lastBeat - start) / 1000)} s into the run, and its process holds ${Math.round(mb)} MB.`)
      }
      if (now - lastRows.at > 45_000) fail('No row has been built for 45 s: the peers are not being scrolled.')

      // the page's own process: the one of the browser's that grows into hundreds of megabytes
      const sizes = ours()
        .map((pid) => ({ pid, mb: is(processes().find((p) => p.pid === pid) ?? { pid, parent: 0, command: [] }, 'WebKitWebProcess') ? anonymous(pid) : null }))
        .filter((p): p is { pid: number; mb: number } => p.mb !== null)
      if (sizes.length === 0) fail(web ? "The page's process is gone: it crashed, or was stopped for the memory it took." : "The page's process (WebKitWebProcess) wasn't found under the browser.")
      mb = sizes.reduce((sum, p) => sum + p.mb, 0)
      web = sizes[0].pid
      if (mb > MOST_MB) fail(`The page's process holds ${Math.round(mb)} MB, past the ${MOST_MB} MB any run is stopped at.`, true)

      const at = (now - start) / 1000
      samples.push({ at, mb })
      if (at >= (minute + 1) * 60) {
        minute++
        console.log(`  minute ${minute}: ${Math.round(mb)} MB, ${beat.rows.toLocaleString('en')} rows built`)
      }
      if (at < WARM_UP_S + MEASURE_S) continue

      // each end by the middle of half a minute's readings: a collection comes and goes in less
      const window = Math.min(30, MEASURE_S / 2)
      const before = median(samples.filter((s) => s.at >= WARM_UP_S && s.at < WARM_UP_S + window).map((s) => s.mb))
      const after = median(samples.filter((s) => s.at >= WARM_UP_S + MEASURE_S - window).map((s) => s.mb))
      const growth = ((after - before) / (MEASURE_S - window)) * 60
      const figures = `${Math.round(before)} MB at ${WARM_UP_S} s, ${Math.round(after)} MB at ${WARM_UP_S + MEASURE_S} s: ${growth.toFixed(1)} MB a minute`
      // so written that no figure at all (no reading at one end) isn't a pass
      if (!(growth <= GROWTH_MB_A_MINUTE)) fail(`The page's process keeps growing. ${figures}, where ${GROWTH_MB_A_MINUTE} is let pass.`, true)
      console.log(`passed: ${figures} (${GROWTH_MB_A_MINUTE} is let pass), ${beat.rows.toLocaleString('en')} rows built, no error`)
      return
    }
  } finally {
    closeSync(log)
    await close()
  }
}

try {
  await run()
  process.exit(0)
} catch (e) {
  if (!(e instanceof Failed)) throw e
  console.error(`FAILED: ${e.message}`)
  process.exit(1)
}
