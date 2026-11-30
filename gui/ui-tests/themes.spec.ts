// A theme is more than colours: it brings its own type, corners and shadows, and type changes
// how wide everything is. So the window is held to the same layout rules in every theme as
// in the app's own.
import { SIZES, layoutProblems } from '../e2e/app'
import { open, settled, trouble, viewport } from './backend'
import { downloading, peer, state, status, tracker, UNSORTED } from './fixtures'
import type { TorrentRow } from '../src/lib/api'

const LONG = 'A.Torrent.With.A.Name.That.Goes.On.For.Rather.A.While.And.Then.Some.More.2160p.WEB-DL.DDP5.1.Atmos.HEVC-GROUP'
const file = (path: string) => ({ path: `${LONG}/${path}`, size: 1_234_567_890, selected: true, priority: 'normal' as const, have: 0, pad: false })
const TORRENTS: TorrentRow[] = [
  downloading(1, LONG, {
    files: [file('Extras/Behind the scenes.mkv'), file(`${LONG}.mkv`)],
    peers: ['45.89.249.13:24796', '[2001:db8:85a3:8d3:1319:8a2e:370:7348]:51413'].map((a) => peer(a)),
    trackers: [tracker('DHT'), tracker('udp://tracker.example.org:1337/announce')],
  }),
  downloading(2, 'seeding.iso', { completed: true, left: 0, verified_pieces: 3000, download_bps: 0 }),
  { id: 3, ...UNSORTED, kind: 'failed', source: `/Users/someone/Downloads/${LONG}.torrent`, error: `${LONG} is already added` },
]

/// Puts a theme on and waits for its type: the fonts are files, fetched when first used.
async function wear(id: string, dark: boolean) {
  await browser.execute(
    async (id, dark) => {
      document.documentElement.dataset.theme = id
      document.documentElement.classList.toggle('dark', dark)
      const style = getComputedStyle(document.documentElement)
      await Promise.all(['--font-sans', '--font-mono'].map((font) => document.fonts.load(`13px ${style.getPropertyValue(font)}`)))
      await document.fonts.ready
      // the colours glide from one theme's to the next's, a third of a second each time; what's
      // looked at is where things end up, so they're put there
      for (const gliding of document.getAnimations()) {
        if (gliding.effect?.getComputedTiming().iterations !== Infinity) gliding.finish()
      }
      // a table sizes its columns from what it measures, a frame after the type changed
      await new Promise((drawn) => requestAnimationFrame(() => requestAnimationFrame(drawn)))
    },
    id,
    dark,
  )
  await settled()
}

describe('a theme', () => {
  it('sets the window in its own type, corners and shadows, and a scheme of colours leaves those alone', async () => {
    await open(state({ torrents: TORRENTS, status }))
    await $('//td[normalize-space()="seeding.iso"]').waitForDisplayed()
    const look = () =>
      browser.execute(() => {
        const style = getComputedStyle(document.documentElement)
        const family = style.fontFamily.split(',')[0].replaceAll('"', '').trim()
        // as a number: the built stylesheet writes 0.625rem as .625rem
        return { family, drawn: document.fonts.check(`13px "${family}"`), radius: parseFloat(style.getPropertyValue('--radius')) }
      })
    const own = await look()
    expect(own).toEqual({ family: 'Inter Variable', drawn: true, radius: 0.625 })

    await wear('mocha-mousse', false)
    expect(await look()).toEqual({ family: 'DM Sans Variable', drawn: true, radius: 0.5 })
    // a font that comes as separate weights and not a variable one
    await wear('quantum-rose', false)
    expect(await look()).toMatchObject({ family: 'Poppins', drawn: true })
    // some themes are set differently in their dark form
    await wear('quantum-rose', true)
    expect(await look()).toMatchObject({ family: 'Quicksand Variable', drawn: true })

    // a row's menu is as wide as what it says, in a wider face too: each item on one line
    await $('(//main//table)[1]//tbody/tr[1]').click({ button: 'right' })
    await $('[role="menu"]').waitForDisplayed()
    await settled()
    const items = await browser.execute(() => [...document.querySelectorAll('[role="menuitem"]')].map((item) => item.getBoundingClientRect().height))
    expect(items.length).toBeGreaterThanOrEqual(5)
    expect(new Set(items).size).toBe(1)
    await browser.keys('Escape')
    await $('[role="menu"]').waitForDisplayed({ reverse: true })

    await wear('gruvbox', true)
    expect(await look()).toEqual(own)
    // nothing was fetched from anywhere but the app itself
    const fetched = await browser.execute(() => performance.getEntriesByType('resource').map((entry) => new URL(entry.name).origin))
    expect([...new Set(fetched)]).toEqual([await browser.execute(() => location.origin)])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('keeps everything in the window in its place, whichever theme and at every window size', async function () {
    this.timeout(300_000)
    await open(state({ torrents: TORRENTS, status: { ...status, download_bps: 123_456_789, upload_bps: 98_765_432 } }))
    await $('//td[normalize-space()="seeding.iso"]').click()
    await $(`//td[normalize-space()="${LONG}"]`).click()
    await $('[role="separator"][aria-label="details height"]').waitForDisplayed()
    await $('button[title="settings"]').click()
    await $('#theme').click()
    await $('button[data-theme="gruvbox"]').waitForDisplayed()
    const themes = await browser.execute(() => [...document.querySelectorAll<HTMLElement>('button[data-theme]')].map((card) => card.dataset.theme))
    await browser.keys('Escape')
    await $('button[data-theme="gruvbox"]').waitForDisplayed({ reverse: true })
    await browser.keys('Escape')
    await $('#theme').waitForDisplayed({ reverse: true })

    const found: string[] = []
    // the two forms of a theme differ in colour and now and then in type; each is tried,
    // across the sizes between them. Size by size, since the window is slow to resize and
    // a theme quick to put on.
    for (const [i, size] of SIZES.entries()) {
      await viewport(size)
      for (const id of themes) {
        await wear(id!, i % 2 === 1)
        for (const part of ['main', 'footer']) {
          found.push(...(await layoutProblems(part)).map((problem) => `${id} at ${size.join('×')}: ${problem}`))
        }
      }
    }
    expect(found).toEqual([])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
