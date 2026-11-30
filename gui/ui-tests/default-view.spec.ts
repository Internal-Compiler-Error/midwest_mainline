// The window a power user opens: a torrent's essentials first, its peers, trackers and swarm
// below. The client's own diagnostics (charts, log) are a view of their own, shown in place
// of the torrents when asked for and never over them (MID-20).
import { SIZES, layoutProblems } from '../e2e/app'
import type { TimeLeft, TorrentRow } from '../src/lib/api'
import { calls, open, reload, settled, trouble, viewport } from './backend'
import { downloading, peer, state, status, tracker } from './fixtures'

/// what the diagnostics view is made of
const JARGON = ['Insights', 'Console', 'Back to torrents']

const TORRENTS: TorrentRow[] = [
  downloading(1, 'film.mkv', {
    left: 600_000_000,
    download_bps: 2_000_000,
    peers: ['1.2.3.4:6881', '5.6.7.8:6881'].map((addr) => peer(addr)),
    trackers: [tracker('DHT'), tracker('udp://tracker.example.org:1337/announce')],
  }),
  downloading(2, 'ubuntu.iso', { completed: true, left: 0, verified_pieces: 3000, total_size: 6_000_000_000 }),
  { ...downloading(3, 'paused.iso', { total_size: 700_000_000 }), kind: 'paused', reason: 'user' },
]

const text = () => browser.execute(() => document.body.innerText)
// the torrents' table is the first in the window; the peers' and trackers' come after
const names = () => $$('(//main//table)[1]//tbody/tr/td[1]').map((cell) => cell.getText())
/// whose details are showing, once they've come to rest (on their way up they aren't read)
const heading = async () => {
  await settled()
  return $('main h2').getText()
}

describe('the time a download has left', () => {
  it('is the likely time with an error bar through it, each end labelled, open where no end can be named', async () => {
    const left = (id: number, time_left: TimeLeft | null) => downloading(id, `${id}.iso`, { time_left })
    await open(
      state({
        torrents: [
          left(1, { likely: 300, soonest: 240, latest: 540 }),
          left(2, { likely: 40, soonest: 40, latest: 40 }),
          left(3, { likely: 5000, soonest: 4000, latest: null }),
          left(4, { likely: 50, soonest: 45, latest: 200 }),
          left(5, null),
        ],
      }),
    )
    // each row's bar: the labels as they read across, and how long each whisker is
    const bars = () =>
      browser.execute(() =>
        [...document.querySelectorAll('main table:first-of-type tbody tr')].map((row) => {
          const bar = row.querySelector('td:nth-child(7) [data-whisker]')
          if (!bar) return null
          const reach = (side: string) => bar.querySelector(`[data-reach="${side}"]`)?.getBoundingClientRect().width ?? null
          return { says: (bar as HTMLElement).innerText.replace(/\s+/g, ' ').trim(), before: reach('soonest'), after: reach('latest') }
        }),
      )
    await browser.waitUntil(async () => (await bars()).length === 5)
    const [wide, sure, endless, lopsided, none] = await bars()
    // soonest, likely, latest, in the one unit
    expect(wide!.says).toBe('4 5 9 min')
    expect(lopsided!.says).toBe('0.8 0.8 3.3 min')
    // no range is no bar, and no forecast nothing at all
    expect(sure).toEqual({ says: '40 s', before: null, after: null })
    expect(none).toBeNull()
    // a whisker is as long as its end is far off, by ratio: 9 is further from 5 than 4 is
    expect(wide!.after!).toBeGreaterThan(wide!.before! + 3)
    // no latest: the whisker at its longest, with no label after it
    expect(endless!.says).toBe('1.1 1.4 h')
    expect(endless!.after!).toBeGreaterThanOrEqual(lopsided!.after! - 1.5)
    // sorted by the likely time, whatever the ranges: the longest wait first, as numbers go
    await $('(//main//table)[1]//thead//th//button[contains(., "Time left")]').click()
    await settled()
    expect(await names()).toEqual(['3.iso', '1.iso', '4.iso', '2.iso', '5.iso'])

    // the first is the one whose details show, where it's said the same way
    expect(await heading()).toBe('1.iso')
    expect(await $('main dl [data-whisker]').getText()).toMatch(/^4\s*5\s*9\s*min$/)
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})

describe('the default view', () => {
  it("shows a download's essentials and none of the diagnostics, at every window size", async () => {
    await open(state({ torrents: TORRENTS, status: { ...status, download_bps: 2_000_000 } }))
    await $('main h2').waitForDisplayed()

    const page = await text()
    for (const word of JARGON) expect(page).not.toContain(word)
    expect(await $$('canvas').length).toBe(0)
    // the first torrent is selected: what it is, how far, how fast, how long, and where
    expect(await heading()).toBe('film.mkv')
    for (const said of ['Downloading', '858.3 MiB of 1.4 GiB', '1.9 MiB/s', '5 min', 'Ratio', 'Swarm', 'Peers (2)', 'Trackers (2)', 'Super-seeding', 'Pieces', 'Wasted', 'DHT 412 nodes', 'Saved in', '/Users/someone/Downloads']) {
      expect(page).toContain(said)
    }

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
      expect(await layoutProblems('footer')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('sorts the torrents by when they were added, the newest first, and one nobody dated last', async () => {
    const day = 86_400
    const at = 1_795_000_000
    const torrents = [
      downloading(1, 'last-week.iso', { added: at - 7 * day }),
      downloading(2, 'undated.iso'),
      downloading(3, 'today.iso', { added: at }),
      downloading(4, 'yesterday.iso', { added: at - day }),
    ]
    await open(state({ torrents }))
    await $('main h2').waitForDisplayed()
    // a column for whoever asks for it, from the headers' menu
    await $('(//main//table)[1]//thead//th[1]').click({ button: 'right' })
    await $('[role="menuitemcheckbox"]*=Added').click()
    await browser.keys('Escape')
    await settled()
    await $('main').$('button*=Added').click()
    await browser.waitUntil(async () => (await names())[0] === 'today.iso')
    expect(await names()).toEqual(['today.iso', 'yesterday.iso', 'last-week.iso', 'undated.iso'])
    await $('main').$('button*=Added').click()
    await browser.waitUntil(async () => (await names())[0] === 'last-week.iso')
    expect(await names()).toEqual(['last-week.iso', 'yesterday.iso', 'today.iso', 'undated.iso'])

    // the day as it sorts, and the minute for whoever asks
    const cells = await browser.execute(() => {
      const at = [...document.querySelectorAll('main table:first-of-type thead th')].findIndex((th) => th.textContent?.trim().startsWith('Added'))
      return [...document.querySelectorAll('main table:first-of-type tbody tr')].map((row) => {
        const said = row.children[at].querySelector('span')
        return said ? [said.textContent, said.title] : null
      })
    })
    expect(cells[3]).toBe(null)
    for (const [day, minute] of cells.slice(0, 3) as string[][]) {
      expect(day).toMatch(/^20\d\d-\d\d-\d\d$/)
      expect(minute).toMatch(new RegExp(`^${day} \\d\\d:\\d\\d$`))
    }
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('sorts the torrents by a column, and walks them with the arrow keys', async () => {
    await open(state({ torrents: TORRENTS }))
    await $('main h2').waitForDisplayed()
    expect(await names()).toEqual(['film.mkv', 'ubuntu.iso', 'paused.iso'])

    await $('main').$('button*=Size').click()
    expect(await names()).toEqual(['ubuntu.iso', 'film.mkv', 'paused.iso'])

    // a click selects; the details below are that torrent's
    await $('//main//td[normalize-space()="paused.iso"]').click()
    expect(await heading()).toBe('paused.iso')
    await expect($('main h2').parentElement()).toHaveText(expect.stringContaining('Paused'))
    // the arrow keys go by the order on screen
    await browser.keys('ArrowUp')
    expect(await heading()).toBe('film.mkv')
    await browser.keys('Home')
    expect(await heading()).toBe('ubuntu.iso')
    // done, it says its size and no longer how long is left
    const figures = await $('main dl').getText()
    expect(figures).toContain('Size')
    expect(figures).not.toContain('Time left')
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('closes the details, and keeps them closed until a torrent is asked for', async () => {
    await open(state({ torrents: TORRENTS }))
    await $('main h2').waitForDisplayed()
    const details = $('main h2')
    const row = (name: string) => $(`//main//td[normalize-space()="${name}"]`)
    const selectedRows = () => $$('main tr[data-state="selected"]').length

    // By its own button. They sink as the sheet they are: watched frame by frame from the
    // click, they're caught part way down, still their full size, and the list already has
    // the room they're leaving (it had it only once they were gone, and what they uncovered
    // on the way was blank).
    const sinking = await browser.execute(
      () =>
        new Promise<boolean>((done) => {
          const main = document.querySelector('main')!
          const sheet = document.querySelector('main [role="separator"][aria-label="details height"]')!.nextElementSibling!
          const rest = sheet.getBoundingClientRect()
          const start = performance.now()
          ;(document.querySelector('button[title^="close the details"]') as HTMLElement).click()
          const watch = () => {
            const now = sheet.getBoundingClientRect()
            if (now.top > rest.top + 2 && Math.abs(now.height - rest.height) < 1)
              done(Math.abs(main.firstElementChild!.getBoundingClientRect().height - main.getBoundingClientRect().height) < 1)
            else if (performance.now() - start > 1000) done(false)
            else requestAnimationFrame(watch)
          }
          requestAnimationFrame(watch)
        }),
    )
    expect(sinking).toBe(true)
    // the list stays, with nothing in it selected
    await expect(details).not.toExist()
    expect(await names()).toEqual(['film.mkv', 'ubuntu.iso', 'paused.iso'])
    expect(await selectedRows()).toBe(0)
    // still closed after a poll or two, and after a restart
    await browser.pause(700)
    await expect(details).not.toExist()
    await reload()
    await row('film.mkv').waitForDisplayed()
    await browser.pause(700)
    await expect(details).not.toExist()

    // a click on a torrent brings its details; a second click on it takes them away
    await row('ubuntu.iso').click()
    expect(await heading()).toBe('ubuntu.iso')
    await row('ubuntu.iso').click()
    await expect(details).not.toExist()

    // at the end of the list an arrow key has nowhere to go and closes nothing; nor does
    // Escape, which is for whatever menu or dialog is up and mustn't cost the details too
    await row('paused.iso').click()
    await browser.keys('ArrowDown')
    expect(await heading()).toBe('paused.iso')
    await browser.keys('Escape')
    expect(await heading()).toBe('paused.iso')
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('gives the details as much of the window as the divider is dragged to, and remembers it', async () => {
    await open(state({ torrents: TORRENTS }))
    await $('main h2').waitForDisplayed()
    const divider = $('main [role="separator"][aria-label="details height"]')
    const height = () => browser.execute(() => document.querySelector('main [role="separator"][aria-label="details height"]')!.nextElementSibling!.getBoundingClientRect().height)
    const whole = (await $('main').getSize()).height

    const before = await height()
    await divider.dragAndDrop({ x: 0, y: -120 })
    expect(Math.abs((await height()) - (before + 120))).toBeLessThan(3)
    // the list keeps the rest, and scrolls within it: the two never overlap
    const list = await browser.execute(() => document.querySelector('main')!.firstElementChild!.getBoundingClientRect().height)
    expect(Math.abs(list + (await height()) - whole)).toBeLessThan(3)

    // the arrow keys move it too, from where the drag left it
    await browser.keys(['ArrowDown', 'ArrowDown'])
    expect(Math.abs((await height()) - (before + 120 - 0.04 * whole))).toBeLessThan(3)

    await reload()
    await $('main h2').waitForDisplayed()
    expect(Math.abs((await height()) - (before + 120 - 0.04 * whole))).toBeLessThan(3)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it("resizes the details' sections by their bottom edges and reorders them by their headings", async () => {
    const files = Array.from({ length: 40 }, (_, i) => ({ path: `film/part-${i}.mkv`, size: 1_000_000, selected: true, priority: 'normal' as const, have: 0, pad: false }))
    const peers = ['1.2.3.4:6881', '5.6.7.8:6881'].map((addr) => peer(addr))
    // a tall window: both sections, and the room to carry one past the other, in view at once
    await open(state({ torrents: [downloading(1, 'film', { files, peers, trackers: [tracker('DHT')] })] }), [1280, 1400])
    await $('main h2').waitForDisplayed()
    const section = (label: string) => $(`main section[aria-label="${label}"]`)
    const order = () => $$('main section[aria-label]').map((s) => s.getAttribute('aria-label'))
    const boxHeight = async (label: string) => (await section(label).$('header + div').getSize()).height
    /// how far each section is drawn from where it lies
    const drawn = () =>
      browser.execute(() => [...document.querySelectorAll('main section[aria-label]')].map((s) => Math.round(parseFloat(getComputedStyle(s).translate.split(' ')[1] ?? '0'))))
    expect(await order()).toEqual(['Files', 'Peers and trackers'])

    // forty files don't fit the room they start with; the edge under them gives them more
    const before = await boxHeight('Files')
    await section('Files').$('[role="separator"]').dragAndDrop({ x: 0, y: 90 })
    expect(Math.abs((await boxHeight('Files')) - (before + 90))).toBeLessThan(3)

    // Held by its heading and carried below the other, a copy of the section is under the
    // pointer and the stack shows what letting go would leave: the peers moved up into its
    // place, the files themselves faint below. Nothing has changed places yet.
    const heading = section('Files').$('header')
    const other = section('Peers and trackers')
    const far = Math.round((await other.getLocation()).y + (await other.getSize()).height / 2 + 15 - (await heading.getLocation()).y)
    await browser.action('pointer').move({ origin: heading }).down().move({ origin: 'pointer', x: 0, y: 20 }).move({ origin: 'pointer', x: 40, y: far }).perform(true)
    await browser.waitUntil(async () => (await drawn())[1] < 0)
    const [down, up] = await drawn()
    expect(down).toBeGreaterThan(0)
    expect(up).toBeLessThan(0)
    expect(await $$('[data-carried]').length).toBe(1)
    expect(await order()).toEqual(['Files', 'Peers and trackers'])
    await browser.action('pointer').up().perform()

    // let go, it settles there; and it's there after a restart, at the height it was given
    await browser.waitUntil(async () => (await order()).join() === 'Peers and trackers,Files')
    expect(await drawn()).toEqual([0, 0])
    expect(await $$('[data-carried]').length).toBe(0)
    await reload()
    await $('main h2').waitForDisplayed()
    expect(await order()).toEqual(['Peers and trackers', 'Files'])
    expect(Math.abs((await boxHeight('Files')) - (before + 90))).toBeLessThan(3)

    // a section is put away by the button on its heading, and stays away over a restart
    await section('Files').$('button[title^="hide this section"]').click()
    expect(await order()).toEqual(['Peers and trackers'])
    await reload()
    await $('main h2').waitForDisplayed()
    expect(await order()).toEqual(['Peers and trackers'])
    // the sections menu in the details' header, there whatever is hidden, brings it back where it was
    await $('main button[title^="sections"]').click()
    await $('[role="menuitemcheckbox"]*=Files').click()
    await browser.keys('Escape')
    await $('[role="menu"]').waitForExist({ reverse: true })
    expect(await order()).toEqual(['Peers and trackers', 'Files'])
    // and puts everything as it came: the order, the heights, nothing hidden
    await $('main button[title^="sections"]').click()
    await $('[role="menuitem"]*=Reset sections').click()
    await $('[role="menu"]').waitForExist({ reverse: true })
    expect(await order()).toEqual(['Files', 'Peers and trackers'])
    expect(Math.abs((await boxHeight('Files')) - before)).toBeLessThan(3)
    await $('main button[title^="sections"]').click()
    await expect($('[role="menuitem"]*=Reset sections')).toHaveAttribute('aria-disabled', 'true')
    await browser.keys('Escape')

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it("fills the room below the details with their last section, which can be any height it's dragged to", async () => {
    const peers = ['1.2.3.4:6881', '5.6.7.8:6881'].map((addr) => peer(addr))
    await open(state({ torrents: [downloading(1, 'film', { peers, trackers: [tracker('DHT')] })] }), [1280, 1100])
    await $('main h2').waitForDisplayed()
    const last = $('main section[aria-label="Peers and trackers"]')
    const box = () => browser.execute(() => document.querySelector('main section[aria-label="Peers and trackers"] header + div')!.getBoundingClientRect().toJSON() as DOMRect)
    const room = await browser.execute(() => document.querySelector('main [role="separator"][aria-label="details height"]')!.nextElementSibling!.getBoundingClientRect().bottom)

    // two peers don't need the room, and have it anyway: the section reaches down to the
    // foot of the details, with nothing left empty under it
    const filled = await box()
    expect(room - filled.bottom).toBeLessThan(24)
    // (a header and two rows come to about a hundred pixels)
    expect(filled.height).toBeGreaterThan(200)

    // its edge drags like any other's, to less and to more than what's in it
    await last.$('[role="separator"][aria-label="Peers and trackers height"]').dragAndDrop({ x: 0, y: -200 })
    expect(Math.abs((await box()).height - (filled.height - 200))).toBeLessThan(3)
    await last.$('[role="separator"][aria-label="Peers and trackers height"]').dragAndDrop({ x: 0, y: 120 })
    expect(Math.abs((await box()).height - (filled.height - 80))).toBeLessThan(3)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it("shows a torrent's files as a tree: a folder once, its files under it, and a tick for either", async () => {
    const file = (path: string) => ({ path: `show/${path}`, size: 1_000_000, selected: true, priority: 'normal' as const, have: 0, pad: false })
    const files = ['Season 01/e01.mkv', 'Season 01/e02.mkv', 'Season 01/Subs/en.srt', 'Season 02/e01.mkv', 'Extras/Art/Covers/front.jpg', 'readme.txt'].map(file)
    await open(state({ torrents: [downloading(1, 'show', { files })] }), [1280, 1100])
    await $('main h2').waitForDisplayed()
    const pane = $('main section[aria-label="Files"]')
    // by each row's title, which has its name whole (a file's is drawn in two halves)
    const lines = () =>
      browser.execute(() => [...document.querySelectorAll('main section[aria-label="Files"] li')].map((li) => li.querySelector('span[title]')?.getAttribute('title')))
    const box = (name: string) => pane.$(`.//label[.//span[@title="${name}"]]//input`)

    // folders first, each said once; a folder holding only a folder is one line with it; the
    // torrent's own folder, which the heading above says, isn't said at all
    expect(await lines()).toEqual(['Season 01', 'Subs', 'en.srt', 'e01.mkv', 'e02.mkv', 'Season 02', 'e01.mkv', 'Extras/Art/Covers', 'front.jpg', 'readme.txt'])
    expect(await pane.getText()).not.toContain('show/')
    await expect(pane).toHaveText(expect.stringContaining('3 of 3'))

    // a folder's tick is all of it; the page asks for exactly those files
    await box('Season 01').click()
    const asked = await calls<{ selected: boolean[] }>('select_files')
    expect(asked.at(-1)?.selected).toEqual([false, false, false, true, true, true])
    // one file back inside it leaves the folder neither ticked nor clear
    await box('e02.mkv').click()
    expect(await box('Season 01').getProperty('indeterminate')).toBe(true)

    // and a folder folds away, taking what's under it out of the list
    // What's in it closes as one block, from the bottom up: watched frame by frame from the
    // click, the block is caught part way shut, with the rows in it still their own height
    // (they go under its edge; they don't each shrink where they are).
    const closing = await browser.execute(
      () =>
        new Promise<{ block: boolean; rows: boolean }>((done) => {
          const button = document.querySelector('button[aria-label="fold Season 01"]') as HTMLElement
          const block = button.closest('li')!.querySelector('ul')!
          const row = block.querySelector('label')!
          const [full, tall] = [block.getBoundingClientRect().height, row.getBoundingClientRect().height]
          const start = performance.now()
          button.click()
          const watch = () => {
            const now = block.getBoundingClientRect().height
            if (now > 1 && now < full - 1) done({ block: true, rows: Math.abs(row.getBoundingClientRect().height - tall) < 0.5 })
            else if (performance.now() - start > 1000) done({ block: false, rows: false })
            else requestAnimationFrame(watch)
          }
          requestAnimationFrame(watch)
        }),
    )
    expect(closing).toEqual({ block: true, rows: true })
    await browser.waitUntil(async () => (await lines()).length === 6)
    expect(await lines()).toEqual(['Season 01', 'Season 02', 'e01.mkv', 'Extras/Art/Covers', 'front.jpg', 'readme.txt'])

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('says so when there is nothing yet', async () => {
    await open(state({ torrents: [] }))
    await expect($('main')).toHaveText(expect.stringContaining('Nothing downloading yet'))
    expect(await text()).not.toContain('nothing to resume')
  })
})

describe('diagnostics', () => {
  const VIEW = 'section[aria-label="Diagnostics"]'

  it('take the window in place of the torrents, are remembered, and fit at every window size', async () => {
    await open(state({ torrents: TORRENTS }))
    await $('main h2').waitForDisplayed()
    const toggle = $('footer').$('button*=Diagnostics')
    await expect(toggle).toHaveAttribute('aria-pressed', 'false')

    // the charts first; the torrents give the window up to them, so nothing of a torrent
    // is left half covered
    await toggle.click()
    // the charts are fetched when first asked for, which from Vite is when it compiles them
    await browser.waitUntil(async () => (await $$('canvas').length) > 0, { timeout: 30_000 })
    await expect($('main')).not.toExist()
    const page = await text()
    for (const word of JARGON) expect(page).toContain(word)
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(VIEW)).toEqual([])
      expect(await layoutProblems('footer')).toEqual([])
    }

    // the log is the other half
    await viewport(SIZES[0])
    await $(VIEW).$('button=Console').click()
    await browser.waitUntil(async () => (await $$('canvas').length) === 0)
    await expect($(VIEW)).toHaveText(expect.stringContaining('lines'))

    // still up, and on the log, after a restart
    await reload()
    await $(VIEW).waitForDisplayed()
    await expect($(VIEW).$('button=Console')).toHaveAttribute('aria-pressed', 'true')

    // and back to the torrents, as they were
    await $('button*=Back to torrents').click()
    await $('main h2').waitForDisplayed()
    await expect($(VIEW)).not.toExist()
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
