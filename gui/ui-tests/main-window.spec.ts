// The main window: the torrent list in every state a torrent can be in, the tracker table
// at its widest, and the footer, at every window size.
import { SIZES, layoutProblems } from '../e2e/app'
import { open, reload, trouble, viewport } from './backend'
import { downloading, state, status, tracker, UNSORTED } from './fixtures'
import type { TorrentRow } from '../src/lib/api'

const LONG = 'A.Torrent.With.A.Name.That.Goes.On.For.Rather.A.While.And.Then.Some.More.2160p.WEB-DL.DDP5.1.Atmos.HEVC-GROUP'
const MAGNET = `magnet:?xt=urn:btih:${'ab'.repeat(20)}&dn=${LONG}&tr=udp%3A%2F%2Ftracker.example.org%3A1337%2Fannounce`

/// one of everything
const EVERY_STATE: TorrentRow[] = [
  downloading(1, LONG),
  downloading(2, 'seeding.iso', { completed: true, left: 0, verified_pieces: 3000, download_bps: 0 }),
  { ...downloading(3, 'paused.iso'), kind: 'paused', reason: 'user' },
  { ...downloading(4, 'seeded-to-limit.iso', { completed: true }), kind: 'paused', reason: 'ratio_reached' },
  { ...downloading(5, 'queued.iso'), kind: 'queued' },
  { id: 6, ...UNSORTED, kind: 'resolving', source: MAGNET, elapsed_ms: 31_000 },
  { id: 7, ...UNSORTED, kind: 'checking', name: LONG, checked_pieces: 1234, total_pieces: 3000 },
  {
    id: 8, ...UNSORTED,
    kind: 'failed',
    source: `/Users/someone/Downloads/${LONG}.torrent`,
    error: `${LONG} is already added, and here the error goes on at some length to see what a long one does to the row`,
  },
  {
    id: 9, ...UNSORTED,
    kind: 'moving',
    info_hash: '9'.repeat(40),
    name: 'moving.iso',
    root: '/Users/someone/Downloads',
    to: '/Volumes/Archive/Films',
    moved_bytes: 600_000_000,
    total_bytes: 1_500_000_000,
  },
]

describe('the main window', () => {
  it('lists torrents in every state without a row spilling, at every window size', async () => {
    await open(state({ torrents: EVERY_STATE, status: { ...status, download_bps: 123_456_789, upload_bps: 98_765_432 } }))
    await $('//td[normalize-space()="seeding.iso"]').waitForDisplayed()

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
      expect(await layoutProblems('footer')).toEqual([])
    }
    // three rows go by the long name: the download, the torrent being checked, and the
    // magnet, which shows the name it gives itself and not the whole link
    expect(await $$(`//td[normalize-space()="${LONG}"]`).length).toBe(3)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('shows every row of the footer when an interface is down and a proxy is in use', async () => {
    await open(
      state({
        torrents: EVERY_STATE.slice(0, 1),
        status: {
          ...status,
          interface: { name: 'utun12', up: false },
          proxy: { address: 'a-rather-long-proxy-host.example.net:1080', trackers: true, peers: true },
          port_mapping: 'unavailable',
          dht_nodes: null,
        },
      }),
    )
    await expect($('footer')).toHaveText(expect.stringContaining('utun12 is down'))
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('footer')).toEqual([])
    }
  })

  it("keeps a tracker's counts and countdown apart, however large and however long its error", async () => {
    const trackers = [
      tracker('DHT', { seeders: 486, leechers: 156, downloaded: null }),
      tracker('udp://tracker.opentrackr.org:1337/announce', { seeders: 73_215, leechers: 71_142, downloaded: 4_293_887 }),
      tracker('https://a.tracker.with.a.very.long.host.name.example.org:443/announce/and/a/long/path/too', {
        state: 'failed',
        error: 'on 103.224.212.211:6969: tracker did not answer after 4 attempts, the last of them 120 seconds long',
        peers: 0,
        seeders: null,
        leechers: null,
        downloaded: null,
        next_announce_secs: 55,
      }),
      tracker('udp://pending.example.org:6969/announce', { state: 'pending', peers: 0, seeders: null, next_announce_secs: null }),
    ]
    await open(state({ torrents: [downloading(1, 'a.iso', { trackers })], shown: ['trackers'] }))
    const panel = '[role="tabpanel"][data-state="active"]'
    await expect($(panel)).toHaveText(expect.stringContaining('4,293,887'))
    // the DHT's counts are estimates and say so; a wait is said to the minute until the last one
    await expect($(panel)).toHaveText(expect.stringContaining('~486'))
    await expect($(panel)).toHaveText(expect.stringContaining('28 min'))
    await expect($(panel)).toHaveText(expect.stringContaining('55 s'))

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(panel)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('sorts the trackers by the column clicked, and resizes a column by its edge', async () => {
    const trackers = [
      tracker('udp://b.example.org:1337/announce', { seeders: 40, next_announce_secs: 900 }),
      tracker('DHT', { seeders: 486, next_announce_secs: 30 }),
      tracker('udp://c.example.org:1337/announce', { state: 'pending', seeders: null, next_announce_secs: null }),
      tracker('udp://a.example.org:1337/announce', { seeders: 73_215, next_announce_secs: 1700 }),
    ]
    await open(state({ torrents: [downloading(1, 'a.iso', { trackers })], shown: ['trackers'] }))
    const panel = '[role="tabpanel"][data-state="active"]'
    const header = (label: string) => $(panel).$(`button*=${label}`)
    const sources = () => $$(`${panel} tbody tr td:first-child`).map((cell) => cell.getText())
    const hosts = (...letters: string[]) => letters.map((l) => (l === 'DHT' ? l : `udp://${l}.example.org:1337/announce`))

    // as the torrent lists them, until a header is clicked
    expect(await sources()).toEqual(hosts('b', 'DHT', 'c', 'a'))

    // a number from the top first, and what isn't known last whichever way it goes
    await header('Seeds').click()
    expect(await sources()).toEqual(hosts('a', 'DHT', 'b', 'c'))
    await expect(header('Seeds').parentElement()).toHaveAttribute('aria-sort', 'descending')
    await header('Seeds').click()
    expect(await sources()).toEqual(hosts('b', 'DHT', 'a', 'c'))

    // a third click puts them back as the torrent lists them
    await header('Seeds').click()
    expect(await sources()).toEqual(hosts('b', 'DHT', 'c', 'a'))
    expect(await header('Seeds').parentElement().getAttribute('aria-sort')).toBe(null)

    // a name from A first
    await header('Source').click()
    expect(await sources()).toEqual(hosts('DHT', 'a', 'b', 'c'))

    // the column's edge follows the pointer, and the arrow keys
    const column = header('Source').parentElement()
    const edge = column.$('[role="separator"]')
    const width = async () => (await column.getSize()).width
    const set = async () => Number(await edge.getAttribute('aria-valuenow'))
    const before = await width()
    /// where every column's left edge is
    const edges = () => $$(`${panel} th`).map(async (th) => Math.round((await th.getLocation()).x))
    const lay = await edges()
    await edge.dragAndDrop({ x: -120, y: 0 })
    expect(Math.abs((await width()) - (before - 120))).toBeLessThan(1.5)
    // only the dragged edge moved (it's the left edge of the next column, in the order the
    // sorting above left): the column after gave up the room, and the rest stayed put
    expect(await edges()).toEqual(lay.map((x, i) => (i === 1 ? x - 120 : x)))
    // the columns share the room the window has to spare, so the table still ends where it did
    const table = await $(`${panel} table`).getSize()
    const container = await $(`${panel} table`).parentElement().getSize()
    expect(Math.abs(table.width - container.width)).toBeLessThan(1.5)
    const dragged = await set()
    await browser.keys(['ArrowRight', 'ArrowRight'])
    expect(await set()).toBeCloseTo(dragged + 20, 5)

    // With Shift held the drag is this column's alone: the next keeps the width it asks for
    // (and every column drifts a little, as they share the room again), and the edge is
    // still under the pointer.
    const after = $$(`${panel} th`)[1].$('[role="separator"]')
    const [mine, theirs, shown] = [await set(), Number(await after.getAttribute('aria-valuenow')), await width()]
    await browser.action('key').down('\uE008').perform(true)
    await edge.dragAndDrop({ x: 60, y: 0 })
    await browser.action('key').up('\uE008').perform()
    expect(Number(await after.getAttribute('aria-valuenow'))).toBeCloseTo(theirs, 5)
    expect(await set()).toBeGreaterThan(mine)
    expect(Math.abs((await width()) - (shown + 60))).toBeLessThan(1.5)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(panel)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })

    // a column goes as narrow as forty pixels on the screen, however far the table is stretched
    await viewport([1280, 900])
    await edge.dragAndDrop({ x: -Math.round(await width()), y: 0 })
    expect(Math.abs((await width()) - 40)).toBeLessThan(1.5)
  })

  it('moves a column to where its header is dragged, and remembers the arrangement', async () => {
    const trackers = [tracker('DHT', { seeders: 486 }), tracker('udp://a.example.org:1337/announce', { seeders: 40 })]
    await open(state({ torrents: [downloading(1, 'a.iso', { trackers })], shown: ['trackers'] }))
    const panel = '[role="tabpanel"][data-state="active"]'
    const header = (label: string) => $(panel).$(`button*=${label}`)
    const labels = () => $$(`${panel} th button`).map((button) => button.getText())
    const centre = async (label: string) => {
      const column = header(label).parentElement()
      return (await column.getLocation()).x + (await column.getSize()).width / 2
    }
    expect(await labels()).toEqual(['Source', 'Status', 'Peers', 'Seeds', 'Leechers', 'Completed', 'Next announce'])

    // dropped past the middle of Status, three columns to its left
    // the copy that's carried holds the rows in view, so both have to be
    await $(`${panel} tbody tr:last-child`).scrollIntoView({ block: 'end' })
    const original = await labels()
    const held = (await header('Seeds').getLocation()).x + (await header('Seeds').getSize()).width / 2
    const by = Math.round((await centre('Status')) - held) - 10
    /// how far each column is drawn from where it lies
    const drawn = () =>
      browser.execute(
        // the columns, not the one at the end that holds each row's buttons
        (panel) => [...document.querySelectorAll(`${panel} th:not([aria-hidden])`)].map((th) => Math.round(parseFloat(getComputedStyle(th).translate) || 0)),
        panel,
      )
    // columns stretched to the room there is are fractions of a pixel wide, and two of them
    // laid out can come to a pixel more or less than the offset that passes them
    const widthOf = async (label: string) => {
      const column = (await header(label).parentElement().getElement()) as unknown as HTMLElement
      return browser.execute((el) => el.getBoundingClientRect().width, column)
    }
    const [seedsWidth, back] = [Math.round(await widthOf('Seeds')), Math.round(-((await widthOf('Status')) + (await widthOf('Peers'))))]
    /// the copy of the column in the user's hand: how far it has been carried, and what it shows
    const inHand = () =>
      browser.execute(() => {
        const copy = document.querySelector<HTMLElement>('[data-carried]')
        const [x, y] = (copy ? getComputedStyle(copy).translate : '').split(' ').map((n) => Math.round(parseFloat(n)))
        return copy && { x, y, text: [...copy.querySelectorAll('th, td')].map((cell) => cell.textContent?.trim()) }
      })

    // Held, and carried well above the table: a copy of the column is under the pointer, and
    // the table shows what letting go would leave, with Status and Peers a column's width to
    // the right and Seeds itself in the gap. Nothing has changed places yet.
    await browser.action('pointer').move({ origin: header('Seeds') }).down().move({ origin: 'pointer', x: -20, y: 0 }).move({ origin: 'pointer', x: by + 20, y: -200 }).perform(true)
    await browser.waitUntil(async () => (await drawn())[1] === seedsWidth)
    const shifted = await drawn()
    expect(shifted.map((x, i) => (i === 3 ? 0 : x))).toEqual([0, seedsWidth, seedsWidth, 0, 0, 0, 0])
    expect(Math.abs(shifted[3] - back)).toBeLessThanOrEqual(1)
    expect(await inHand()).toEqual({ x: by, y: -200, text: ['Seeds', '~486', '40'] })
    expect(await labels()).toEqual(original)
    // and the drag selects no text on its way
    expect(await browser.execute(() => getComputedStyle(document.body).userSelect)).toBe('none')
    await browser.action('pointer').up().perform()

    // let go, it settles where it was shown
    const moved = ['Source', 'Seeds', 'Status', 'Peers', 'Leechers', 'Completed', 'Next announce']
    await browser.waitUntil(async () => (await labels()).join() === moved.join())
    expect(await drawn()).toEqual([0, 0, 0, 0, 0, 0, 0])
    expect(await inHand()).toBe(null)
    expect(await browser.execute(() => getComputedStyle(document.body).userSelect)).not.toBe('none')
    // a drag is not a click: nothing got sorted, and the cells went with their header
    expect(await header('Seeds').parentElement().getAttribute('aria-sort')).toBe(null)
    const first = await $$(`${panel} tbody tr:first-child td:not([data-actions])`).map((cell) => cell.getText())
    expect(first).toEqual(['DHT', '~486', 'working', '50', '~30', '4,000', '28 min'])

    // Alt with an arrow key moves the focused header's column a place
    await header('Peers').click()
    const [ALT, RIGHT] = ['', '']
    await browser.action('key').down(ALT).down(RIGHT).up(RIGHT).up(ALT).perform()
    // the click that focused it sorted by it, too
    const arranged = ['Source', 'Seeds', 'Status', 'Leechers', 'Peers ▼', 'Completed', 'Next announce']
    expect(await labels()).toEqual(arranged)

    // order and sort are still there after a restart
    await reload()
    await $$(`${panel} th`)[0].waitForDisplayed()
    expect(await labels()).toEqual(arranged)

    // a right click on the headers lists the columns, each to be shown or not; the menu stays
    // open for more than one, and what's hidden stays hidden after a restart
    const shows = (label: string) => $(`[role="menuitemcheckbox"]*=${label}`)
    await header('Status').click({ button: 'right' })
    await shows('Leechers').click()
    await shows('Completed').click()
    await expect(shows('Completed')).toHaveAttribute('aria-checked', 'false')
    await browser.keys('Escape')
    const fewer = arranged.filter((label) => label !== 'Leechers' && label !== 'Completed')
    expect(await labels()).toEqual(fewer)
    expect(await $$(`${panel} tbody tr:first-child td:not([data-actions])`).length).toBe(fewer.length)
    await reload()
    await $$(`${panel} th`)[0].waitForDisplayed()
    expect(await labels()).toEqual(fewer)

    // shown again, a column is where it was
    await header('Status').click({ button: 'right' })
    await shows('Leechers').click()
    await browser.keys('Escape')
    expect(await labels()).toEqual(arranged.filter((label) => label !== 'Completed'))

    // the same menu offers the columns back as they came, all of them; the sort is left alone
    await header('Status').click({ button: 'right' })
    await $('[role="menuitem"]*=Reset columns').click()
    await $('[role="menu"]').waitForExist({ reverse: true })
    expect(await labels()).toEqual(original.map((label) => (label === 'Peers' ? 'Peers ▼' : label)))
    // with nothing left to put back, the offer is there but can't be taken
    await header('Status').click({ button: 'right' })
    await expect($('[role="menuitem"]*=Reset columns')).toHaveAttribute('aria-disabled', 'true')
    await browser.keys('Escape')

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(panel)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
