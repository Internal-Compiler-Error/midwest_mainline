// The peer table: addresses of every shape, and as many rows as a busy swarm has.
import { SIZES, layoutProblems } from '../e2e/app'
import { open, settled, trouble, viewport, type Peer } from './backend'
import { downloading, peer, state } from './fixtures'

const PANEL = '[role="tabpanel"][data-state="active"]'
/// the address cell of each row: the first of its two monospaced ones (the flags are the other)
const ADDRESSES = `${PANEL} tr td.font-mono:first-child`

describe('the peer table', () => {
  it('lines IPv4 addresses up at the colon and leaves IPv6 ones at the left', async () => {
    const v4 = ['1.2.3.4:6881', '45.89.249.13:24796', '212.102.44.164:60256', '255.255.255.255:65535']
    const v6 = ['[2001:db8::1]:6881', '[2001:db8:85a3:8d3:1319:8a2e:370:7348]:51413']
    await open(state({ torrents: [downloading(1, 'a.iso', { peers: [...v4, ...v6].map((addr) => peer(addr)) })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()

    const cells = await browser.execute((addresses) => {
      return [...document.querySelectorAll(addresses)].map((cell) => {
        const ip = cell.querySelector('span span')
        return {
          text: cell.textContent?.trim() ?? '',
          title: cell.querySelector('span')?.getAttribute('title'),
          // the right edge of the address proper, which is where its colon starts
          colon: ip ? Math.round(ip.getBoundingClientRect().right) : null,
        }
      })
    }, ADDRESSES)

    const aligned = cells.filter((c) => v4.includes(c.text))
    expect(aligned.length).toBe(v4.length)
    expect(aligned.map((c) => c.colon)).toEqual(aligned.map(() => aligned[0].colon))
    // each reads, and copies, as the address it is
    for (const cell of cells) expect(cell.text).toBe(cell.title)
    expect(cells.filter((c) => v6.includes(c.text)).every((c) => c.colon === null)).toBe(true)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('draws the rows in view of a swarm of a few dozen, with room kept for the rest', async () => {
    // a private torrent's swarm: every row drawn is a row whose rates move, in sight or not
    const peers = Array.from({ length: 60 }, (_, i) => peer(`10.0.0.${i + 1}:6881`))
    await open(state({ torrents: [downloading(1, 'a.iso', { peers })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    await settled()
    const rows = $$(`${PANEL} tbody tr[data-key]`)
    expect(await rows.length).toBeLessThan(40)
    const row = await rows[0].getSize('height')
    expect(await $(`${PANEL} tbody`).getSize('height')).toBeCloseTo(peers.length * row, -1)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('says how many peers it tried beside the ones it has, and by what they failed when asked', async () => {
    const reach = { connected: 34, incoming: 0, trying: 8, refused: 26, no_answer: 1429, no_route: 16, turned_away: 145, other: 0, limit: null }
    const peers = Array.from({ length: 34 }, (_, i) => peer(`10.0.0.${i + 1}:6881`))
    await open(state({ torrents: [downloading(1, 'a.iso', { peers, reach })] }))
    const line = $('[data-reach]')
    await line.waitForDisplayed()
    expect(await line.getText()).toBe('8 trying · 1,616 didn’t connect')
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('section:has([data-reach]) header')).toEqual([])
    }

    await viewport(SIZES[1])
    await line.click()
    const opened = $('[data-slot="popover-content"]')
    await opened.waitForDisplayed()
    const rows = await browser.execute(() =>
      [...document.querySelectorAll('[data-slot="popover-content"] dl > div')].map((row) =>
        [row.querySelector('dt')?.textContent, row.querySelector('dd [role=img]')?.getAttribute('aria-label')].join(' '),
      ),
    )
    expect(rows).toEqual([
      'Connected 34',
      'called us 0',
      'Trying 8',
      'Didn’t connect 1,616',
      'No answer 1,429',
      'Turned us away 145',
      'Refused 26',
      'No route 16',
    ])
    // with this many connected and none of them having dialled us, the port is the suspect
    expect(await opened.$('p').getText()).toContain('Nobody has called in')
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('says nothing of the peers it tried when it tried none', async () => {
    const quiet = { connected: 3, incoming: 1, trying: 0, refused: 0, no_answer: 0, no_route: 0, turned_away: 0, other: 0, limit: 100 }
    await open(state({ torrents: [downloading(1, 'a.iso', { peers: [peer('10.0.0.1:6881')], reach: quiet })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    expect(await $('[data-reach]').isExisting()).toBe(false)
  })

  it('holds three hundred peers without anything spilling', async () => {
    const peers = Array.from({ length: 300 }, (_, i) =>
      peer(`${(i * 37) % 256}.${(i * 91) % 256}.${(i * 7) % 256}.${i % 256}:${1024 + i * 211}`, {
        client: i % 9 === 0 ? 'A Client With A Remarkably Long Name And Version 12.34.56 (build 7890)' : 'Transmission 4.0.6',
        download_bps: i * 54_321,
      }),
    )
    await open(state({ torrents: [downloading(1, 'a.iso', { peers })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    // room for every one of them, of which the rows in view are drawn
    const row = await $$(`${PANEL} tbody tr[data-key]`)[0].getSize('height')
    expect(await $(`${PANEL} tbody`).getSize('height')).toBeCloseTo(peers.length * row, -1)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('draws only the rows in view of a long table, wherever it is scrolled to', async () => {
    const addrs = Array.from({ length: 500 }, (_, n) => `10.1.${n >> 8}.${n & 255}:6881`)
    await open(state({ torrents: [downloading(1, 'a.iso', { peers: addrs.map((addr) => peer(addr)) })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    // scrolls the box the table is in to `to`, and says what is drawn once that has settled
    const scrolled = (to: number) =>
      browser.execute(
        async (panel, to) => {
          const table = document.querySelector(`${panel} table`)!
          let box = table.parentElement!
          while (!(box.scrollHeight > box.clientHeight + 50 && getComputedStyle(box).overflowY !== 'visible')) box = box.parentElement!
          box.scrollTop = to
          await new Promise((done) => setTimeout(done, 400))
          const view = box.getBoundingClientRect()
          const rows = [...table.querySelectorAll<HTMLElement>('tbody tr[data-key]')]
          // below the headers, which scroll with the rows
          const seen = rows.filter((row) => row.getBoundingClientRect().bottom > view.top + 40 && row.getBoundingClientRect().top < view.bottom)
          return {
            at: box.scrollTop,
            drawn: rows.length,
            first: seen[0]?.dataset.key,
            filled: seen.length * seen[0].getBoundingClientRect().height >= view.height - 80,
            tall: table.getBoundingClientRect().height,
          }
        },
        PANEL,
        to,
      )
    const top = await scrolled(0)
    expect(top.first).toBe(addrs[0])
    expect(top.drawn).toBeLessThan(80)
    // as tall as all its rows, so the scrollbar says how many there are
    expect(top.tall).toBeGreaterThan(500 * 25)
    // far past the rows that were drawn: it stays where it was put, among rows from there
    const far = await scrolled(6000)
    expect(far).toMatchObject({ at: 6000, filled: true })
    expect(addrs.indexOf(far.first!)).toBeGreaterThan(150)
    expect(far.drawn).toBeLessThan(80)
    const end = await scrolled(1e6)
    expect(end.filled).toBe(true)
    expect(addrs.indexOf(end.first!)).toBeGreaterThan(480)
    expect((await scrolled(0)).first).toBe(addrs[0])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  // WebKit, which the app's window is on Linux and macOS, gives a few rows of a table up to a
  // pixel less than the rest, and which rows depends on which are drawn. Chrome, which runs
  // these tests, keeps its rows within half a pixel of each other, so here every tenth row is
  // made two pixels shorter.
  it('settles on the rows in view where a few rows are shorter than the rest', async () => {
    const addrs = Array.from({ length: 150 }, (_, n) => `10.1.0.${n}:6881`)
    await open(state({ torrents: [downloading(1, 'a.iso', { peers: addrs.map((addr) => peer(addr)) })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    const swept = await browser.execute(async (panel) => {
      document.head.appendChild(document.createElement('style')).textContent = `${panel} tr[data-key$="0:6881"] > td { padding-top: 6px }`
      const table = document.querySelector(`${panel} table`)!
      let box = table.parentElement!
      while (!(box.scrollHeight > box.clientHeight + 50 && getComputedStyle(box).overflowY !== 'visible')) box = box.parentElement!
      const frame = () => new Promise(requestAnimationFrame)
      // down the whole table a little at a time, so that every row is the first drawn at
      // some step; a table that can't settle on its rows holds the page up while it tries,
      // and the walk never ends
      for (let to = 0; to < box.scrollHeight - box.clientHeight; to += 20) {
        box.scrollTop = to
        await frame()
        await frame()
      }
      box.scrollTop = box.scrollHeight
      await new Promise((done) => setTimeout(done, 400))
      let built = 0
      const builds = new MutationObserver((changes) => {
        for (const change of changes) for (const node of change.addedNodes) if (node instanceof HTMLElement && node.matches('tr[data-key]')) built++
      })
      builds.observe(table, { childList: true, subtree: true })
      // several polls go by
      await new Promise((done) => setTimeout(done, 1200))
      builds.disconnect()
      const rows = [...table.querySelectorAll<HTMLElement>('tbody tr[data-key]')]
      return {
        built,
        drawn: rows.length,
        last: rows[rows.length - 1]?.dataset.key,
        heights: new Set(rows.map((row) => Math.round(row.getBoundingClientRect().height * 10))).size,
      }
    }, PANEL)
    // the rows did differ, as they were made to
    expect(swept.heights).toBeGreaterThan(1)
    // at rest at the end, with the last row drawn and no row built since it came to rest
    expect(swept).toMatchObject({ built: 0, last: addrs[149] })
    expect(swept.drawn).toBeLessThan(80)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('puts each flag in a place of its own down the table, and says what it means', async () => {
    const peers = [
      peer('1.1.1.1:1001'), // downloading from it, encrypted
      peer('2.2.2.2:2002', { interested_them: false, interested_us: true, choked_them: false }), // it from us, encrypted
      peer('3.3.3.3:3003', { choked_us: true, encrypted: false }), // we would, and it won't let us
    ]
    await open(state({ torrents: [downloading(1, 'a.iso', { peers })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    const flags = await browser.execute((panel) => {
      return [...document.querySelectorAll(`${panel} tbody tr`)].map((row) => {
        const cell = row.querySelector('td:last-child > span') as HTMLElement
        return {
          all: cell.title.split('\n'),
          places: [...cell.children].map((place) => [place.textContent, Math.round(place.getBoundingClientRect().left), (place as HTMLElement).title]),
        }
      })
    }, PANEL)
    expect(flags.map((f) => f.places.map(([letter]) => letter).join(','))).toEqual(['D,,E', ',U,E', 'd,,'])
    // the same flag is at the same place in every row
    for (let place = 0; place < 3; place++) expect(new Set(flags.map((f) => f.places[place][1])).size).toBe(1)
    expect(flags[0].places[0][2]).toBe("D: we're downloading from it")
    expect(flags[2].places[0][2]).toContain("it isn't letting us")
    expect(flags[1].all).toEqual(["U: it's downloading from us", 'E: the connection is encrypted'])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('says what carries each connection', async () => {
    const peers = [peer('1.1.1.1:1001'), peer('2.2.2.2:2002', { transport: 'utp' }), peer('https://seed.example.org/a.iso', { transport: 'http' })]
    await open(state({ torrents: [downloading(1, 'a.iso', { peers })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    const said = await browser.execute((panel) => {
      const at = [...document.querySelectorAll(`${panel} thead th`)].findIndex((th) => th.textContent?.trim() === 'Connection')
      return [...document.querySelectorAll(`${panel} tbody tr`)].map((row) => row.children[at].textContent?.trim())
    }, PANEL)
    expect(said).toEqual(['TCP', 'uTP', 'HTTP'])
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('shows the peers a paused torrent had, and only the address of one from an earlier run', async () => {
    const still = { download_bps: 0, upload_bps: 0 }
    const peers = [peer('1.2.3.4:6881', still), peer('5.6.7.8:51413', { ...still, client: '', progress: 0 })]
    await open(state({ torrents: [{ ...downloading(1, 'a.iso', { peers, trackers: [] }), kind: 'paused', reason: 'user' }] }))
    const heading = $('h3*=Peers when paused')
    await heading.waitForDisplayed()
    await expect(heading).toHaveText('Peers when paused 2')
    const rows = await heading
      .$('./ancestor::section')
      .$$('tbody tr')
      .map((row) => row.$$('td').map((cell) => cell.getText()))
    expect(rows[0].slice(0, 4)).toEqual(['1.2.3.4:6881', 'qBittorrent 5.1.2', 'TCP', '42%'])
    expect(rows[1]).toEqual(['5.6.7.8:51413', '', '', '', '', '', ''])
    // no tabs: a paused torrent announces to nobody
    await expect($('[role="tablist"]')).not.toBeExisting()

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('fades a peer in when it connects, and takes one away without the rest jumping', async () => {
    const first = ['1.1.1.1:1001', '2.2.2.2:2002', '3.3.3.3:3003']
    await open(state({ torrents: [downloading(1, 'a.iso', { peers: first.map((addr) => peer(addr)) })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    type Swarm = { state: { torrents: { peers: Peer[] }[] } }
    const shown = () => $$(ADDRESSES).map((cell) => cell.getText())
    /// how solid the row of the peer at `addr` is drawn, null when there's no such row
    const opacity = (addr: string) =>
      browser.execute(
        (cells, addr) => {
          const cell = [...document.querySelectorAll(cells)].find((c) => c.textContent?.trim() === addr)
          return cell ? Number(getComputedStyle(cell.parentElement!).opacity) : null
        },
        ADDRESSES,
        addr,
      )

    // one more connects: its row is there at the next poll, and not yet all the way in
    const newcomer = peer('4.4.4.4:4004')
    await browser.execute((newcomer) => void (window.__backend as unknown as Swarm).state.torrents[0].peers.push(newcomer), newcomer)
    let faintest = 1
    await browser.waitUntil(
      async () => {
        const now = await opacity(newcomer.addr)
        if (now !== null) faintest = Math.min(faintest, now)
        return now === 1
      },
      { interval: 20, timeoutMsg: 'the new peer never finished appearing' },
    )
    expect(faintest).toBeLessThan(1)
    expect(await shown()).toEqual([...first, newcomer.addr])

    // one leaves: its row goes, and the others end up exactly where a table of them belongs
    await browser.execute(() => void (window.__backend as unknown as Swarm).state.torrents[0].peers.shift())
    await browser.waitUntil(async () => (await shown()).length === 3)
    expect(await shown()).toEqual([...first.slice(1), newcomer.addr])
    await settled()
    expect(await layoutProblems(PANEL)).toEqual([])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
