// Editing a torrent's trackers in the details panel: adding one, taking one off, asking for an
// announce now (and being told when a tracker asked too soon can be), and a private torrent.
import { SIZES, layoutProblems } from '../e2e/app'
import { calls, open, settled, trouble, viewport } from './backend'
import { downloading, state, tracker } from './fixtures'

const PANEL = '[role="tabpanel"][data-state="active"]'
const NOTE = `${PANEL} [role="status"]`
const row = (text: string) => $(PANEL).$('tbody').$(`tr*=${text}`)
const sources = () => $$(`${PANEL} tbody tr td:first-child`).map((cell) => cell.getText())

describe('editing the trackers', () => {
  it('adds a tracker and takes one off, and leaves the DHT alone', async () => {
    const trackers = [tracker('DHT', { seeders: 486 }), tracker('udp://a.example.org:1337/announce'), tracker('udp://b.example.org:1337/announce')]
    await open(state({ torrents: [downloading(1, 'a.iso', { trackers })], shown: ['trackers'] }))
    await row('DHT').waitForDisplayed()
    // the DHT is no tracker: nothing to take off or ask
    expect(await row('DHT').$$('button').length).toBe(0)

    const added = 'https://c.example.org/announce?passkey=x'
    await $(`${PANEL} input[aria-label="tracker to add"]`).setValue(added)
    await $(PANEL).$("button*=Add tracker").click()
    expect(await calls('add_tracker')).toEqual([{ id: 1, url: added }])
    await browser.waitUntil(async () => (await sources()).includes(added), { timeoutMsg: 'the added tracker never showed' })
    expect(await $(`${PANEL} input[aria-label="tracker to add"]`).getValue()).toBe('')
    await expect($(NOTE)).toHaveText(expect.stringContaining('Added c.example.org'))

    // the same again is refused, and says why
    await $(`${PANEL} input[aria-label="tracker to add"]`).setValue(added)
    await $(PANEL).$("button*=Add tracker").click()
    await expect($(NOTE)).toHaveText('That tracker is already in the list.')
    await expect($(NOTE)).toHaveElementClass('text-destructive')

    await row('a.example.org').$('button[title="remove this tracker"]').click()
    expect(await calls('remove_tracker')).toEqual([{ id: 1, url: 'udp://a.example.org:1337/announce' }])
    await browser.waitUntil(async () => !(await sources()).includes('udp://a.example.org:1337/announce'), {
      timeoutMsg: 'the removed tracker stayed',
    })
    await settled()
    expect(await sources()).toEqual(['DHT', 'udp://b.example.org:1337/announce', added])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('asks for an announce now, and says when a tracker asked too soon can be asked again', async () => {
    const trackers = [
      tracker('DHT', { reannounce: { kind: 'never' } }),
      tracker('udp://a.example.org:1337/announce', { reannounce: { kind: 'after', secs: 42 } }),
      tracker('udp://b.example.org:1337/announce'),
    ]
    await open(state({ torrents: [downloading(1, 'a.iso', { trackers })], shown: ['trackers'] }))
    const again = row('a.example.org').$('button[title^="announced to a moment ago"]')
    await expect(again).toHaveAttribute('title', expect.stringContaining('again in 42 s'))

    // clicked anyway, it's refused out loud rather than doing nothing
    await again.click()
    expect(await calls('reannounce')).toEqual([{ id: 1, tracker: 'udp://a.example.org:1337/announce' }])
    await expect($(NOTE)).toHaveText('a.example.org:1337: Announced to too recently; it can be asked again in 42 s.')

    await $(PANEL).$("button*=Announce to all").click()
    expect((await calls('reannounce')).at(-1)).toEqual({ id: 1, tracker: null })
    await expect($(NOTE)).toHaveText('Asking every tracker for peers.')
    // now every tracker was asked a moment ago, and the next ask of all of them says so
    await browser.waitUntil(async () => (await row('b.example.org').$('button[title^="announced to a moment ago"]').isExisting()))
    await $(PANEL).$("button*=Announce to all").click()
    await expect($(NOTE)).toHaveText(expect.stringContaining('it can be asked again in 42 s'))

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('says a private torrent takes no new trackers, and still lets one be taken off', async () => {
    const trackers = [tracker('https://private.example.org/announce?passkey=0123456789abcdef')]
    await open(state({ torrents: [downloading(1, 'a.iso', { trackers, private: true })], shown: ['trackers'] }))
    await expect($(PANEL)).toHaveText(expect.stringContaining('Private torrent'))
    expect(await $(`${PANEL} input[aria-label="tracker to add"]`).isExisting()).toBe(false)
    await expect(row('private.example.org').$('button[title="remove this tracker"]')).toBeDisplayed()

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('scrolls a long list whose rows have buttons or none without redrawing in a loop', async () => {
    // rows with no button: the DHT, and a tracker from peers that can't be asked
    const trackers = [tracker('DHT'), ...Array.from({ length: 200 }, (_, n) => tracker(`udp://t${n}.example.org:1337/announce`))]
    trackers[30] = { ...trackers[30], from_peers: true, reannounce: { kind: 'never' } }
    await open(state({ torrents: [downloading(1, 'a.iso', { trackers })], shown: ['trackers'] }))
    await $$(`${PANEL} tbody tr[data-key]`)[0].waitForDisplayed()
    // past where each of those rows comes to be drawn and stops being, and back
    const heights = await browser.execute(async (panel) => {
      const table = document.querySelector(`${panel} table`)!
      let box = table.parentElement!
      while (!(box.scrollHeight > box.clientHeight + 50 && getComputedStyle(box).overflowY !== 'visible')) box = box.parentElement!
      const heights = new Set<number>()
      const tops = Array.from({ length: 125 }, (_, n) => n * 20)
      for (const to of [...tops, ...tops.toReversed()]) {
        box.scrollTop = to
        await new Promise((done) => setTimeout(done, 20))
        for (const row of table.querySelectorAll('tbody tr[data-key]')) heights.add(row.getBoundingClientRect().height)
      }
      return [...heights]
    }, PANEL)
    // a long table takes its rows to be one height, to know which are in view
    expect(Math.max(...heights) - Math.min(...heights)).toBeLessThan(1)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('says a tracker asked never to be retried, and offers no announce to it', async () => {
    const trackers = [
      tracker('udp://a.example.org:1337/announce'),
      tracker('https://gone.example.org/announce', {
        state: 'refused',
        error: 'Not a tracker',
        peers: 0,
        seeders: null,
        next_announce_secs: null,
        reannounce: { kind: 'never' },
      }),
    ]
    await open(state({ torrents: [downloading(1, 'a.iso', { trackers })], shown: ['trackers'] }))
    const gone = row('gone.example.org')
    await expect(gone).toHaveText(expect.stringContaining('told never to retry: Not a tracker'))
    expect(await gone.$('button[title="ask this tracker for peers now"]').isExisting()).toBe(false)
    await expect(gone.$('button[title="remove this tracker"]')).toBeDisplayed()

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('fits a refusal and long tracker URLs at every window size', async () => {
    const trackers = [
      tracker('DHT', { seeders: 486, leechers: 156, downloaded: null }),
      tracker('https://a.tracker.with.a.very.long.host.name.example.org:443/announce/and/a/long/path/too', {
        state: 'failed',
        error: 'on 103.224.212.211:6969: tracker did not answer after 4 attempts, the last of them 120 seconds long',
        reannounce: { kind: 'after', secs: 3540 },
      }),
      tracker('udp://tracker.opentrackr.org:1337/announce', { seeders: 73_215, leechers: 71_142, downloaded: 4_293_887 }),
    ]
    await open(state({ torrents: [downloading(1, 'a.iso', { trackers })], shown: ['trackers'] }))
    await $(`${PANEL} input[aria-label="tracker to add"]`).setValue('wss://tracker.webtorrent.example.org/announce')
    await $(PANEL).$("button*=Add tracker").click()
    await expect($(NOTE)).toHaveText(expect.stringContaining("isn't a tracker"))
    await settled()

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
