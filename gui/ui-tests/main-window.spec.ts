// The main window: the torrent list in every state a torrent can be in, the tracker table
// at its widest, and the footer, at every window size.
import { SIZES, layoutProblems } from '../e2e/app'
import { open, trouble, viewport } from './backend'
import { downloading, state, status, tracker } from './fixtures'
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
  { id: 6, kind: 'resolving', source: MAGNET, elapsed_ms: 31_000 },
  { id: 7, kind: 'checking', name: LONG, checked_pieces: 1234, total_pieces: 3000 },
  {
    id: 8,
    kind: 'failed',
    source: `/Users/someone/Downloads/${LONG}.torrent`,
    error: `${LONG} is already added, and here the error goes on at some length to see what a long one does to the row`,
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
    await expect($(panel)).toHaveText(expect.stringContaining('4293887 done'))

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(panel)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
