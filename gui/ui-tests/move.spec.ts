// Moving a torrent's files to another folder: asked from a row's menu or the details, shown
// while the files go, and a failure said in the details in the library's own words.
import { SIZES, layoutProblems } from '../e2e/app'
import { calls, open, settled, trouble, viewport } from './backend'
import { downloading, state, UNSORTED } from './fixtures'
import type { TorrentRow } from '../src/lib/api'

const LONG = 'A.Torrent.With.A.Name.That.Goes.On.For.Rather.A.While.And.Then.Some.More.2160p.WEB-DL.DDP5.1.Atmos.HEVC-GROUP'
const FAR = '/Volumes/An External Drive With A Long Name/Films/Of The Kind That Are Kept/For Years And Years'

describe('moving a torrent', () => {
  it("asks for a folder from the row's menu, starting where its files are, and moves them there", async () => {
    await open(state({ torrents: [downloading(1, 'a.iso', { completed: true })], picked: '/Volumes/Archive' }))
    await $('(//main//table)[1]//tbody/tr[1]').click({ button: 'right' })
    await $('[role="menuitem"]*=Move to').click()
    await browser.waitUntil(async () => (await calls('move_torrent')).length > 0)
    expect(await calls('choose')).toEqual([{ kind: 'folder', start: '/Users/someone/Downloads' }])
    expect(await calls('move_torrent')).toEqual([{ id: 1, to: '/Volumes/Archive' }])
    expect(await $('[role="alert"]').isExisting()).toBe(false)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('moves nothing when the chooser is cancelled', async () => {
    await open(state({ torrents: [downloading(1, 'a.iso')], picked: null }))
    await $('button*=Move to').click()
    await browser.waitUntil(async () => (await calls('choose')).length > 0)
    await browser.pause(100)
    expect(await calls('move_torrent')).toEqual([])
  })

  it('shows how far a copy has got, in the list and the details, at every window size', async () => {
    const moving: TorrentRow = {
      id: 1, ...UNSORTED,
      kind: 'moving',
      info_hash: '1'.repeat(40),
      name: LONG,
      root: '/Users/someone/Downloads',
      to: FAR,
      moved_bytes: 600_000_000,
      total_bytes: 1_500_000_000,
    }
    await open(state({ torrents: [moving] }))
    await expect($('main')).toHaveText(expect.stringContaining('Moving to'))
    await expect($('main')).toHaveText(expect.stringContaining('of 1.4 GiB copied'))
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('says why a move failed in the details until dismissed, at every window size', async () => {
    const why = `Couldn't move it to ${FAR}: copying /Users/someone/Downloads/${LONG}/${LONG}.mkv: Permission denied (os error 13). It's still in /Users/someone/Downloads.`
    await open(state({ torrents: [downloading(1, LONG)], picked: FAR, moveFails: why }))
    await $('button*=Move to').click()
    const alert = $('[role="alert"]')
    await alert.waitForDisplayed()
    await settled()
    await expect(alert).toHaveText(why)
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    await alert.$('button[title="dismiss"]').click()
    await alert.waitForExist({ reverse: true })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
