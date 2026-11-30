// How much of each file is here: a figure and a bar on every row of the details' file tree,
// a folder's being all that's under it, and none of it in the dialog a torrent is added from.
import { SIZES, layoutProblems } from '../e2e/app'
import type { TorrentFile, TorrentRow } from '../src/lib/api'
import { open, settled, trouble, viewport } from './backend'
import { downloading, state, UNSORTED } from './fixtures'

const PANE = 'main section[aria-label="Files"]'
const LONG = 'A.Film.With.A.Name.That.Goes.On.For.Rather.A.While.2160p.WEB-DL.DDP5.1.Atmos.HEVC-GROUP.mkv'
const GB = 1_000_000_000

const file = (path: string, size: number, have: number, selected = true): TorrentFile => ({
  path: `show/${path}`,
  size,
  selected,
  priority: 'normal',
  have,
  pad: false,
})

const FILES = [
  file('Season 01/e01.mkv', GB, GB),
  file('Season 01/e02.mkv', GB, GB / 2),
  // a hair short of all of it isn't all of it
  file('Season 02/e03.mkv', GB, GB - 1),
  file(LONG, 2 * GB, 0),
  // skipped, with what a piece it shares with its neighbour brought
  file('readme.txt', 1000, 400, false),
  file('empty.nfo', 0, 0),
]

/// each row's figure and how far its bar is filled, by the row's name
const said = () =>
  browser.execute((pane) => {
    const rows = [...document.querySelectorAll<HTMLElement>(`${pane} [data-had]`)]
    return Object.fromEntries(
      rows.map((had) => {
        const name = had.getAttribute('aria-label')!.replace(/^how much of (.*) is here$/, '$1')
        const filled = had.firstElementChild!.getBoundingClientRect().width / had.getBoundingClientRect().width
        return [name, [had.innerText.trim(), Number(had.getAttribute('aria-valuenow')), Math.round(filled * 100)]]
      }),
    )
  }, PANE)

describe("a file's progress", () => {
  it('is on every row of the tree, a folder saying all that is under it', async () => {
    await open(state({ torrents: [downloading(1, 'show', { files: FILES })] }), [1280, 1100])
    await $(PANE).waitForDisplayed()
    expect(await said()).toEqual({
      'Season 01': ['75%', 75, 75],
      'e01.mkv': ['100%', 100, 100],
      'e02.mkv': ['50%', 50, 50],
      'Season 02': ['99%', 99, 100],
      'e03.mkv': ['99%', 99, 100],
      [LONG]: ['0%', 0, 0],
      'readme.txt': ['40%', 40, 40],
      'empty.nfo': ['100%', 100, 100],
    })
    // the figures are a column: every one ends where the others do
    const ends = await browser.execute((pane) => [...document.querySelectorAll(`${pane} [data-had]`)].map((had) => Math.round(had.getBoundingClientRect().right)), PANE)
    expect(new Set(ends).size).toBe(1)
    await expect($(PANE).$('span=Done')).toBeDisplayed()

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANE)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('is not in the dialog a torrent is added from, where nothing is here yet', async () => {
    const choosing: TorrentRow = { id: 7, ...UNSORTED, kind: 'choosing', info_hash: '07'.repeat(20), name: 'show', root: '/Users/someone/Downloads', files: FILES, total_size: 5 * GB }
    await open(state({ torrents: [choosing] }))
    await $('[role="dialog"]').waitForDisplayed()
    await settled()
    expect(await $$('[role="dialog"] li').length).toBeGreaterThan(FILES.length)
    expect(await $('[role="dialog"] [data-had]').isExisting()).toBe(false)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
