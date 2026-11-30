// Sorting a torrent's files, wherever the tree of them is shown: by name or by size within
// each folder, from a heading over the rows. It's one sort for every tree, and only how they're
// listed: what the page sends stays in the torrent's order.
import { SIZES, layoutProblems } from '../e2e/app'
import type { FilePriority, TorrentFile, TorrentRow } from '../src/lib/api'
import { calls, open, reload, settled, trouble, viewport } from './backend'
import { UNSORTED, downloading, state } from './fixtures'

const file = (path: string, size: number): TorrentFile => ({ path: `show/${path}`, size, selected: true, priority: 'normal', have: 0, pad: false })

const FILES = [
  file('e10.mkv', 300),
  file('Extras/b.jpg', 10),
  file('e2.mkv', 900),
  file('Season 1/E1.mkv', 5000),
  file('Extras/a.jpg', 20),
  file('readme.txt', 1),
]
const AS_GIVEN = ['Extras', 'b.jpg', 'a.jpg', 'Season 1', 'E1.mkv', 'e10.mkv', 'e2.mkv', 'readme.txt']
const BIGGEST_FIRST = ['Season 1', 'E1.mkv', 'Extras', 'a.jpg', 'b.jpg', 'e2.mkv', 'e10.mkv', 'readme.txt']

const choosing: TorrentRow = { id: 7, ...UNSORTED, kind: 'choosing', info_hash: '07'.repeat(20), name: 'show', root: '/Users/someone/Downloads', files: FILES, total_size: 6231 }

/// each row's name under `root`, from the top
const lines = (root: string) =>
  browser.execute((root) => [...document.querySelectorAll(`${root} li`)].map((li) => li.querySelector('span[title]')?.getAttribute('title')), root)

describe('sorting the files', () => {
  it("goes by name or size within each folder, in the add dialog, and the answer stays in the torrent's order", async () => {
    await open(state({ torrents: [downloading(1, 'show', { files: FILES }), choosing] }))
    const dialog = $('[role="dialog"]')
    await dialog.waitForDisplayed()
    await settled()
    const by = (label: string) => dialog.$(`button*=${label}`)
    const rows = () => lines('[role="dialog"]')

    // as the torrent has them, a folder where its first file comes
    expect(await rows()).toEqual(AS_GIVEN)

    // by name, as a file manager would: 2 before 10, and folders still before files
    await by('Name').click()
    expect(await rows()).toEqual(['Extras', 'a.jpg', 'b.jpg', 'Season 1', 'E1.mkv', 'e2.mkv', 'e10.mkv', 'readme.txt'])
    await expect(by('Name')).toHaveAttribute('aria-pressed', 'true')
    await by('Name').click()
    expect(await rows()).toEqual(['Season 1', 'E1.mkv', 'Extras', 'b.jpg', 'a.jpg', 'readme.txt', 'e10.mkv', 'e2.mkv'])
    // a third click is out of the sort
    await by('Name').click()
    expect(await rows()).toEqual(AS_GIVEN)
    await expect(by('Name')).toHaveAttribute('aria-pressed', 'false')

    // by size, the biggest first, a folder counting for all that's in it
    await by('Size').click()
    expect(await rows()).toEqual(BIGGEST_FIRST)
    // and the tree behind the dialog, of another torrent's details, went with it
    expect(await lines('main section[aria-label="Files"]')).toEqual(BIGGEST_FIRST)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('[role="dialog"]', { overlay: true })).toEqual([])
    }

    // a row is still its own file, wherever it's listed
    await dialog.$('.//label[.//span[@title="e2.mkv"]]//input').click()
    await dialog.$('select[aria-label="priority of Extras"]').selectByAttribute('value', 'high')
    await dialog.$('button=Download').click()
    const started = await calls<{ selected: boolean[]; priorities: FilePriority[] }>('start_torrent')
    expect(started.at(-1)).toMatchObject({
      selected: [true, true, false, true, true, true],
      priorities: ['normal', 'high', 'normal', 'normal', 'high', 'normal'],
    })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it("sorts a torrent's details too, and is remembered across a restart", async () => {
    const PANE = 'main section[aria-label="Files"]'
    await open(state({ torrents: [downloading(1, 'show', { files: FILES })] }), [1280, 1100])
    await $(PANE).waitForDisplayed()
    const by = (label: string) => $(PANE).$(`button*=${label}`)

    expect(await lines(PANE)).toEqual(AS_GIVEN)
    await by('Size').click()
    expect(await lines(PANE)).toEqual(BIGGEST_FIRST)
    await by('Size').click()
    const SMALLEST_FIRST = ['Extras', 'b.jpg', 'a.jpg', 'Season 1', 'E1.mkv', 'readme.txt', 'e10.mkv', 'e2.mkv']
    expect(await lines(PANE)).toEqual(SMALLEST_FIRST)

    await reload()
    await $(PANE).waitForDisplayed()
    expect(await lines(PANE)).toEqual(SMALLEST_FIRST)

    await $(PANE).$('.//label[.//span[@title="readme.txt"]]//input').click()
    expect((await calls<{ selected: boolean[] }>('select_files')).at(-1)?.selected).toEqual([true, true, true, true, true, false])

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('offers nothing to sort a single file by', async () => {
    await open(state({ torrents: [downloading(1, 'a.iso')] }))
    await $('main section[aria-label="Files"] li').waitForDisplayed()
    await expect($('main section[aria-label="Files"]').$('button*=Size')).not.toExist()
  })
})
