// Files' priorities: a control of their own beside each wanted file and folder, never a value
// of the checkbox; a skipped file has none, and the rows' figures stay put either way.
import { SIZES, layoutProblems } from '../e2e/app'
import type { FilePriority, TorrentFile } from '../src/lib/api'
import { calls, open, settled, trouble, viewport } from './backend'
import { downloading, state, UNSORTED } from './fixtures'

const PANE = 'main section[aria-label="Files"]'
const LONG = 'A.Film.With.A.Name.That.Goes.On.For.Rather.A.While.2160p.WEB-DL.DDP5.1.Atmos.HEVC-GROUP.mkv'

const file = (path: string, priority: FilePriority = 'normal', selected = true): TorrentFile => ({
  path: `show/${path}`,
  size: 1_234_567_890,
  selected,
  priority,
  have: 0, pad: false,
})

const FILES = [
  file('Season 01/e01.mkv', 'high'),
  file('Season 01/e02.mkv'),
  file('Season 01/e03.mkv', 'low', false),
  file('Season 02/e04.mkv'),
  file('Season 02/e05.mkv'),
  file(LONG, 'high'),
  file('readme.txt', 'normal', false),
]

const priority = (name: string) => $(PANE).$(`select[aria-label="priority of ${name}"]`)
/// where each row's size ends, by the row's name
const sizeEdges = () =>
  browser.execute((pane) => {
    const rows = [...document.querySelectorAll(`${pane} label`)]
    return rows.map((label) => Math.round(label.lastElementChild!.getBoundingClientRect().right))
  }, PANE)

describe('file priorities', () => {
  it('are a control per wanted file and folder, mixed where they differ, and set what is under a folder', async () => {
    await open(state({ torrents: [downloading(1, 'show', { files: FILES })] }), [1280, 1100])
    await $(PANE).waitForDisplayed()

    await expect(priority('e01.mkv')).toHaveValue('high')
    await expect(priority('e02.mkv')).toHaveValue('normal')
    await expect(priority(LONG)).toHaveValue('high')
    // a skipped file has no priority to show
    await expect(priority('e03.mkv')).not.toExist()
    await expect(priority('readme.txt')).not.toExist()
    // a folder says what its wanted files share, or that they differ; the skipped low one
    // doesn't count
    await expect(priority('Season 01')).toHaveValue('mixed')
    await expect(priority('Season 01')).toHaveText(expect.stringContaining('Mixed'))
    await expect(priority('Season 02')).toHaveValue('normal')

    // every row's figures end in one column, whether its file is skipped or not
    const edges = await sizeEdges()
    expect(new Set(edges).size).toBe(1)

    // a folder's choice is every file under it, skipped ones included, for when they're back
    await priority('Season 01').selectByAttribute('value', 'high')
    const asked = await calls<{ priorities: FilePriority[] }>('set_file_priorities')
    expect(asked.at(-1)?.priorities).toEqual(['high', 'high', 'high', 'normal', 'normal', 'high', 'normal'])
    await expect(priority('Season 01')).toHaveValue('high')
    await expect(priority('e02.mkv')).toHaveValue('high')

    // and a file's is its own; the folder above it is mixed again
    await priority('e02.mkv').selectByAttribute('value', 'low')
    expect((await calls<{ priorities: FilePriority[] }>('set_file_priorities')).at(-1)?.priorities).toEqual([
      'high',
      'low',
      'high',
      'normal',
      'normal',
      'high',
      'normal',
    ])
    await expect(priority('Season 01')).toHaveValue('mixed')
    // nothing moved for it
    await settled()
    expect(await sizeEdges()).toEqual(edges)

    // ticking a skipped file back shows the priority it was left with
    await $(PANE).$('.//label[.//span[@title="e03.mkv"]]//input').click()
    await expect(priority('e03.mkv')).toHaveValue('high')
    expect(await sizeEdges()).toEqual(edges)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('are chosen in the add dialog too, and go with its answer', async () => {
    const files = [file('e01.mkv'), file('e02.mkv'), file('e03.mkv')]
    await open(
      state({
        torrents: [{ id: 7, ...UNSORTED, kind: 'choosing', info_hash: '07'.repeat(20), name: 'show', root: '/Users/someone/Downloads', files, total_size: 3_703_703_670 }],
      }),
    )
    const dialog = $('[role="dialog"]')
    await dialog.waitForDisplayed()
    await settled()
    await dialog.$('select[aria-label="priority of e02.mkv"]').selectByAttribute('value', 'high')
    await dialog.$('.//label[.//span[@title="e03.mkv"]]//input').click()
    await expect(dialog.$('select[aria-label="priority of e03.mkv"]')).not.toExist()

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('[role="dialog"]', { overlay: true })).toEqual([])
    }

    await dialog.$('button=Download').click()
    const started = await calls<{ selected: boolean[]; priorities: FilePriority[] }>('start_torrent')
    expect(started.at(-1)).toMatchObject({ selected: [true, true, false], priorities: ['normal', 'high', 'normal'] })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
