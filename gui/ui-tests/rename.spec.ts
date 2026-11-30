// Renaming a torrent's files: asked from a row's menu in the details' file tree, for a file, a
// folder or the torrent's own folder, with a failure said in the library's own words.
import { SIZES, layoutProblems } from '../e2e/app'
import type { TorrentFile } from '../src/lib/api'
import { calls, open, settled, trouble, viewport } from './backend'
import { downloading, state } from './fixtures'

const file = (path: string, size: number): TorrentFile => ({ path: `show/${path}`, size, selected: true, priority: 'normal', have: 0, pad: false })
const FILES = [file('Season 1/E1.mkv', 5000), file('Season 1/E2.mkv', 5000), file('readme.txt', 1)]
const LONG = 'A.File.With.A.Name.That.Goes.On.For.Rather.A.While.And.Then.Some.More.2160p.WEB-DL.DDP5.1.Atmos.HEVC-GROUP.mkv'

const row = (path: string) => $(`[data-at="${path}"]`)
const item = (text: string) => $(`[role="menuitem"]*=${text}`)
const field = () => $('input[aria-label="new name"]')
const RENAME = '[role="dialog"]:has(input[aria-label="new name"])'

describe("renaming a torrent's files", () => {
  it('gives a file the name typed, and shows it at once', async () => {
    await open(state({ torrents: [downloading(1, 'show', { files: FILES })] }))
    await row('show/readme.txt').waitForDisplayed()
    await row('show/readme.txt').click({ button: 'right' })
    await item('Rename “readme.txt”').click()
    await field().waitForDisplayed()
    await expect(field()).toHaveValue('readme.txt')
    // the name is selected up to its extension, so typing replaces just that
    expect(await browser.execute(() => getSelection()?.toString())).toBe('readme')
    // nothing to do until the name is another one
    await expect($('button=Rename')).toBeDisabled()

    await browser.keys(Array.from('notes'))
    await expect(field()).toHaveValue('notes.txt')
    await browser.keys('Enter')
    await $(RENAME).waitForExist({ reverse: true })
    expect(await calls('rename_file')).toEqual([{ id: 1, path: 'show/readme.txt', name: 'notes.txt' }])
    await row('show/notes.txt').waitForDisplayed()
    await expect(row('show/readme.txt')).not.toExist()
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it("renames a folder, and the torrent's own folder, which has no row", async () => {
    await open(state({ torrents: [downloading(1, 'show', { files: FILES })] }))
    await row('show/Season 1').waitForDisplayed()
    await row('show/Season 1').click({ button: 'right' })
    await item('Rename “Season 1”').click()
    await field().setValue('S01')
    await $('button=Rename').click()
    await row('show/S01/E1.mkv').waitForDisplayed()

    await row('show/S01/E1.mkv').click({ button: 'right' })
    await item('Rename the folder “show”').click()
    await field().setValue('Show (2026)')
    await $('button=Rename').click()
    // out of the folder the torrent names, it's a folder like any other, with a row
    await row('Show (2026)').waitForDisplayed()
    expect(await calls('rename_file')).toEqual([
      { id: 1, path: 'show/Season 1', name: 'S01' },
      { id: 1, path: 'show', name: 'Show (2026)' },
    ])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('says why a name was refused and keeps the dialog, at every window size', async () => {
    const why = `Couldn't rename show/${LONG} to ${LONG}: /Users/someone/Downloads/show/${LONG} is there already.`
    await open(state({ torrents: [downloading(1, 'show', { files: [file(LONG, 9000), ...FILES] })], renameFails: why }))
    await row(`show/${LONG}`).waitForDisplayed()
    await row(`show/${LONG}`).click({ button: 'right' })
    // the menu holds a name of any length
    expect(await layoutProblems('[role="menu"]', { overlay: true })).toEqual([])
    await item('Rename “A.File').click()
    await field().setValue(`x${LONG}`)
    await $('button=Rename').click()
    const alert = $(`${RENAME} [role="alert"]`)
    await alert.waitForDisplayed()
    await settled()
    await expect(alert).toHaveText(why)
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(RENAME, { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])
    // typing again takes the refusal away; Cancel leaves the file as it was
    await field().addValue('y')
    await expect(alert).not.toExist()
    await $('button=Cancel').click()
    await $(RENAME).waitForExist({ reverse: true })
    await expect(row(`show/${LONG}`)).toBeDisplayed()
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
