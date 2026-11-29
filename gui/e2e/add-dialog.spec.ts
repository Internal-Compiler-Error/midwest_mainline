// Adding a torrent: the dialog that shows its files and asks which are wanted, and where,
// before anything is downloaded (MID-19).
import { existsSync, readdirSync } from 'node:fs'
import { SIZES, dialogOpen, invoke, layoutProblems, reset, resize, torrents } from './app'
import { downloads, longShow, small } from './torrents'

const DIALOG = '[role="dialog"]'
/// the checkbox of the folder or file named `name` (its row's title has the name whole,
/// however much of it is showing)
const row = (name: string) => $(`//*[@role="dialog"]//label[.//span[@title="${name}"]]//input`)
const summary = () => $('//*[@role="dialog"]//label[@for="add-all"]/following-sibling::span')

/// Clicks a checkbox in the file list, by the element rather than by where it is on screen.
/// The embedded driver's own click goes to coordinates it worked out before scrolling the
/// row into view, and about one time in five that was where the "All files" box is.
async function tick(checkbox: ChainablePromiseElement) {
  await checkbox.waitForExist()
  await browser.execute((box) => (box as unknown as HTMLInputElement).click(), await checkbox.getElement())
}

describe('adding a torrent', () => {
  beforeEach(reset)
  after(reset)

  it('shows a big torrent with long names inside the dialog at every window size', async () => {
    const show = longShow()
    await invoke('add_torrent_asking', { source: show.path, root: downloads() })
    await dialogOpen()
    await expect($(`${DIALOG} [data-slot="dialog-title"]`)).toHaveText(show.name)
    await expect(summary()).toHaveText(expect.stringContaining(`${show.files} of ${show.files}`))

    for (const size of SIZES) {
      await resize(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
      for (const label of ['Cancel', 'Download', 'Browse…']) {
        expect(await $(`button=${label}`).isDisplayed({ withinViewport: true })).toBe(true)
      }
    }
    // nothing was made for a torrent nobody has started
    expect(readdirSync(downloads())).toEqual([])
  })

  it('ticks and clears by folder, by file and all at once', async () => {
    const show = longShow()
    await invoke('add_torrent_asking', { source: show.path, root: downloads() })
    await dialogOpen()
    // looked up at each use: a `$()` left un-awaited starts looking at once, and the embedded
    // driver, with two lookups in flight, has handed one's element to the other
    const all = () => $('#add-all')

    await tick(row('Season 02'))
    await expect(summary()).toHaveText(expect.stringContaining(`${show.files - show.perSeason} of ${show.files}`))
    expect(await all().isSelected()).toBe(false)
    expect(await all().getProperty('indeterminate')).toBe(true)

    // one file back within the cleared folder: the folder is neither ticked nor clear
    const episode = $('//*[@role="dialog"]//label[.//span[contains(@title, "S02E03")]]//input')

    await tick(episode)
    await expect(summary()).toHaveText(expect.stringContaining(`${show.files - show.perSeason + 1} of ${show.files}`))
    expect(await row('Season 02').getProperty('indeterminate')).toBe(true)

    await all().click()
    await expect(summary()).toHaveText(expect.stringContaining(`${show.files} of ${show.files}`))
    await all().click()
    await expect(summary()).toHaveText(expect.stringContaining(`0 of ${show.files}`))
    await expect($('button=Download')).toBeDisabled()
  })

  it('starts the download with only the ticked files, in the folder given', async () => {
    const torrent = small()
    await invoke('add_torrent_asking', { source: torrent.path, root: downloads() })
    await dialogOpen()
    await tick(row('second.bin'))
    await $('button=Download').click()

    await $(DIALOG).waitForDisplayed({ reverse: true })
    await browser.waitUntil(async () => (await torrents()).some((t) => t.kind === 'downloading'))
    // the list for which one it is, and that one by itself for its files
    const started = (await invoke('torrent', { id: (await torrents())[0].id })) as Awaited<ReturnType<typeof torrents>>[number]
    expect(started.root).toBe(downloads())
    expect((started.files as { path: string; selected: boolean }[]).map((f) => f.selected)).toEqual([true, false])
    expect(existsSync(`${downloads()}/${torrent.name}`)).toBe(true)
  })

  it('leaves nothing behind when the dialog is cancelled', async () => {
    const torrent = small()
    await invoke('add_torrent_asking', { source: torrent.path, root: downloads() })
    await dialogOpen()
    await $('button=Cancel').click()

    await $(DIALOG).waitForDisplayed({ reverse: true })
    await browser.waitUntil(async () => (await torrents()).length === 0)
    expect(readdirSync(downloads())).toEqual([])
  })
})
