// Adding a torrent: the dialog that shows its files and asks which are wanted, and where,
// before anything is downloaded (MID-19).
import { existsSync, readdirSync } from 'node:fs'
import { SIZES, invoke, layoutProblems, reset, resize, torrents } from './app'
import { downloads, longShow, small } from './torrents'

const DIALOG = '[role="dialog"]'
/// the checkbox of the folder or file named `name` (its row's title has the name whole,
/// however much of it is showing)
const row = (name: string) => $(`//*[@role="dialog"]//label[.//span[@title="${name}"]]//input`)
const summary = () => $('//*[@role="dialog"]//label[@for="add-all"]/following-sibling::span')

describe('adding a torrent', () => {
  beforeEach(reset)
  after(reset)

  it('shows a big torrent with long names inside the dialog at every window size', async () => {
    const show = longShow()
    await invoke('add_torrent_asking', { source: show.path, root: downloads() })
    await $(DIALOG).waitForDisplayed()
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
    await $(DIALOG).waitForDisplayed()
    const all = $('#add-all')

    await row('Season 02').click()
    await expect(summary()).toHaveText(expect.stringContaining(`${show.files - show.perSeason} of ${show.files}`))
    expect(await all.isSelected()).toBe(false)
    expect(await all.getProperty('indeterminate')).toBe(true)

    // one file back within the cleared folder: the folder is neither ticked nor clear
    const episode = $('//*[@role="dialog"]//label[.//span[contains(@title, "S02E03")]]//input')
    await episode.scrollIntoView()
    await episode.click()
    await expect(summary()).toHaveText(expect.stringContaining(`${show.files - show.perSeason + 1} of ${show.files}`))
    expect(await row('Season 02').getProperty('indeterminate')).toBe(true)

    await all.click()
    await expect(summary()).toHaveText(expect.stringContaining(`${show.files} of ${show.files}`))
    await all.click()
    await expect(summary()).toHaveText(expect.stringContaining(`0 of ${show.files}`))
    await expect($('button=Download')).toBeDisabled()
  })

  it('starts the download with only the ticked files, in the folder given', async () => {
    const torrent = small()
    await invoke('add_torrent_asking', { source: torrent.path, root: downloads() })
    await $(DIALOG).waitForDisplayed()
    await row('second.bin').click()
    await $('button=Download').click()

    await $(DIALOG).waitForDisplayed({ reverse: true })
    await browser.waitUntil(async () => (await torrents()).some((t) => t.kind === 'downloading'))
    const [started] = await torrents()
    expect(started.root).toBe(downloads())
    expect((started.files as { path: string; selected: boolean }[]).map((f) => f.selected)).toEqual([true, false])
    expect(existsSync(`${downloads()}/${torrent.name}`)).toBe(true)
  })

  it('leaves nothing behind when the dialog is cancelled', async () => {
    const torrent = small()
    await invoke('add_torrent_asking', { source: torrent.path, root: downloads() })
    await $(DIALOG).waitForDisplayed()
    await $('button=Cancel').click()

    await $(DIALOG).waitForDisplayed({ reverse: true })
    await browser.waitUntil(async () => (await torrents()).length === 0)
    expect(readdirSync(downloads())).toEqual([])
  })
})
