// Categories and tags, through the real session (MID-16): a torrent added in a category goes
// to the category's folder, and the list narrows to a category with one click.
import { existsSync } from 'node:fs'
import { join } from 'node:path'
import { choose, dialogOpen, invoke, reset, torrents } from './app'
import { downloads, home, small, writeTorrent } from './torrents'

const DIALOG = '[role="dialog"]'
const films = () => join(home(), 'films')
const chip = (group: string, label: string) => $(`//main//*[@role="group"][@aria-label="${group}"]//button[span[1][normalize-space()="${label}"]]`)
const rows = () => $$('(//main//table)[1]//tbody/tr').length

async function forget() {
  await reset()
  for (const category of await invoke<{ name: string }[]>('categories')) await invoke('remove_category', { name: category.name })
}

describe('categories and tags', () => {
  beforeEach(forget)
  after(forget)

  it("puts a torrent added in a category into the category's folder, and lists it under the category", async () => {
    await invoke('define_category', { name: 'Films', dir: films() })
    // one beside it, in no category, for the chip to leave out
    const beside = writeTorrent('another-small-torrent', [{ length: 60_000, path: ['only.bin'] }])
    const other = await invoke<number>('add_torrent', { source: beside, root: downloads() })
    await invoke('set_tags', { id: other, tags: [' keep ', 'keep'] })

    const torrent = small()
    const id = await invoke<number>('add_torrent_asking', { source: torrent.path, root: downloads() })
    await dialogOpen()
    await expect($('#add-root')).toHaveValue(downloads())
    await choose('#add-category', 'Films')
    await expect($('#add-root')).toHaveValue(films())
    await $('#add-tags').setValue('new, to watch')
    await $('button=Download').click()
    await $(DIALOG).waitForDisplayed({ reverse: true })

    const added = async () => (await torrents()).find((t) => t.id === id)!
    await browser.waitUntil(async () => (await added()).kind === 'downloading' && (await added()).category === 'Films')
    await browser.waitUntil(async () => ((await added()).tags as string[]).length === 2)
    expect(await added()).toMatchObject({ root: films(), category: 'Films', tags: ['new', 'to watch'] })
    expect(existsSync(join(films(), torrent.name))).toBe(true)
    expect((await torrents()).find((t) => t.id === other)).toMatchObject({ category: null, tags: ['keep'] })
    expect(await invoke('categories')).toEqual([{ name: 'Films', dir: films(), torrents: 1 }])

    // one click on the category's chip, and one on a tag's
    await chip('Category', 'Films').waitForDisplayed()
    expect(await rows()).toBe(2)
    await chip('Category', 'Films').click()
    await browser.waitUntil(async () => (await rows()) === 1)
    await expect($('(//main//table)[1]//tbody/tr[1]/td[1]')).toHaveText(torrent.name)
    await chip('Category', 'Films').click()
    await chip('Tag', 'keep').click()
    await browser.waitUntil(async () => (await rows()) === 1)
    await chip('Tag', 'keep').click()
    await browser.waitUntil(async () => (await rows()) === 2)

    // deleting the category leaves its torrent where it is, in none
    await invoke('remove_category', { name: 'Films' })
    await browser.waitUntil(async () => (await added()).category === null)
    expect(await added()).toMatchObject({ root: films(), kind: 'downloading' })
    expect(await invoke('categories')).toEqual([])
  })
})
