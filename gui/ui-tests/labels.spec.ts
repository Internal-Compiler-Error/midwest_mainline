// Categories and tags: the chips over the list that narrow it to one with a click, a row's
// menu that sorts its torrent, the dialog the categories are kept in, and the add dialog
// putting a torrent in its category's folder.
import { SIZES, layoutProblems } from '../e2e/app'
import { calls, open, settled, trouble, viewport, COMMAND } from './backend'
import { UNSORTED, downloading, settings, state } from './fixtures'

const TABLE = '(//main//table)[1]'
const names = () => $$(`${TABLE}//tbody/tr/td[1]`).map((cell) => cell.getText())
const row = (name: string) => $(TABLE).$(`tr*=${name}`)
/// the chip of a group, by what it says before its count
const chip = (group: string, label: string) => $(`//main//*[@role="group"][@aria-label="${group}"]//button[span[1][normalize-space()="${label}"]]`)
const chips = (group: string) => $$(`//main//*[@role="group"][@aria-label="${group}"]//button`).map((b) => b.getText().then((text) => text.replace(/\s+/g, ' ')))
const press = async (group: string, label: string) => {
  await chip(group, label).click()
  await settled()
}
/// opens a row's menu at one of its two submenus
const submenu = async (name: string, which: 'Category' | 'Tags') => {
  await row(name).click({ button: 'right' })
  await $(`[role="menuitem"]*=${which}`).click()
  await settled()
}

const FILMS = '/Volumes/Media/Films'
const paused = { kind: 'paused' as const, reason: 'user' as const }
const torrents = () => [
  downloading(1, 'a-film.mkv', { category: 'Films', tags: ['to watch'] }),
  { ...downloading(2, 'another-film.mkv', { category: 'Films', tags: ['seen', 'to watch'] }), ...paused },
  downloading(3, 'debian-14-netinst.iso', { category: 'Linux' }),
  downloading(4, 'unsorted.bin'),
  // sorted like the rest, whatever it's doing
  { id: 5, category: 'Films', tags: [], added: null, kind: 'checking' as const, name: 'checked-film.mkv', checked_pieces: 10, total_pieces: 30 },
]
const sorted = () => state({ torrents: torrents(), settings: { ...settings, categories: { Films: { dir: FILMS }, Music: { dir: null } } } })

describe('categories and tags', () => {
  it('narrow the list to one category, tag or state with a click on its chip', async () => {
    await open(sorted())
    expect(await names()).toHaveLength(5)
    // every category there is, the one nothing is in too, and how many torrents each has
    expect(await chips('Category')).toEqual(['Films 3', 'Linux 1', 'Music 0', 'None 1'])
    expect(await chips('Tag')).toEqual(['seen 1', 'to watch 2'])
    expect(await chips('State')).toEqual(['Checking files 1', 'Downloading 3', 'Paused 1'])

    await press('Category', 'Films')
    expect(await names()).toEqual(['a-film.mkv', 'another-film.mkv', 'checked-film.mkv'])
    await expect($('main [role="status"]')).toHaveText('3 of 5')
    await expect(chip('Category', 'Films')).toHaveAttribute('aria-pressed', 'true')

    // another chip of the group takes its place; one of another group narrows further
    await press('Category', 'None')
    expect(await names()).toEqual(['unsorted.bin'])
    await press('Category', 'Films')
    await press('Tag', 'to watch')
    expect(await names()).toEqual(['a-film.mkv', 'another-film.mkv'])
    await press('State', 'Paused')
    expect(await names()).toEqual(['another-film.mkv'])
    // and the words typed narrow what the chips leave
    await $('main input[aria-label="filter torrents"]').setValue('debian')
    await settled()
    await expect($('main')).toHaveText(expect.stringContaining('No torrent'))
    await browser.keys('Escape')
    await settled()

    // the same click lets go
    await press('State', 'Paused')
    await press('Tag', 'to watch')
    await press('Category', 'Films')
    expect(await names()).toHaveLength(5)
    await expect($('main [role="status"]')).not.toExist()

    await press('Category', 'Films')
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it("are set from a torrent's menu, for every torrent picked", async () => {
    await open(sorted())
    // the list says which is in what once its Category column is asked for
    await $(`${TABLE}//thead//th[1]`).click({ button: 'right' })
    await $('[role="menuitemcheckbox"]*=Category').click()
    await browser.keys('Escape')
    await settled()
    await expect(row('debian').$('td*=Linux')).toBeDisplayed()

    await submenu('unsorted.bin', 'Category')
    await expect($('[role="menuitemradio"]*=None')).toHaveAttribute('aria-checked', 'true')
    expect(await $$('[role="menuitemradio"]').map((item) => item.getText())).toEqual(['None', 'Films', 'Linux', 'Music'])
    await $('[role="menuitemradio"]*=Music').click()
    await browser.waitUntil(async () => (await calls('set_category')).length === 1)
    expect(await calls('set_category')).toEqual([{ id: 4, category: 'Music' }])
    await settled()
    await expect(row('unsorted.bin').$('td*=Music')).toBeDisplayed()

    // a tag every picked torrent has is ticked; a click gives it to the ones without it
    // the first torrent is the selected one, and a pick starts from it
    await browser.action('key').down(COMMAND).perform(true)
    await row('another-film.mkv').click()
    await browser.action('key').up(COMMAND).perform()
    await submenu('a-film.mkv', 'Tags')
    await expect($('[role="menuitemcheckbox"]*=to watch')).toHaveAttribute('aria-checked', 'true')
    await expect($('[role="menuitemcheckbox"]*=seen')).toHaveAttribute('aria-checked', 'mixed')
    await $('[role="menuitemcheckbox"]*=seen').click()
    await browser.waitUntil(async () => (await calls('set_tags')).length === 1)
    expect(await calls('set_tags')).toEqual([{ id: 1, tags: ['to watch', 'seen'] }])
    await browser.keys('Escape')
    await browser.keys('Escape')

    // a tag that isn't there yet is typed, and is theirs
    await submenu('debian', 'Tags')
    await $('[role="menuitem"]*=New tag').click()
    const asking = $('[role="dialog"]')
    await asking.waitForDisplayed()
    await asking.$('input[aria-label="tag"]').setValue(' distro ')
    await asking.$('button=Add').click()
    await asking.waitForDisplayed({ reverse: true })
    expect((await calls('set_tags')).at(-1)).toEqual({ id: 3, tags: ['distro'] })
    await settled()
    expect(await chips('Tag')).toContain('distro 1')

    // and a category that isn't: made with its folder, and the torrent is in it
    await submenu('debian', 'Category')
    await $('[role="menuitem"]*=New category').click()
    await asking.waitForDisplayed()
    await asking.$('#category-name').setValue('Distros')
    await asking.$('#category-dir').setValue('/Volumes/Media/Distros')
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('[role="dialog"]', { overlay: true })).toEqual([])
    }
    await asking.$('button=Create').click()
    await asking.waitForDisplayed({ reverse: true })
    expect(await calls('define_category')).toEqual([{ name: 'Distros', dir: '/Volumes/Media/Distros' }])
    expect((await calls('set_category')).at(-1)).toEqual({ id: 3, category: 'Distros' })
    await settled()
    expect(await chips('Category')).toContain('Distros 1')
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('have a dialog where a category gets its folder and is deleted', async () => {
    await open(state({ ...sorted(), picked: '/Volumes/Media/Music' }))
    await submenu('unsorted.bin', 'Category')
    await $('[role="menuitem"]*=Edit categories').click()
    const dialog = $('[role="dialog"]')
    await dialog.waitForDisplayed()
    await settled()
    expect(await dialog.$$('ul[aria-label="categories"] > li').length).toBe(3)
    await expect(dialog.$('input[aria-label="folder of Films"]')).toHaveValue(FILMS)

    await dialog.$('.//li[contains(., "Music")]//button[normalize-space()="Browse…"]').click()
    await browser.waitUntil(async () => (await calls('define_category')).length === 1)
    expect(await calls('define_category')).toEqual([{ name: 'Music', dir: '/Volumes/Media/Music' }])
    await expect(dialog.$('input[aria-label="folder of Music"]')).toHaveValue('/Volumes/Media/Music')

    // one made here is listed at once, with the download folder until it's given its own
    await dialog.$('#category-name').setValue('Books')
    await dialog.$('button=Add').click()
    await browser.waitUntil(async () => (await dialog.$$('ul[aria-label="categories"] > li').length) === 4)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('[role="dialog"]', { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])

    await dialog.$('button[title^="delete Films"]').click()
    await browser.waitUntil(async () => (await dialog.$$('ul[aria-label="categories"] > li').length) === 3)
    expect(await calls('remove_category')).toEqual([{ name: 'Films' }])
    await dialog.$('button=Done').click()
    await dialog.waitForDisplayed({ reverse: true })
    await settled()
    // its torrents are still here, in no category
    expect(await names()).toHaveLength(5)
    expect(await chips('Category')).toEqual(['Books 0', 'Linux 1', 'Music 0', 'None 4'])

    // the settings dialog saves the settings whole, the categories as they are now among them
    await $('button[title="settings"]').click()
    await dialog.waitForDisplayed()
    await settled()
    await dialog.$('button=Save').click()
    await browser.waitUntil(async () => (await calls('update_settings')).length === 1)
    const saved = (await calls<{ settings: { categories: Record<string, unknown> } }>('update_settings'))[0]
    expect(saved.settings.categories).toEqual({ Books: { dir: null }, Music: { dir: '/Volumes/Media/Music' } })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it("put a torrent added in a category into the category's folder, unless another was chosen", async () => {
    const files = [{ path: 'film.mkv', size: 1_500_000_000, selected: true, priority: 'normal' as const, have: 0, pad: false }]
    const choosing = { id: 7, ...UNSORTED, kind: 'choosing' as const, info_hash: '07'.repeat(20), name: 'film.mkv', root: '/Users/someone/Downloads', files, total_size: 1_500_000_000 }
    await open(state({ ...sorted(), torrents: [choosing] }))
    const dialog = $('[role="dialog"]')
    await dialog.waitForDisplayed()
    await settled()
    const pick = async (name: string) => {
      await dialog.$('#add-category').click()
      await $(`[role="option"]*=${name}`).click()
      await settled()
    }
    await expect(dialog.$('#add-root')).toHaveValue('/Users/someone/Downloads')
    await pick('Films')
    await expect(dialog.$('#add-root')).toHaveValue(FILMS)
    // one without a folder of its own, and none, go where it was going
    await pick('Music')
    await expect(dialog.$('#add-root')).toHaveValue('/Users/someone/Downloads')
    await pick('Films')
    await dialog.$('#add-tags').setValue('to watch, new,, new')

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('[role="dialog"]', { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])

    await dialog.$('button=Download').click()
    await browser.waitUntil(async () => (await calls('set_tags')).length === 1)
    expect((await calls<{ root: string }>('start_torrent')).at(-1)).toMatchObject({ id: 7, root: FILMS })
    expect(await calls('set_category')).toEqual([{ id: 7, category: 'Films' }])
    expect(await calls('set_tags')).toEqual([{ id: 7, tags: ['to watch', 'new'] }])
    // the category's folder was this torrent's: the next one is offered the usual folder
    await dialog.waitForDisplayed({ reverse: true })
    await settled()
    await $('input[aria-label="magnet link"]').setValue(`magnet:?xt=urn:btih:${'ab'.repeat(20)}`)
    await $('button=Add').click()
    await browser.waitUntil(async () => (await calls('add_torrent_asking')).length === 1)
    expect(await calls('add_torrent_asking')).toMatchObject([{ root: '/Users/someone/Downloads' }])

    // a folder typed is the user's: a category picked afterwards leaves it
    await open(state({ ...sorted(), torrents: [choosing] }))
    await dialog.waitForDisplayed()
    await settled()
    await dialog.$('#add-root').setValue('/somewhere/else')
    await pick('Films')
    await expect(dialog.$('#add-root')).toHaveValue('/somewhere/else')
    await dialog.$('button=Download').click()
    await browser.waitUntil(async () => (await calls('set_category')).length === 1)
    expect((await calls<{ root: string }>('start_torrent')).at(-1)).toMatchObject({ root: '/somewhere/else' })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
