// Renaming a torrent's files through the real session (MID-11): the file on disk gets the
// name, the torrent lists it by it, and a name that's taken is refused in the dialog.
import { existsSync } from 'node:fs'
import { join } from 'node:path'
import { invoke, reset } from './app'
import { downloads, writeTorrent } from './torrents'

type Detail = { kind: string; files: { path: string }[] }
const NAME = 'a-torrent-to-rename'
const row = (path: string) => $(`[data-at="${path}"]`)
const field = () => $('input[aria-label="new name"]')
const RENAME = '[role="dialog"]:has(input[aria-label="new name"])'

/** Opens the menu of the row at `path` and picks the entry that has `entry` in it. The driver
 * has no secondary click, so the page is sent the event one makes; again if the tree was
 * still being put up when the first one came, which leaves no menu. */
async function pick(path: string, entry: string) {
  await row(path).waitForDisplayed()
  // by what the entry says, wherever in it the words are: the name is in a part of its own
  const item = $(`//*[@role="menuitem"][contains(., "${entry}")]`)
  await browser.waitUntil(
    async () => {
      if (await item.isExisting()) return true
      await browser.execute((path) => {
        const at = document.querySelector(`[data-at="${path}"]`)
        const box = at?.getBoundingClientRect()
        const where = { bubbles: true, cancelable: true, clientX: (box?.left ?? 0) + 40, clientY: (box?.top ?? 0) + 8, button: 2, buttons: 2 }
        at?.dispatchEvent(new MouseEvent('contextmenu', where))
      }, path)
      return false
    },
    { interval: 400, timeoutMsg: `no menu with ${entry} in it` },
  )
  await item.click()
}

describe("renaming a torrent's files", () => {
  beforeEach(reset)
  after(reset)

  it('renames a file and a folder on disk, lists them by their new names, and refuses a name that is taken', async () => {
    const source = writeTorrent(NAME, [
      { length: 60_000, path: ['sub', 'a.bin'] },
      { length: 1_000, path: ['b.txt'] },
    ])
    const id = await invoke<number>('add_torrent', { source, root: downloads() })
    const files = async () => ((await invoke<Detail>('torrent', { id })).files ?? []).map((f) => f.path)
    await browser.waitUntil(async () => (await invoke<Detail>('torrent', { id })).kind === 'downloading')
    expect(await files()).toEqual([`${NAME}/sub/a.bin`, `${NAME}/b.txt`])
    expect(existsSync(join(downloads(), NAME, 'b.txt'))).toBe(true)

    // The only torrent's details open by themselves, unless they were shut before, which the
    // page remembers from one run to the next. A click on its row opens them then, and would
    // shut them otherwise: it's only clicked when it isn't the one showing.
    const listed = $('(//main//table)[1]//tbody/tr[1]')
    await listed.waitForDisplayed()
    if ((await listed.getAttribute('data-state')) !== 'selected') await listed.click()
    await pick(`${NAME}/b.txt`, 'Rename “b.txt”')
    await field().waitForDisplayed()
    await field().setValue('notes.txt')
    await $('button=Rename').click()
    await $(RENAME).waitForExist({ reverse: true })
    await row(`${NAME}/notes.txt`).waitForDisplayed()
    expect(await files()).toEqual([`${NAME}/sub/a.bin`, `${NAME}/notes.txt`])
    expect(existsSync(join(downloads(), NAME, 'notes.txt'))).toBe(true)
    expect(existsSync(join(downloads(), NAME, 'b.txt'))).toBe(false)

    // a folder, to a name one of the torrent's files has: the session says no, in the dialog
    await pick(`${NAME}/sub`, 'Rename “sub”')
    await field().waitForDisplayed()
    await field().setValue('notes.txt')
    await $('button=Rename').click()
    await expect($(`${RENAME} [role="alert"]`)).toHaveText(expect.stringContaining("another of this torrent's files"))
    await field().setValue('Folder')
    await $('button=Rename').click()
    await $(RENAME).waitForExist({ reverse: true })
    await row(`${NAME}/Folder/a.bin`).waitForDisplayed()
    expect(await files()).toEqual([`${NAME}/Folder/a.bin`, `${NAME}/notes.txt`])
    expect(existsSync(join(downloads(), NAME, 'Folder', 'a.bin'))).toBe(true)
    expect(existsSync(join(downloads(), NAME, 'sub'))).toBe(false)
  })
})
