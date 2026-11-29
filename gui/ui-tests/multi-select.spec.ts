// Picking several torrents at once, and doing one thing to all of them from the row menu.
import { COMMAND, calls, open, settled, trouble } from './backend'
import { downloading, state } from './fixtures'

const TABLE = '(//main//table)[1]'
const row = (name: string) => $(TABLE).$(`tr*=${name}`)
const picked = () => $$(`${TABLE}//tbody/tr[@data-state="selected"]/td[1]`).map((cell) => cell.getText())
const items = () => $$('[role="menu"] [role="menuitem"]').map((item) => item.getText())
const SHIFT = '\uE008'
/// a click with a key held
async function clickWith(key: string, name: string) {
  await browser.action('key').down(key).perform(true)
  await row(name).click()
  await browser.action('key').up(key).perform()
}

describe('several torrents picked at once', () => {
  it('are picked with Ctrl and Shift, and paused, resumed and removed together from the menu', async () => {
    const paused = { kind: 'paused' as const, reason: 'user' as const }
    const torrents = [downloading(1, 'a.iso'), { ...downloading(2, 'b.iso'), ...paused }, downloading(3, 'c.iso'), downloading(4, 'd.iso'), downloading(5, 'e.iso')]
    await open(state({ torrents }))
    await $('main h2').waitForDisplayed()
    // one row alone is the selected one, whose details show
    expect(await picked()).toEqual(['a.iso'])

    // the command key adds a row and takes one out, and the details stay as they were
    await clickWith(COMMAND, 'c.iso')
    expect(await picked()).toEqual(['a.iso', 'c.iso'])
    await clickWith(COMMAND, 'e.iso')
    await clickWith(COMMAND, 'c.iso')
    expect(await picked()).toEqual(['a.iso', 'e.iso'])
    await expect($('main h2')).toHaveText('a.iso')

    // Shift takes every row from the last one clicked to this
    await row('b.iso').click()
    await settled()
    await clickWith(SHIFT, 'd.iso')
    expect(await picked()).toEqual(['b.iso', 'c.iso', 'd.iso'])

    // the menu on one of them is about them all, each thing for the ones it applies to
    await row('c.iso').click({ button: 'right' })
    await $('[role="menu"]').waitForDisplayed()
    expect(await items()).toEqual(['Pause 2', 'Resume 1', 'Check files again', 'Category', 'Tags', 'Remove 3, keep files', 'Remove 3 and delete files…'])
    await $('[role="menuitem"]*=Pause 2').click()
    expect(await calls('pause_torrent')).toEqual([{ id: 3 }, { id: 4 }])
    await row('c.iso').click({ button: 'right' })
    await $('[role="menuitem"]*=Resume 1').click()
    expect(await calls('unpause_torrent')).toEqual([{ id: 2 }])

    // on a row that isn't one of them, it's about that row alone
    await row('a.iso').click({ button: 'right' })
    await $('[role="menu"]').waitForDisplayed()
    expect((await items())[0]).toBe('Pause')
    await browser.keys('Escape')
    expect(await picked()).toEqual(['b.iso', 'c.iso', 'd.iso'])

    // removed together, and gone from the pick with the rows
    await row('d.iso').click({ button: 'right' })
    await $('[role="menuitem"]*=Remove 3, keep files').click()
    await browser.waitUntil(async () => (await calls('remove_torrent')).length === 3)
    expect(await calls('remove_torrent')).toEqual([2, 3, 4].map((id) => ({ id, deleteFiles: false })))
    await browser.waitUntil(async () => (await $$(`${TABLE}//tbody/tr`).length) === 2)

    // the command key with A takes every row, and a plain click is back to one
    await row('e.iso').click()
    await settled()
    await browser.action('key').down(COMMAND).down('a').up('a').up(COMMAND).perform()
    expect(await picked()).toEqual(['a.iso', 'e.iso'])
    await row('a.iso').click()
    await settled()
    expect(await picked()).toEqual(['a.iso'])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
