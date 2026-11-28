// Sorting a table by several columns at once: the leftmost decides first, whichever was
// clicked first, and a column that's hidden doesn't count.
import { open, reload, settled, trouble } from './backend'
import { downloading, state } from './fixtures'

const TABLE = '(//main//table)[1]'
const header = (label: string) => $(`${TABLE}//thead//th//button[contains(., "${label}")]`)
const names = () => $$(`${TABLE}//tbody/tr/td[1]`).map((cell) => cell.getText())
const sorted = () =>
  $$(`${TABLE}//thead//th[@aria-sort]`).map(async (th) => [(await th.$('button').getText()).replace(/\s*[▲▼]$/, ''), await th.getAttribute('aria-sort')])
/// shows or hides a column, from the menu a right click on the headers opens
async function toggle(label: string) {
  await $(`${TABLE}//thead//th[1]`).click({ button: 'right' })
  await $(`[role="menuitemcheckbox"]*=${label}`).click()
  await browser.keys('Escape')
  await settled()
}

describe('sorting by several columns', () => {
  it('goes by the leftmost first, whichever was clicked first, and leaves a hidden column out', async () => {
    const paused = { kind: 'paused' as const, reason: 'user' as const }
    const torrents = [
      downloading(1, 'a.iso', { total_size: 3_000_000_000 }),
      { ...downloading(2, 'b.iso', { total_size: 1_000_000_000 }), ...paused },
      downloading(3, 'c.iso', { total_size: 2_000_000_000 }),
      { ...downloading(4, 'd.iso', { total_size: 4_000_000_000 }), ...paused },
    ]
    await open(state({ torrents }))
    expect(await names()).toEqual(['a.iso', 'b.iso', 'c.iso', 'd.iso'])

    // by size alone, the biggest first
    await header('Size').click()
    expect(await names()).toEqual(['d.iso', 'a.iso', 'c.iso', 'b.iso'])

    // and by status, clicked second but standing to the left: it decides first, and size
    // only among torrents in the same state
    await header('Status').click()
    expect(await sorted()).toEqual([
      ['Status', 'ascending'],
      ['Size', 'descending'],
    ])
    expect(await names()).toEqual(['a.iso', 'c.iso', 'd.iso', 'b.iso'])

    // each goes round on its own: status the other way, size as it was
    await header('Status').click()
    expect(await names()).toEqual(['d.iso', 'b.iso', 'a.iso', 'c.iso'])

    // remembered across a restart
    await reload()
    expect(await sorted()).toEqual([
      ['Status', 'descending'],
      ['Size', 'descending'],
    ])
    expect(await names()).toEqual(['d.iso', 'b.iso', 'a.iso', 'c.iso'])

    // a hidden column doesn't count, and does again when it's back
    await toggle('Status')
    expect(await names()).toEqual(['d.iso', 'a.iso', 'c.iso', 'b.iso'])
    await toggle('Status')
    expect(await names()).toEqual(['d.iso', 'b.iso', 'a.iso', 'c.iso'])

    // out of the sort with a third click, leaving the other
    await header('Status').click()
    expect(await sorted()).toEqual([['Size', 'descending']])
    expect(await names()).toEqual(['d.iso', 'a.iso', 'c.iso', 'b.iso'])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
