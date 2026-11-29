// A list of more torrents than fit: only the rows in view are drawn (see DataTable), and
// everything that is done to rows still reaches the ones that aren't.
import { calls, open, settled, trouble } from './backend'
import { downloading, state } from './fixtures'

const TABLE = '(//main//table)[1]'
const name = (n: number) => `t${String(n).padStart(3, '0')}.iso`
const TORRENTS = Array.from({ length: 150 }, (_, i) => downloading(i + 1, name(i + 1)))
const row = (n: number) => $(TABLE).$(`tr*=${name(n)}`)
const heading = async () => {
  await settled()
  return $('main h2').getText()
}
/// the row the keyboard is on
const focused = () => browser.execute(() => (document.activeElement as HTMLElement | null)?.querySelector('td')?.textContent?.trim())
const drawn = () => $$(`${TABLE}//tbody/tr[@data-key]`).length
const SHIFT = ''

describe('a long list of torrents', () => {
  it('draws the rows in view, and walks to any row with the keyboard', async () => {
    await open(state({ torrents: TORRENTS }))
    await $('main h2').waitForDisplayed()
    expect(await drawn()).toBeLessThan(80)

    await row(1).click()
    for (let step = 0; step < 45; step++) await browser.keys('ArrowDown')
    // past every row that was drawn when the walk began
    expect(await heading()).toBe(name(46))
    expect(await focused()).toBe(name(46))
    await expect(row(46)).toBeDisplayedInViewport()

    await browser.keys('End')
    expect(await heading()).toBe(name(150))
    expect(await focused()).toBe(name(150))
    await expect(row(150)).toBeDisplayedInViewport()
    await browser.keys('Home')
    expect(await heading()).toBe(name(1))
    expect(await focused()).toBe(name(1))
    expect(await drawn()).toBeLessThan(80)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('picks a stretch that reaches past the rows drawn, and keeps a row for Tab to land on', async () => {
    await open(state({ torrents: TORRENTS }))
    await $('main h2').waitForDisplayed()
    await row(1).click()
    await settled()
    // to the end of the list, by its scrollbar: the selected row is no longer drawn
    await browser.execute((table) => {
      const found = document.evaluate(table, document, null, XPathResult.FIRST_ORDERED_NODE_TYPE).singleNodeValue as HTMLElement
      let box = found.parentElement!
      while (getComputedStyle(box).overflowY === 'visible' || box.scrollHeight <= box.clientHeight) box = box.parentElement!
      box.scrollTop = box.scrollHeight
    }, TABLE)
    await row(150).waitForDisplayed()
    expect(await $$(`${TABLE}//tbody/tr[@data-key][@tabindex="0"]`).length).toBe(1)

    await browser.action('key').down(SHIFT).perform(true)
    await row(150).click()
    await browser.action('key').up(SHIFT).perform()
    await row(150).click({ button: 'right' })
    await $('[role="menuitem"]*=Pause 150').click()
    expect((await calls('pause_torrent')).length).toBe(150)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
