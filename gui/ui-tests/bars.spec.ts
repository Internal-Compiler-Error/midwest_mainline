// A torrent's progress as a bar along the foot of its row, from one end of the table to the
// other, whichever columns are showing.
import { open, settled, trouble, viewport } from './backend'
import { downloading, state } from './fixtures'

/// how far along the row each torrent's bar reaches, as a share of the row, by name
const bars = () =>
  browser.execute(() =>
    Object.fromEntries(
      [...document.querySelectorAll('main table')][0]
        ? [...[...document.querySelectorAll('main table')][0].querySelectorAll('tbody tr')].map((row) => [
            row.querySelector('td')!.textContent!.trim(),
            (row.querySelector('[data-bar]') as HTMLElement).style.getPropertyValue('--done'),
          ])
        : [],
    ),
  )

describe('the torrents in a narrow window', () => {
  it("are all there without scrolling sideways: the name gives up room, and the figures keep theirs", async () => {
    await open(state({ torrents: [downloading(1, 'a-rather-long-name-for-a-torrent-that-would-fill-its-column.iso')] }), [920, 600])
    const fit = () =>
      browser.execute(() => {
        const table = [...document.querySelectorAll('main table')][0] as HTMLElement
        const box = table.parentElement!
        const widths = [...table.querySelectorAll('thead th')].map((th) => Math.round(th.getBoundingClientRect().width))
        return { scrolls: box.scrollWidth > box.clientWidth, name: widths[0], figures: widths.slice(1, 7) }
      })
    const narrow = await fit()
    expect(narrow.scrolls).toBe(false)
    expect(narrow.name).toBeGreaterThanOrEqual(120)
    // the others are as wide as they ask to be
    expect(narrow.figures).toEqual([80, 130, 90, 145, 145, 130])

    // narrower than the name can give way to, and only then, it scrolls
    await viewport([600, 600])
    const narrowest = await fit()
    expect(narrowest).toEqual({ scrolls: true, name: 120, figures: [80, 130, 90, 145, 145, 130] })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})

describe("a torrent's bar", () => {
  it('runs along its row as far as the torrent has got, and stays when the progress column is hidden', async () => {
    const torrents = [
      downloading(1, 'done.iso', { completed: true, left: 0, verified_pieces: 3000 }),
      downloading(2, 'quarter.iso', { verified_pieces: 750 }),
      { ...downloading(3, 'half.iso', { verified_pieces: 1500 }), kind: 'paused' as const, reason: 'user' as const },
    ]
    await open(state({ torrents }))
    expect(await bars()).toEqual({ 'done.iso': '100%', 'quarter.iso': '25%', 'half.iso': '50%' })

    // the bar is the row's, not a column's: without the Progress column it's still there
    await $('(//main//table)[1]//thead//th[1]').click({ button: 'right' })
    await $('[role="menuitemcheckbox"]*=Progress').click()
    await browser.keys('Escape')
    await settled()
    expect(await $$('(//main//table)[1]//thead//th//button').map((b) => b.getText())).not.toContain('Progress')
    expect(await bars()).toEqual({ 'done.iso': '100%', 'quarter.iso': '25%', 'half.iso': '50%' })
    // from one end of the row to the other, inside the cells' padding
    const [row, track] = await browser.execute(() => {
      const row = [...document.querySelectorAll('main table')][0].querySelector('tbody tr')!
      const box = (el: Element) => [Math.round(el.getBoundingClientRect().left), Math.round(el.getBoundingClientRect().right)]
      return [box(row), box(row.querySelector('[data-bar]')!.parentElement!)]
    })
    expect(track).toEqual([row[0] + 8, row[1] - 8])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
