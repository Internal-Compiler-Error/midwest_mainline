// Showing another torrent's details: the panel stays and takes the other torrent's figures
// and lists, with nothing of the first one's left in it.
import { calls, open, settled, trouble } from './backend'
import { downloading, peer, state, tracker } from './fixtures'

const busy = (id: number, name: string, over: Parameters<typeof downloading>[2] = {}) =>
  downloading(id, name, {
    peers: Array.from({ length: 40 }, (_, i) => peer(`10.0.${id}.${i}:6881`)),
    trackers: [tracker(`udp://tracker-${id}.example.org:1337/announce`)],
    ...over,
  })

const PANEL = '[role="tabpanel"][data-state="active"]'

describe("another torrent's details", () => {
  it('are in the same panel within the click: its name, its figures as they are, its peers from the top', async () => {
    await open(state({ torrents: [busy(1, 'first.iso', { uploaded: 50_000_000 }), busy(2, 'second.iso', { uploaded: 900_000_000 })] }))
    await expect($('main h2')).toHaveText('first.iso')
    await $$(`${PANEL} tbody tr[data-key]`)[0].waitForDisplayed()
    await settled()

    const atOnce = await browser.execute(async (panel) => {
      const details = document.querySelector('main h2')!.closest('div.overflow-auto') as HTMLElement
      const table = details.querySelector(`${panel} table`)!
      const shared = () => [...details.querySelectorAll('dl div')].find((d) => d.querySelector('dt')?.textContent === 'Shared')?.querySelector('dd')?.textContent?.trim()
      const was = shared()
      // the list scrolled down, as someone reading it leaves it
      let box = table.parentElement!
      while (getComputedStyle(box).overflowY === 'visible' || box.scrollHeight <= box.clientHeight) box = box.parentElement!
      box.scrollTop = 200
      ;(document.querySelector('main table tbody tr:nth-child(2)') as HTMLElement).click()
      await new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done)))
      const rows = [...details.querySelectorAll(`${panel} tbody tr[data-key]`)]
      return {
        heading: document.querySelector('main h2')?.textContent,
        // built once: the table the first torrent's peers were in
        kept: details.querySelector(`${panel} table`) === table,
        placeholders: details.querySelectorAll('[role="status"][aria-label="loading"]').length,
        rows: rows.length,
        first: rows[0]?.querySelector('td')?.textContent?.trim(),
        // none of them part way in, nor any of the first torrent's on its way out
        faint: rows.filter((row) => getComputedStyle(row).opacity !== '1').length,
        scrolled: box.scrollTop,
        // the figure as it stands, not on its way over from the first torrent's
        moved: [was, shared()],
      }
    }, PANEL)
    expect(atOnce).toMatchObject({ heading: 'second.iso', kept: true, placeholders: 0, first: '10.0.2.0:6881', faint: 0, scrolled: 0 })
    expect(atOnce.rows).toBeGreaterThan(0)
    expect(atOnce.moved[0]).toMatch(/^47\.7 MiB/)
    expect(atOnce.moved[1]).toMatch(/^858\.3 MiB/)

    // scrolled again, the list stays where it's left: a poll brings the same torrent, not another
    const left = await browser.execute(async (panel) => {
      let box = document.querySelector(`${panel} table`)!.parentElement!
      while (getComputedStyle(box).overflowY === 'visible' || box.scrollHeight <= box.clientHeight) box = box.parentElement!
      box.scrollTop = 150
      await new Promise((done) => setTimeout(done, 800))
      return box.scrollTop
    }, PANEL)
    expect(left).toBe(150)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it("don't carry over what was typed, or asked, about the first one's", async () => {
    await open(state({ torrents: [busy(1, 'first.iso'), busy(2, 'second.iso')] }))
    await $('button*=Trackers').click()
    const box = $('input[aria-label="tracker to add"]')
    await box.setValue('udp://typed.example.org:1/announce')
    await $('//main//td[normalize-space()="second.iso"]').click()
    await expect($('main h2')).toHaveText('second.iso')
    await expect(box).toHaveValue('')
    // and what is asked now is asked of the second
    await $('label=Download in order').click()
    await browser.waitUntil(async () => (await calls('set_sequential')).length === 1)
    expect(await calls('set_sequential')).toEqual([expect.objectContaining({ id: 2 })])
    await $('label=First and last pieces first').click()
    await browser.waitUntil(async () => (await calls('set_edges_first')).length === 1)
    expect(await calls('set_edges_first')).toEqual([{ id: 2, on: true }])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
