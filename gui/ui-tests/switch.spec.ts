// Showing another torrent's details: whose they are at once, and the lists, which take a
// moment to build, as placeholders until they're in.
import { open, settled, trouble } from './backend'
import { downloading, peer, state } from './fixtures'

const busy = (id: number, name: string) =>
  downloading(id, name, { peers: Array.from({ length: 40 }, (_, i) => peer(`10.0.${id}.${i}:6881`)) })

describe("another torrent's details", () => {
  it('name the torrent at once, with placeholders where its lists are still to come', async () => {
    await open(state({ torrents: [busy(1, 'first.iso'), busy(2, 'second.iso')] }))
    await expect($('main h2')).toHaveText('first.iso')

    // within the click: the new heading is there, and the lists aren't yet
    const atOnce = await browser.execute(async () => {
      const row = document.querySelector('main table tbody tr:nth-child(2)') as HTMLElement
      row.click()
      await Promise.resolve()
      await new Promise((done) => setTimeout(done))
      const details = document.querySelector('main h2')!.closest('div.overflow-auto')!
      return {
        heading: document.querySelector('main h2')?.textContent,
        placeholders: details.querySelectorAll('[role="status"][aria-label="loading"]').length,
        rows: details.querySelectorAll('tbody tr').length,
      }
    })
    expect(atOnce).toEqual({ heading: 'second.iso', placeholders: 2, rows: 0 })

    // and then they are
    await browser.waitUntil(async () => (await $$('[role="tabpanel"][data-state="active"] tbody tr').length) === 40)
    await settled()
    await expect($('main [role="status"][aria-label="loading"]')).not.toBeExisting()
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
