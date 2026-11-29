// A right click on a torrent's row: the things that can be done with it, where the pointer is.
import { calls, open, settled, trouble } from './backend'
import { downloading, state } from './fixtures'

// the torrents' table is the first in the window
const row = (name: string) => $('(//main//table)[1]').$(`tr*=${name}`)
const items = () => $$('[role="menu"] [role="menuitem"]').map((item) => item.getText())

describe("a torrent's right-click menu", () => {
  it('pauses, resumes, checks and removes the torrent whose row was clicked, and leaves the details as they were', async () => {
    const torrents = [downloading(1, 'running.iso'), { ...downloading(2, 'stopped.iso'), kind: 'paused' as const, reason: 'user' as const }]
    await open(state({ torrents }))
    const shown = await $('main h2').getText()

    await row('running.iso').click({ button: 'right' })
    await $('[role="menu"]').waitForDisplayed()
    const offered = await items()
    expect(offered[0]).toBe('Pause')
    expect(offered.slice(2)).toEqual(['Move to…', 'Check files again', 'Copy magnet link', 'Remove, keep files', 'Remove and delete files…'])
    await $('[role="menuitem"]*=Pause').click()
    expect(await calls('pause_torrent')).toEqual([{ id: 1 }])

    // the other row's menu is about the other torrent; whose details show is a click's business
    await row('stopped.iso').click({ button: 'right' })
    await $('[role="menu"]').waitForDisplayed()
    expect((await items())[0]).toBe('Resume')
    await settled()
    await expect($('main h2')).toHaveText(shown)
    await $('[role="menuitem"]*=Resume').click()
    expect(await calls('unpause_torrent')).toEqual([{ id: 2 }])

    await row('stopped.iso').click({ button: 'right' })
    await $('[role="menuitem"]*=Check files again').click()
    expect(await calls('recheck_torrent')).toEqual([{ id: 2 }])

    // its magnet link goes to the clipboard, which a test can't read: what's written is kept
    await browser.execute(() => {
      const page = window as unknown as { copied: string[] }
      page.copied = []
      navigator.clipboard.writeText = async (text) => void page.copied.push(text)
    })
    await row('stopped.iso').click({ button: 'right' })
    await $('[role="menuitem"]*=Copy magnet link').click()
    await browser.waitUntil(async () => (await browser.execute(() => (window as unknown as { copied: string[] }).copied.length)) > 0)
    expect(await browser.execute(() => (window as unknown as { copied: string[] }).copied)).toEqual([
      `magnet:?xt=urn:btih:${torrents[1].info_hash}&dn=stopped.iso`,
    ])

    // a private torrent has none to give: the item is there, and can't be chosen
    await browser.keys('Escape')
    await browser.execute(() => {
      ;(window.__backend.state.torrents[0] as { private: boolean }).private = true
    })
    // the page learns of it at a poll of its own, and a menu shows the torrent as it was when
    // it opened: so the menu is opened again until it has
    await browser.waitUntil(
      async () => {
        await row('running.iso').click({ button: 'right' })
        const disabled = await $('[role="menuitem"]*=Copy magnet link').getAttribute('aria-disabled')
        await browser.keys('Escape')
        return disabled === 'true'
      },
      { timeout: 20_000, timeoutMsg: "a private torrent's magnet link could still be copied" },
    )

    await row('running.iso').click({ button: 'right' })
    await $('[role="menuitem"]*=Remove, keep files').click()
    await browser.waitUntil(async () => (await calls('remove_torrent')).length > 0)
    expect(await calls('remove_torrent')).toEqual([{ id: 1, deleteFiles: false }])

    // the headers keep their own menu, of columns
    await $('(//main//table)[1]//thead//th[1]').click({ button: 'right' })
    await $$('[role="menuitemcheckbox"]')[0].waitForDisplayed()
    await browser.keys('Escape')

    // deleting the files too is asked about first, and nothing happens until it's answered
    await row('stopped.iso').click({ button: 'right' })
    await $('[role="menuitem"]*=Remove and delete files').click()
    const asking = $('[role="dialog"]')
    await asking.waitForDisplayed()
    await expect(asking).toHaveText(expect.stringContaining('Remove this torrent and delete its files?'))
    await expect(asking).toHaveText(expect.stringContaining('stopped.iso'))
    await asking.$('button=Cancel').click()
    await asking.waitForDisplayed({ reverse: true })
    expect(await calls('remove_torrent')).toEqual([{ id: 1, deleteFiles: false }])
    await row('stopped.iso').click({ button: 'right' })
    await $('[role="menuitem"]*=Remove and delete files').click()
    await asking.waitForDisplayed()
    await asking.$('button=Delete').click()
    await browser.waitUntil(async () => (await calls('remove_torrent')).length === 2)
    expect((await calls('remove_torrent'))[1]).toEqual({ id: 2, deleteFiles: true })
    await asking.waitForDisplayed({ reverse: true })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
