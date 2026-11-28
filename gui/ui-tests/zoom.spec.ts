// The window's zoom: by the keys, and the same again after a restart.
import { calls, open, reload, trouble } from './backend'
import { state } from './fixtures'

const levels = async () => (await calls<{ value: number }>('plugin:webview|set_webview_zoom')).map((call) => call.value)

describe('the zoom', () => {
  it('goes up and down by the keys, back to none with 0, and is remembered across a restart', async () => {
    await open(state({}))
    expect(await levels()).toEqual([])

    await browser.keys(['Control', '='])
    await browser.keys(['Control', '+'])
    await browser.keys(['Control', '-'])
    expect(await levels()).toEqual([1.1, 1.2, 1.1])
    await browser.keys(['Control', '='])

    // a restart: the window is zoomed as it was left, before any key
    await reload()
    expect(await levels()).toEqual([1.2])
    await browser.keys(['Control', '0'])
    expect(await levels()).toEqual([1.2, 1])
    await reload()
    expect(await levels()).toEqual([])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
