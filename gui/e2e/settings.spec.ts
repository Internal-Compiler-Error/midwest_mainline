// The settings dialog: every control inside it at every window size, with its widest and
// tallest set of rows showing (an interface chosen, a proxy's fields open), and what Save
// sends.
import { SIZES, choose, invoke, layoutProblems, reset, resize } from './app'

const DIALOG = '[role="dialog"]'
type Settings = { proxy: null | { kind: string; host: string; port: number; trackers: boolean; peers: boolean } }

describe('the settings dialog', () => {
  let original: Settings
  before(async () => {
    original = await invoke<Settings>('settings')
  })
  beforeEach(async () => {
    await reset()
    // what one test saved isn't what the next one starts from
    await invoke('update_settings', { settings: original })
    await $('button[title="settings"]').click()
    await $(DIALOG).waitForDisplayed()
    await $('#listen-port').waitForDisplayed()
  })
  after(async () => {
    await invoke('update_settings', { settings: original })
    await reset()
  })

  it('keeps every control inside the dialog, proxy fields and all, at every window size', async () => {
    await choose('#proxy-kind', 'SOCKS5')
    await $('#proxy-host').setValue('a-rather-long-proxy-host-name.internal.example.net')

    for (const size of SIZES) {
      await resize(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
      for (const label of ['Cancel', 'Save']) {
        expect(await $(`button=${label}`).isDisplayed({ withinViewport: true })).toBe(true)
      }
    }
  })

  it('saves a proxy and says a restart is needed', async () => {
    await choose('#proxy-kind', 'SOCKS5')
    await $('#proxy-host').setValue('127.0.0.1')
    await $('#proxy-peers').click()
    await $('button=Save').click()

    await expect($(DIALOG)).toHaveText(expect.stringContaining('after a restart'))
    const saved = await invoke<Settings>('settings')
    expect(saved.proxy).toMatchObject({ kind: 'socks5', host: '127.0.0.1', port: 1080, trackers: true, peers: false })
  })

  it("won't save a proxy with no host", async () => {
    await choose('#proxy-kind', 'HTTP')
    // the dialog remembers a host typed earlier in the session, even one never saved
    await $('#proxy-host').clearValue()
    await $('button=Save').click()

    await expect($(DIALOG)).toHaveText(expect.stringContaining('The proxy needs a host.'))
    expect((await invoke<Settings>('settings')).proxy).toEqual(original.proxy)
  })
})
