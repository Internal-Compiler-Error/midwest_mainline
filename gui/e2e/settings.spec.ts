// The settings dialog: every control inside it at every window size, with its widest and
// tallest set of rows showing (an interface chosen, a proxy's fields open), and what Save
// sends.
import { SIZES, choose, dialogOpen, invoke, layoutProblems, reset, resize } from './app'

const DIALOG = '[role="dialog"]'
type Settings = {
  proxy: null | { kind: string; host: string; port: number; trackers: boolean; peers: boolean }
  encryption: { outgoing: string; incoming: string; stream: string }
  client: null | { peer_id_prefix: string; peer_id_fill: string; name: string; user_agent: string }
  tuning: Record<string, Record<string, number>>
}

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
    await dialogOpen()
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

  it('saves the obfuscation choices as the session reads them, with the reasoning open at every size', async () => {
    // the run's settings have obfuscation off both ways, which leaves the third choice nothing to decide
    expect(original.encryption).toEqual({ outgoing: 'plaintext', incoming: 'plaintext', stream: 'prefer_plaintext' })
    await $('#obfuscation-stream').scrollIntoView()
    await expect($('#obfuscation-stream')).toBeDisabled()

    await choose('#obfuscation-outgoing', 'Obfuscated, plaintext if refused')
    await choose('#obfuscation-stream', 'RC4 only')
    await $('summary*=why you probably').click()
    for (const size of SIZES) {
      await resize(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    await $('button=Save').click()

    await expect($(DIALOG)).toHaveText(expect.stringContaining('after a restart'))
    expect((await invoke<Settings>('settings')).encryption).toEqual({ outgoing: 'mse_first', incoming: 'plaintext', stream: 'rc4' })
  })

  it('saves another client to pass for, as the session lists it, and refuses one that would not fit', async () => {
    expect(original.client).toBeNull()
    await $('#identity').scrollIntoView()
    await choose('#identity', 'Transmission 4.1.4')
    for (const size of SIZES) {
      await resize(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    await $('button=Save').click()
    await expect($(DIALOG)).toHaveText(expect.stringContaining('after a restart'))
    expect((await invoke<Settings>('settings')).client).toEqual({
      peer_id_prefix: '-TR4140-',
      peer_id_fill: 'base36_sum',
      name: 'Transmission 4.1.4',
      user_agent: 'Transmission/4.1.4',
    })

    // a name that can't go in a handshake is the session's to refuse, and nothing changes
    await $('#identity-name').clearValue()
    await $('button=Save').click()
    await expect($(DIALOG)).toHaveText(expect.stringContaining('the client name is 1 to 64'))
    expect((await invoke<Settings>('settings')).client?.name).toBe('Transmission 4.1.4')
  })

  it('saves the advanced figures as the session keeps them, and shows why it refuses a pair the wrong way round', async () => {
    expect(original.tuning.connections.half_open).toBe(256)
    await $('button=Show').click()
    await $('#tuning-connections-half_open').waitForExist()
    for (const size of SIZES) {
      await resize(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }

    // each is within its own range, so only the session can say the two don't go together
    await $('#tuning-connections-half_open').setValue('64')
    await $('#tuning-requests-min_window').setValue('200')
    await $('button=Save').click()
    await expect($(DIALOG)).toHaveText(expect.stringContaining('tuning.requests.min_window is 200, more than'))
    expect((await invoke<Settings>('settings')).tuning).toEqual(original.tuning)

    await $('#tuning-requests-min_window').setValue('8')
    await $('#tuning-peers-bad_peer_ban').setValue('1.5')
    await $('button=Save').click()
    await $(DIALOG).waitForExist({ reverse: true })
    const { tuning } = await invoke<Settings>('settings')
    expect(tuning.connections.half_open).toBe(64)
    expect(tuning.requests.min_window).toBe(8)
    expect(tuning.peers.bad_peer_ban).toBe(5400)
    expect(tuning.memory).toEqual(original.tuning.memory)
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
