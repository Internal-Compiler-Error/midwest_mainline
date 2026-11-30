// The settings dialog's limits: each is a switch for whether there is one and a figure while
// there is, and nobody is asked to type a 0 to mean none. And its colour schemes.
import { readFileSync } from 'node:fs'
import { SIZES, choose, layoutProblems } from '../e2e/app'
import type { Settings } from '../src/lib/api'
import { calls, open, reload, settled, trouble, viewport } from './backend'
import { settings, state, tuning, tunables } from './fixtures'

const DIALOG = '[role="dialog"]'
/// the figure beside a limit's switch, when it's on
const figure = (id: string) => $(`//*[@id="${id}"]/following-sibling::input`)

describe('the limits in settings', () => {
  it('are switched on and off, and save as what the session expects', async () => {
    await open(state({ settings: { ...settings, download_limit: 512 * 1024 }, shown: ['settings'] }))
    await $('#max-active').waitForDisplayed()
    expect(await $(DIALOG).getText()).not.toContain('0 =')

    // one that's set shows its figure; one that isn't says so and has no field to puzzle over
    await expect($('#down-limit')).toHaveAttribute('aria-checked', 'true')
    await expect(figure('down-limit')).toHaveValue('512')
    await expect($('#max-active')).toHaveAttribute('aria-checked', 'false')
    await expect(figure('max-active')).not.toExist()
    await expect($('#max-active').parentElement()).toHaveText('No limit')

    // switched on, a limit starts at something sensible
    await $('#max-active').click()
    await expect(figure('max-active')).toHaveValue('3')
    await figure('max-active').setValue('5')
    // emptied, or zero, it goes back to the least it can be: the switch is how to have none
    await $('#ratio').click()
    await figure('ratio').setValue('0')
    await $('#max-active').click()
    await $('#max-active').click()
    await expect(figure('ratio')).toHaveValue('0.1')
    // off and on again, it's what it was
    await expect(figure('max-active')).toHaveValue('5')
    await $('#down-limit').click()

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }

    await $('button=Save').click()
    const [{ settings: saved }] = await calls<{ settings: Settings }>('update_settings')
    expect(saved).toMatchObject({ max_active_downloads: 5, download_limit: 0, upload_limit: 0, max_peers_per_torrent: 0, seed_ratio_limit: 0.1 })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})

describe('the listen port in settings', () => {
  it('is a number, or a switch for a different one each start, which saves as port 0', async () => {
    await open(state({ shown: ['settings'] }))
    await $('#listen-port').waitForDisplayed()
    await expect($('#listen-port')).toHaveValue('6881')
    await expect($('#any-port')).toHaveAttribute('aria-checked', 'false')

    await $('#any-port').click()
    await expect($('#listen-port')).toBeDisabled()
    await expect($('#listen-port')).toHaveValue('')
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    await $('button=Save').click()
    expect((await calls<{ settings: Settings }>('update_settings')).at(-1)?.settings.listen_port).toBe(0)

    // read back as port 0, it's the switch that's on and no 0 in the field; off again, the
    // field has a port to offer
    await open(state({ settings: { ...settings, listen_port: 0 }, shown: ['settings'] }))
    await $('#listen-port').waitForDisplayed()
    await expect($('#any-port')).toHaveAttribute('aria-checked', 'true')
    await expect($('#listen-port')).toHaveValue('')
    await $('#any-port').click()
    await expect($('#listen-port')).toHaveValue('6881')
    await $('button=Save').click()
    expect((await calls<{ settings: Settings }>('update_settings')).at(-1)?.settings.listen_port).toBe(6881)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})

describe('the licences, from settings', () => {
  it('lists every font and scheme definition the app carries, and shows the text of any one', async () => {
    await open(state({ shown: ['settings'] }))
    await $('button=Licences').click()
    const view = '[role="dialog"]:has(button[data-licence])'
    await $(view).waitForDisplayed()
    const listed = await $$(`${view} button[data-licence]`).map((line) => line.getText())
    // the fonts the bundle's notices file has, by the same hand
    const notices = readFileSync(new URL('../src-tauri/FONT-AND-THEME-LICENCES.txt', import.meta.url), 'utf8')
    const rule = '='.repeat(78)
    const titles = [...notices.matchAll(new RegExp(`^${rule}\\n(.+): .+\\n${rule}$`, 'gm'))].map(([, name]) => name)
    expect(titles.length).toBe(27)
    expect(listed.map((line) => line.split('\n')[0])).toEqual(titles)
    expect(listed).toContain('Inter\nSIL Open Font Licence 1.1')
    expect(listed).toContain('Ubuntu Mono\nUbuntu Font Licence 1.0')

    // one text at a time, under its line; another's line shuts it
    const line = (name: string) => $(`button[data-licence="${name}"]`)
    await line('Inter').click()
    await settled()
    await expect($(`${view} pre`)).toHaveText(expect.stringContaining('The Inter Project Authors'))
    await line('Themes, from tweakcn').click()
    await settled()
    // the one that was open is a moment going
    await browser.waitUntil(async () => (await $$(`${view} pre`).length) === 1)
    await expect($(`${view} pre`)).toHaveText(expect.stringContaining('Apache License'))
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(view, { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])

    // shut, it leaves the settings as they were, their own buttons within reach
    await browser.keys('Escape')
    await $(view).waitForDisplayed({ reverse: true })
    await expect($('button=Save')).toBeDisplayed()
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})

describe('the blocklist in settings', () => {
  const LIST = '/Users/someone/Library/Application Support/blocklists/level1-from-iblocklist-2026-11.p2p'
  const read = () => $('[data-testid="blocklist-read"]')
  /// what the session reports for `path` once it has read it
  const loaded = (path: string) =>
    browser.execute((path) => {
      window.__backend.state.status = {
        ...window.__backend.state.status,
        blocklist: { file: { path, state: 'loaded', ranges: 412_345, skipped: 12 }, addresses: 2 },
      }
    }, path)

  it('is a switch and a file, says what was read, and saves with the addresses typed in', async () => {
    await open(state({ shown: ['settings'], picked: LIST }))
    await $('#blocklist').waitForDisplayed()
    // off is the switch, not an empty path
    await expect($('#blocklist')).toHaveAttribute('aria-checked', 'false')
    await expect($('#blocklist').parentElement()).toHaveText('None')

    // switched on for the first time, it asks for the file
    await $('#blocklist').click()
    await expect($('#blocklist')).toHaveAttribute('aria-checked', 'true')
    expect((await calls<{ kind: string }>('choose')).map((c) => c.kind)).toEqual(['blocklist'])
    await expect(read()).toHaveText('Read when saved')

    // an address is checked as it's added, and leading zeros are dropped
    await $('#blocked-address').setValue('not an address')
    await $(`//*[@id="blocked-address"]/following-sibling::button`).click()
    await expect($(DIALOG)).toHaveText(expect.stringContaining("isn't an IP address"))
    await $('#blocked-address').setValue('203.0.113.007')
    await browser.keys('Enter')
    await expect($('ul[aria-label="blocked addresses"]')).toHaveText('203.0.113.7')
    // one typed and not added yet is saved too
    await $('#blocked-address').setValue('2001:DB8::0:7')

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }

    await $('button=Save').click()
    const [{ settings: saved }] = await calls<{ settings: Settings }>('update_settings')
    expect(saved).toMatchObject({ blocklist: LIST, blocked_addresses: ['203.0.113.7', '2001:db8::7'] })

    // once the session has read it, the counts, in the dialog and in the status bar
    await loaded(LIST)
    await $(DIALOG).waitForDisplayed({ reverse: true })
    await $('button[title="settings"]').click()
    await expect(read()).toHaveText('412,345 ranges · 12 lines skipped')
    await expect($('footer')).toHaveText(expect.stringContaining('blocking 412,000 ranges'))
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('keeps the file while switched off, and says when it can not be read', async () => {
    const status = { ...state().status, blocklist: { file: { path: LIST, state: 'failed' as const, error: 'No such file or directory (os error 2)' }, addresses: 0 } }
    await open(state({ shown: ['settings'], settings: { ...settings, blocklist: LIST, blocked_addresses: ['198.51.100.23'] }, status }))
    await $('#blocklist').waitForDisplayed()
    await expect(read()).toHaveText(expect.stringContaining("Can't be read"))
    await expect($('footer')).toHaveText(expect.stringContaining('blocklist unreadable'))

    // a click on the file chooses another, starting where it is
    await $('button[aria-label^="blocklist file"]').click()
    expect(await calls('choose')).toEqual([{ kind: 'blocklist', start: LIST }])

    // off and on again, it's the same file, and nobody is asked
    await $('#blocklist').click()
    await expect($('#blocklist').parentElement()).toHaveText('None')
    await $('#blocklist').click()
    await expect($('button[aria-label^="blocklist file"]')).toHaveText(expect.stringContaining('.p2p'))
    expect(await calls('choose')).toHaveLength(1)

    // an address comes off the list by its own button
    await $('button[aria-label="unblock 198.51.100.23"]').click()
    await $('#blocklist').click()
    await $('button=Save').click()
    const [{ settings: saved }] = await calls<{ settings: Settings }>('update_settings')
    expect(saved).toMatchObject({ blocklist: null, blocked_addresses: [] })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})

describe('what closing the window does, in settings', () => {
  it('is a switch saved as the app shell setting, apart from the session', async () => {
    await open(state({ shown: ['settings'] }))
    await $('#quit-on-close').waitForDisplayed()
    // the label says what closing does, and its title what happens when it's off
    const label = $('label[for="quit-on-close"]')
    await expect(label).toHaveText('Quit when the window is closed')
    await expect(label).toHaveAttribute('title', expect.stringContaining('leaves downloads and seeding running'))
    await expect($('#quit-on-close')).toHaveAttribute('aria-checked', 'false')

    await $('#quit-on-close').click()
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])
    await $('button=Save').click()
    await $(DIALOG).waitForDisplayed({ reverse: true })
    expect(await calls('update_shell_settings')).toEqual([{ settings: { quit_on_close: true } }])
    const [{ settings: saved }] = await calls<{ settings: Settings }>('update_settings')
    expect(saved).not.toHaveProperty('quit_on_close')

    // opened again, it shows what was saved; cancelled, nothing is
    await $('button[title="settings"]').click()
    await expect($('#quit-on-close')).toHaveAttribute('aria-checked', 'true')
    await $('#quit-on-close').click()
    await $('button=Cancel').click()
    await $(DIALOG).waitForDisplayed({ reverse: true })
    expect(await calls('update_shell_settings')).toHaveLength(1)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})

describe('the colour scheme in settings', () => {
  /// a scheme file's colour for a base16 slot, as the file has it
  function slot(scheme: string, name: string): string {
    const text = readFileSync(new URL(`../schemes/base16/${scheme}.yaml`, import.meta.url), 'utf8')
    return new RegExp(`^\\s*${name}:\\s*"(#[0-9a-fA-F]{6})"`, 'm').exec(text)![1].toLowerCase()
  }
  const worn = () =>
    browser.execute(() => ({
      theme: document.documentElement.dataset.theme ?? '',
      dark: document.documentElement.classList.contains('dark'),
      background: getComputedStyle(document.documentElement).getPropertyValue('--background').trim(),
      lead: getComputedStyle(document.documentElement).getPropertyValue('--primary').trim(),
    }))
  /// the schemes' previews, laid out in the picker that the settings' button opens
  const preview = (id: string) => $(`button[data-theme="${id}"]`)
  /// Puts a scheme on by its preview, and shuts the picker again.
  async function wear(id: string) {
    await $('#theme').click()
    await preview(id).waitForDisplayed()
    await preview(id).click()
    await browser.keys('Escape')
    await preview(id).waitForDisplayed({ reverse: true })
  }

  it('is worn as soon as it is chosen, in the light or dark form asked for, and after a restart', async () => {
    await open(state({ shown: ['settings'] }))
    await $('#theme').waitForDisplayed()
    await choose('#mode', 'Dark')

    // the colours are the scheme file's own: its background, and its orange to lead (not the
    // blue that leads most schemes, which Gruvbox isn't)
    await wear('gruvbox')
    expect(await worn()).toEqual({ theme: 'gruvbox', dark: true, background: slot('gruvbox-dark', 'base00'), lead: slot('gruvbox-dark', 'base09') })
    await choose('#mode', 'Light')
    expect(await worn()).toEqual({ theme: 'gruvbox', dark: false, background: slot('gruvbox-light', 'base00'), lead: slot('gruvbox-light', 'base09') })

    // a scheme that comes dark only is dark whatever was asked, and can't be asked otherwise
    await wear('dracula')
    expect(await worn()).toMatchObject({ theme: 'dracula', dark: true, background: slot('dracula', 'base00') })
    await expect($('#mode')).toBeDisabled()

    // none of this waits for Save: it's still there after a restart with the dialog cancelled
    await $('button=Cancel').click()
    await reload()
    expect(await worn()).toMatchObject({ theme: 'dracula', dark: true, background: slot('dracula', 'base00') })
    expect(await calls('update_settings')).toEqual([])

    // and the app's own colours are a choice like the rest (the dialog is up again: this
    // window was started with it showing)
    await $('#theme').waitForDisplayed()
    await wear('default')
    expect((await worn()).theme).toBe('')
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('has every scheme the build was given, each readable in both forms', async () => {
    await open(state({ shown: ['settings'] }))
    await $('#theme').click()
    await preview('gruvbox').waitForDisplayed()
    // the app's own, the programmers' schemes under their heading, then the designed themes
    const offered = await $$('button[data-theme]').map(async (card) => [await card.getAttribute('data-theme'), await card.getText()])
    expect(offered.slice(0, 9).map(([, name]) => name)).toEqual(['Default', 'Gruvbox', 'Solarized', 'Nord', 'Catppuccin', 'Dracula', 'Tokyo Night', 'One', 'Rosé Pine'])
    expect(offered.length).toBeGreaterThan(40)
    const picker = '[role="dialog"]:has(button[data-theme])'
    await expect($(picker)).toHaveText(expect.stringContaining('Colour schemes'))

    // A preview is in its scheme's colours whatever the page is wearing, the app's own
    // included; the one in use is marked, and a click on another puts that one on.
    const own = (id: string) => browser.execute((id) => getComputedStyle(document.querySelector(`button[data-theme="${id}"]`)!).getPropertyValue('--background').trim(), id)
    const dark = (await worn()).dark
    expect(await own('gruvbox')).toBe(slot(dark ? 'gruvbox-dark' : 'gruvbox-light', 'base00'))
    await expect(preview('default')).toHaveAttribute('aria-pressed', 'true')
    await preview('nord').click()
    // mode-watcher puts a scheme on at the next frame, with transitions off for that frame
    await browser.waitUntil(async () => (await worn()).theme === 'nord', { timeoutMsg: 'nord was never put on' })
    await expect(preview('nord')).toHaveAttribute('aria-pressed', 'true')
    expect(await own('gruvbox')).toBe(slot(dark ? 'gruvbox-dark' : 'gruvbox-light', 'base00'))
    expect(await own('default')).not.toBe(await own('nord'))
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(picker, { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])
    await browser.keys('Escape')
    await preview('gruvbox').waitForDisplayed({ reverse: true })

    // Each, in each form, with its text against its background by WCAG's measure, where 4.5
    // to 1 is the bar for body text. Put on directly and not through the list: there are
    // dozens, and the colours are the stylesheet's whichever way the attribute got there.
    const dim = await browser.execute((ids) => {
      const probe = document.createElement('canvas').getContext('2d', { willReadFrequently: true })!
      const rgb = (name: string) => {
        probe.clearRect(0, 0, 1, 1)
        probe.fillStyle = getComputedStyle(document.documentElement).getPropertyValue(name)
        probe.fillRect(0, 0, 1, 1)
        return [...probe.getImageData(0, 0, 1, 1).data].slice(0, 3)
      }
      const light = (c: number[]) =>
        c.map((v) => v / 255).map((v) => (v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4)).reduce((sum, v, i) => sum + v * [0.2126, 0.7152, 0.0722][i], 0)
      const found: string[] = []
      for (const id of ids) {
        for (const dark of [false, true]) {
          document.documentElement.dataset.theme = id === 'default' ? '' : id
          document.documentElement.classList.toggle('dark', dark)
          const [text, back] = [light(rgb('--foreground')), light(rgb('--background'))]
          const ratio = (Math.max(text, back) + 0.05) / (Math.min(text, back) + 0.05)
          if (ratio < 4.5) found.push(`${id} (${dark ? 'dark' : 'light'}): ${ratio.toFixed(2)} to 1`)
          // what failed is written in the scheme's red, on the page and in menus, and has to
          // show there: 3 to 1, WCAG's bar for what isn't running text
          for (const under of ['--background', '--popover']) {
            const [red, back] = [light(rgb('--destructive-text')), light(rgb(under))]
            const ratio = (Math.max(red, back) + 0.05) / (Math.min(red, back) + 0.05)
            if (ratio < 3) found.push(`${id} (${dark ? 'dark' : 'light'}), its red on ${under}: ${ratio.toFixed(2)} to 1`)
          }
        }
      }
      return found
    }, offered.map(([id]) => id!))
    expect(dim).toEqual([])
  })
})

describe('obfuscation in settings', () => {
  const WARNINGS = '[aria-label="what this choice costs"]'

  it('is three choices, says what a combination costs, and explains the default', async () => {
    await open(state({ shown: ['settings'] }))
    await $('#obfuscation-outgoing').waitForDisplayed()
    await $('#obfuscation-outgoing').scrollIntoView()

    // the default is marked in each list, costs nothing worth a warning, and says so
    await expect($('#obfuscation-outgoing')).toHaveText('Plaintext, obfuscated if refused')
    await expect($('#obfuscation-incoming')).toHaveText('Plaintext or obfuscated')
    await expect($('#obfuscation-stream')).toHaveText('In the clear, RC4 if the peer insists')
    await expect($(WARNINGS)).not.toExist()
    expect(await $(DIALOG).getText()).toContain('every peer can be reached')

    // the reasoning is on the page, folded away until asked for
    const why = $('summary*=why you probably')
    await expect($('details')).not.toHaveAttribute('open')
    await why.click()
    const reasoning = await $('details').getText()
    for (const part of ['It is not privacy', '344 MiB/s', 'qBittorrent accepts nothing but RC4', 'Change it if your network throttles']) {
      expect(reasoning).toContain(part)
    }
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])
    await why.click()

    // a choice that costs something or cuts peers off says which
    await choose('#obfuscation-outgoing', 'Obfuscated only')
    await choose('#obfuscation-stream', 'RC4 only')
    const costs = await $(WARNINGS).getText()
    expect(costs).toContain("Peers with obfuscation turned off can't be dialled.")
    expect(costs).toContain('Most connections will be RC4')
    await choose('#obfuscation-stream', 'In the clear only')
    expect(await $(WARNINGS).getText()).toContain("its peers can't be dialled at all")

    // with no obfuscation either way there is nothing for the third choice to decide
    await choose('#obfuscation-outgoing', 'Plaintext only')
    await choose('#obfuscation-incoming', 'Plaintext only')
    await expect($('#obfuscation-stream')).toBeDisabled()
    await expect($(WARNINGS)).toHaveText('Peers that require obfuscation are out of reach, both ways.')

    await choose('#obfuscation-outgoing', 'Obfuscated, plaintext if refused')
    await expect($('#obfuscation-stream')).toBeEnabled()
    await choose('#obfuscation-stream', 'RC4, in the clear if the peer insists')
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])

    await $('button=Save').click()
    const [{ settings: saved }] = await calls<{ settings: Settings }>('update_settings')
    expect(saved.encryption).toEqual({ outgoing: 'mse_first', incoming: 'plaintext', stream: 'prefer_rc4' })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})

describe('the client identity in settings', () => {
  it("is this app's own until another client is picked, whose answers can then be edited", async () => {
    await open(state({ shown: ['settings'] }))
    await $('#identity').waitForDisplayed()
    await $('#identity').scrollIntoView()

    // its own name, which follows the version: nothing to fill in
    await expect($('#identity')).toHaveText('Baikor (this app)')
    await expect($('#identity-prefix')).not.toExist()
    expect(await $(DIALOG).getText()).toContain('downloader 0.1.0')

    // a client picked fills every field with what that version sends, and says what copying leaves out
    await choose('#identity', 'Transmission 4.1.4')
    await expect($('#identity-prefix')).toHaveValue('-TR4140-')
    await expect($('#identity-fill')).toHaveText('Digits and lower-case letters, summing to a multiple of 36')
    await expect($('#identity-name')).toHaveValue('Transmission 4.1.4')
    await expect($('#identity-agent')).toHaveValue('Transmission/4.1.4')
    expect(await $(DIALOG).getText()).toContain('a tracker that looks closely can still tell')
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])

    // edited, it's nobody's but the user's; put back, it's the client again
    await $('#identity-agent').setValue('Transmission/4.1.5')
    await expect($('#identity')).toHaveText('Custom')
    await $('#identity-agent').setValue('Transmission/4.1.4')
    await expect($('#identity')).toHaveText('Transmission 4.1.4')

    await choose('#identity', 'qBittorrent 5.3.1')
    await $('#identity-name').setValue('qBittorrent/5.3.2')
    await $('button=Save').click()
    const [{ settings: saved }] = await calls<{ settings: Settings }>('update_settings')
    expect(saved.client).toEqual({ peer_id_prefix: '-qB5310-', peer_id_fill: 'url_safe', name: 'qBittorrent/5.3.2', user_agent: 'qBittorrent/5.3.1' })
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('goes back to its own, and starts a custom one from its own', async () => {
    const client = { peer_id_prefix: 'A2-1-37-0-', peer_id_fill: 'bytes' as const, name: 'aria2/1.37.0', user_agent: 'aria2/1.37.0' }
    await open(state({ settings: { ...settings, client }, shown: ['settings'] }))
    await $('#identity').waitForDisplayed()
    await $('#identity').scrollIntoView()
    await expect($('#identity')).toHaveText('aria2 1.37.0')

    await choose('#identity', 'Baikor (this app) (default)')
    await expect($('#identity-prefix')).not.toExist()
    await choose('#identity', 'Custom')
    await expect($('#identity-prefix')).toHaveValue('-DL0100-')
    await choose('#identity', 'Baikor (this app) (default)')

    await $('button=Save').click()
    const [{ settings: saved }] = await calls<{ settings: Settings }>('update_settings')
    expect(saved.client).toBeNull()
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})

describe('the advanced settings', () => {
  const field = (key: string) => $(`#tuning-${key}`)
  const changes = () => $('[data-testid="tuning-changes"]')
  const fields = () => $$('[id^="tuning-"]').length

  it("are shut until asked for, show each figure in the unit it reads best in, and save in the session's own", async () => {
    const moved = tuning()
    moved.peers.bad_peer_ban = 3600
    await open(state({ settings: { ...settings, tuning: moved }, shown: ['settings'] }))
    await $('#peer-countries').waitForExist()
    await expect(field('connections-half_open')).not.toExist()
    await expect(changes()).toHaveText('1 changed from its default')

    await $('button=Show').click()
    await field('connections-half_open').waitForExist()
    // every one the session describes has a field, and nothing here names any of them
    expect(await fields()).toBe(tunables.length)
    // 134217728 bytes, 3600 seconds and 0.25 seconds, as nobody would want to type them
    await expect(field('memory-unwritten')).toHaveValue('128')
    await expect(field('memory-unwritten').nextElement()).toHaveText('MiB')
    await expect(field('peers-bad_peer_ban')).toHaveValue('1')
    await expect(field('peers-bad_peer_ban').nextElement()).toHaveText('h')
    await expect(field('connections-happy_eyeballs_delay')).toHaveValue('250')
    await expect(field('connections-happy_eyeballs_delay').nextElement()).toHaveText('ms')
    // one that a change doesn't reach at once says so beside it
    await expect(field('utp-window').parentElement()).toHaveText(expect.stringContaining('after a restart'))
    // what each does, its range and its key are a hover away
    const about = await $('label[for="tuning-connections-half_open"]').getAttribute('title')
    expect(about).toContain('Outbound connection attempts in flight')
    expect(about).toContain('Default 256, from 1 to 65,536. A change applies at once.')
    expect(about).toContain('tuning.connections.half_open')

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])

    // a figure typed is kept as typed until the field is left, then brought into its range
    await field('connections-half_open').setValue('64')
    await field('memory-write_batch').setValue('1')
    await field('connections-connect_timeout').setValue('2.5')
    await field('sharing-upload_slots').setValue('0')
    await field('connections-half_open').click()
    await expect(field('memory-write_batch')).toHaveValue('16')
    await expect(field('sharing-upload_slots')).toHaveValue('1')
    await expect(changes()).toHaveText('5 changed from their defaults')

    // one moved off its default offers the way back, and says what the default is
    const back = $('button=Reset to 2 h')
    await back.scrollIntoView()
    await back.click()
    await expect(field('peers-bad_peer_ban')).toHaveValue('2')
    await expect(changes()).toHaveText('4 changed from their defaults')

    await $('button=Save').click()
    const saved = (await calls<{ settings: Settings }>('update_settings')).at(-1)!.settings.tuning
    expect(saved.connections).toMatchObject({ half_open: 64, connect_timeout: 2.5, happy_eyeballs_delay: 0.25 })
    expect(saved.memory).toMatchObject({ write_batch: 16 * 1024, unwritten: 128 * 1024 * 1024 })
    expect(saved.sharing.upload_slots).toBe(1)
    expect(saved.peers.bad_peer_ban).toBe(7200)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('are found by name or by what they do, and all go back to their defaults at once', async () => {
    const moved = tuning()
    moved.connections.half_open = 64
    moved.trackers.numwant = 200
    await open(state({ settings: { ...settings, tuning: moved }, shown: ['settings'] }))
    await $('#peer-countries').waitForExist()
    await $('button=Show').click()
    const filter = $('input[aria-label="filter the advanced settings"]')
    await filter.waitForExist()

    await filter.setValue('syn flood')
    await browser.waitUntil(async () => (await fields()) === 1)
    await expect(field('connections-half_open')).toExist()
    await filter.setValue('no such thing')
    await expect($(DIALOG)).toHaveText(expect.stringContaining('Nothing matches.'))
    // rubbed out a key at a time, as a hand would: the driver's own way of emptying a field
    // tells the page nothing
    await browser.keys(Array.from('no such thing', () => 'Backspace'))
    await browser.waitUntil(async () => (await fields()) === tunables.length)

    await $('button=Reset all').click()
    await expect(changes()).toHaveText(`${tunables.length} settings, all at their defaults`)
    await expect($('button=Reset all')).toBeDisabled()
    await $('button=Save').click()
    expect((await calls<{ settings: Settings }>('update_settings')).at(-1)!.settings.tuning).toEqual(tuning())
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
