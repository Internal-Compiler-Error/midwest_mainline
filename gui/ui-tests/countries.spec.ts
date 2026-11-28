// Peers' countries: off until asked for, and then a flag beside each address the country
// database knows.
import { SIZES, layoutProblems } from '../e2e/app'
import { calls, open, reload, settled, trouble, viewport } from './backend'
import { downloading, peer, state } from './fixtures'

const PANEL = '[role="tabpanel"][data-state="active"]'
const DIALOG = '[role="dialog"]'
const HERE = { '45.89.249.13:24796': 'de', '212.102.44.164:60256': 'jp', '[2001:db8:85a3:8d3:1319:8a2e:370:7348]:51413': 'br' }
/// the last is on a home network, which is in no country
const PEERS = [...Object.keys(HERE), '192.168.1.20:6881']
const swarm = (countries: { load?: 'fails' | number } = {}) =>
  state({ torrents: [downloading(1, 'a.iso', { peers: PEERS.map((addr) => peer(addr)) })], countries: { of: HERE, ...countries } })

const headers = () => $$(`${PANEL} th`).map((header) => header.getText())
/// what the Country column says of each peer: the code, whether a flag is drawn, the tooltip
const shown = () =>
  browser.execute((panel) => {
    const column = [...document.querySelectorAll(`${panel} th`)].findIndex((header) => header.textContent?.trim() === 'Country')
    return [...document.querySelectorAll(`${panel} tbody tr`)].map((row) => {
      const cell = row.children[column]
      const flag = cell.querySelector('img')
      return {
        code: cell.textContent?.trim() ?? '',
        drawn: flag ? flag.complete && flag.naturalWidth > 0 : null,
        name: cell.querySelector('[title]')?.getAttribute('title') ?? null,
      }
    })
  }, PANEL)

async function turnOn() {
  await $('button[title="settings"]').click()
  // it's the last of a long form, below what a small window shows of it
  await $('#peer-countries').waitForExist()
  await $('#peer-countries').scrollIntoView()
  await $('#peer-countries').click()
}

describe("peers' countries", () => {
  it('are left alone until asked for, then shown by flag beside each address, and still are after a restart', async () => {
    await open(swarm({ load: 600 }))
    await $$(`${PANEL} tbody tr`)[0].waitForDisplayed()
    expect(await headers()).not.toContain('Country')
    expect(await calls('countries_load')).toEqual([])
    expect(await calls('countries_of')).toEqual([])

    // turned on, it says the database is on its way, and then whose it is and how old
    await turnOn()
    await expect($('#peer-countries')).toHaveAttribute('aria-checked', 'true')
    await expect($(DIALOG)).toHaveText(expect.stringContaining('Getting the country database'))
    await expect($(DIALOG)).toHaveText(expect.stringMatching(/IP geolocation by\s*DB-IP\s*, November 2026/))
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])
    // it's the window's own, like the colour scheme: there with the settings cancelled
    await $('button=Cancel').click()
    await $(DIALOG).waitForDisplayed({ reverse: true })

    expect((await headers()).slice(0, 2)).toEqual(['Address', 'Country'])
    await browser.waitUntil(async () => (await shown()).filter((cell) => cell.drawn).length === 3)
    expect(await shown()).toEqual([
      { code: 'de', drawn: true, name: 'Germany' },
      { code: 'jp', drawn: true, name: 'Japan' },
      { code: 'br', drawn: true, name: 'Brazil' },
      { code: '', drawn: null, name: null },
    ])
    // each address was asked after once, however many times the table has been drawn since
    await browser.pause(700)
    const asked = (await calls<{ addrs: string[] }>('countries_of')).flatMap((call) => call.addrs)
    expect(asked.sort()).toEqual([...PEERS].sort())

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    await viewport(SIZES[0])

    await reload()
    await browser.waitUntil(async () => (await headers()).includes('Country') && (await shown()).filter((cell) => cell.drawn).length === 3)

    // and off again, the column goes and nothing more is asked
    await turnOn()
    await expect($('#peer-countries')).toHaveAttribute('aria-checked', 'false')
    await $('button=Cancel').click()
    await $(DIALOG).waitForDisplayed({ reverse: true })
    await settled()
    expect(await headers()).not.toContain('Country')
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('say so when the database cannot be had, and can be tried for again', async () => {
    await open(swarm({ load: 'fails' }))
    await turnOn()
    await expect($(DIALOG)).toHaveText(expect.stringContaining("The country database couldn't be downloaded."))
    await expect($(`${DIALOG} [title*="no route to host"]`)).toBeDisplayed()
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(DIALOG, { overlay: true })).toEqual([])
    }
    await viewport(SIZES[0])

    await browser.execute(() => void ((window.__backend.state as unknown as { countries: { load?: string } }).countries.load = undefined))
    await $('button=Try again').click()
    await expect($(DIALOG)).toHaveText(expect.stringMatching(/IP geolocation by\s*DB-IP/))
    await $('button=Cancel').click()
    await $(DIALOG).waitForDisplayed({ reverse: true })
    await browser.waitUntil(async () => (await shown()).filter((cell) => cell.drawn).length === 3)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
