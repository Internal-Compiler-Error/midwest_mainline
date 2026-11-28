// The box over the torrents that narrows the list to the ones a few typed words fit.
import { SIZES, layoutProblems } from '../e2e/app'
import { open, settled, trouble, viewport } from './backend'
import { downloading, state } from './fixtures'

const TABLE = '(//main//table)[1]'
const BOX = 'main input[aria-label="filter torrents"]'
/// types in the box, and waits for the rows that go to have gone
const type = async (text: string) => {
  await $(BOX).setValue(text)
  await settled()
}
const names = () => $$(`${TABLE}//tbody/tr/td[1]`).map((cell) => cell.getText())

describe('the filter box', () => {
  it('leaves the torrents whose name or state has every word typed, and all of them when cleared', async () => {
    const paused = { kind: 'paused' as const, reason: 'user' as const }
    const torrents = [
      downloading(1, 'Ubuntu-26.10-desktop-amd64.iso'),
      { ...downloading(2, 'ubuntu-26.10-server-arm64.iso'), ...paused },
      downloading(3, 'debian-14-netinst.iso'),
      { ...downloading(4, 'A Film (2009).mkv'), ...paused },
    ]
    await open(state({ torrents }))
    expect(await names()).toHaveLength(4)

    // any case, anywhere in the name
    await type('ubuntu')
    expect(await names()).toEqual(['Ubuntu-26.10-desktop-amd64.iso', 'ubuntu-26.10-server-arm64.iso'])
    await expect($('main [role="status"]')).toHaveText('2 of 4')

    // every word, in any order, and a state is a word too
    await type('arm64 ubuntu')
    expect(await names()).toEqual(['ubuntu-26.10-server-arm64.iso'])
    await type('paused')
    expect(await names()).toEqual(['ubuntu-26.10-server-arm64.iso', 'A Film (2009).mkv'])

    // nothing fits: said so, and the box is still there to change
    await type('no such thing')
    await expect($('main')).toHaveText(expect.stringContaining('No torrent'))
    expect(await $$(`${TABLE}//tbody/tr`).length).toBe(0)

    // Escape clears it, and Ctrl with F is back in the box from anywhere
    await browser.keys('Escape')
    await settled()
    expect(await names()).toHaveLength(4)
    await $('main h2').click()
    await browser.action('key').down('\uE009').down('f').up('f').up('\uE009').perform()
    expect(await $(BOX).isFocused()).toBe(true)

    await type('iso')
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    await settled()
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
