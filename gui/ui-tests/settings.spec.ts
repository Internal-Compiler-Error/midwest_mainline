// The settings dialog's limits: each is a switch for whether there is one and a figure while
// there is, and nobody is asked to type a 0 to mean none.
import { SIZES, layoutProblems } from '../e2e/app'
import type { Settings } from '../src/lib/api'
import { calls, open, trouble, viewport } from './backend'
import { settings, state } from './fixtures'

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
