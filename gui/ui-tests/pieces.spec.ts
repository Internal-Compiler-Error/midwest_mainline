// The line of pieces in a torrent's details: which are here, first to last.
import { SIZES, layoutProblems } from '../e2e/app'
import { events, open, settled, trouble, viewport } from './backend'
import { downloading, state } from './fixtures'

const BAR = 'main [role="img"][aria-label$="pieces are here"]'
/// how strongly the line is drawn at each of `at`, places along it from 0 to 1
const drawn = (at: number[]) =>
  browser.execute(
    (bar, at) => {
      const canvas = document.querySelector(`${bar} canvas`) as HTMLCanvasElement
      const ctx = canvas.getContext('2d')!
      return at.map((share) => ctx.getImageData(Math.min(canvas.width - 1, Math.floor(share * canvas.width)), 0, 1, 1).data[3] > 0)
    },
    BAR,
    at,
  )

describe('the line of pieces', () => {
  it('is there once the pieces are known, filled where they are and filling as they arrive', async () => {
    const torrent = downloading(1, 'a.iso', { total_pieces: 400, verified_pieces: 100 })
    await open(state({ torrents: [torrent] }))
    // nothing says which pieces yet
    await expect($(BAR)).not.toBeExisting()

    // the first quarter is here: 100 pieces of 400, as a bitfield in hex
    await events([{ kind: 'pieces_known', info_hash: torrent.info_hash, bitfield: 'f'.repeat(25) + '0'.repeat(75) }])
    await $(BAR).waitForDisplayed()
    await expect($(BAR)).toHaveAttribute('aria-label', '100 of 400 pieces are here')
    expect(await drawn([0.02, 0.2, 0.3, 0.6, 0.98])).toEqual([true, true, false, false, false])

    // the last piece arrives, out of turn
    await events([{ kind: 'piece_verified', info_hash: torrent.info_hash, piece: 399, len: 262_144, peers: [] }])
    // where it arrived shows for a moment, at the far end of the line, and then no more
    const pop = $('main [data-pop]')
    await pop.waitForExist()
    const [line, mark] = [await $(BAR).getLocation('x'), await pop.getLocation('x')]
    expect(mark - line).toBeGreaterThan((await $(BAR).getSize('width')) * 0.95)
    await settled()
    await expect(pop).not.toBeExisting()
    await expect($(BAR)).toHaveAttribute('aria-label', '101 of 400 pieces are here')
    expect(await drawn([0.02, 0.2, 0.3, 0.6, 0.999])).toEqual([true, true, false, false, true])

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
      expect(await drawn([0.02, 0.6])).toEqual([true, false])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
