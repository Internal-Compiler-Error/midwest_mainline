// Figures that roll: a digit goes onwards through the digits between, as a split-flap
// board's does, for as long as there are of them, and is still the text it shows to
// whatever reads it.
import { SIZES, layoutProblems } from '../e2e/app'
import type { TorrentRow } from '../src/lib/api'
import { open, trouble, viewport } from './backend'
import { downloading, peer, state } from './fixtures'

const PANEL = '[role="tabpanel"][data-state="active"]'

/// Has the first peer's "Has" figure change to `progress`, and says how it did: what the
/// figure reads once it has, how long each place's strip was set rolling for and from which
/// line to which, and, when all is at rest, which line of its strip each place shows.
const changed = (progress: number, reads: string) =>
  browser.execute(
    async (panel: string, progress: number, reads: string) => {
      let done!: (said: unknown) => void
      const said = new Promise<unknown>((resolve) => (done = resolve))
      const figure = [...document.querySelectorAll<HTMLElement>(`${panel} tbody tr:first-child [role="img"]`)].find((el) => el.getAttribute('aria-label')?.endsWith('%'))!
      ;(window.__backend.state.torrents as Extract<TorrentRow, { kind: 'downloading' }>[])[0].peers[0].progress = progress
      const rolls = new Map<Element, [number, number, number]>()
      const line = (transform: string) => Math.round(Number(/-?[\d.]+/.exec(transform)?.[0] ?? 0) / -5)
      const started = performance.now()
      const look = () => {
        for (const animation of document.getAnimations()) {
          const effect = animation.effect as KeyframeEffect
          if (effect.pseudoElement !== '::before' || !effect.target || !figure.contains(effect.target)) continue
          const frames = effect.getKeyframes()
          rolls.set(effect.target, [Number(effect.getTiming().duration), line(String(frames[0].transform)), line(String(frames[1].transform))])
        }
        const rolling = document.getAnimations().some((animation) => (animation.effect as KeyframeEffect).target && figure.contains((animation.effect as KeyframeEffect).target))
        if ((figure.innerText !== reads || rolling) && performance.now() - started < 4000) return requestAnimationFrame(look)
        const places = [...figure.querySelectorAll<HTMLElement>('span')]
        done({
          reads: figure.innerText,
          places: places.map((place) => {
            const strip = getComputedStyle(place, '::before')
            const moved = strip.transform === 'none' ? 0 : new DOMMatrix(strip.transform).m42
            const digit = 'digit' in place.dataset
            return [place.textContent, digit ? Math.round(-moved / place.getBoundingClientRect().height) || 0 : null, rolls.get(place) ?? null]
          }),
          // a digit is in line with what isn't one beside it, and no taller
          level: new Set(places.map((place) => Math.round(place.getBoundingClientRect().top))).size === 1 && new Set(places.map((place) => Math.round(place.getBoundingClientRect().height))).size === 1,
        })
      }
      look()
      return said
    },
    PANEL,
    progress,
    reads,
  )

describe('a figure that changes', () => {
  it('rolls each digit onwards through the ones between, for as long as there are of them', async () => {
    await open(state({ torrents: [downloading(1, 'a.iso', { peers: [peer('10.0.0.1:6881', { progress: 0.31 })] })] }))
    await $(`${PANEL} tbody tr`).waitForDisplayed()
    // as it's first shown, each digit is in its window and nothing has rolled
    expect(await changed(0.31, '31%')).toEqual({ reads: '31%', places: [['3', 3, null], ['1', 1, null], ['%', null, null]], level: true })

    // 3 to 5 is two digits' time, 1 to 9 is eight's
    expect(await changed(0.59, '59%')).toEqual({
      reads: '59%',
      places: [['5', 5, [140, 3, 5]], ['9', 9, [560, 1, 9]], ['%', null, null]],
      level: true,
    })

    // a board's flaps turn one way: 9 to 1 is on past 9 to the next 0 and 1, two digits; 5 to
    // 4 is all the way round, nine; and either rests on the digit it reads
    expect(await changed(0.41, '41%')).toEqual({
      reads: '41%',
      places: [['4', 4, [630, 5, 14]], ['1', 1, [140, 9, 11]], ['%', null, null]],
      level: true,
    })

    // a digit that stays doesn't move
    expect(await changed(0.47, '47%')).toEqual({
      reads: '47%',
      places: [['4', 4, null], ['7', 7, [420, 1, 7]], ['%', null, null]],
      level: true,
    })

    // a figure that grows a place: the new one is there at once, the units still the units
    const grown = (await changed(1, '100%')) as { reads: string; places: [string, number | null, unknown][] }
    expect(grown.places.map(([text, shows]) => [text, shows])).toEqual([['1', 1], ['0', 0], ['0', 0], ['%', null]])
    expect(grown.places[0][2]).toBe(null)

    // the rest of a strip is nothing anyone can scroll to or that spills
    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  // WebKit keeps an animation that has played for as long as the page is open, unless it's
  // off its timeline (WebKit bug 329512). Chrome lets go of one by itself, so what's checked
  // here is that the page takes each one off.
  it('lets go of the animation a roll was, once it is over', async () => {
    await open(state({ torrents: [downloading(1, 'a.iso', { peers: [peer('10.0.0.1:6881', { progress: 0.31 })] })] }))
    await $(`${PANEL} tbody tr`).waitForDisplayed()
    await browser.execute(() => {
      const made: [Animation, Element][] = ((window as unknown as { made: [Animation, Element][] }).made = [])
      const animate = Element.prototype.animate
      Element.prototype.animate = function (...how) {
        const animation = animate.apply(this, how)
        made.push([animation, this])
        return animation
      }
    })
    // two digits roll, then a place comes in beside them
    expect(await changed(0.59, '59%')).toMatchObject({ reads: '59%' })
    expect(await changed(1, '100%')).toMatchObject({ reads: '100%' })
    const left = await browser.execute(async () => {
      await new Promise(requestAnimationFrame)
      const made = (window as unknown as { made: [Animation, Element][] }).made
      return made.filter(([, on]) => on.closest('[role="img"]')).map(([animation]) => [animation.playState, animation.timeline === null])
    })
    expect(left.length).toBeGreaterThanOrEqual(3)
    expect(left).toEqual(left.map(() => ['idle', true]))
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
