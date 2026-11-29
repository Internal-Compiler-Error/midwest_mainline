// What the specs do to the app besides clicking: call its commands (the real ones, over the
// real bridge), put it back to an empty session, and check layouts.

/** Calls one of the app's Tauri commands, as the page itself would. */
export function invoke<T>(command: string, args: Record<string, unknown> = {}): Promise<T> {
  return browser.tauri.execute(({ core }, command, args) => core.invoke(command, args), command, args) as Promise<T>
}

type Row = { id: number; kind: string; name?: string; [field: string]: unknown }
export const torrents = () => invoke<Row[]>('torrents')

/** Puts the app back as a test expects to find it: no torrents (files and all), no dialog,
 * the torrents' view up, the window at its default size, and the page caught up with all
 * of that. A test that
 * starts while the last one's dialog is still on its way out ends up clicking in it. */
export async function reset() {
  await browser.setWindowSize(...SIZES[0])
  for (const t of await torrents()) await invoke('remove_torrent', { id: t.id, deleteFiles: true })
  await browser.waitUntil(async () => (await torrents()).length === 0, { timeoutMsg: 'torrents were left behind' })
  // a dialog left open (the add dialog closes by itself with its torrent, settings doesn't)
  await browser.keys('Escape')
  // the diagnostics view is remembered from one run to the next, and has no torrents in it
  await browser.execute(() => {
    const back = [...document.querySelectorAll('button')].find((b) => b.textContent?.includes('Back to torrents'))
    back?.click()
  })
  await browser.waitUntil(
    () => browser.execute(() => !document.querySelector('[role="dialog"]') && !document.querySelector('main tbody tr')),
    { timeoutMsg: 'the page still shows a dialog or a torrent' },
  )
}

/** Waits for the dialog to be up and done arriving: it zooms in, and a click aimed at a
 * checkbox while it's still growing lands beside it. */
export async function dialogOpen(selector = '[role="dialog"]') {
  await $(selector).waitForDisplayed()
  await browser.waitUntil(
    () =>
      browser.execute(
        (selector) => (document.querySelector(selector)?.getAnimations({ subtree: true }) ?? []).every((a) => a.playState !== 'running'),
        selector,
      ),
    { timeoutMsg: `${selector} never stopped animating` },
  )
}

/** Picks `option` in the select whose trigger is `trigger`, with the keyboard: the driver's
 * click on an option isn't the pointer press the select listens for. */
export async function choose(trigger: string, option: string) {
  await $(trigger).click()
  await $('[role="listbox"]').waitForDisplayed()
  const highlighted = () =>
    browser.execute(() => document.querySelector('[role="option"][data-highlighted]')?.textContent?.trim() ?? null)
  const options = await $$('[role="option"]').length
  // from the top: the list opens on the option that's chosen, and the one wanted may be above it
  await browser.keys('Home')
  for (let moved = 0; (await highlighted()) !== option; moved++) {
    if (moved > options) throw new Error(`${trigger} has no option "${option}"`)
    await browser.keys('ArrowDown')
  }
  await browser.keys('Enter')
  await $('[role="listbox"]').waitForDisplayed({ reverse: true })
}

/** The sizes the window is tried at: its default, a small laptop's share, and the minimum
 * tauri.conf.json allows. */
export const SIZES: [number, number][] = [
  [1280, 900],
  [900, 640],
  [460, 360],
]

export async function resize([width, height]: [number, number]) {
  await browser.setWindowSize(width, height)
  // macOS animates the resize, and WebKit's `vh` trails the window while it does: a dialog
  // sized in `vh` measured then is the size of a window that is already gone. Settled is the
  // viewport and `vh` agreeing, and the same twice running.
  const viewport = () =>
    browser.execute(() => {
      const probe = document.createElement('div')
      probe.style.cssText = 'position:fixed;top:0;left:0;width:100vw;height:100vh;visibility:hidden'
      document.body.append(probe)
      const { width, height } = probe.getBoundingClientRect()
      probe.remove()
      return { width, height, agree: Math.abs(width - window.innerWidth) < 1 && Math.abs(height - window.innerHeight) < 1 }
    })
  let last = await viewport()
  await browser.waitUntil(
    async () => {
      await browser.pause(100)
      const now = await viewport()
      const settled = now.agree && now.width === last.width && now.height === last.height
      last = now
      return settled
    },
    { timeout: 5000, interval: 0, timeoutMsg: `the window never settled at ${width}x${height}` },
  )
}

/** What's wrong with the layout under `root`, as sentences; empty when nothing is.
 *
 * - content wider than its box with nowhere to go: text or a child spilling over a neighbour
 *   (how the tracker counts ran into the countdown, and the settings form out of its dialog);
 * - with `overlay` (a dialog, which can't be scrolled to), `root` reaching outside the window;
 * - a control (button, input, checkbox, select) lying partly outside `root`, unless a
 *   scrolling ancestor is what hides it.
 */
export function layoutProblems(root: string, { overlay = false } = {}): Promise<string[]> {
  return browser.execute(
    (root, overlay) => {
    const problems: string[] = []
    const box = document.querySelector(root)
    if (!box) return [`no ${root}`]
    const name = (el: Element) => {
      const text = (el.textContent ?? '').trim().replace(/\s+/g, ' ').slice(0, 40)
      return `<${el.tagName.toLowerCase()}${el.id ? '#' + el.id : ''}> "${text}"`
    }
    const outer = box.getBoundingClientRect()
    if (overlay && (outer.left < -1 || outer.top < -1 || outer.right > window.innerWidth + 1 || outer.bottom > window.innerHeight + 1)) {
      problems.push(
        `${root} reaches outside the ${window.innerWidth}x${window.innerHeight} window: ${Math.round(outer.left)},${Math.round(outer.top)} to ${Math.round(outer.right)},${Math.round(outer.bottom)}`,
      )
    }
    const clips = (el: Element, axis: 'overflowX' | 'overflowY') => getComputedStyle(el)[axis] !== 'visible'
    for (const el of [box, ...box.querySelectorAll('*')]) {
      const style = getComputedStyle(el)
      if (style.display === 'none' || style.visibility === 'hidden' || style.display === 'inline') continue
      if (el instanceof HTMLInputElement || el instanceof SVGElement) continue
      // a switch's knob slides past the edge of its own button, and a checkbox's clickable
      // area is larger than its box; that's how they're drawn
      if (el.closest('[role="switch"], [data-slot="switch"], [role="checkbox"]')) continue
      if (el.scrollWidth > el.clientWidth + 1 && !clips(el, 'overflowX')) {
        problems.push(`${name(el)} is ${el.scrollWidth - el.clientWidth}px wider than its box and spills sideways`)
      }
    }
    for (const control of box.querySelectorAll('button, input, select, [role=checkbox], [role=switch], [role=combobox]')) {
      const rect = control.getBoundingClientRect()
      if (rect.width === 0 || rect.height === 0) continue
      const outside = rect.left < outer.left - 1 || rect.right > outer.right + 1 || rect.top < outer.top - 1 || rect.bottom > outer.bottom + 1
      if (!outside) continue
      // scrolled out of sight inside something that scrolls is how a long list is meant to be
      let hidden = false
      for (let up = control.parentElement; up && up !== box.parentElement; up = up.parentElement) {
        const view = up.getBoundingClientRect()
        const cut = rect.top < view.top - 1 || rect.bottom > view.bottom + 1 || rect.left < view.left - 1 || rect.right > view.right + 1
        if (cut && (clips(up, 'overflowY') || clips(up, 'overflowX'))) hidden = true
      }
      if (!hidden) problems.push(`${name(control)} lies outside ${root}`)
    }
    return problems
    },
    root,
    overlay,
  )
}
