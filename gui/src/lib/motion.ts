// How things move here, in one place, so they all move alike: as the physical wholes they
// are, under way at once but without a jolt, and slowing to rest.
import type { TransitionConfig } from 'svelte/transition'

/** How long something takes to open, shut or move into place; nothing for anyone who has
 * asked for less motion. */
export const MOTION = window.matchMedia('(prefers-reduced-motion: reduce)').matches ? 0 : 280

/** CSS's `cubic-bezier(x1, y1, x2, y2)` as a function of time, which is what a Svelte
 * transition takes: the curve's x is time, so y at a given time is found by bisecting for the
 * parameter whose x it is. */
export function bezier(x1: number, y1: number, x2: number, y2: number): (time: number) => number {
  const at = (a: number, b: number, s: number) => 3 * a * s * (1 - s) ** 2 + 3 * b * s ** 2 * (1 - s) + s ** 3
  return (time) => {
    let [low, high] = [0, 1]
    for (let i = 0; i < 20; i++) {
      const mid = (low + high) / 2
      if (at(x1, x2, mid) < time) low = mid
      else high = mid
    }
    return at(y1, y2, (low + high) / 2)
  }
}

/** The curve things move on. Found by trying: a symmetric ease in and out feels late, however
 * short; one that starts at a rush (the quint and expo outs) puts most of the move in the
 * first few frames and reads as a jump, however long; a plain cubic out is prompt but starts
 * a touch abruptly. What's left is a short lead-in, under way within a frame or two, and most
 * of the time spent slowing down. */
export const settle = bezier(0.3, 0, 0.2, 1)

/** A block opening (or, run backwards, shutting) as the one thing it is: an edge of it
 * travels, and what's in it stays the size it is and goes under that edge, where shrinking
 * each thing in it at once would be busier and say less about where it had gone. It fades a
 * little on the way. `rows`, where the block is a list, says how long a list: one of hundreds
 * is so tall that its edge would have to race, and isn't animated. */
export function tuck(node: HTMLElement, { rows = 0 }: { rows?: number } = {}): TransitionConfig {
  const height = node.getBoundingClientRect().height
  return {
    duration: rows > 200 ? 0 : MOTION,
    easing: settle,
    // the block's own least height would hold it open
    css: (t) => `overflow: hidden; min-height: 0; height: ${t * height}px; opacity: ${0.35 + 0.65 * t}`,
  }
}

/** The curve a sheet moves on: iOS's, as the web has come to write it. It's a spring with no
 * bounce, seen as a curve: most of the way there early, so the sheet answers at once, and a
 * long glide into place that makes a longer time read as an easy one and not a slow one. */
const spring = bezier(0.32, 0.72, 0, 1)

/** A sheet coming up from the edge it lives at (or, run backwards, going back down): the
 * whole of it slides, at its full size and fully drawn from the first frame, as a sheet on a
 * phone does. For something large this is the way to move it. Changing its height instead, as
 * `tuck` does, has everything in it laid out again on every frame, and a panel of tables
 * can't be laid out sixty times a second; a slide is the compositor's work alone and keeps
 * the display's own rate. Its parent has to be positioned, and the sheet opaque. */
export const rise: (node: HTMLElement) => TransitionConfig = () => {
  return {
    duration: MOTION && 380,
    easing: spring,
    // out of the flow while it moves, over whatever shares the box with it: that has the
    // whole box from the moment the sheet starts down and until it has come up, where a sheet
    // still in the flow would uncover nothing but the room it was leaving
    css: (t) => `position: absolute; inset-inline: 0; bottom: 0; z-index: 10; transform: translateY(${(1 - t) * 100}%)`,
  }
}
