// A number on its way to another, as a critically damped spring: it sets off at once, glides,
// and settles without overshoot. What `Num` shows a figure with.
//
// Svelte has one (`Spring` in svelte/motion), and this is its arithmetic, but not its
// bookkeeping: each `Spring.set` hangs a callback on the promise of the run under way, to
// settle the promise `set` returns. A figure that's given a new value four times a second
// never comes to rest, so that run never ends, and its callbacks are kept for good, one a
// poll for every figure on the page. Each keeps the error the previous `set` was abandoned
// with, and an error keeps what was on the stack when it was made, which here is Svelte's
// batch and, through it, everything that poll replaced: the whole list of torrents and their
// peers as it was. The page grew by megabytes a second until it had gigabytes. Nothing here
// makes a promise, or anything else, per value.
//
// One loop moves every number that's moving, and stops when none is. It moves them every
// frame and shows them `SHOWN_EVERY`: a figure redrawn sixty times a second is the page laid
// out and painted sixty times a second, for as long as any rate on it is changing, which is
// always. In Chrome, a session at rest (500 peers showing, every rate moving) kept the page's
// main thread busy 42% of the time that way and 12% this way. Ten times a second still reads
// as a number on its way.

const STIFFNESS = 0.12
const DAMPING = 1
/// how near is there: a ten-thousandth of where it's going, which no figure shows the
/// difference of, and never less than a hundredth
const near = (target: number) => Math.max(0.01, Math.abs(target) * 1e-4)

/// milliseconds between the times a moving number is shown
const SHOWN_EVERY = 100

const moving = new Set<Glide>()
let last = 0
let shown = 0

function frame(now: number) {
  // a frame is a sixtieth of a second to the spring; a longer gap (the thread was busy, the
  // window was hidden) counts as two, or the spring would leap
  const dt = (Math.min(now - last, 1000 / 30) * 60) / 1000
  last = now
  const show = now - shown >= SHOWN_EVERY
  if (show) shown = now
  for (const glide of moving) if (glide.step(dt, show)) moving.delete(glide)
  if (moving.size > 0) requestAnimationFrame(frame)
}

export class Glide {
  /** where the number is, as of the last time it was shown */
  current = $state(0)
  /// where it is this frame
  #at: number
  #target: number
  /// where it was a frame ago, which with where it is now is how fast it's going
  #before: number

  constructor(value: number) {
    this.current = this.#at = this.#target = this.#before = value
  }

  /** Heads for `value` from wherever it is, at whatever speed it has. */
  to(value: number) {
    if (value === this.#target) return
    this.#target = value
    if (moving.size === 0) {
      last = performance.now()
      requestAnimationFrame(frame)
    }
    moving.add(this)
  }

  /** Leaves it where it is: for whoever showed it going away. */
  stop() {
    moving.delete(this)
  }

  /** Moves it on by `dt` frames, showing where that leaves it if `show`; true once it's
   * there, which is always shown. */
  step(dt: number, show: boolean): boolean {
    const was = this.#at
    const delta = this.#target - was
    const velocity = (was - this.#before) / (dt || 1 / 60)
    const by = (velocity + STIFFNESS * delta - DAMPING * velocity) * dt
    this.#before = was
    if (Math.abs(by) < near(this.#target) && Math.abs(delta) < near(this.#target)) {
      this.current = this.#at = this.#before = this.#target
      return true
    }
    this.#at = was + by
    if (show) this.current = this.#at
    return false
  }
}
