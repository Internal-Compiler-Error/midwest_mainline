<script lang="ts">
  // Text that changes by rolling. A figure changes place by place: each digit is a place of
  // its own and so is each run of what isn't one (a point, a unit), counted from the right so
  // that the units stay the units when the figure grows a digit, and only a place whose text
  // changed moves.
  //
  // A digit rolls as a split-flap board's does: through the digits between, and for as long
  // as there are of them, so 1 to 9 is seen to be further than 3 to 5. And the one way a
  // board's flaps turn, onwards, so 5 to 3 is round by way of 9 and 0 and is the longer
  // roll. What isn't a digit has nothing between its old text and its new: the new comes up
  // from below (`by` 1, for a rate that rose) or down from above (-1, for one that fell).
  // `one` is for text that changes as the one thing it is, that way.
  //
  // There are hundreds of these on a page of tables, a few of their places changing every
  // second, so a change has to cost next to nothing. A place is one element that stays and
  // its text is changed in it. A digit's strip is not an element for each digit on it, nor
  // one: it's the place's `::before`, with the digit itself still the place's text,
  // unpainted, for whatever reads or copies it. The strip rests at the digit and a roll is
  // one two-frame animation of its transform, as the arrival of anything else is one of its
  // transform and opacity, which the browser runs without the page. A
  // Svelte transition here (a new element for each new digit, an animation sampled frame by
  // frame for it) had the page's thread busy 31% of the time in a session with every rate
  // changing, against 13% with no animation at all; this way costs nothing that shows over
  // none.
  import { MOTION } from './motion'

  let { text, by = 1, one = false, class: cls = '' }: { text: string; by?: -1 | 1; one?: boolean; class?: string } = $props()

  let places = $derived(one ? [text] : (text.match(/\d|\D+/g) ?? []))

  /// how long a digit takes to roll to the next one
  const STEP = 70
  /// a digit's share of the strip's height, in percent: the strip is the ten digits twice
  const LINE = 5
  const digit = (place: string) => (!one && /^\d$/.test(place) ? Number(place) : null)

  function roll(node: HTMLElement, place: string) {
    let was = digit(place)
    /// the animation the place is playing, if it is
    let playing: Animation | undefined
    /// rests the strip at `to`
    const rest = (to: number) => {
      node.dataset.digit = ''
      node.style.setProperty('--digit', String(to))
    }
    /// Lets go of an animation. WebKit keeps one that has finished for as long as the page is
    /// open, whether or not anything can reach it (WebKit bug 329512): some 10 kB each, and a
    /// screenful of rates plays a hundred a second. One taken off its timeline it lets go of;
    /// cancelling is what stops one that's part-way.
    const drop = (animation: Animation) => {
      animation.cancel()
      animation.timeline = null
      if (playing === animation) playing = undefined
    }
    const play = (...how: Parameters<HTMLElement['animate']>) => {
      if (playing) drop(playing)
      const animation = (playing = node.animate(...how))
      animation.onfinish = () => drop(animation)
    }
    if (was !== null) rest(was)
    return {
      update(place: string) {
        const now = digit(place)
        if (now !== null && was !== null) {
          rest(now)
          // onwards from where it was, into the strip's second run of digits if that's
          // past 9; where it ends there shows what the strip at rest does
          const steps = (now - was + 10) % 10
          if (MOTION !== 0 && steps > 0)
            play([{ transform: `translateY(${was * -LINE}%)` }, { transform: `translateY(${(was + steps) * -LINE}%)` }], {
              pseudoElement: '::before',
              duration: steps * STEP,
              easing: 'cubic-bezier(0.3, 0, 0.2, 1)',
            })
        } else {
          // a place that became a digit, or stopped being one: there's no rolling between
          if (now !== null) rest(now)
          else delete node.dataset.digit
          if (MOTION !== 0)
            play([{ transform: `translateY(${by * 0.45}em)`, opacity: 0 }, { transform: 'none', opacity: 1 }], {
              duration: 220,
              easing: 'cubic-bezier(0.3, 0, 0.2, 1)',
            })
        }
        was = now
      },
      // a place that goes mid-roll: its row scrolled out of the table
      destroy: () => playing && drop(playing),
    }
  }
</script>

{#each places as place, i (places.length - i)}<span class={['inline-block whitespace-pre', cls]} use:roll={place}>{place}</span>{/each}

<style>
  /* Paint containment keeps the rest of the strip from showing and from being anything
     anyone can scroll to, as hiding overflow would, and that is all it does. `overflow` on
     an inline block, `clip` included, puts the block's bottom edge on the baseline in
     WebKit, which the app is, and so the digit above the text beside it; a flex box doesn't,
     but Chrome then reads a figure out a place to a line. */
  span:global([data-digit]) {
    position: relative;
    contain: paint;
    -webkit-text-fill-color: transparent;
  }
  /* The ten digits twice, a line each, so that a roll past 9 has a 0 to go on to. As wide
     as the place and no wider: where digits differ in width, a 1's place is narrower than
     the 8 that passes through it. */
  span:global([data-digit])::before {
    content: '0\A 1\A 2\A 3\A 4\A 5\A 6\A 7\A 8\A 9\A 0\A 1\A 2\A 3\A 4\A 5\A 6\A 7\A 8\A 9';
    position: absolute;
    top: 0;
    left: 0;
    right: 0;
    overflow: hidden;
    white-space: pre;
    -webkit-text-fill-color: currentColor;
    transform: translateY(calc(var(--digit) * -5%));
  }
</style>
