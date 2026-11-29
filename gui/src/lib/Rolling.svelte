<script lang="ts">
  // Text that changes by rolling: what's new comes up from below (`by` 1, for a rate that
  // rose) or down from above (-1, for one that fell). A figure changes place by place: each
  // digit is a place of its own and so is each run of what isn't one (a point, a unit),
  // counted from the right so that the units stay the units when the figure grows a digit,
  // and only a place whose text changed moves. `one` is for text that changes as the one
  // thing it is.
  //
  // There are hundreds of these on a page of tables, a few of their places changing every
  // second, so a change has to cost next to nothing. A place is one element that stays, its
  // text is changed in it, and the arrival is one two-frame animation of its transform and
  // opacity, which the browser runs without the page. A Svelte transition here (a new
  // element for each new digit, an animation sampled frame by frame for it) had the page's
  // thread busy 31% of the time in a session with every rate changing, against 13% with no
  // animation at all; this way costs nothing that shows over none.
  import { MOTION } from './motion'

  let { text, by = 1, one = false, class: cls = '' }: { text: string; by?: -1 | 1; one?: boolean; class?: string } = $props()

  let places = $derived(one ? [text] : (text.match(/\d|\D+/g) ?? []))

  function roll(node: HTMLElement, _place: string) {
    return {
      update() {
        if (MOTION === 0) return
        node.animate([{ transform: `translateY(${by * 0.45}em)`, opacity: 0 }, { transform: 'none', opacity: 1 }], {
          duration: 220,
          easing: 'cubic-bezier(0.3, 0, 0.2, 1)',
        })
      },
    }
  }
</script>

{#each places as place, i (places.length - i)}<span class={['inline-block whitespace-pre', cls]} use:roll={place}>{place}</span>{/each}
