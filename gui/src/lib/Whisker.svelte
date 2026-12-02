<script lang="ts">
  // A time that's forecast, as a paper would print a measurement: the likely figure with an
  // error bar through it, a whisker out to the soonest on its left and to the latest on its
  // right, each capped and labelled with its time. "4 ├─ 5 ──┤ 9 min".
  //
  // A whisker is as long as its end is far from the likely time, by ratio (so the same for
  // 4 about 5 minutes as for 4 about 5 hours), up to an end three times off or more, which is
  // as long as they get. The bar says how far to trust the figure before any number is read:
  // long whiskers are a guess, and they draw in as the download shows what it does. A latest
  // that can't be named is a whisker with no cap and no label; a forecast with no range yet
  // is the figure alone.
  import type { TimeLeft } from './api'
  import { waitParts } from './format'

  let { left }: { left: TimeLeft } = $props()

  /// a whisker's length in pixels: never so short that the cap sits on the figure
  const [LEAST, MOST] = [4, 14]
  /// the ratio at which a whisker is as long as they get
  const OUT = 3

  const reach = (ratio: number) => LEAST + (MOST - LEAST) * Math.min(1, Math.log(Math.max(ratio, 1)) / Math.log(OUT))
  let parts = $derived(waitParts(left.soonest, left.likely, left.latest))
  let ranged = $derived(left.latest !== left.soonest)
  let before = $derived(reach(left.likely / Math.max(left.soonest, 1e-3)))
  let after = $derived(left.latest === null ? MOST : reach(left.latest / left.likely))
</script>

{#snippet cap()}<span class="inline-block h-2 w-px bg-current"></span>{/snippet}

<!-- inline, and not a flex row: read as text it's "4 5 9 min", on one line -->
<span class="whitespace-nowrap" data-whisker>
  {#if ranged}
    <span class="text-xs text-muted-foreground" data-end="soonest">{parts.soonest}</span>
    <span class="inline-flex items-center align-middle text-muted-foreground" data-reach="soonest">
      {@render cap()}<span class="inline-block h-px w-(--reach) bg-current" style:--reach="{before.toFixed(1)}px"></span>
    </span>
  {/if}
  <span data-end="likely">{parts.likely}</span>
  {#if ranged}
    <span class="inline-flex items-center align-middle text-muted-foreground" data-reach="latest">
      <span class="inline-block h-px w-(--reach) bg-current" style:--reach="{after.toFixed(1)}px"></span>{#if parts.latest !== null}{@render cap()}{/if}
    </span>
    {#if parts.latest !== null}<span class="text-xs text-muted-foreground" data-end="latest">{parts.latest}</span>{/if}
  {/if}
  <span>{parts.unit}</span>
</span>
