<script lang="ts">
  // How the forecast of a download's finish has gone: across is when each forecast was made,
  // from the first on the left to now on the right, and up is when it said the download
  // would end, later being higher. The band is the range it gave and the line through it
  // the likely time, so a forecast that's learning shows as a band that narrows and settles;
  // one that widens again says the download changed. The times at the right are the range
  // now, by the clock.
  import type { Forecast } from './forecasts.svelte'
  import { timeOfDay } from './format'

  let { points }: { points: Forecast[] } = $props()

  const HEIGHT = 64
  let width = $state(0)

  let drawn = $derived.by(() => {
    if (points.length < 2 || width === 0) return null
    const now = points[points.length - 1]
    const [from, to] = [points[0].at, now.at]
    // The scale is about the likely finish as it stands, out to where nine in ten of the
    // range's ends ever were: an early forecast that was far off runs off the edge and
    // doesn't flatten everything since into a line.
    const off = points.flatMap((p) => [p.soonest, p.latest ?? p.likely].map((end) => Math.abs(end - now.likely))).sort((a, b) => a - b)
    const reach = Math.max(off[Math.floor(off.length * 0.9)] * 1.15, 2000)
    const x = (at: number) => ((at - from) / (to - from)) * width
    const y = (when: number) => Math.min(HEIGHT, Math.max(0, HEIGHT / 2 - ((when - now.likely) / reach) * (HEIGHT / 2)))
    const along = (ends: (p: Forecast) => number) => points.map((p) => `${x(p.at).toFixed(1)},${ends(p).toFixed(1)}`)
    // no latest is a band that goes on up
    const top = along((p) => (p.latest === null ? 0 : y(p.latest)))
    const bottom = along((p) => y(p.soonest))
    const ranged = now.latest !== now.soonest
    return {
      band: `M${top.join('L')}L${bottom.reverse().join('L')}Z`,
      likely: `M${along((p) => y(p.likely)).join('L')}`,
      // the range by the clock, or the one time while there's no range yet
      labels: ranged
        ? [
            { at: now.latest === null ? 0 : y(now.latest), says: now.latest === null ? 'later' : clock(now.latest) },
            { at: y(now.soonest), says: clock(now.soonest) },
          ]
        : [{ at: y(now.likely), says: clock(now.likely) }],
      says: ranged
        ? `Forecast to finish between ${clock(now.soonest)} and ${now.latest === null ? 'some time later' : clock(now.latest)}`
        : `Forecast to finish at ${clock(now.likely)}`,
    }
  })

  /** The time of day to the minute, with the day when it isn't today. */
  function clock(ms: number): string {
    const time = timeOfDay(ms).slice(0, 5)
    const days = Math.floor((ms - new Date().setHours(0, 0, 0, 0)) / 86_400_000)
    return days <= 0 ? time : `${time} +${days} d`
  }

  /// the labels' places, kept a line apart and inside the drawing
  let placed = $derived.by(() => {
    if (!drawn) return []
    const LINE = 12
    const labels = drawn.labels.map((label) => ({ ...label, at: Math.min(HEIGHT - 2, Math.max(LINE - 2, label.at + 4)) }))
    if (labels.length === 2 && labels[1].at - labels[0].at < LINE) {
      const middle = (labels[0].at + labels[1].at) / 2
      labels[0].at = Math.max(LINE - 2, middle - LINE / 2)
      labels[1].at = labels[0].at + LINE
    }
    return labels
  })
</script>

<!-- as long as the bars above it, with the times in the margin their figures are in -->
<div class="relative mr-11 text-primary" style="height: {HEIGHT}px" bind:clientWidth={width} data-forecast>
  {#if drawn}
    <svg class="absolute inset-0 overflow-visible" {width} height={HEIGHT} role="img" aria-label={drawn.says}>
      <path d={drawn.band} fill="currentColor" fill-opacity="0.3" stroke="currentColor" stroke-opacity="0.6" stroke-width="1" stroke-linejoin="round" />
      <path d={drawn.likely} fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round" />
      {#each placed as label (label.says)}
        <text x={width + 6} y={label.at} class="fill-muted-foreground text-[0.6875rem] tabular-nums">{label.says}</text>
      {/each}
    </svg>
  {/if}
</div>
