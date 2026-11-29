<script lang="ts">
  // The last minute of a rate as a line, the newest at the right under a dot: what the steady
  // figure beside it leaves out. Whether the rate is climbing, holding or has just fallen
  // away is in the line within a second, where the figure, an average, takes a few to say so.
  //
  // The scale is logarithmic, since rates range over six orders of magnitude, and it's fitted
  // to the minute it shows, since six orders in sixteen pixels would make every line a flat
  // one. It's never less than a tenfold tall, so that a steady rate's noise stays a ripple.
  import { KEPT, beat, series } from './rates.svelte'

  let { of, wide = false }: { of: string; wide?: boolean } = $props()

  let [W, H] = $derived(wide ? [96, 20] : [32, 14])
  const PAD = 2.5
  /// below this a rate is drawn as this: nothing, on a scale that has no zero
  const FLOOR = 256

  let line = $derived.by(() => {
    void beat.count
    const kept = series(of)
    if (!kept || kept.seconds.length < 2) return null
    const newest = kept.seconds[kept.seconds.length - 1]
    const x0 = (second: number) => W - PAD - ((newest - second) / (KEPT - 1)) * (W - 2 * PAD)
    let [low, high] = [Infinity, 0]
    const rates = kept.sums.map((sum, i) => Math.max(sum / kept.polls[i], FLOOR))
    for (const rate of rates) {
      low = Math.min(low, rate)
      high = Math.max(high, rate)
    }
    // a minute of nothing is a line along the bottom: there, like every other, and flat
    if (high <= FLOOR) return { points: `${x0(kept.seconds[0]).toFixed(1)},${H - PAD} ${W - PAD},${H - PAD}`, tip: H - PAD }
    if (high / low < 10) {
      const middle = Math.sqrt(low * high)
      ;[low, high] = [middle / Math.sqrt(10), middle * Math.sqrt(10)]
    }
    const x = x0
    const y = (rate: number) => H - PAD - ((H - 2 * PAD) * Math.log(rate / low)) / Math.log(high / low)
    const points = rates.map((rate, i) => `${x(kept.seconds[i]).toFixed(1)},${y(rate).toFixed(1)}`)
    return { points: points.join(' '), tip: y(rates[rates.length - 1]) }
  })
</script>

<svg viewBox="0 0 {W} {H}" class={['inline-block shrink-0 align-middle', wide ? 'h-5 w-24' : 'h-3.5 w-8']} aria-hidden="true" data-sparkline>
  {#if line}
    <polyline points={line.points} fill="none" class="stroke-muted-foreground" stroke-width="1" stroke-linejoin="round" />
    <circle cx={W - PAD} cy={line.tip} r={wide ? 2 : 1.5} class="fill-primary" />
  {/if}
</svg>
