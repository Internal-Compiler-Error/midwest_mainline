<script lang="ts">
  // Which pieces of a torrent are here, as one line: its left end is the first piece and its
  // right end the last, filled where they've arrived. A torrent has more pieces than a line
  // has pixels, so each pixel across stands for a run of them and is as strong as the share
  // of that run that's here; a run with a piece that failed its check is marked for it.
  // A piece that arrives shows where: a mark at its place swells a little and is gone.
  import { untrack } from 'svelte'
  import type { PieceMap } from './bus.svelte'
  import { MOTION } from './motion'
  import { theme } from './theme.svelte'

  let { map }: { map: PieceMap } = $props()

  let canvas = $state<HTMLCanvasElement>()
  let width = $state(0)
  let had = $derived(map.state.reduce((sum, state) => sum + (state === 1 || state === 2 ? 1 : 0), 0))

  $effect(() => {
    // the colours are the scheme's, read off the page: a new scheme is a new drawing
    void [theme.current, theme.mode]
    const ctx = canvas?.getContext('2d')
    if (!canvas || !ctx || width === 0) return
    const columns = Math.max(1, Math.round(width * devicePixelRatio))
    canvas.width = columns
    canvas.height = 1
    const style = getComputedStyle(canvas)
    const [here, failed] = [style.color, style.getPropertyValue('--destructive') || style.color]
    for (let x = 0; x < columns; x++) {
      // every piece is in a column, and with fewer pieces than columns a piece spans several
      const from = Math.floor((x * map.total) / columns)
      const to = Math.max(from + 1, Math.floor(((x + 1) * map.total) / columns))
      let count = 0
      let bad = false
      for (let piece = from; piece < to && piece < map.total; piece++) {
        const state = map.state[piece]
        if (state === 1 || state === 2) count += 1
        else if (state === 3) bad = true
      }
      if (!bad && count === 0) continue
      ctx.globalAlpha = bad ? 1 : count / (to - from)
      ctx.fillStyle = bad ? failed : here
      ctx.fillRect(x, 0, 1, 1)
    }
  })

  /// the most arrivals at once that are each shown: more than that is a burst (a recheck, a
  /// fast swarm on a torrent of small pieces), and a line that twinkles all over says nothing
  const MOST = 8
  /// where on the line pieces have just arrived, each from 0 to 1
  let pops = $state<{ id: number; at: number }[]>([])
  let popped = 0
  /// the map as it was last seen, which the session's own is changed in place
  let before: { of: string; state: Uint8Array } | undefined
  $effect(() => {
    const now = map.state
    const was = before
    before = { of: map.info_hash, state: Uint8Array.from(now) }
    if (!MOTION || was?.of !== map.info_hash || was.state.length !== now.length) return
    const arrived: number[] = []
    for (let piece = 0; piece < now.length && arrived.length <= MOST; piece++) {
      if (now[piece] === 2 && was.state[piece] !== 2) arrived.push(piece)
    }
    if (arrived.length === 0 || arrived.length > MOST) return
    const fresh = arrived.map((piece) => ({ id: popped++, at: (piece + 0.5) / now.length }))
    pops = [...untrack(() => pops), ...fresh].slice(-MOST * 2)
  })
</script>

<!-- the height, the track and the fill of the progress bar it sits under (ProgressBar's `tall`) -->
<div class="relative h-3">
  <div
    bind:clientWidth={width}
    role="img"
    aria-label="{had} of {map.total} pieces are here"
    class="h-full overflow-hidden rounded-full bg-foreground/10"
    title="which pieces are here, from the first on the left to the last"
  >
    <canvas bind:this={canvas} class="block size-full text-primary [image-rendering:pixelated]"></canvas>
  </div>
  {#each pops as pop (pop.id)}
    <span
      data-pop
      class="pop pointer-events-none absolute inset-y-0 left-(--at) w-1 -translate-x-1/2 rounded-full bg-primary"
      style:--at="{pop.at * 100}%"
      onanimationend={() => (pops = pops.filter((p) => p.id !== pop.id))}
    ></span>
  {/each}
</div>

<style>
  /* out of the line a little and back into it, lighter than the line as it goes */
  .pop {
    animation: pop 800ms ease-out forwards;
    filter: brightness(1.6);
  }
  @keyframes pop {
    from {
      opacity: 0.95;
      scale: 1 2.6;
    }
    to {
      opacity: 0;
      scale: 1 1;
    }
  }
</style>
