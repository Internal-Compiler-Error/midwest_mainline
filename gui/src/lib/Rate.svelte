<script lang="ts">
  // A transfer rate, to be read: a figure that holds still, and a line that doesn't.
  //
  // A client's rate is a noisy thing shown to more digits than mean anything, every digit
  // new at every look and the unit flipping at each boundary. Here the figure is the rate
  // over the last few seconds, in a form that never changes shape and a unit it keeps until
  // it's clearly out of it (`steadyRate`), and said on a beat every rate on the page shares.
  // A second changes a digit or two, so a change is an event and is shown as one: the digit
  // rolls, up for a rate that rose (`Rolling`). The line after it is the minute as it was,
  // noise and all (`Sparkline`).
  //
  // `of` names the rate in `rates`, where its minute is kept; `value` is what it is now, for
  // a rate whose minute hasn't begun.
  import { untrack } from 'svelte'
  import { steadyRate } from './format'
  import { average, beat } from './rates.svelte'
  import Rolling from './Rolling.svelte'
  import Sparkline from './Sparkline.svelte'

  let { of, value, wide = false }: { of: string; value: number; wide?: boolean } = $props()

  const now = () => average(of) ?? value

  let was = untrack(now)
  let said = $state({ ...steadyRate(was, null), by: 1 as -1 | 1 })
  let held: number | null = untrack(() => said.held)

  $effect.pre(() => {
    void beat.count
    untrack(() => {
      const rate = now()
      const next = steadyRate(rate, held)
      held = next.held
      if (next.whole === said.whole && next.fraction === said.fraction && next.unit === said.unit) return
      said = { ...next, by: rate >= was ? 1 : -1 }
      was = rate
    })
  })

  /// the unit's Ki, Mi or Gi: the part of it that changes
  let prefix = $derived(said.unit.slice(0, -3))
  let reads = $derived(`${said.whole}.${said.fraction} ${said.unit}`)
</script>

<!-- The decimal point is where it is whatever the figure: the whole number ends at it, in
     room kept for three digits, so a column of these lines up on the point and a figure that
     gains a digit moves nothing but that digit. The unit's prefix has the room of the widest,
     for the same reason, and the line after it is always there. Read out, it's the one figure
     it looks like. -->
<span class="whitespace-nowrap tabular-nums" role="img" aria-label={reads} data-rate={reads}>
  <span class="inline-block w-[3ch] text-right"><Rolling text={said.whole} by={said.by} /></span
  >.<Rolling text={said.fraction} by={said.by} one />
  <Rolling text={prefix} by={said.by} one class="w-[2.2ch] text-right" />B/s
  <Sparkline {of} {wide} />
</span>
