<script lang="ts">
  // A figure that isn't a rate (a total, a count, a share): said on the beat the rates are
  // said on, once a second, a digit that changed rolling in, up for a figure that grew. What
  // it's told between beats it keeps to itself, so a total that grows at every poll moves as
  // often as everything else on the page and no oftener.
  import { untrack } from 'svelte'
  import { beat } from './rates.svelte'
  import Rolling from './Rolling.svelte'

  let { value, format = (n: number) => String(Math.round(n)) }: { value: number; format?: (n: number) => string } = $props()

  let was = untrack(() => value)
  let said = $state({ text: untrack(() => format(value)), by: 1 as -1 | 1 })

  $effect.pre(() => {
    void beat.count
    untrack(() => {
      const text = format(value)
      if (text === said.text) return
      said = { text, by: value >= was ? 1 : -1 }
      was = value
    })
  })
</script>

<span class="whitespace-nowrap tabular-nums" role="img" aria-label={said.text}><Rolling text={said.text} by={said.by} /></span>
