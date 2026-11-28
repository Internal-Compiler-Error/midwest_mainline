<script lang="ts">
  // A limit that may not be set at all: a switch for whether there is one, and the figure
  // beside it while there is. The settings keep "no limit" as 0, which is nothing to make
  // anyone type; here it is the switch being off.
  import { untrack } from 'svelte'
  import { Input } from '$lib/components/ui/input'
  import { Switch } from '$lib/components/ui/switch'

  let {
    id,
    value = $bindable(),
    start,
    step = 1,
    unit = '',
    label,
  }: {
    /** the switch's, for the row's label */
    id: string
    /** 0 for no limit */
    value: number
    /** what the limit starts at when it's switched on for the first time */
    start: number
    /** the smallest limit, and what the arrows go by */
    step?: number
    unit?: string
    /** what the figure is, for a screen reader */
    label: string
  } = $props()

  /// Kept apart from the figure: a field emptied on the way to another number is still a
  /// limit being typed, not one switched off.
  let on = $state(untrack(() => value > 0))
  /// the figure to come back to when the limit is switched off and on again
  let last = 0
  function toggle(to: boolean) {
    on = to
    if (on) value = last || start
    else [last, value] = [value, 0]
  }
  /// a limit of nothing, or of less, isn't one: the switch is how to have none
  function settle() {
    if (!(value >= step)) value = step
  }
</script>

<div class="flex h-8 items-center gap-3">
  <Switch {id} checked={on} onCheckedChange={toggle} />
  {#if on}
    <Input type="number" min={step} {step} bind:value onblur={settle} aria-label={label} class="h-8 w-28" />
    {#if unit}<span class="text-muted-foreground">{unit}</span>{/if}
  {:else}
    <span class="text-muted-foreground">No limit</span>
  {/if}
</div>
