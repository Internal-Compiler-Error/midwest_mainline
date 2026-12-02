<script lang="ts" module>
  import type { Tunable } from './api'

  const KIB = 1024
  const WORDS: Record<string, string> = { udp: 'UDP', dht: 'DHT', pex: 'PEX', tex: 'TEX', lsd: 'LSD', http: 'HTTP', dns: 'DNS', utp: 'uTP' }
  const GROUPS: Record<string, string> = {
    memory: 'Memory',
    requests: 'Requests to peers',
    sharing: 'Uploading',
    connections: 'Connections',
    peers: 'Peers that let us down',
    utp: 'uTP',
    discovery: 'Finding peers',
    trackers: 'Trackers',
    web_seeds: 'Web seeds',
    metadata: 'Magnet links',
    feeds: 'Feeds',
    port_mapping: 'Port mapping',
    saving: 'Saving and quitting',
  }
  const APPLIES: Record<Tunable['applies'], string> = {
    live: 'A change applies at once.',
    new_connections: 'A change applies to connections made after it.',
    new_torrents: 'A change applies to a torrent when it next starts.',
    next_start: 'A change applies after a restart.',
  }
  /// said beside the field, for the ones a change doesn't reach at once
  const LATER: Record<Tunable['applies'], string> = {
    live: '',
    new_connections: 'new connections',
    new_torrents: 'next torrent start',
    next_start: 'after a restart',
  }

  /** `snake_case` as a label: "Udp attempts" would be nobody's name for it */
  export function words(name: string): string {
    const said = name
      .split('_')
      .map((word) => WORDS[word] ?? word)
      .join(' ')
    return said[0].toUpperCase() + said.slice(1)
  }

  /** The unit a tunable is shown in, and how many of its own unit that is: the largest in
   * which its default is a whole number, so 2 h isn't shown as 7200 s nor 100 s as 1.67 min. */
  export function shownIn(t: Tunable): { unit: string; scale: number } {
    const whole = (scale: number) => t.default >= scale && t.default % scale === 0
    if (t.unit === 'bytes' || t.unit === 'bytes_per_sec') {
      const per = t.unit === 'bytes' ? '' : '/s'
      if (whole(KIB ** 3)) return { unit: `GiB${per}`, scale: KIB ** 3 }
      if (whole(KIB ** 2)) return { unit: `MiB${per}`, scale: KIB ** 2 }
      if (whole(KIB)) return { unit: `KiB${per}`, scale: KIB }
      return { unit: `bytes${per}`, scale: 1 }
    }
    if (t.unit === 'secs') {
      if (whole(3600)) return { unit: 'h', scale: 3600 }
      if (whole(60)) return { unit: 'min', scale: 60 }
      if (t.default > 0 && t.default < 1) return { unit: 'ms', scale: 0.001 }
      return { unit: 's', scale: 1 }
    }
    return { unit: '', scale: 1 }
  }

  /// a figure without the noise a division leaves (0.30000000000000004)
  const tidy = (n: number) => +n.toPrecision(12)
</script>

<script lang="ts">
  // The tunables, drawn from what the library says of each: nothing here knows any one of
  // them. Rows go straight into the settings form's grid, so their labels and fields line up
  // with the rows above. Each field is in the unit its default reads best in; what's saved is
  // in the tunable's own.
  import { tick } from 'svelte'
  import { Button } from '$lib/components/ui/button'
  import { Input } from '$lib/components/ui/input'
  import { Label } from '$lib/components/ui/label'
  import type { Settings } from './api'

  let {
    tuning = $bindable(),
    described,
  }: {
    tuning: Settings['tuning']
    described: Tunable[]
  } = $props()

  let shown = $state(false)
  let filter = $state('')
  let heading = $state<HTMLElement>()
  /// Opened, it grows downwards from the foot of the form, out of sight: the heading goes to
  /// the top so what was asked for is what's on screen.
  async function toggle() {
    shown = !shown
    if (!shown) return
    await tick()
    heading?.scrollIntoView({ block: 'start', behavior: 'smooth' })
  }

  const valueOf = (t: Tunable) => tuning[t.group]?.[t.name] ?? t.default
  const changed = (t: Tunable) => Math.abs(valueOf(t) - t.default) > 1e-9
  const changes = $derived(described.filter(changed).length)
  const matching = $derived.by(() => {
    const wanted = filter.trim().toLowerCase().split(/\s+/).filter(Boolean)
    const text = (t: Tunable) => `${GROUPS[t.group] ?? t.group} ${words(t.name)} ${t.group}.${t.name} ${t.about}`.toLowerCase()
    return described.filter((t) => wanted.every((word) => text(t).includes(word)))
  })
  /// in the library's order, a group's tunables together
  const groups = $derived.by(() => {
    // eslint-disable-next-line svelte/prefer-svelte-reactivity -- filled and spread here, before anything can watch it
    const groups = new Map<string, Tunable[]>()
    for (const t of matching) groups.set(t.group, [...(groups.get(t.group) ?? []), t])
    return [...groups]
  })

  function set(t: Tunable, value: number) {
    ;(tuning[t.group] ??= {})[t.name] = value
  }
  /// A field shows its tunable's figure, except while it's being typed in: a field emptied on
  /// the way to another figure would be filled again under the fingers, and "2." would lose
  /// its point before the 5 arrived.
  function shows(field: HTMLInputElement, figure: string) {
    if (document.activeElement !== field) field.value = figure
  }
  /// What's typed is kept as typed, out of range or not: `settle` is what brings it into
  /// range, once the field is left.
  function typed(t: Tunable, value: number) {
    if (!Number.isFinite(value)) return
    const own = value * shownIn(t).scale
    set(t, t.unit === 'secs' ? Math.round(own * 1000) / 1000 : Math.round(own))
  }
  function settle(t: Tunable, field: HTMLInputElement) {
    set(t, Math.min(t.max, Math.max(t.min, valueOf(t))))
    // written, as a field left empty or out of range may hold a figure that didn't change
    field.value = String(tidy(valueOf(t) / shownIn(t).scale))
  }
  function reset() {
    for (const t of described) set(t, t.default)
  }

  const figure = (t: Tunable, value: number) => {
    const { unit, scale } = shownIn(t)
    return `${tidy(value / scale).toLocaleString()}${unit ? ` ${unit}` : ''}`
  }
  const explained = (t: Tunable) =>
    `${t.about}\n\nDefault ${figure(t, t.default)}, from ${figure(t, t.min)} to ${figure(t, t.max)}. ${APPLIES[t.applies]}\ntuning.${t.group}.${t.name}`
</script>

<div bind:this={heading} class="col-span-2 mt-2 flex scroll-mt-1 flex-wrap items-center gap-x-3 gap-y-1">
  <span class="text-sm font-medium">Advanced</span>
  <span class="text-xs text-muted-foreground" data-testid="tuning-changes">
    {changes ? `${changes} changed from ${changes === 1 ? 'its default' : 'their defaults'}` : `${described.length} settings, all at their defaults`}
  </span>
  <Button variant="outline" size="sm" class="ml-auto" aria-expanded={shown} aria-controls="tuning" onclick={toggle}>
    {shown ? 'Hide' : 'Show'}
  </Button>
</div>

{#if shown}
  <p id="tuning" class="col-span-2 text-xs text-muted-foreground">
    How much memory, how many connections, how long to wait. The defaults suit a desktop on a home connection; point at a name for what it
    does and the range it takes.
  </p>
  <div class="col-span-2 flex gap-2">
    <Input type="search" bind:value={filter} placeholder="Filter, by name or by what it does" aria-label="filter the advanced settings" class="h-8" />
    <Button variant="outline" size="sm" disabled={!changes} onclick={reset}>Reset all</Button>
  </div>

  {#each groups as [group, tunables] (group)}
    <div class="col-span-2 mt-1 border-b pb-1 text-xs font-medium tracking-wide text-muted-foreground uppercase">{GROUPS[group] ?? words(group)}</div>
    {#each tunables as t (t.name)}
      {@const id = `tuning-${t.group}-${t.name}`}
      {@const { unit, scale } = shownIn(t)}
      <Label for={id} title={explained(t)}>{words(t.name)}</Label>
      <div class="flex min-h-8 flex-wrap items-center gap-x-3 gap-y-1">
        <Input
          {id}
          type="number"
          min={tidy(t.min / scale)}
          max={tidy(t.max / scale)}
          step={t.unit === 'count' ? 1 : 'any'}
          {@attach (field: HTMLInputElement) => shows(field, String(tidy(valueOf(t) / scale)))}
          oninput={(e) => typed(t, e.currentTarget.valueAsNumber)}
          onblur={(e) => settle(t, e.currentTarget)}
          class="h-8 w-28"
        />
        {#if unit}<span class="text-muted-foreground">{unit}</span>{/if}
        {#if LATER[t.applies]}<span class="text-xs text-muted-foreground">{LATER[t.applies]}</span>{/if}
        {#if changed(t)}
          <!-- the way back says where it leads: the default is the figure most worth knowing
               about a setting that's been moved off it -->
          <button
            type="button"
            class="cursor-pointer text-xs text-muted-foreground underline underline-offset-2 hover:text-foreground"
            onclick={() => set(t, t.default)}>Reset to {figure(t, t.default)}</button
          >
        {/if}
      </div>
    {/each}
  {:else}
    <p class="col-span-2 text-muted-foreground">Nothing matches.</p>
  {/each}
{/if}
