<script lang="ts" module>
  /** What the chips leave of the list: one state, one category and one tag at most, each
   * null for any. A category of `NONE` is the torrents in no category. */
  export type Picked = { state: string | null; category: string | null; tag: string | null }
  export const NONE = ''
  export const nothingPicked = (): Picked => ({ state: null, category: null, tag: null })
</script>

<script lang="ts">
  // The ways to narrow the list with one click: what the torrents are doing, their
  // categories and their tags, each as a row of chips with how many torrents it has. A click
  // on a chip leaves those torrents; a click on it again, all of them. The chips are the
  // states, categories and tags there are, so the rows are as long as the user's own sorting.
  import type { Category, TorrentSummary } from './api'
  import { stateOf } from './TorrentList.svelte'

  let {
    torrents,
    categories,
    picked = $bindable(),
  }: {
    torrents: TorrentSummary[]
    /** the categories there are besides the ones the torrents have: one can be empty */
    categories: Category[]
    picked: Picked
  } = $props()

  type Chip = { value: string; label: string; count: number }

  function counted(values: string[]): Map<string, number> {
    // eslint-disable-next-line svelte/prefer-svelte-reactivity -- filled and handed back here, before anything can watch it
    const counts = new Map<string, number>()
    for (const value of values) counts.set(value, (counts.get(value) ?? 0) + 1)
    return counts
  }
  const byName = (a: Chip, b: Chip) => a.label.localeCompare(b.label)
  /// a chip that's picked stays while it is, with nothing in it: it's how it's let go
  function chips(counts: Map<string, number>, always: string[], held: string | null): Chip[] {
    const values = new Set([...counts.keys(), ...always, ...(held === null ? [] : [held])])
    return [...values].map((value) => ({ value, label: value, count: counts.get(value) ?? 0 }))
  }

  let states = $derived(chips(counted(torrents.map(stateOf)), [], picked.state).sort(byName))
  let named = $derived.by(() => {
    const counts = counted(torrents.flatMap((t) => (t.category === null ? [] : [t.category])))
    const held = picked.category === NONE ? null : picked.category
    return chips(counts, categories.map((c) => c.name), held).sort(byName)
  })
  let uncategorised = $derived(torrents.filter((t) => t.category === null).length)
  let tags = $derived(chips(counted(torrents.flatMap((t) => t.tags)), [], picked.tag).sort(byName))

  const toggle = (key: keyof Picked, value: string) => (picked[key] = picked[key] === value ? null : value)
</script>

{#snippet chip(key: keyof Picked, c: Chip)}
  <button
    type="button"
    aria-pressed={picked[key] === c.value}
    title={c.label}
    class="inline-flex h-6 max-w-48 items-center gap-1.5 rounded-full border px-2 text-xs outline-none hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring aria-pressed:border-primary aria-pressed:bg-primary aria-pressed:text-primary-foreground"
    onclick={() => toggle(key, c.value)}
  >
    <span class="truncate">{c.label}</span>
    <span class="tabular-nums opacity-70">{c.count}</span>
  </button>
{/snippet}

{#snippet group(label: string, key: keyof Picked, of: Chip[])}
  <div role="group" aria-label={label} class="flex min-w-0 flex-wrap items-center gap-1">
    <span class="mr-0.5 text-xs text-muted-foreground">{label}</span>
    {#each of as c (c.value)}{@render chip(key, c)}{/each}
  </div>
{/snippet}

<div class="flex min-w-0 flex-wrap items-center gap-x-4 gap-y-1.5">
  {@render group('State', 'state', states)}
  {#if named.length > 0}
    {@render group('Category', 'category', [...named, { value: NONE, label: 'None', count: uncategorised }])}
  {/if}
  {#if tags.length > 0}
    {@render group('Tag', 'tag', tags)}
  {/if}
</div>
