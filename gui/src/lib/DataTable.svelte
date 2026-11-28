<script lang="ts" module>
  /** One column of a `DataTable`. `value` is what the column sorts by, and what `cell`
   * usually shows; `null` is "nothing known", which sorts after everything either way. */
  export type Column<T> = {
    key: string
    label: string
    /** in pixels, to start with; the user drags it from there */
    width: number
    right?: boolean
    /** the header's tooltip */
    title?: string
    /** classes for the column's cells */
    class?: string
    value: (row: T) => string | number | null
  }
</script>

<script lang="ts" generics="T">
  // A table of live rows: click a header to sort by it (again to flip), drag a header's right
  // edge to resize the column (the arrow keys move it too). The figures are live; the order
  // is only re-sorted on the shared slow beat (see clock.svelte.ts), so a sort by something
  // that changes doesn't reshuffle the rows under the pointer on every poll.
  import { untrack, type Snippet } from 'svelte'
  import * as Table from '$lib/components/ui/table'
  import { clock } from './clock.svelte'

  let {
    rows,
    rowKey,
    columns: initial,
    cell,
    onrow,
    rowTitle,
    class: className = '',
  }: {
    rows: T[]
    rowKey: (row: T) => string
    columns: Column<T>[]
    /** what goes in a cell; the column's alignment and classes are already on it */
    cell: Snippet<[T, Column<T>]>
    onrow?: (row: T) => void
    /** the tooltip of a row that can be clicked */
    rowTitle?: string
    class?: string
  } = $props()

  const MIN_WIDTH = 40
  /// the columns with the widths the user has dragged them to
  let columns = $state(untrack(() => initial.map((c) => ({ ...c }))))

  let sortKey = $state<string | null>(null)
  let descending = $state(true)

  function sortBy(col: Column<T>) {
    if (sortKey === col.key) {
      descending = !descending
    } else {
      sortKey = col.key
      // numbers are more interesting from the top, names from A
      descending = rows.some((row) => typeof col.value(row) === 'number')
    }
  }

  /// row order by key, re-sorted on the beat or when the sort changes
  let order = $state<string[]>([])
  $effect(() => {
    clock.tick
    const col = columns.find((c) => c.key === sortKey)
    const current = untrack(() => rows)
    if (!col) {
      order = current.map(rowKey)
      return
    }
    const flip = descending ? -1 : 1
    const sorted = [...current].sort((a, b) => {
      const x = col.value(a)
      const y = col.value(b)
      if (x === null || y === null) return x === y ? 0 : x === null ? 1 : -1
      return flip * (typeof x === 'number' && typeof y === 'number' ? x - y : String(x).localeCompare(String(y)))
    })
    order = sorted.map(rowKey)
  })

  /// live rows in the beat's order; ones that turned up since go at the end until the next
  let shown = $derived.by(() => {
    const byKey = new Map(rows.map((row) => [rowKey(row), row]))
    const placed: T[] = []
    for (const key of order) {
      const row = byKey.get(key)
      if (row !== undefined) placed.push(row)
    }
    const placedKeys = new Set(order)
    return [...placed, ...rows.filter((row) => !placedKeys.has(rowKey(row)))]
  })

  let resizing = $state<string | null>(null)

  function resize(e: PointerEvent, col: Column<T>) {
    e.preventDefault()
    e.stopPropagation()
    // preventDefault kept the focus where it was; the arrow keys should carry on from a drag
    ;(e.currentTarget as HTMLElement).focus()
    resizing = col.key
    const startX = e.clientX
    const startWidth = col.width
    const move = (m: PointerEvent) => (col.width = Math.max(MIN_WIDTH, startWidth + m.clientX - startX))
    const stop = () => {
      resizing = null
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', stop)
    }
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', stop)
  }

  function nudge(e: KeyboardEvent, col: Column<T>) {
    const by = e.key === 'ArrowLeft' ? -1 : e.key === 'ArrowRight' ? 1 : 0
    if (!by) return
    e.preventDefault()
    col.width = Math.max(MIN_WIDTH, col.width + by * (e.shiftKey ? 40 : 10))
  }

  let width = $derived(columns.reduce((sum, c) => sum + c.width, 0))
</script>

<!-- fixed layout with explicit widths: the columns are exactly as wide as set, and values
     coming and going never shift the rest of the row -->
<Table.Root class={['table-fixed', className]} style="width: {width}px; min-width: 100%">
  <Table.Header>
    <Table.Row>
      {#each columns as col (col.key)}
        <Table.Head
          class={['relative select-none', col.right && 'text-right']}
          style="width: {col.width}px"
          title={col.title}
          aria-sort={sortKey !== col.key ? undefined : descending ? 'descending' : 'ascending'}
        >
          <!-- room on the right for the divider, so a right-aligned label doesn't sit under it -->
          <button type="button" class={['max-w-full cursor-pointer truncate align-bottom', col.right && 'pr-2']} onclick={() => sortBy(col)}>
            {col.label}
            {#if sortKey === col.key}<span class="text-muted-foreground">{descending ? '▼' : '▲'}</span>{/if}
          </button>
          <!-- a visible divider, wider than it looks so it's easy to grab; the arrow keys move
               it too. A focusable separator is a widget (ARIA's window splitter), which
               Svelte's checks don't know -->
          <!-- svelte-ignore a11y_no_noninteractive_tabindex, a11y_no_noninteractive_element_interactions -->
          <span
            role="separator"
            aria-orientation="vertical"
            aria-label="{col.label} column width"
            aria-valuenow={col.width}
            aria-valuemin={MIN_WIDTH}
            tabindex={0}
            class={[
              'absolute top-1 right-0 bottom-1 w-2 cursor-col-resize border-r-2 outline-none hover:border-primary focus-visible:border-primary',
              resizing === col.key ? 'border-primary' : 'border-border',
            ]}
            onpointerdown={(e) => resize(e, col)}
            onkeydown={(e) => nudge(e, col)}
          ></span>
        </Table.Head>
      {/each}
      <!-- takes whatever room the columns leave, so each stays as wide as it was dragged to
           and its edge follows the pointer -->
      <Table.Head aria-hidden="true" class="p-0"></Table.Head>
    </Table.Row>
  </Table.Header>
  <Table.Body>
    {#each shown as row (rowKey(row))}
      <Table.Row class={onrow && 'cursor-pointer'} title={onrow && rowTitle} onclick={() => onrow?.(row)}>
        {#each columns as col (col.key)}
          <Table.Cell class={[col.right && 'text-right tabular-nums', col.class]}>{@render cell(row, col)}</Table.Cell>
        {/each}
        <Table.Cell aria-hidden="true" class="p-0"></Table.Cell>
      </Table.Row>
    {/each}
  </Table.Body>
</Table.Root>
