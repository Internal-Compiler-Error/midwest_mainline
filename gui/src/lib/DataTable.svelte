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
  // edge to resize the column (the arrow keys move it too), drag the header itself to put the
  // column somewhere else (Alt with the arrow keys does too). A table with a `name` keeps
  // its columns' order and widths from one run to the next. The figures are live; the order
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
    name,
    class: className = '',
  }: {
    /** what the table's layout is remembered under; without one it isn't */
    name?: string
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
  type Layout = { columns?: { key: string; width: number }[]; sortKey?: string | null; descending?: boolean }
  function remembered(): Layout {
    try {
      return (name && JSON.parse(localStorage.getItem(`table:${name}`) ?? 'null')) || {}
    } catch {
      return {}
    }
  }

  /// The columns as the user left them, in order and width. What was saved is only a
  /// preference: a column it doesn't know keeps its place, one that's gone is forgotten.
  function arranged(): Column<T>[] {
    const fresh = initial.map((c) => ({ ...c }))
    try {
      const saved = remembered().columns ?? []
      const place = new Map(saved.map((s, i) => [s.key, i]))
      for (const col of fresh) {
        const width = saved[place.get(col.key) ?? -1]?.width
        if (typeof width === 'number' && width >= MIN_WIDTH) col.width = width
      }
      // a stable sort: the unknown ones stay where the table has them, among the known
      return fresh.sort((a, b) => (place.get(a.key) ?? fresh.indexOf(a)) - (place.get(b.key) ?? fresh.indexOf(b)))
    } catch {
      return fresh
    }
  }
  let columns = $state(untrack(arranged))

  let sortKey = $state<string | null>(untrack(() => remembered().sortKey ?? null))
  let descending = $state(untrack(() => remembered().descending ?? true))

  $effect(() => {
    const layout = JSON.stringify({ columns: columns.map(({ key, width }) => ({ key, width })), sortKey, descending } satisfies Layout)
    if (!name) return
    try {
      localStorage.setItem(`table:${name}`, layout)
    } catch {
      // storage that's full or switched off costs the layout its memory, nothing else
    }
  })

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

  /// the room there is for the table
  let room = $state(0)
  let width = $derived(columns.reduce((sum, c) => sum + c.width, 0))
  /// The columns share whatever room is left over, each in proportion to its width, so the
  /// table always reaches the right edge; once they need more than there is, it scrolls.
  let stretch = $derived(width > 0 ? Math.max(1, room / width) : 1)

  function resize(e: PointerEvent, col: Column<T>) {
    e.preventDefault()
    e.stopPropagation()
    // preventDefault kept the focus where it was; the arrow keys should carry on from a drag
    ;(e.currentTarget as HTMLElement).focus()
    resizing = col.key
    const startX = e.clientX
    const startWidth = col.width
    const startStretch = stretch
    const index = columns.indexOf(col)
    const before = columns.slice(0, index).reduce((sum, c) => sum + c.width, 0)
    const others = width - startWidth
    const startEdge = (before + startWidth) * startStretch
    // The width that puts the column's edge under the pointer. While the columns are
    // stretched, widening one takes room from all the others, so the edge moves by less
    // than the width does: with the edge at x, room * (before + w) / (others + w) = x.
    const move = (m: PointerEvent) => {
      const dx = m.clientX - startX
      const x = startEdge + dx
      let w = x - before
      if (index === columns.length - 1) {
        // the last one's edge is the table's, which stays put while there's room to spare
        w = startWidth + dx / startStretch
      } else if (x < room) {
        const stretched = (x * others - room * before) / (room - x)
        if (others + stretched < room) w = stretched
      }
      col.width = Math.max(MIN_WIDTH, w)
    }
    const stop = () => {
      resizing = null
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', stop)
    }
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', stop)
  }

  /// A column on its way somewhere else: where it was, where it would land if let go now,
  /// how far it has been carried, and whether it has been let go and is settling there.
  let drag = $state<{ key: string; from: number; to: number; dx: number; settling: boolean; left: number; width: number } | null>(null)
  let moving = $derived(drag?.key ?? null)
  /// set while the click that ends a drag goes by, so that it doesn't sort
  let dropped = false
  /// how long a column takes to slide aside, or into place
  const GLIDE = window.matchMedia('(prefers-reduced-motion: reduce)').matches ? 0 : 240
  /// quick off the mark and long in the settling, which reads as weight rather than a snap
  const EASE = 'cubic-bezier(0.22, 1, 0.36, 1)'

  /// While a column is carried nothing in the table changes places: the carried column is
  /// drawn where the pointer has it and the ones it has passed are drawn a column's width
  /// aside, sliding there, so the table shows what letting go would leave. These are those
  /// offsets, as custom properties the cells' styles read (one write moves a whole column).
  let carried = $derived.by(() => {
    if (!drag) return ''
    const { key, from, to, dx, settling } = drag
    const gap = (columns[from]?.width ?? 0) * stretch
    const shifts = columns.map((c, i) => {
      const by = c.key === key ? dx : from < i && i <= to ? -gap : to <= i && i < from ? gap : 0
      return `--shift-${c.key}: ${by}px`
    })
    // the carried one keeps up with the pointer rather than gliding after it
    return [`--glide: ${GLIDE}ms`, ...shifts, ...(settling ? [] : [`--glide-${key}: 0s`])].join('; ')
  })
  const placed = (col: Column<T>) => `translate: var(--shift-${col.key}, 0px); transition: translate var(--glide-${col.key}, var(--glide, 0s)) ${EASE}`

  /// Moves the column `by` places, as far as there are places.
  function shift(col: Column<T>, by: number) {
    const from = columns.findIndex((c) => c.key === col.key)
    const to = Math.max(0, Math.min(columns.length - 1, from + by))
    if (to === from) return
    const [taken] = columns.splice(from, 1)
    columns.splice(to, 0, taken)
  }

  /// A header dragged sideways carries its column: it would land past every column whose
  /// middle the pointer has crossed. Letting go slides it into that place, and only then do
  /// the columns really change order.
  function grab(e: PointerEvent, col: Column<T>) {
    if (e.button !== 0 || drag) return
    const row = (e.currentTarget as HTMLElement).parentElement!
    const startX = e.clientX
    const from = columns.findIndex((c) => c.key === col.key)
    const widths = columns.map((c) => c.width * stretch)
    const starts = widths.map((_, i) => widths.slice(0, i).reduce((sum, w) => sum + w, 0))
    const end = starts[starts.length - 1] + widths[widths.length - 1]
    const move = (m: PointerEvent) => {
      if (!drag && Math.abs(m.clientX - startX) < 5) return
      const x = m.clientX - row.getBoundingClientRect().left
      const crossed = (i: number) => (i > from ? x > starts[i] + widths[i] / 2 : x < starts[i] + widths[i] / 2)
      const to = from + widths.filter((_, i) => i > from && crossed(i)).length - widths.filter((_, i) => i < from && crossed(i)).length
      // carried no further than the table's own edges
      const dx = Math.max(-starts[from], Math.min(end - starts[from] - widths[from], m.clientX - startX))
      // where the column lies within what's showing of a table scrolled sideways
      const left = starts[from] - (row.closest('[data-slot="table-container"]')?.scrollLeft ?? 0)
      drag = { key: col.key, from, to, dx, settling: false, left, width: widths[from] }
    }
    const stop = () => {
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', stop)
      if (!drag) return
      dropped = true
      setTimeout(() => (dropped = false))
      const { to } = drag
      const passed = widths.slice(Math.min(from, to) + (to > from ? 1 : 0), Math.max(from, to) + (to > from ? 1 : 0))
      drag = { ...drag, dx: Math.sign(to - from) * passed.reduce((sum, w) => sum + w, 0), settling: true }
      // The order changes as the offsets go, in one step: each column is then already
      // where it is drawn, and nothing is seen to move.
      setTimeout(() => {
        shift(col, to - from)
        drag = null
      }, GLIDE)
    }
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', stop)
  }

  function headerKey(e: KeyboardEvent, col: Column<T>) {
    if (!e.altKey || (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight')) return
    e.preventDefault()
    shift(col, e.key === 'ArrowLeft' ? -1 : 1)
    // the button went with its column; the focus should too
    const button = e.currentTarget as HTMLElement
    queueMicrotask(() => button.focus())
  }

  function nudge(e: KeyboardEvent, col: Column<T>) {
    const by = e.key === 'ArrowLeft' ? -1 : e.key === 'ArrowRight' ? 1 : 0
    if (!by) return
    e.preventDefault()
    col.width = Math.max(MIN_WIDTH, col.width + by * (e.shiftKey ? 40 : 10))
  }
</script>

<!-- fixed layout with explicit widths: values coming and going never shift the rest of the row -->
<div bind:clientWidth={room} class="relative" style={carried}>
  {#if drag}
    <!-- What makes the carried column one thing lifted off the table rather than a stack of
         lit cells: a frame around all of it that casts a shadow on its neighbours. It pops in
         when the column is picked up and fades as the column settles. -->
    <div
      class="pointer-events-none absolute inset-y-0 z-20 rounded-sm shadow-[0_0_0_1px_var(--ring),0_12px_32px_4px_rgb(0_0_0/0.55)] animate-in duration-150 fade-in zoom-in-95"
      style="left: {drag.left}px; width: {drag.width}px; translate: {drag.dx}px; opacity: {drag.settling ? 0 : 1};
        transition: translate {drag.settling ? GLIDE : 0}ms {EASE}, opacity {GLIDE}ms ease-in"
    ></div>
  {/if}
  <Table.Root class={['table-fixed', className]} style="width: {width * stretch}px">
    <Table.Header>
      <Table.Row>
        {#each columns as col (col.key)}
          <Table.Head
            class={['relative select-none', col.right && 'text-right', moving === col.key && 'z-10 cursor-grabbing bg-muted']}
            style="width: {col.width * stretch}px; {placed(col)}"
            title={col.title}
            aria-sort={sortKey !== col.key ? undefined : descending ? 'descending' : 'ascending'}
            onpointerdown={(e: PointerEvent) => grab(e, col)}
          >
            <!-- room on the right for the divider, so a right-aligned label doesn't sit under it -->
            <button
              type="button"
              class={['max-w-full truncate align-bottom', moving === null && 'cursor-pointer', col.right && 'pr-2']}
              onclick={() => dropped || sortBy(col)}
              onkeydown={(e) => headerKey(e, col)}
            >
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
    </Table.Row>
  </Table.Header>
  <Table.Body>
    {#each shown as row (rowKey(row))}
      <Table.Row class={onrow && 'cursor-pointer'} title={onrow && rowTitle} onclick={() => onrow?.(row)}>
        {#each columns as col (col.key)}
          <!-- the carried column is opaque and on top: it passes over the ones it crosses -->
          <Table.Cell class={[col.right && 'text-right tabular-nums', col.class, moving === col.key && 'relative z-10 bg-muted']} style={placed(col)}
            >{@render cell(row, col)}</Table.Cell
          >
        {/each}
      </Table.Row>
    {/each}
  </Table.Body>
</Table.Root>
</div>
