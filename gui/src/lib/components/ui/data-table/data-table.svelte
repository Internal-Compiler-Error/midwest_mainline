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
    /** not shown until it's asked for, in the menu of the headers */
    hidden?: boolean
    value: (row: T) => string | number | null
  }
</script>

<script lang="ts" generics="T">
  // A table of live rows: click a header to sort by it (again to flip, once more for no sort;
  // several can be sorted by at once, the leftmost deciding first), drag a header's right
  // edge to resize the column against the next one (the arrow keys move it too; with Shift
  // held the drag resizes the column alone), drag the header itself to put the
  // column somewhere else (Alt with the arrow keys does too), right-click the headers to
  // choose which columns show, or to have them all back as they came. A table with a `name` keeps its columns' order and
  // widths from one run to the next. The figures are live; the order is only re-sorted on
  // the shared slow beat (see clock.svelte.ts), so a sort by something that changes doesn't
  // reshuffle the rows under the pointer on every poll.
  import { tick, untrack, type Snippet } from 'svelte'
  import { flip, type FlipParams } from 'svelte/animate'
  import { cubicOut } from 'svelte/easing'
  import { fade } from 'svelte/transition'
  import * as ContextMenu from '$lib/components/ui/context-menu'
  import * as Table from '$lib/components/ui/table'
  import { clock } from '$lib/clock.svelte'

  let {
    rows,
    rowKey,
    columns: initial,
    cell,
    onrow,
    rowTitle,
    selected,
    many = false,
    actions,
    actionsWidth = 0,
    foot,
    menu,
    name,
    of,
    small = false,
    muted = false,
  }: {
    /** Whose rows these are, for a table that goes on to show another's (a torrent's peers,
     * then another torrent's): when it changes the rows are simply the new ones, in order
     * and from the top, where rows coming and going one at a time fade and glide. */
    of?: unknown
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
    /** The key of the row that's selected, for a table that has one: its rows are then
     * walked with the arrow keys, each step calling `onrow`. */
    selected?: string | null
    /** Whether several rows can be picked at once, for the row menu to be about all of them:
     * Ctrl (Cmd on a Mac) with a click adds a row or takes it out, Shift with a click takes
     * every row from the last one clicked to this, and Ctrl with A takes them all. */
    many?: boolean
    /** buttons at the end of each row, in a column of `actionsWidth` that is no column to
     * sort by, drag or hide */
    actions?: Snippet<[T]>
    /** something drawn along the foot of each row, across all its columns and under its
     * cells, which leave room for it */
    foot?: Snippet<[T]>
    actionsWidth?: number
    /** the items of the menu a right click on a row opens, for a table whose rows have one */
    menu?: Snippet<[T, T[]]>
    /** a size smaller, for a table that is one of several in a pane */
    small?: boolean
    /** for rows that say what was, not what is: of a torrent that has stopped */
    muted?: boolean
  } = $props()

  /// the narrowest a column is drawn, in pixels on screen
  const MIN_WIDTH = 40
  type Way = 'ascending' | 'descending'
  type Layout = {
    columns?: { key: string; width: number; hidden?: boolean }[]
    /** which way each sorted column goes, by key */
    sorts?: Record<string, Way>
    /** the one sorted column a layout kept before there could be several */
    sortKey?: string | null
    descending?: boolean
  }
  type Kept = Column<T> & { hidden?: boolean }
  function remembered(): Layout {
    try {
      return (name && JSON.parse(localStorage.getItem(`table:${name}`) ?? 'null')) || {}
    } catch {
      return {}
    }
  }

  /// The columns as the user left them: in order, width, and whether they show at all. What
  /// was saved is only a preference: a column it doesn't know keeps its place, one that's
  /// gone is forgotten.
  function arranged(): Kept[] {
    const fresh: Kept[] = initial.map((c) => ({ ...c }))
    try {
      const saved = remembered().columns ?? []
      const place = new Map(saved.map((s, i) => [s.key, i]))
      for (const col of fresh) {
        const was = saved[place.get(col.key) ?? -1]
        if (typeof was?.width === 'number' && was.width > 0) col.width = was.width
        col.hidden = was ? was.hidden === true : col.hidden === true
      }
      // a table of no columns is no use to anyone, whatever was saved
      if (fresh.every((c) => c.hidden)) for (const col of fresh) col.hidden = false
      // a stable sort: the unknown ones stay where the table has them, among the known
      return fresh.sort((a, b) => (place.get(a.key) ?? fresh.indexOf(a)) - (place.get(b.key) ?? fresh.indexOf(b)))
    } catch {
      return fresh
    }
  }
  /// every column the table has, in the user's order
  let every = $state(untrack(arranged))
  /// the ones that show
  let columns = $derived(every.filter((c) => !c.hidden))

  /// whether the columns are all showing, in the order and of the widths the table came with
  let asGiven = $derived(every.every((c, i) => !c.hidden === !initial[i]?.hidden && c.key === initial[i]?.key && c.width === initial[i].width))
  function restore() {
    every = initial.map((c) => ({ ...c }))
  }

  /// The columns sorted by, and which way each goes. Any number can be: the rows are put in
  /// the order of the leftmost, rows alike in that by the next one to its right, and so on,
  /// so the order of the columns is the order they count in, and moving a column changes it.
  /// One that's hidden doesn't count, and does again when it's back.
  let sorts = $state<Record<string, Way>>(
    untrack(() => {
      const was = remembered()
      if (was.sorts) return { ...was.sorts }
      return was.sortKey ? { [was.sortKey]: was.descending === false ? 'ascending' : 'descending' } : {}
    }),
  )

  $effect(() => {
    const layout = JSON.stringify({ columns: every.map(({ key, width, hidden }) => ({ key, width, hidden })), sorts } satisfies Layout)
    if (!name) return
    try {
      localStorage.setItem(`table:${name}`, layout)
    } catch {
      // storage that's full or switched off costs the layout its memory, nothing else
    }
  })

  function sortBy(col: Column<T>) {
    // numbers are more interesting from the top, names from A
    const first: Way = rows.some((row) => typeof col.value(row) === 'number') ? 'descending' : 'ascending'
    // a header's clicks go round: that way, the other way, then out of the sort again
    const now = sorts[col.key]
    if (!now) sorts[col.key] = first
    else if (now === first) sorts[col.key] = first === 'descending' ? 'ascending' : 'descending'
    else delete sorts[col.key]
  }

  /// row order by key, re-sorted on the beat or when the sort changes
  let order = $state<string[]>([])
  /// `of`, as something that changes only when it's another's: a prop is looked up anew
  /// whenever anything it's worked out from changes, which may be every poll
  let whose = $derived(of)
  $effect(() => {
    void clock.tick
    void whose
    // the columns that show, as they stand from the left
    const by = columns.filter((c) => sorts[c.key]).map((c) => ({ value: c.value, flip: sorts[c.key] === 'descending' ? -1 : 1 }))
    const current = untrack(() => rows)
    if (by.length === 0) {
      order = current.map(rowKey)
      return
    }
    const sorted = [...current].sort((a, b) => {
      for (const { value, flip } of by) {
        const x = value(a)
        const y = value(b)
        let way: number
        if (x === null || y === null) way = x === y ? 0 : x === null ? 1 : -1
        else way = flip * (typeof x === 'number' && typeof y === 'number' ? x - y : String(x).localeCompare(String(y)))
        if (way !== 0) return way
      }
      return 0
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

  /// A table draws only the rows in view, and a few either side: live rows are things to lay
  /// out and update at every poll, and in a table that doesn't fit most are out of sight. The
  /// rest are room kept above and below, a row's height each (the rows of a table are one
  /// height to within a pixel: see `typical`). There's no size a table has to be for this: one
  /// that fits has all its rows in view, and a row out of sight costs what one in sight does,
  /// its rates rolling and its line redrawn every second. With 79 peers sorted by a rate, all
  /// drawn, the page's thread was busy half the time and held frames for 150 ms; with the rows
  /// in view drawn, a tenth.
  const OVERSCAN = 12
  /// the rows drawn, as places in `shown`: from the first, up to and not including the second
  let span = $state<[number, number]>([0, 3 * OVERSCAN])
  let rowHeight = $state(33)
  let first = $derived(Math.min(span[0], Math.max(0, shown.length - 1)))
  let last = $derived(Math.min(span[1], shown.length))
  let drawnRows = $derived(shown.slice(first, last))
  /// the boxes that scroll or clip the table, found once
  let clips: HTMLElement[] | undefined
  /// What a row's height is, going by the rows drawn: the middle one of their heights, and not
  /// any one row's. A row's box takes in half of the line between it and the next row, so a
  /// row beside the room kept above or below, which has no line, is shorter than the rest: by
  /// half a pixel in Chrome, by up to a whole one in WebKit (the app's window on Linux and
  /// macOS), where rows only just put in are short for a moment too. Which rows those are
  /// depends on the height the table goes by; the middle height is the same whichever rows
  /// are drawn.
  function typical(): number | undefined {
    const heights = [...(body?.querySelectorAll('tr[data-key]') ?? [])].map((row) => row.getBoundingClientRect().height).sort((a, b) => a - b)
    return heights[heights.length >> 1]
  }
  /// Works out which rows are in view, from where the table's body is in what clips it. The
  /// rows changing and the page moving are what run it; nothing it reads here does. What it
  /// works out changes the layout it measures, so if its own result could run it again, only
  /// the two coming to agree would stop it.
  function look() {
    untrack(() => {
      if (!body) return
      const row = typical()
      if (row && Math.abs(row - rowHeight) > 0.5) rowHeight = row
      if (!clips) {
        clips = []
        for (let el = body.parentElement; el; el = el.parentElement) if (getComputedStyle(el).overflowY !== 'visible') clips.push(el)
      }
      let [top, bottom] = [0, window.innerHeight]
      for (const el of clips) {
        const box = el.getBoundingClientRect()
        ;[top, bottom] = [Math.max(top, box.top), Math.min(bottom, box.bottom)]
      }
      const start = body.getBoundingClientRect().top
      const count = shown.length
      // out of sight altogether (a tab not showing, a panel scrolled away): a few rows, to have
      // a height to go by
      let from = Math.floor((top - start) / rowHeight) - OVERSCAN
      let to = Math.ceil((bottom - start) / rowHeight) + OVERSCAN
      if (bottom <= top || to <= 0 || from >= count) [from, to] = [Math.max(0, Math.min(from, count - OVERSCAN)), Math.max(0, Math.min(from, count - OVERSCAN)) + OVERSCAN]
      from = Math.max(0, from)
      to = Math.min(count, Math.max(to, from + 1))
      if (span[0] === from && span[1] === to) return
      span = [from, to]
    })
  }
  $effect(() => {
    // the rows changing (a poll, a sort) is also when the table may have moved or grown
    void shown
    look()
  })
  $effect(() => {
    let due = 0
    const soon = () => (due ||= requestAnimationFrame(() => ((due = 0), look())))
    // scrolls don't bubble; caught on their way down, whichever box it is that scrolls
    window.addEventListener('scroll', soon, true)
    window.addEventListener('resize', soon)
    // and the boxes it's in changing size with nothing scrolled: a pane or the details
    // dragged taller, a tab it's in coming to show
    look()
    const sizes = new ResizeObserver(soon)
    for (const box of [body, ...(clips ?? [])]) if (box) sizes.observe(box)
    return () => {
      sizes.disconnect()
      cancelAnimationFrame(due)
      window.removeEventListener('scroll', soon, true)
      window.removeEventListener('resize', soon)
    }
  })

  /// set while the rows of another `of` come in, which is no time for a row to fade or glide
  let swapping = false
  /// Whether every row is drawn. In a table that's drawn in part rows come and go as it's
  /// scrolled and as a sort brings others into view, which are no events to mark, and a fade
  /// for each is the page laid out once a row.
  let whole = true
  // a variable and not something derived: it's read as rows leave, in the middle of the
  // update that takes them, and what's derived worked out there left the rows stale
  $effect.pre(() => {
    whole = first === 0 && last === shown.length
  })
  let shownOf = untrack(() => whose)
  $effect.pre(() => {
    if (whose === shownOf) return
    shownOf = whose
    swapping = true
    span = [0, 3 * OVERSCAN]
    void tick().then(() => requestAnimationFrame(() => (swapping = false)))
  })
  /// how long a row's move takes just now, of the `full` it would
  const paced = (full: number) => (!whole || swapping ? 0 : full)
  /// A row fading in or out, when it's to take any time at all: a fade reads the row's style
  /// to know where it starts from, and a table's worth of rows each read between being put
  /// in the page is the page laid out once a row.
  const appear = (node: HTMLElement, { duration }: { duration: number }) => (duration ? fade(node, { duration }) : { duration: 0 })

  let resizing = $state<string | null>(null)
  /// the row a right click was on, which is whose menu shows
  let menuKey = $state<string | null>(null)
  let menuRow = $derived(rows.find((row) => rowKey(row) === menuKey))

  /// The rows picked together (see `many`), by key. One row alone isn't a pick: that's the
  /// selected row, which is the owner's to say.
  let picked = $state<string[]>([])
  /// where a Shift click's stretch starts: the last row clicked without it
  let anchor: string | null = null
  // a row that's gone is no longer picked
  $effect(() => {
    const here = new Set(rows.map(rowKey))
    if (untrack(() => picked).some((key) => !here.has(key))) picked = untrack(() => picked).filter((key) => here.has(key))
  })
  /// the rows a menu opened on `row` is about: all the picked ones if it's among them
  const group = (row: T) => (picked.length > 1 && picked.includes(rowKey(row)) ? shown.filter((r) => picked.includes(rowKey(r))) : [row])

  function rowClick(e: MouseEvent, row: T) {
    const key = rowKey(row)
    if (many && (e.ctrlKey || e.metaKey)) {
      // the selected row is the first of a pick that starts from it
      const from = picked.length > 0 ? picked : selected ? [selected] : []
      picked = from.includes(key) ? from.filter((k) => k !== key) : [...from, key]
      anchor = key
      return
    }
    if (many && e.shiftKey) {
      const keys = shown.map(rowKey)
      const start = keys.indexOf(anchor ?? selected ?? key)
      const [from, to] = [Math.min(start < 0 ? keys.indexOf(key) : start, keys.indexOf(key)), Math.max(start, keys.indexOf(key))]
      picked = keys.slice(from, to + 1)
      return
    }
    picked = []
    anchor = key
    onrow?.(row)
  }

  /// the room there is for the table
  let room = $state(0)
  let width = $derived(columns.reduce((sum, c) => sum + c.width, 0))
  /// The columns share whatever room is left over, each in proportion to its width, so the
  /// table always reaches the right edge; once they need more than there is, it scrolls.
  let stretch = $derived(width > 0 ? Math.max(1, (room - actionsWidth) / width) : 1)
  /// When they need more than there is, the first column gives up the difference: it's the
  /// one that names the row, and a name cut short costs less than the figures after it
  /// being off the edge. Down to `SQUEEZED` and no further; only then does the table scroll.
  const SQUEEZED = 120
  let squeeze = $derived(room > 0 ? Math.max(0, width + actionsWidth - room) : 0)
  /// how wide a column is on screen
  function drawn(col: Column<T>): number {
    if (squeeze > 0 && col.key === columns[0]?.key) return Math.max(Math.min(col.width, SQUEEZED), col.width - squeeze)
    return col.width * stretch
  }
  /// and the table, with them all
  let drawnWidth = $derived(columns.reduce((sum, c) => sum + drawn(c), 0) + actionsWidth)

  /// the one row in the tab order: the selected one, or the first while none is
  let tabStop = $derived(shown.some((row) => rowKey(row) === selected) ? selected : shown[0] && rowKey(shown[0]))
  /// whether that row is among the ones drawn; while it's scrolled out of a long table, the
  /// first row that is drawn takes its place in the tab order, so Tab still reaches the table
  let tabStopDrawn = $derived(drawnRows.some((row) => rowKey(row) === tabStop))
  const STEPS: Record<string, (at: number) => number> = {
    ArrowDown: (at) => at + 1,
    ArrowUp: (at) => at - 1,
    Home: () => 0,
    End: () => shown.length - 1,
  }
  function rowKeydown(e: KeyboardEvent & { currentTarget: HTMLElement }, at: number) {
    // not for a key pressed in one of the row's own buttons
    if (selected === undefined || e.target !== e.currentTarget) return
    if (many && e.key === 'a' && (e.ctrlKey || e.metaKey)) {
      e.preventDefault()
      picked = shown.map(rowKey)
      return
    }
    if (many && e.key === 'Escape' && picked.length > 0) {
      picked = []
      return
    }
    if (e.key === 'Enter') return onrow?.(shown[at])
    const step = STEPS[e.key]
    if (!step) return
    e.preventDefault()
    const to = Math.max(0, Math.min(shown.length - 1, step(at)))
    // at either end there's nowhere to go, which isn't the same as asking for this row again
    if (to === at) return
    onrow?.(shown[to])
    // a row out of view isn't drawn until it's asked for
    if (to < first || to >= last) span = [Math.max(0, to - OVERSCAN), Math.min(shown.length, to + OVERSCAN)]
    const key = rowKey(shown[to])
    void tick().then(() => [...(body?.rows ?? [])].find((row) => row.dataset.key === key)?.focus())
  }

  /// Moves the edge between `col` and the column after it by `by`, from where the two
  /// widths `start` had it. What one gains the other gives up, so that edge is the only
  /// thing in the table that moves: every other column, and the table's own edge, stay
  /// where they are. The last column has nobody to take from and just changes width.
  function widen(col: Column<T>, by: number, start: readonly [number, number] = [col.width, columns[columns.indexOf(col) + 1]?.width ?? 0]) {
    const next = columns[columns.indexOf(col) + 1]
    // a width is what the column asks for, and it's drawn `stretch` times that
    const least = MIN_WIDTH / stretch
    if (!next) {
      col.width = Math.max(least, start[0] + by)
      return
    }
    const both = start[0] + start[1]
    col.width = Math.max(Math.min(least, both / 2), Math.min(both - least, start[0] + by))
    next.width = both - col.width
  }

  function resize(e: PointerEvent, col: Column<T>) {
    e.preventDefault()
    e.stopPropagation()
    // preventDefault kept the focus where it was; the arrow keys should carry on from a drag
    ;(e.currentTarget as HTMLElement).focus()
    resizing = col.key
    const startX = e.clientX
    const startStretch = stretch
    const index = columns.indexOf(col)
    const next = columns[index + 1]
    const start = [col.width, next?.width ?? 0] as const
    // With Shift held the drag changes this column's width alone, and the others keep what
    // they ask for. In a table stretched to fill its room that isn't the same as keeping
    // their places: widening one takes room from all the others in proportion, so every
    // edge drifts a little and the dragged one moves by less than the width does. The width
    // that still puts the edge under the pointer, at x, comes from
    // fill * (before + w) / (others + w) = x.
    const fill = room - actionsWidth
    const before = columns.slice(0, index).reduce((sum, c) => sum + c.width, 0)
    const others = width - start[0]
    const edge = (before + start[0]) * startStretch
    const alone = (dx: number) => {
      const x = edge + dx
      let w = x - before
      if (!next) {
        // the last one's edge is the table's, which stays put while there's room to spare
        w = start[0] + dx / startStretch
      } else if (x < fill) {
        const stretched = (x * others - fill * before) / (fill - x)
        if (others + stretched < fill) w = stretched
      }
      return Math.max(MIN_WIDTH / startStretch, w)
    }
    // the widths are what the columns ask for; on screen each is `stretch` times that
    const move = (m: PointerEvent) => {
      const dx = m.clientX - startX
      if (!m.shiftKey) return widen(col, dx / startStretch, start)
      // from the widths the drag began with, whichever way it has been going so far
      if (next) next.width = start[1]
      col.width = alone(dx)
    }
    const stop = () => {
      resizing = null
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', stop)
    }
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', stop)
  }

  /// A column on its way somewhere else: where it was, and where it would land if let go now.
  let drag = $state<{ key: string; from: number; to: number } | null>(null)
  let moving = $derived(drag?.key ?? null)
  /// set while the click that ends a drag goes by, so that it doesn't sort
  let dropped = false
  /// how long a column takes to slide aside, or into place
  const GLIDE = window.matchMedia('(prefers-reduced-motion: reduce)').matches ? 0 : 380
  /// quick off the mark and long in the settling, which reads as weight rather than a snap
  const EASE = 'cubic-bezier(0.22, 1, 0.36, 1)'
  /// A cell's own width, which in the table it doesn't need (the headers set the columns').
  /// A row on its way out is taken out of the table's layout to fade where it was, and its
  /// cells have only this to keep them in their columns.
  const sized = (px: number) => `width: ${px}px; min-width: ${px}px; max-width: ${px}px`
  /// how long a row takes to appear, and the rows around it to make room
  const ROW_GLIDE = GLIDE && 320

  let body = $state<HTMLTableSectionElement | null>(null)
  /// where the table's body was when its rows were last measured for a glide
  let bodyWas: DOMRect | undefined
  $effect.pre(() => {
    void shown
    bodyWas = body?.getBoundingClientRect()
  })
  /// A row glides to its new place among the rows, and only that: Svelte measures every row
  /// on the page whenever the list changes, so a table that is itself on the move (the
  /// details rising, a panel scrolled) would have every row seem to have moved, on every
  /// poll. What the body moved by is taken off, and a row that kept its place stays put.
  function glide(node: HTMLElement, { from, to }: { from: DOMRect; to: DOMRect }, params: FlipParams) {
    if (!params.duration) return { duration: 0 }
    const now = body?.getBoundingClientRect()
    const dx = from.left - to.left - ((bodyWas?.left ?? 0) - (now?.left ?? 0))
    const dy = from.top - to.top - ((bodyWas?.top ?? 0) - (now?.top ?? 0))
    if (Math.abs(dx) < 0.5 && Math.abs(dy) < 0.5) return { duration: 0 }
    return flip(node, { from: new DOMRect(to.x + dx, to.y + dy, to.width, to.height), to }, params)
  }

  /// How far the carried column lies from where it would land.
  function landing(from: number, to: number, widths: number[]): number {
    const passed = to > from ? widths.slice(from + 1, to + 1) : widths.slice(to, from)
    return Math.sign(to - from) * passed.reduce((sum, w) => sum + w, 0)
  }

  /// While a column is carried nothing in the table changes places. A copy of it is in the
  /// user's hand (see `lift`); in the table every column is drawn where letting go would
  /// leave it, sliding there: the ones passed a column's width aside, and the carried one,
  /// faint, in the gap they leave. These are those offsets, as custom properties the cells'
  /// styles read (one write moves a whole column).
  let carried = $derived.by(() => {
    if (!drag) return ''
    const { key, from, to } = drag
    const widths = columns.map((c) => drawn(c))
    const shifts = columns.map((c, i) => {
      const by = c.key === key ? landing(from, to, widths) : from < i && i <= to ? -widths[from] : to <= i && i < from ? widths[from] : 0
      return `--shift-${c.key}: ${by}px`
    })
    return [`--glide: ${GLIDE}ms`, ...shifts].join('; ')
  })

  /// A copy of column `index` as it shows on screen, lifted off the page: a table of that
  /// one column, fixed over the real one, that can be carried anywhere in the window (the
  /// real cells can't leave the panel that scrolls them). Only the rows in view are copied.
  function lift(table: HTMLTableElement, index: number): HTMLElement {
    let [top, bottom] = [0, window.innerHeight]
    for (let el = table.parentElement; el; el = el.parentElement) {
      if (getComputedStyle(el).overflowY === 'visible') continue
      const box = el.getBoundingClientRect()
      ;[top, bottom] = [Math.max(top, box.top), Math.min(bottom, box.bottom)]
    }
    const copy = table.cloneNode(false) as HTMLTableElement
    let first: DOMRect | undefined
    for (const section of [table.tHead, ...table.tBodies]) {
      if (!section) continue
      const part = copy.appendChild(section.cloneNode(false))
      for (const row of section.rows) {
        if ('spacer' in row.dataset) continue
        const cell = row.cells[index]
        const box = cell.getBoundingClientRect()
        if (box.bottom <= top || box.top >= bottom) continue
        first ??= box
        const line = part.appendChild(row.cloneNode(false)) as HTMLElement
        line.style.height = `${box.height}px`
        const held = line.appendChild(cell.cloneNode(true)) as HTMLElement
        held.style.cssText = `width: ${box.width}px`
      }
    }
    copy.style.cssText = `width: ${first?.width ?? 0}px`
    const lifted = document.createElement('div')
    lifted.dataset.carried = ''
    lifted.className =
      'pointer-events-none fixed z-50 overflow-hidden rounded-md bg-muted text-foreground shadow-[0_0_0_1px_var(--ring),0_18px_40px_6px_rgb(0_0_0/0.6)]'
    lifted.style.cssText = `left: ${first?.left ?? 0}px; top: ${first?.top ?? 0}px; transition: scale 160ms ${EASE}`
    lifted.appendChild(copy)
    return document.body.appendChild(lifted)
  }
  const placed = (col: Column<T>) => `translate: var(--shift-${col.key}, 0px); transition: translate var(--glide-${col.key}, var(--glide, 0s)) ${EASE}`

  /// Moves the column `by` places, as far as there are places.
  function shift(col: Column<T>, by: number) {
    const from = columns.findIndex((c) => c.key === col.key)
    const to = Math.max(0, Math.min(columns.length - 1, from + by))
    if (to === from) return
    // among all the columns, hidden ones too, it goes to the far side of the one it lands on
    const onto = columns[to]
    const [taken] = every.splice(every.indexOf(columns[from]), 1)
    every.splice(every.indexOf(onto) + (to > from ? 1 : 0), 0, taken)
  }

  /// A header dragged carries its column, anywhere in the window: only how far sideways
  /// the pointer is decides where it would land, which is past every column whose middle
  /// the pointer has crossed. Letting go flies the copy in hand to that place, and only
  /// then do the columns really change order.
  function grab(e: PointerEvent, col: Column<T>) {
    if (e.button !== 0 || drag) return
    const row = (e.currentTarget as HTMLElement).parentElement!
    const [startX, startY] = [e.clientX, e.clientY]
    const from = columns.findIndex((c) => c.key === col.key)
    const widths = columns.map((c) => drawn(c))
    const starts = widths.map((_, i) => widths.slice(0, i).reduce((sum, w) => sum + w, 0))
    let lifted: HTMLElement | undefined
    // a press that turns into a drag mustn't sweep up the page's text on its way
    const page = document.body.style
    const before = { userSelect: page.userSelect, webkitUserSelect: page.webkitUserSelect, cursor: page.cursor }
    page.userSelect = page.webkitUserSelect = 'none'
    const move = (m: PointerEvent) => {
      if (!lifted) {
        if (Math.hypot(m.clientX - startX, m.clientY - startY) < 5) return
        getSelection()?.removeAllRanges()
        page.cursor = 'grabbing'
        lifted = lift(row.closest('table')!, from)
        // a frame later, so that growing from its place in the table is seen
        requestAnimationFrame(() => lifted && (lifted.style.scale = '1.04'))
      }
      lifted.style.translate = `${m.clientX - startX}px ${m.clientY - startY}px`
      const x = m.clientX - row.getBoundingClientRect().left
      const crossed = (i: number) => (i > from ? x > starts[i] + widths[i] / 2 : x < starts[i] + widths[i] / 2)
      const to = from + widths.filter((_, i) => i > from && crossed(i)).length - widths.filter((_, i) => i < from && crossed(i)).length
      if (drag?.to !== to) drag = { key: col.key, from, to }
    }
    const stop = () => {
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', stop)
      window.removeEventListener('pointercancel', stop)
      Object.assign(page, before)
      if (!drag || !lifted) return
      dropped = true
      setTimeout(() => (dropped = false))
      const { to } = drag
      const copy = lifted
      copy.style.transition = `translate ${GLIDE}ms ${EASE}, scale ${GLIDE}ms ${EASE}`
      copy.style.translate = `${landing(from, to, widths)}px 0px`
      copy.style.scale = '1'
      // The order changes as the offsets and the copy go, in one step: each column is then
      // already where it is drawn, and nothing is seen to move.
      setTimeout(() => {
        shift(col, to - from)
        drag = null
        copy.remove()
      }, GLIDE)
    }
    window.addEventListener('pointercancel', stop)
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
    widen(col, by * (e.shiftKey ? 40 : 10))
  }
</script>

<!-- the rows, which a table with a menu for them wraps in that menu's trigger -->
{#snippet lines(props: Record<string, unknown>)}
<Table.Body {...props} bind:ref={body}>
  {#if first > 0}{@render spacer(first)}{/if}
  {#each drawnRows as row, i (rowKey(row))}
    {@const at = first + i}
    <!-- A row that turns up fades in and one that goes fades out, and the rows around
         them glide to where that leaves them, as they do when the order changes: a
         swarm's peers come and go all the time, and a table that jumps at each is hard
         to read. A plain `tr`, which is what a transition can be put on. -->
    <!-- Only in a table drawn whole (`whole`). -->
    <tr
      data-slot="table-row"
      data-key={rowKey(row)}
      class={['border-b transition-colors hover:bg-muted/50 data-[state=selected]:bg-muted', onrow && 'cursor-pointer']}
      animate:glide={{ duration: paced(ROW_GLIDE), easing: cubicOut }}
      in:appear={{ duration: paced(ROW_GLIDE) }}
      out:appear={{ duration: paced(ROW_GLIDE * 0.6) }}
      title={onrow && rowTitle}
      data-state={(picked.length > 1 ? picked.includes(rowKey(row)) : selected !== undefined && rowKey(row) === selected) ? 'selected' : undefined}
      aria-selected={many ? picked.includes(rowKey(row)) || (picked.length === 0 && rowKey(row) === selected) : undefined}
      tabindex={selected === undefined ? undefined : rowKey(row) === tabStop || (i === 0 && !tabStopDrawn) ? 0 : -1}
      onclick={(e: MouseEvent) => rowClick(e, row)}
      onmousedown={(e: MouseEvent) => {
        // a click that picks rows mustn't sweep up their text on its way
        if (many && (e.shiftKey || e.ctrlKey || e.metaKey)) e.preventDefault()
      }}
      oncontextmenu={() => (menuKey = rowKey(row))}
      onkeydown={(e: KeyboardEvent & { currentTarget: HTMLElement }) => rowKeydown(e, at)}
    >
      {#each columns as col (col.key)}
        <!-- a carried column's own cells go faint: they mark where it would land -->
        <Table.Cell
          class={[col.right && 'text-right tabular-nums', col.class, moving === col.key && 'bg-muted/60 text-foreground/30']}
          style="{sized(drawn(col))}; {placed(col)}">{@render cell(row, col)}</Table.Cell
        >
      {/each}
      {#if actions}<Table.Cell data-actions class="w-(--actions) max-w-(--actions) min-w-(--actions) pr-1 text-right whitespace-nowrap" style="--actions: {actionsWidth}px">{@render actions(row)}</Table.Cell>{/if}
      {#if foot}
        <!-- A cell of no width at the row's end, for the sake of what's placed against it: as
             wide as the table and reaching back over the row. Anything put on the row itself,
             however it's positioned, a browser lays out as a cell among the others. -->
        <td class="relative w-0 max-w-0 min-w-0 p-0">
          <div class="pointer-events-none absolute right-0 bottom-0 w-(--w)" style:--w="{drawnWidth}px">{@render foot(row)}</div>
        </td>
      {/if}
    </tr>
  {/each}
  {#if last < shown.length}{@render spacer(shown.length - last)}{/if}
</Table.Body>
{/snippet}

<!-- The room of `count` rows that aren't drawn. Never what the browser holds still while
     the page changes around it (scroll anchoring): scrolled to, it's about to be replaced by
     rows, and a browser keeping it in view would chase it to the end of the table. -->
{#snippet spacer(count: number)}
<tr data-spacer aria-hidden="true" class="h-(--h) border-0! [overflow-anchor:none]" style:--h="{count * rowHeight}px"><td colspan={columns.length + (actions ? 1 : 0) + (foot ? 1 : 0)} class="p-0"></td></tr>
{/snippet}

<!-- The room there is, measured on something of no height: the table's own box grows and
     shrinks by a scrollbar's height as the table comes to fit or not, and a box that changes
     size because of what its own measurement set off is a loop to the browser. -->
<div bind:clientWidth={room} class="h-0"></div>
<!-- fixed layout with explicit widths: values coming and going never shift the rest of the row -->
<!-- Room under the last row, in the box that scrolls the table sideways: where scrollbars are
     drawn over the page, that one lies along the foot of the box, and was over the last row. -->
<!-- eslint-disable-next-line shadcn/no-inline-styles -- custom properties only: how far each column is shifted -->
<div style={carried} class="[&_[data-slot=table-container]]:pb-3">
  <ContextMenu.Root>
    <Table.Root class={['w-(--w) table-fixed', small && 'text-xs', muted && 'text-muted-foreground', foot && '[&_tbody_td]:pb-5']} style="--w: {drawnWidth}px">
      <!-- a right click on the headers offers the columns back as they came -->
      <ContextMenu.Trigger>
        {#snippet child({ props })}
          <Table.Header {...props}>
            <Table.Row>
              {#each columns as col (col.key)}
                <Table.Head
                  class={['relative w-(--w) select-none', col.right && 'text-right', moving === col.key && 'bg-muted/60 *:opacity-30']}
                  style="--w: {drawn(col)}px; {placed(col)}"
                  title={col.title}
                  aria-sort={sorts[col.key]}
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
                    {#if sorts[col.key]}<span class="text-muted-foreground">{sorts[col.key] === 'descending' ? '▼' : '▲'}</span>{/if}
                  </button>
                  <!-- a visible divider, wider than it looks so it's easy to grab; the arrow keys
                       move it too. A focusable separator is a widget (ARIA's window splitter),
                       which Svelte's checks don't know -->
                  <!-- svelte-ignore a11y_no_noninteractive_tabindex, a11y_no_noninteractive_element_interactions -->
                  <span
                    role="separator"
                    aria-orientation="vertical"
                    aria-label="{col.label} column width"
                    aria-valuenow={col.width}
                    aria-valuemin={MIN_WIDTH / stretch}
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
              {#if actions}<Table.Head class="w-(--w)" style="--w: {actionsWidth}px" aria-hidden="true"></Table.Head>{/if}
              {#if foot}<th class="w-0 p-0" aria-hidden="true"></th>{/if}
            </Table.Row>
          </Table.Header>
        {/snippet}
      </ContextMenu.Trigger>
      {#if menu}
        <!-- a menu of its own, inside the headers': which opens is a matter of what was clicked -->
        <ContextMenu.Root>
          <ContextMenu.Trigger>
            {#snippet child({ props })}
              {@render lines(props)}
            {/snippet}
          </ContextMenu.Trigger>
          <ContextMenu.Content class="w-max">
            {#if menuRow}{@render menu(menuRow, group(menuRow))}{/if}
          </ContextMenu.Content>
        </ContextMenu.Root>
      {:else}
        {@render lines({})}
      {/if}
    </Table.Root>
    <ContextMenu.Content>
      <!-- in the order the table came with, so a column is found where it was last time
           however the table has been arranged since; the last one showing can't be hidden -->
      {#each initial as { key, label } (key)}
        {@const col = every.find((c) => c.key === key)}
        {#if col}
          <ContextMenu.CheckboxItem
            checked={!col.hidden}
            disabled={!col.hidden && columns.length === 1}
            onCheckedChange={(show) => (col.hidden = !show)}>{label}</ContextMenu.CheckboxItem
          >
        {/if}
      {/each}
      <ContextMenu.Separator />
      <!-- a moment later: done at once it disables this item under the click, and a click on
           a disabled item doesn't close the menu -->
      <ContextMenu.Item disabled={asGiven} onclick={() => setTimeout(restore)}>Reset columns</ContextMenu.Item>
    </ContextMenu.Content>
  </ContextMenu.Root>
</div>
