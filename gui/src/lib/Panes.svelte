<script lang="ts" module>
  /** One pane of a `Panes` stack. */
  export type Pane = {
    key: string
    /** for a screen reader, and for the handles' names */
    label: string
    /** in pixels, the most it takes to start with (see `boxed`); the user drags it from there */
    height: number
  }
</script>

<script lang="ts">
  // A stack of panes, each a heading over a box that scrolls. A pane's bottom edge drags to
  // give it more or less of the window (the arrow keys move it too), and its heading drags to
  // put the whole pane somewhere else in the stack (Alt with the arrow keys does too), the
  // way a table's column goes: a copy is lifted off the page and follows the pointer while
  // the others slide aside to show where letting go would leave it. The order and the heights
  // are remembered under `name`. A pane can be put away by the button on its heading. Bringing
  // one back, and putting everything as it came, is for a menu the stack's owner draws where
  // it has room for one (the stack keeps every pixel it's given for its panes): `sections`,
  // `show`, `untouched` and `reset` are what that menu needs.
  import GripVertical from '@lucide/svelte/icons/grip-vertical'
  import X from '@lucide/svelte/icons/x'
  import { untrack, type Snippet } from 'svelte'
  import { Button } from '$lib/components/ui/button'

  let {
    name,
    panes: given,
    heading,
    body,
  }: {
    name: string
    /** the panes there are now, in the order they come when nothing else is remembered */
    panes: Pane[]
    /** what a pane's heading says; it's the handle the pane is carried by */
    heading: Snippet<[string]>
    body: Snippet<[string]>
  } = $props()

  const MIN_HEIGHT = 56
  /// how long a pane takes to slide aside, or into place
  const GLIDE = window.matchMedia('(prefers-reduced-motion: reduce)').matches ? 0 : 380
  const EASE = 'cubic-bezier(0.22, 1, 0.36, 1)'

  type Layout = { order?: string[]; heights?: Record<string, number>; hidden?: string[] }
  function remembered(): Layout {
    try {
      return JSON.parse(localStorage.getItem(`panes:${name}`) ?? 'null') || {}
    } catch {
      return {}
    }
  }
  /// every pane that has been seen, in the user's order: one that isn't there just now (a
  /// queued torrent has no peers to list) keeps its place for when it's back
  let order = $state<string[]>(untrack(() => remembered().order ?? []))
  let heights = $state<Record<string, number>>(untrack(() => remembered().heights ?? {}))
  /// the ones put away
  let hidden = $state<string[]>(untrack(() => remembered().hidden ?? []))
  $effect(() => {
    const layout = JSON.stringify({ order, heights, hidden } satisfies Layout)
    try {
      localStorage.setItem(`panes:${name}`, layout)
    } catch {
      // storage that's full or switched off costs the layout its memory, nothing else
    }
  })
  $effect(() => {
    const unseen = given.filter((p) => !untrack(() => order).includes(p.key))
    if (unseen.length) order = [...untrack(() => order), ...unseen.map((p) => p.key)]
  })
  let panes = $derived(given.filter((p) => !hidden.includes(p.key)).toSorted((a, b) => place(a.key) - place(b.key)))
  const place = (key: string) => (order.includes(key) ? order.indexOf(key) : order.length + given.findIndex((p) => p.key === key))
  /// Whether the pane takes what's left of the room below the stack: the last one does, until
  /// it's given a height of its own, so a window's lower part isn't left empty under a list
  /// that had more to show.
  const fills = (pane: Pane) => heights[pane.key] === undefined && pane.key === panes.at(-1)?.key
  /// How tall the pane's box is. One the user has dragged is exactly as tall as it was left,
  /// whatever is in it. One nobody has touched is as tall as what's in it up to the height it
  /// came with, or, for the last, at least that height and then whatever room there is.
  function boxed(pane: Pane): { is: 'set' | 'filling' | 'free'; px: number } {
    const set = heights[pane.key]
    if (set !== undefined) return { is: 'set', px: Math.max(MIN_HEIGHT, set) }
    return { is: fills(pane) ? 'filling' : 'free', px: pane.height }
  }

  /// whether every pane is showing, in the order and at the heights the stack came with
  let asGiven = $derived(
    hidden.length === 0 && Object.keys(heights).length === 0 && given.every((p, i) => place(p.key) <= place(given[i + 1]?.key ?? p.key)),
  )
  function restore() {
    ;[order, heights, hidden] = [given.map((p) => p.key), {}, []]
  }
  const put = (key: string, away: boolean) => (hidden = away ? [...hidden, key] : hidden.filter((k) => k !== key))

  /** every pane there is now, and whether it's showing */
  export const sections = () => given.map(({ key, label }) => ({ key, label, shown: !hidden.includes(key) }))
  export const show = (key: string, shown: boolean) => put(key, !shown)
  /** whether there's nothing for `reset` to put back */
  export const untouched = () => asGiven
  export const reset = restore

  /// Moves the pane `by` places among the ones showing, as far as there are places.
  function shift(key: string, by: number) {
    const from = panes.findIndex((p) => p.key === key)
    const to = Math.max(0, Math.min(panes.length - 1, from + by))
    if (to === from) return
    // among all the panes, absent ones too, it goes to the far side of the one it lands on
    const onto = panes[to].key
    const rest = order.filter((k) => k !== key)
    rest.splice(rest.indexOf(onto) + (to > from ? 1 : 0), 0, key)
    order = rest
  }

  let resizing = $state<string | null>(null)

  function resize(e: PointerEvent, pane: Pane) {
    e.preventDefault()
    const handle = e.currentTarget as HTMLElement
    handle.focus()
    resizing = pane.key
    const box = handle.previousElementSibling as HTMLElement
    const startY = e.clientY
    // from what it is on screen, whatever made it so, so the edge is under the pointer from
    // the first move
    const start = box.getBoundingClientRect().height
    const move = (m: PointerEvent) => (heights[pane.key] = Math.max(MIN_HEIGHT, start + m.clientY - startY))
    const stop = () => {
      resizing = null
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', stop)
    }
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', stop)
  }

  function nudge(e: KeyboardEvent, pane: Pane) {
    const by = e.key === 'ArrowUp' ? -1 : e.key === 'ArrowDown' ? 1 : 0
    if (!by) return
    e.preventDefault()
    const box = (e.currentTarget as HTMLElement).previousElementSibling as HTMLElement
    heights[pane.key] = Math.max(MIN_HEIGHT, box.getBoundingClientRect().height + by * (e.shiftKey ? 80 : 16))
  }

  /// A pane on its way somewhere else: where it was, and where it would land if let go now.
  let drag = $state<{ key: string; from: number; to: number; tall: number[]; gap: number } | null>(null)

  /// How far each pane is drawn from where it lies while one is carried: the carried one in
  /// the gap the others open, and each one it has passed its height (and the gap) aside.
  let carried = $derived.by(() => {
    if (!drag) return new Map<string, number>()
    const { from, to, tall, gap } = drag
    const passed = to > from ? tall.slice(from + 1, to + 1) : tall.slice(to, from)
    const landing = Math.sign(to - from) * passed.reduce((sum, h) => sum + h + gap, 0)
    return new Map(
      panes.map((p, i) => [p.key, i === from ? landing : from < i && i <= to ? -(tall[from] + gap) : to <= i && i < from ? tall[from] + gap : 0]),
    )
  })

  /// A heading dragged carries its pane, anywhere in the window: only how far down the
  /// pointer is decides where it would land, which is past every pane whose middle the
  /// pointer has crossed. Letting go flies the copy in hand there, and only then does the
  /// order really change.
  function grab(e: PointerEvent, pane: Pane) {
    if (e.button !== 0 || drag) return
    const section = (e.currentTarget as HTMLElement).parentElement!
    const stack = section.parentElement!
    const [startX, startY] = [e.clientX, e.clientY]
    const from = panes.findIndex((p) => p.key === pane.key)
    const boxes = [...stack.children].map((el) => el.getBoundingClientRect())
    const tall = boxes.map((b) => b.height)
    const gap = boxes.length > 1 ? boxes[1].top - boxes[0].bottom : 0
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
        lifted = lift(section, boxes[from])
        // a frame later, so that growing from its place in the stack is seen
        requestAnimationFrame(() => lifted && (lifted.style.scale = '1.02'))
      }
      lifted.style.translate = `${m.clientX - startX}px ${m.clientY - startY}px`
      const crossed = (i: number) => (i > from ? m.clientY > boxes[i].top + tall[i] / 2 : m.clientY < boxes[i].top + tall[i] / 2)
      const to = from + tall.filter((_, i) => i > from && crossed(i)).length - tall.filter((_, i) => i < from && crossed(i)).length
      if (drag?.to !== to) drag = { key: pane.key, from, to, tall, gap }
    }
    const stop = () => {
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', stop)
      window.removeEventListener('pointercancel', stop)
      Object.assign(page, before)
      if (!drag || !lifted) return
      // the click that ends a drag isn't one on whatever the heading holds
      const swallow = (click: Event) => click.stopPropagation()
      window.addEventListener('click', swallow, { capture: true, once: true })
      setTimeout(() => window.removeEventListener('click', swallow, { capture: true }))
      const { to } = drag
      const copy = lifted
      copy.style.transition = `translate ${GLIDE}ms ${EASE}, scale ${GLIDE}ms ${EASE}`
      copy.style.translate = `0px ${carried.get(pane.key) ?? 0}px`
      copy.style.scale = '1'
      // The order changes as the offsets and the copy go, in one step: each pane is then
      // already where it is drawn, and nothing is seen to move.
      setTimeout(() => {
        shift(pane.key, to - from)
        drag = null
        copy.remove()
      }, GLIDE)
    }
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', stop)
    window.addEventListener('pointercancel', stop)
  }

  /// A copy of the pane as it shows, lifted off the page: fixed over the real one, so it can
  /// be carried anywhere in the window (the real one can't leave what scrolls it).
  function lift(section: HTMLElement, box: DOMRect): HTMLElement {
    // outside the page's own root, it has the page's type size to bring along
    const copy = section.cloneNode(true) as HTMLElement
    copy.dataset.carried = ''
    copy.style.cssText = `position: fixed; left: ${box.left}px; top: ${box.top}px; width: ${box.width}px; height: ${box.height}px; margin: 0;
      z-index: 50; pointer-events: none; transition: scale 160ms ${EASE}; font-size: ${getComputedStyle(section).fontSize}`
    copy.classList.add('rounded-md', 'bg-muted', 'shadow-[0_0_0_1px_var(--ring),0_18px_40px_6px_rgb(0_0_0/0.6)]')
    // where each scrolling part of it was scrolled to, which a copy doesn't keep
    const scrolled = [...section.querySelectorAll('*')].map((el) => [el.scrollTop, el.scrollLeft])
    document.body.appendChild(copy)
    ;[...copy.querySelectorAll('*')].forEach((el, i) => el.scrollTo(scrolled[i][1], scrolled[i][0]))
    return copy
  }

  function headingKey(e: KeyboardEvent, pane: Pane) {
    if (e.target !== e.currentTarget || !e.altKey || (e.key !== 'ArrowUp' && e.key !== 'ArrowDown')) return
    e.preventDefault()
    shift(pane.key, e.key === 'ArrowUp' ? -1 : 1)
    const heading = e.currentTarget as HTMLElement
    queueMicrotask(() => heading.focus())
  }
</script>

<div class="flex flex-1 flex-col gap-3">
  {#each panes as pane (pane.key)}
    <!-- a carried pane's own goes faint: it marks where it would land -->
    <section
      aria-label={pane.label}
      class={['flex min-w-0 translate-y-(--carried) flex-col transition-transform duration-(--glide) ease-glide', fills(pane) ? 'flex-1' : 'shrink-0', drag?.key === pane.key && 'opacity-30']}
      style:--carried="{carried.get(pane.key) ?? 0}px"
      style:--glide="{drag ? GLIDE : 0}ms"
    >
      <!-- the heading is the handle; what's in it (a tab, a count) still takes its own clicks.
           A focusable handle that moves its pane is a widget Svelte's checks don't know -->
      <!-- svelte-ignore a11y_no_noninteractive_tabindex, a11y_no_static_element_interactions -->
      <header
        class="group flex min-w-0 cursor-grab items-center gap-1.5 pb-2 select-none"
        tabindex={0}
        title="drag to move this section"
        onpointerdown={(e) => grab(e, pane)}
        onkeydown={(e) => headingKey(e, pane)}
      >
        <GripVertical class="size-3.5 shrink-0 text-muted-foreground/50 group-hover:text-muted-foreground" />
        {@render heading(pane.key)}
        <!-- its own press mustn't pick the pane up -->
        <span class="ml-auto flex shrink-0 opacity-0 transition-opacity group-focus-within:opacity-100 group-hover:opacity-100">
        <Button
          variant="ghost"
          size="icon-xs"
          title="hide this section (the sections menu brings it back)"
          onpointerdown={(e: PointerEvent) => e.stopPropagation()}
          onclick={() => put(pane.key, true)}><X /></Button
        >
        </span>
      </header>
      <!-- The scrollbar's room is kept whether it shows or not: a table in here is as wide as
           the room it's given, so where a scrollbar takes room, one coming or going would
           resize the table, which can bring it back or send it away again. -->
      <div
        class={[
          'min-h-0 overflow-auto rounded-md border [scrollbar-gutter:stable]',
          { set: 'h-(--box) flex-none', filling: 'shrink-0 grow basis-(--box)', free: 'max-h-(--box)' }[boxed(pane).is],
        ]}
        style:--box="{boxed(pane).px}px"
      >
        {@render body(pane.key)}
      </div>
      <!-- taller than the line it draws, so it's easy to take hold of -->
      <!-- svelte-ignore a11y_no_noninteractive_tabindex, a11y_no_noninteractive_element_interactions -->
      <div
        role="separator"
        aria-orientation="horizontal"
        aria-label="{pane.label} height"
        aria-valuenow={Math.round(heights[pane.key] ?? pane.height)}
        aria-valuemin={MIN_HEIGHT}
        tabindex={0}
        class={[
          'relative -mb-2 h-2 shrink-0 cursor-row-resize outline-none after:absolute after:inset-x-1/3 after:top-1 after:h-0.5 after:rounded-full hover:after:bg-primary focus-visible:after:bg-primary',
          resizing === pane.key ? 'after:bg-primary' : 'after:bg-transparent',
        ]}
        onpointerdown={(e) => resize(e, pane)}
        onkeydown={(e) => nudge(e, pane)}
      ></div>
    </section>
  {/each}
</div>
