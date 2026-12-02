<script lang="ts" module>
  type Sort = { by: 'name' | 'size'; way: 'ascending' | 'descending' }

  const KEY = 'files:sort'
  function remembered(): Sort | null {
    try {
      const was = JSON.parse(localStorage.getItem(KEY) ?? 'null')
      return (was?.by === 'name' || was?.by === 'size') && (was.way === 'ascending' || was.way === 'descending') ? { by: was.by, way: was.way } : null
    } catch {
      return null
    }
  }
  /// What every tree is sorted by, wherever it's shown: nothing is the torrent's own order.
  /// One for all of them, so the dialog a torrent is added from and its details afterwards
  /// list it alike.
  let sort = $state<Sort | null>(remembered())

  /// names as a file manager orders them: "e2" before "e10", and case no matter
  const names = new Intl.Collator(undefined, { numeric: true, sensitivity: 'base' })
</script>

<script lang="ts">
  // A torrent's files as the tree they are on disk: a folder is said once, with what's in it
  // indented under it, where a flat list would say it again on every line. Each file has a
  // checkbox for whether it's wanted; a folder's ticks or clears everything under it, and
  // shows by a dash when only some of it is wanted. A wanted file has a priority at the end of
  // its row, and a folder one for everything under it ("Mixed" when the wanted files in it
  // differ). Folders fold away, their contents closing up under them. A heading over the rows
  // sorts what's in each folder by name or by size, its folders still before its files.
  // Where the torrent is downloading (`progress`), each row says how much of it is here: a
  // file's own bytes, a folder's as the sum of what's under it. Where its files can be
  // renamed (`onrename`), a row's menu offers to, and asks for the name.
  import { SvelteSet } from 'svelte/reactivity'
  import ChevronRight from '@lucide/svelte/icons/chevron-right'
  import ChevronsDown from '@lucide/svelte/icons/chevrons-down'
  import ChevronsUp from '@lucide/svelte/icons/chevrons-up'
  import ChevronsUpDown from '@lucide/svelte/icons/chevrons-up-down'
  import Minus from '@lucide/svelte/icons/minus'
  import { Button } from '$lib/components/ui/button'
  import * as ContextMenu from '$lib/components/ui/context-menu'
  import * as Dialog from '$lib/components/ui/dialog'
  import { Input } from '$lib/components/ui/input'
  import type { FilePriority, TorrentFile } from './api'
  import { humanBytes } from './format'
  import MiddleTruncate, { distinct } from './MiddleTruncate.svelte'
  import { tuck } from './motion'
  import { cn } from './utils'

  let {
    name,
    files,
    selected,
    priorities,
    onchange,
    onpriorities,
    onrename,
    progress = false,
    class: className = '',
  }: {
    /** the torrent's, which a multi-file torrent's paths all start with */
    name: string
    files: TorrentFile[]
    /** one flag per file, in the torrent's order, padding included */
    selected: boolean[]
    /** one per file, like `selected` */
    priorities: FilePriority[]
    /** the flags as a click leaves them */
    onchange: (selected: boolean[]) => void
    /** the priorities as a choice leaves them */
    onpriorities: (priorities: FilePriority[]) => void
    /** Gives the file or folder at `path` (as the files' paths have it) the name `name`;
     * rejects with why it can't. Without it nothing here can be renamed. */
    onrename?: (path: string, name: string) => Promise<void>
    /** say how much of each file and folder is here */
    progress?: boolean
    class?: string
  } = $props()

  type Leaf = { name: string; index: number; size: number; keep?: [number, number] }
  /// `path` is where a folder is in the tree, `full` where it is among the files' paths
  type Folder = { name: string; path: string; full: string; folders: Folder[]; files: Leaf[]; under: number[]; size: number }

  // padding is neither on disk nor a choice
  let listed = $derived(files.map((f, i) => [f, i] as const).filter(([f]) => !f.pad))
  /// the torrent's own folder and the slash after it, where every file is in it
  let prefix = $derived([`${name}/`, `${name}\\`].find((p) => listed.every(([f]) => f.path.startsWith(p))) ?? '')

  /// The files under the torrent's own folder, which whatever shows the tree has said already.
  let tree = $derived.by(() => {
    const root: Folder = { name: '', path: '', full: prefix.slice(0, -1), folders: [], files: [], under: [], size: 0 }
    for (const [file, index] of listed) {
      const parts = file.path.slice(prefix.length).split(/[\\/]/)
      let at = root
      for (const [depth, part] of parts.slice(0, -1).entries()) {
        let next = at.folders.find((f) => f.name === part)
        if (!next) {
          const full = prefix + parts.slice(0, depth + 1).join('/')
          at.folders.push((next = { name: part, path: `${at.path}${part}/`, full, folders: [], files: [], under: [], size: 0 }))
        }
        at = next
      }
      at.files.push({ name: parts.at(-1)!, index, size: file.size })
    }
    const finish = (folder: Folder) => {
      // a folder with nothing in it but one folder is one line with it, as a path
      while (folder !== root && folder.folders.length === 1 && folder.files.length === 0) {
        const only = folder.folders[0]
        Object.assign(folder, { name: `${folder.name}/${only.name}`, path: only.path, full: only.full, folders: only.folders, files: only.files })
      }
      folder.folders.forEach(finish)
      folder.under = [...folder.folders.flatMap((f) => f.under), ...folder.files.map((f) => f.index)]
      folder.size = folder.folders.reduce((sum, f) => sum + f.size, 0) + folder.files.reduce((sum, f) => sum + f.size, 0)
      // within a folder, the part of each name that differs is the part that stays readable
      const keeps = distinct(folder.files.map((f) => f.name))
      folder.files.forEach((f, i) => (f.keep = keeps[i]))
    }
    finish(root)
    if (sort) arrange(root, sort)
    return root
  })

  function arrange(folder: Folder, { by, way }: Sort) {
    const flip = way === 'descending' ? -1 : 1
    // flipped, not reversed: what ties stays in the torrent's order either way
    const order = (a: Leaf | Folder, b: Leaf | Folder) => flip * (by === 'size' ? a.size - b.size : names.compare(a.name, b.name))
    folder.folders.sort(order)
    folder.files.sort(order)
    for (const sub of folder.folders) arrange(sub, { by, way })
  }

  /// a heading's clicks go round as a table's do: one way, the other, then out of the sort
  function sortBy(by: Sort['by']) {
    // sizes are more interesting from the top, names from A
    const first = by === 'size' ? 'descending' : 'ascending'
    if (sort?.by !== by) sort = { by, way: first }
    else if (sort.way === first) sort = { by, way: first === 'descending' ? 'ascending' : 'descending' }
    else sort = null
    try {
      localStorage.setItem(KEY, JSON.stringify(sort))
    } catch {
      // storage that's full or switched off costs the sort its memory, nothing else
    }
  }

  /// folders folded away, by path
  const folded = new SvelteSet<string>()
  function fold(folder: Folder) {
    if (!folded.delete(folder.path)) folded.add(folder.path)
  }

  /// the share of some files that's here, of their bytes together; a file of no bytes is all here
  function done(indexes: number[]): number {
    let [have, size] = [0, 0]
    for (const i of indexes) {
      have += files[i].have
      size += files[i].size
    }
    return size === 0 ? 1 : Math.min(have / size, 1)
  }

  const wanted = (folder: Folder) => folder.under.filter((i) => selected[i]).length

  function set(indexes: number[], on: boolean) {
    const next = [...selected]
    for (const i of indexes) next[i] = on
    onchange(next)
  }

  type Shown = FilePriority | 'mixed'

  /// what a folder's priority says: the one its wanted files share, or 'mixed'; nothing when
  /// none of them is wanted
  function priorityOf(folder: Folder): Shown | undefined {
    const seen = new Set(folder.under.filter((i) => selected[i]).map((i) => priorities[i] ?? 'normal'))
    return seen.size > 1 ? 'mixed' : seen.values().next().value
  }

  /// a folder's skipped files take its priority too, to have it when they're ticked again
  function rank(indexes: number[], priority: FilePriority) {
    const next = [...priorities]
    for (const i of indexes) next[i] = priority
    onpriorities(next)
  }

  const LABELS: Record<Shown, string> = { high: 'High', normal: 'Normal', low: 'Low', mixed: 'Mixed' }
  const MARKS = { high: ChevronsUp, normal: Minus, low: ChevronsDown, mixed: ChevronsUpDown }

  /// What the menu was opened on: the row under the pointer when it was, as it's marked.
  let pointed = $state<string | null>(null)
  function point(e: Event) {
    pointed = (e.target as Element).closest<HTMLElement>('[data-at]')?.dataset.at ?? null
  }
  const lastName = (path: string) => path.split(/[\\/]/).at(-1)!

  /// what's being renamed, and how that's going
  let renaming = $state<{ path: string; name: string; error: string; busy: boolean } | null>(null)
  function ask(path: string) {
    renaming = { path, name: lastName(path), error: '', busy: false }
  }
  async function rename(e: Event) {
    e.preventDefault()
    if (!renaming || !onrename || renaming.busy) return
    const asked = renaming
    asked.busy = true
    try {
      await onrename(asked.path, asked.name.trim())
      if (renaming === asked) renaming = null
    } catch (why) {
      asked.error = String(why)
      asked.busy = false
    }
  }
  /// the name is there to be typed over, but for an extension, which mostly stays
  function selectStem(field: HTMLInputElement) {
    const dot = field.value.lastIndexOf('.')
    field.focus()
    field.setSelectionRange(0, dot > 0 ? dot : field.value.length)
  }

  /// a level's indent, the width of the arrow a folder has and a file doesn't (a file gets
  /// that much too, to sit under its folder's name, unless the torrent has no folders at all)
  const INDENT = 1.25
</script>

<!-- A row's priority, at its end where every row's lines up: a mark for what it is (up for
     high, down for low, a dash for the normal most files stay at, so the ones that aren't
     stand out) over a plain select, as the checkboxes are plain, that chooses from the
     system's own menu. A word a row would cost a narrow window the room a long name needs.
     A skipped file, which has no priority, keeps the room empty, so a row's figures never
     move. -->
{#snippet priority(name: string, value: Shown | undefined, indexes: number[])}
  <span class="flex w-6 shrink-0 justify-center">
    {#if value !== undefined}
      {@const Mark = MARKS[value]}
      <!-- clipped: macOS 15's WebKit lays the select's text out as wide as its longest option,
           whatever size the select itself is given, and that reaches past the end of the row -->
      <span
        class={[
          'relative flex size-5 items-center overflow-hidden justify-center rounded-sm hover:bg-muted has-focus-visible:ring-2 has-focus-visible:ring-ring/50',
          value === 'high' ? 'text-foreground' : value === 'normal' ? 'text-muted-foreground/50' : 'text-muted-foreground',
        ]}
      >
        <Mark class="size-3.5" strokeWidth={value === 'high' ? 2.5 : 2} aria-hidden="true" />
        <select
          class="absolute inset-0 cursor-pointer appearance-none opacity-0"
          aria-label="priority of {name}"
          title="Priority: {LABELS[value]}"
          {value}
          onchange={(e) => rank(indexes, e.currentTarget.value as FilePriority)}
        >
          {#if value === 'mixed'}<option value="mixed" disabled hidden>{LABELS.mixed}</option>{/if}
          <option value="high">{LABELS.high}</option>
          <option value="normal">{LABELS.normal}</option>
          <option value="low">{LABELS.low}</option>
        </select>
      </span>
    {/if}
  </span>
{/snippet}

<!-- How much of a row is here, after its size where every row's lines up: the figure over a
     bar of its own that fills behind it, so a column of them reads at a glance. Rounded down:
     100% is every byte. The bar moves to a new share on the curve everything settles on
     (see motion.ts), which never passes where it's going: a bar mustn't say more is here
     than is, even for a moment. -->
{#snippet had(name: string, indexes: number[])}
  {#if progress}
    {@const share = done(indexes)}
    <span
      class="relative w-11 shrink-0 overflow-hidden rounded-sm bg-foreground/5 text-right font-normal tabular-nums"
      role="progressbar"
      aria-label="how much of {name} is here"
      aria-valuemin={0}
      aria-valuemax={100}
      aria-valuenow={Math.floor(share * 100)}
      data-had
    >
      <span class={['absolute inset-y-0 left-0 w-(--share) transition-width duration-280 ease-settle motion-reduce:transition-none', share === 1 ? 'bg-success/25' : 'bg-primary/25']} style:--share="{(share * 100).toFixed(1)}%"></span>
      <span class={['relative px-1', share === 1 ? 'text-foreground' : 'text-muted-foreground']}>{Math.floor(share * 100)}%</span>
    </span>
  {/if}
{/snippet}

<!-- what's in a folder: its folders, each with its own contents under it unless folded, then
     its files. Plain checkboxes: a torrent can have thousands of files, and a component each
     would make the tree slow to show -->
{#snippet contents(folder: Folder, depth: number)}
  {#each folder.folders as sub (sub.path)}
    {@const some = wanted(sub)}
    {@const open = !folded.has(sub.path)}
    <li>
      <div class="flex items-center pl-(--indent) hover:bg-muted/50" style:--indent="{0.25 + depth * INDENT}rem" data-at={sub.full}>
        <button
          type="button"
          class="flex size-5 shrink-0 items-center justify-center text-muted-foreground hover:text-foreground"
          aria-expanded={open}
          aria-label="{open ? 'fold' : 'unfold'} {sub.name}"
          onclick={() => fold(sub)}
        >
          <ChevronRight class={['size-3.5 transition-transform duration-200 ease-out', open && 'rotate-90']} />
        </button>
        <label class="flex min-w-0 flex-1 items-center gap-2 py-0.5 font-medium">
          <input
            type="checkbox"
            class="size-4 shrink-0 accent-primary"
            checked={some === sub.under.length}
            indeterminate={some > 0 && some < sub.under.length}
            onchange={(e) => set(sub.under, e.currentTarget.checked)}
          />
          <span class="min-w-0 flex-1 truncate" title={sub.name}>{sub.name}</span>
          <span class="shrink-0 font-normal text-muted-foreground tabular-nums">
            {some} of {sub.under.length} · {humanBytes(sub.size)}
          </span>
          {@render had(sub.name, sub.under)}
        </label>
        {@render priority(sub.name, priorityOf(sub), sub.under)}
      </div>
      {#if open}
        <ul transition:tuck={{ rows: sub.under.length }}>
          {@render contents(sub, depth + 1)}
        </ul>
      {/if}
    </li>
  {/each}
  {#each folder.files as file (file.index)}
    <li class="flex items-center hover:bg-muted/50" data-at={files[file.index].path}>
      <label
        class="flex min-w-0 flex-1 items-center gap-2 py-0.5 pl-(--indent)"
        style:--indent="{(tree.folders.length ? 0.25 : 0.5) + (depth + (tree.folders.length ? 1 : 0)) * INDENT}rem"
      >
        <input
          type="checkbox"
          class="size-4 shrink-0 accent-primary"
          checked={selected[file.index]}
          title={selected[file.index] ? 'skip this file' : 'download this file'}
          onchange={(e) => set([file.index], e.currentTarget.checked)}
        />
        <MiddleTruncate text={file.name} keep={file.keep} class="flex-1 select-text" />
        <span class="shrink-0 text-muted-foreground tabular-nums">{humanBytes(file.size)}</span>
        {@render had(file.name, [file.index])}
      </label>
      {@render priority(file.name, selected[file.index] ? (priorities[file.index] ?? 'normal') : undefined, [file.index])}
    </li>
  {/each}
{/snippet}

{#snippet heading(by: Sort['by'], label: string)}
  <button
    type="button"
    class="cursor-pointer hover:text-foreground"
    aria-pressed={sort?.by === by}
    title={sort?.by === by ? `sorted by ${by}, ${sort.way}` : `sort by ${by}`}
    onclick={() => sortBy(by)}
  >
    {label}
    {#if sort?.by === by}<span aria-hidden="true">{sort.way === 'descending' ? '▼' : '▲'}</span>{/if}
  </button>
{/snippet}

<!-- The background is the headings': they stay put over the rows that scroll under them, and
     have to hide them. Whoever shows the tree on another surface names it in `class`. -->
<div class={cn('bg-background', className)}>
  <!-- one file has nothing to be sorted among. Ending where the rows' sizes do, short of
       the room their priorities have. -->
  {#if tree.under.length > 1}
    <div class="sticky top-0 z-10 flex gap-2 border-b bg-inherit py-1 pr-6 pl-2 text-xs font-medium text-muted-foreground select-none">
      <span class="flex-1">{@render heading('name', 'Name')}</span>
      {@render heading('size', 'Size')}
      {#if progress}<span class="w-11 shrink-0 text-right">Done</span>{/if}
    </div>
  {/if}
  {#if onrename}
    <!-- one menu for the whole tree, which asks the row it was opened on: a menu a row would
         be a component a row, and there can be thousands -->
    <ContextMenu.Root>
      <ContextMenu.Trigger>
        {#snippet child({ props })}
          <ul {...props} class="py-1" oncontextmenucapture={point}>
            {@render contents(tree, 0)}
          </ul>
        {/snippet}
      </ContextMenu.Trigger>
      <ContextMenu.Content class="max-w-80">
        {#if pointed}
          {@const at = pointed}
          <ContextMenu.Item onclick={() => ask(at)}><span class="truncate">Rename “{lastName(at)}”…</span></ContextMenu.Item>
        {/if}
        <!-- the torrent's own folder has no row to open a menu on -->
        {#if prefix}
          <ContextMenu.Item onclick={() => ask(tree.full)}><span class="truncate">Rename the folder “{tree.full}”…</span></ContextMenu.Item>
        {/if}
        {#if !pointed && !prefix}
          <ContextMenu.Item disabled>Nothing here to rename</ContextMenu.Item>
        {/if}
      </ContextMenu.Content>
    </ContextMenu.Root>

    <Dialog.Root open={renaming !== null} onOpenChange={(open) => !open && (renaming = null)}>
      <!-- a long name and a refusal that quotes it twice are taller than a small window: it
           scrolls inside it then -->
      <Dialog.Content class="max-h-[calc(100vh-2rem)] grid-cols-[minmax(0,1fr)] overflow-y-auto sm:max-w-md">
        {#if renaming}
          <Dialog.Header>
            <Dialog.Title>Rename</Dialog.Title>
            <Dialog.Description class="min-w-0 [overflow-wrap:anywhere]">
              {renaming.path} gets a new name on disk and stays where it is. The torrent carries on with it.
            </Dialog.Description>
          </Dialog.Header>
          <form class="flex min-w-0 flex-col gap-3" onsubmit={rename}>
            <Input
              bind:value={renaming.name}
              aria-label="new name"
              aria-invalid={renaming.error ? true : undefined}
              autocomplete="off"
              spellcheck={false}
              oninput={() => renaming && (renaming.error = '')}
              {@attach selectStem}
            />
            {#if renaming.error}<p role="alert" class="text-sm text-destructive [overflow-wrap:anywhere]">{renaming.error}</p>{/if}
            <Dialog.Footer>
              <Button type="button" variant="outline" onclick={() => (renaming = null)}>Cancel</Button>
              <Button type="submit" disabled={renaming.busy || !renaming.name.trim() || renaming.name.trim() === lastName(renaming.path)}>Rename</Button>
            </Dialog.Footer>
          </form>
        {/if}
      </Dialog.Content>
    </Dialog.Root>
  {:else}
    <ul class="py-1">
      {@render contents(tree, 0)}
    </ul>
  {/if}
</div>
