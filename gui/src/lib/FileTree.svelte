<script lang="ts">
  // A torrent's files as the tree they are on disk: a folder is said once, with what's in it
  // indented under it, where a flat list would say it again on every line. Each file has a
  // checkbox for whether it's wanted; a folder's ticks or clears everything under it, and
  // shows by a dash when only some of it is wanted. Folders fold away, their contents closing up
  // under them.
  import ChevronRight from '@lucide/svelte/icons/chevron-right'
  import type { TransitionConfig } from 'svelte/transition'
  import type { TorrentFile } from './api'
  import { humanBytes } from './format'
  import MiddleTruncate, { distinct } from './MiddleTruncate.svelte'

  let {
    name,
    files,
    selected,
    onchange,
    class: className = '',
  }: {
    /** the torrent's, which a multi-file torrent's paths all start with */
    name: string
    files: TorrentFile[]
    /** one flag per file, in the torrent's order, padding included */
    selected: boolean[]
    /** the flags as a click leaves them */
    onchange: (selected: boolean[]) => void
    class?: string
  } = $props()

  type Leaf = { name: string; index: number; size: number; keep?: [number, number] }
  type Folder = { name: string; path: string; folders: Folder[]; files: Leaf[]; under: number[]; size: number }

  /// The files under the torrent's own folder, which whatever shows the tree has said already.
  let tree = $derived.by(() => {
    // padding is neither on disk nor a choice
    const listed = files.map((f, i) => [f, i] as const).filter(([f]) => !f.pad)
    const prefix = [`${name}/`, `${name}\\`].find((p) => listed.every(([f]) => f.path.startsWith(p))) ?? ''
    const root: Folder = { name: '', path: '', folders: [], files: [], under: [], size: 0 }
    for (const [file, index] of listed) {
      const parts = file.path.slice(prefix.length).split(/[\\/]/)
      let at = root
      for (const part of parts.slice(0, -1)) {
        let next = at.folders.find((f) => f.name === part)
        if (!next) at.folders.push((next = { name: part, path: `${at.path}${part}/`, folders: [], files: [], under: [], size: 0 }))
        at = next
      }
      at.files.push({ name: parts.at(-1)!, index, size: file.size })
    }
    const finish = (folder: Folder) => {
      // a folder with nothing in it but one folder is one line with it, as a path
      while (folder !== root && folder.folders.length === 1 && folder.files.length === 0) {
        const only = folder.folders[0]
        Object.assign(folder, { name: `${folder.name}/${only.name}`, path: only.path, folders: only.folders, files: only.files })
      }
      folder.folders.forEach(finish)
      folder.under = [...folder.folders.flatMap((f) => f.under), ...folder.files.map((f) => f.index)]
      folder.size = folder.folders.reduce((sum, f) => sum + f.size, 0) + folder.files.reduce((sum, f) => sum + f.size, 0)
      // within a folder, the part of each name that differs is the part that stays readable
      const keeps = distinct(folder.files.map((f) => f.name))
      folder.files.forEach((f, i) => (f.keep = keeps[i]))
    }
    finish(root)
    return root
  })

  /// folders folded away, by path
  let folded = $state(new Set<string>())
  function fold(folder: Folder) {
    const next = new Set(folded)
    if (!next.delete(folder.path)) next.add(folder.path)
    folded = next
  }

  /// How long a folder's contents take to open or shut, and on what curve. The two were
  /// found by trying: a symmetric ease in and out feels late, however short; one that starts
  /// at a rush (the quint and expo outs) puts most of the move in the first few frames and
  /// reads as a jump, however long; a plain cubic out is prompt but starts a touch abruptly.
  /// What's left is CSS's cubic-bezier(0.3, 0, 0.2, 1): a short lead-in, under way within a
  /// frame or two, and most of its time spent slowing down.
  const SLIDE = window.matchMedia('(prefers-reduced-motion: reduce)').matches ? 0 : 280
  const CURVE = bezier(0.3, 0, 0.2, 1)

  /// CSS's `cubic-bezier(x1, y1, x2, y2)` as a function of time, which is what a Svelte
  /// transition takes: the curve's x is time, so y at a given time is found by bisecting for
  /// the parameter whose x it is.
  function bezier(x1: number, y1: number, x2: number, y2: number): (time: number) => number {
    const at = (a: number, b: number, s: number) => 3 * a * s * (1 - s) ** 2 + 3 * b * s ** 2 * (1 - s) + s ** 3
    return (time) => {
      let [low, high] = [0, 1]
      for (let i = 0; i < 20; i++) {
        const mid = (low + high) / 2
        if (at(x1, x2, mid) < time) low = mid
        else high = mid
      }
      return at(y1, y2, (low + high) / 2)
    }
  }

  /// A folder's contents opening (or, run backwards, shutting) as the one block they are:
  /// the block's lower edge travels, and the rows stay the size they are and go under it
  /// from the last one up, each meeting the one above. Every row shrinking in place at once,
  /// which is what a transition per row gives, is busier and says less about where they've
  /// gone. They fade a little as they go.
  function tuck(node: HTMLElement, { rows }: { rows: number }): TransitionConfig {
    const height = node.getBoundingClientRect().height
    return {
      // not for hundreds of rows, a block so tall that its edge would have to race
      duration: rows > 200 ? 0 : SLIDE,
      easing: CURVE,
      css: (t) => `overflow: hidden; height: ${t * height}px; opacity: ${0.35 + 0.65 * t}`,
    }
  }

  const wanted = (folder: Folder) => folder.under.filter((i) => selected[i]).length

  function set(indexes: number[], on: boolean) {
    const next = [...selected]
    for (const i of indexes) next[i] = on
    onchange(next)
  }

  /// a level's indent, the width of the arrow a folder has and a file doesn't (a file gets
  /// that much too, to sit under its folder's name, unless the torrent has no folders at all)
  const INDENT = 1.25
</script>

<!-- what's in a folder: its folders, each with its own contents under it unless folded, then
     its files. Plain checkboxes: a torrent can have thousands of files, and a component each
     would make the tree slow to show -->
{#snippet contents(folder: Folder, depth: number)}
  {#each folder.folders as sub (sub.path)}
    {@const some = wanted(sub)}
    {@const open = !folded.has(sub.path)}
    <li>
      <div class="flex items-center hover:bg-muted/50" style="padding-left: {0.25 + depth * INDENT}rem">
        <button
          type="button"
          class="flex size-5 shrink-0 items-center justify-center text-muted-foreground hover:text-foreground"
          aria-expanded={open}
          aria-label="{open ? 'fold' : 'unfold'} {sub.name}"
          onclick={() => fold(sub)}
        >
          <ChevronRight class={['size-3.5 transition-transform duration-200 ease-out', open && 'rotate-90']} />
        </button>
        <label class="flex min-w-0 flex-1 items-center gap-2 py-0.5 pr-2 font-medium">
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
        </label>
      </div>
      {#if open}
        <ul transition:tuck={{ rows: sub.under.length }}>
          {@render contents(sub, depth + 1)}
        </ul>
      {/if}
    </li>
  {/each}
  {#each folder.files as file (file.index)}
    <li>
      <label
        class="flex items-center gap-2 py-0.5 pr-2 hover:bg-muted/50"
        style="padding-left: {(tree.folders.length ? 0.25 : 0.5) + (depth + (tree.folders.length ? 1 : 0)) * INDENT}rem"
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
      </label>
    </li>
  {/each}
{/snippet}

<ul class={['py-1', className]}>
  {@render contents(tree, 0)}
</ul>
