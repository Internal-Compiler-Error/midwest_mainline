<script lang="ts">
  // Asks, for a torrent that has just become known, which of its files to download and
  // where. Nothing is on disk or downloading until Download is pressed (`Session::start`);
  // closing the dialog any other way takes the torrent out again.
  import { open } from '@tauri-apps/plugin-dialog'
  import { Button } from '$lib/components/ui/button'
  import * as Dialog from '$lib/components/ui/dialog'
  import { Input } from '$lib/components/ui/input'
  import { Label } from '$lib/components/ui/label'
  import type { TorrentRow } from './api'
  import { humanBytes } from './format'
  import MiddleTruncate, { distinct } from './MiddleTruncate.svelte'

  type Choosing = Extract<TorrentRow, { kind: 'choosing' }>

  let {
    torrent,
    onstart,
    oncancel,
  }: {
    /** the torrent waiting for an answer; the dialog is open while there is one */
    torrent: Choosing | undefined
    onstart: (torrent: Choosing, root: string, selected: boolean[]) => void
    oncancel: (torrent: Choosing) => void
  } = $props()

  /// one flag per file of the torrent, padding included (it's never shown, and always "selected")
  let selected = $state<boolean[]>([])
  let root = $state('')
  /// the torrent the two above were set up for: polls bring the same one again and again,
  /// and must not undo what the user has ticked since
  let showing: number | undefined

  $effect(() => {
    if (torrent && torrent.id !== showing) {
      showing = torrent.id
      selected = torrent.files.map((f) => f.selected)
      root = torrent.root
    }
    if (!torrent) showing = undefined
  })

  /// each file worth listing with its index; padding is neither on disk nor a choice
  let listed = $derived(torrent ? torrent.files.map((f, i) => [f, i] as const).filter(([f]) => !f.pad) : [])
  let chosen = $derived(listed.filter(([, i]) => selected[i]))
  let chosenSize = $derived(chosen.reduce((sum, [f]) => sum + f.size, 0))
  let listedSize = $derived(listed.reduce((sum, [f]) => sum + f.size, 0))
  let all = $derived(chosen.length === listed.length)

  function setAll(on: boolean) {
    for (const [, i] of listed) selected[i] = on
  }

  async function browse() {
    const dir = await open({ title: 'Download into…', directory: true, defaultPath: root })
    if (typeof dir === 'string') root = dir
  }

  /// a multi-file torrent's paths all start with its own folder, which the title already
  /// says; shown, it would be the same words down the whole list
  let shared = $derived.by(() => {
    if (!torrent) return 0
    const prefixes = [`${torrent.name}/`, `${torrent.name}\\`]
    const prefix = prefixes.find((p) => listed.every(([f]) => f.path.startsWith(p)))
    return prefix ? prefix.length : 0
  })

  type Listed = { name: string; index: number; size: number; keep?: [number, number] }
  type Group = { folder: string; files: Listed[]; size: number }
  /// the files by the folder they're in under the torrent's own, in the torrent's order;
  /// those at the top level come under an empty folder name
  let groups = $derived.by(() => {
    const byFolder = new Map<string, Group>()
    for (const [file, index] of listed) {
      const path = file.path.slice(shared)
      const at = Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\'))
      const folder = path.slice(0, Math.max(at, 0))
      let group = byFolder.get(folder)
      if (!group) byFolder.set(folder, (group = { folder, files: [], size: 0 }))
      group.files.push({ name: path.slice(at + 1), index, size: file.size })
      group.size += file.size
    }
    // within a folder, the part of each name that differs is the part that stays readable
    for (const group of byFolder.values()) {
      const keeps = distinct(group.files.map((f) => f.name))
      group.files.forEach((f, i) => (f.keep = keeps[i]))
    }
    return [...byFolder.values()]
  })

  const chosenIn = (group: Group) => group.files.filter((f) => selected[f.index]).length

  function setGroup(group: Group, on: boolean) {
    for (const f of group.files) selected[f.index] = on
  }
</script>

<Dialog.Root
  open={torrent !== undefined}
  onOpenChange={(isOpen) => {
    if (!isOpen && torrent) oncancel(torrent)
  }}
>
  <!-- The one column is as wide as the dialog and no wider (minmax(0, …)): left to itself a
       grid column grows to its longest line, and a long file name would push the dialog's
       contents out of its side. The file list takes whatever height the window leaves
       between the header and the buttons, and scrolls inside it. -->
  <Dialog.Content
    class="max-h-[calc(100vh-2rem)] grid-cols-[minmax(0,1fr)] grid-rows-[auto_auto_minmax(0,1fr)_auto] sm:max-w-2xl"
  >
    {#if torrent}
      <Dialog.Header class="min-w-0">
        <Dialog.Title class="truncate pr-8 select-text" title={torrent.name}>{torrent.name}</Dialog.Title>
        <Dialog.Description>
          {humanBytes(torrent.total_size)} in {listed.length}
          {listed.length === 1 ? 'file' : 'files'}. Nothing is downloaded until you press Download.
        </Dialog.Description>
      </Dialog.Header>

      <div class="grid grid-cols-[max-content_minmax(0,1fr)_max-content] items-center gap-x-3">
        <Label for="add-root">Save to</Label>
        <Input id="add-root" bind:value={root} class="h-8" />
        <Button variant="outline" size="sm" onclick={browse}>Browse…</Button>
      </div>

      <div class="flex min-h-0 flex-col gap-2">
        {#if listed.length > 1}
        <!-- padded like the rows below (theirs, plus the list's border), so its checkbox and
             figures line up with theirs -->
        <div class="flex items-center gap-2 px-[calc(0.5rem+1px)]">
          <input
            id="add-all"
            type="checkbox"
            class="size-4 accent-primary"
            checked={all}
            indeterminate={!all && chosen.length > 0}
            onchange={(e) => setAll(e.currentTarget.checked)}
          />
          <Label for="add-all">All files</Label>
          <span class="ml-auto text-muted-foreground tabular-nums">
            {chosen.length} of {listed.length} · {humanBytes(chosenSize)} of {humanBytes(listedSize)}
          </span>
        </div>
        {/if}
        <!-- plain checkboxes: a torrent can have thousands of files, and a component each would
             make the dialog slow to open -->
        <ul class="min-h-9 overflow-y-auto rounded-md border py-1">
          {#each groups as group (group.folder)}
            {@const some = chosenIn(group)}
            {#if group.folder}
              <li>
                <label class="flex items-center gap-2 px-2 py-0.5 font-medium hover:bg-muted/50">
                  <input
                    type="checkbox"
                    class="size-4 shrink-0 accent-primary"
                    checked={some === group.files.length}
                    indeterminate={some > 0 && some < group.files.length}
                    onchange={(e) => setGroup(group, e.currentTarget.checked)}
                  />
                  <span class="min-w-0 flex-1 truncate" title={group.folder}>{group.folder}</span>
                  <span class="shrink-0 font-normal text-muted-foreground tabular-nums">
                    {some} of {group.files.length} · {humanBytes(group.size)}
                  </span>
                </label>
              </li>
            {/if}
            {#each group.files as file (file.index)}
              <li>
                <label class={['flex items-center gap-2 py-0.5 pr-2 hover:bg-muted/50', group.folder ? 'pl-8' : 'pl-2']}>
                  <input type="checkbox" class="size-4 shrink-0 accent-primary" bind:checked={selected[file.index]} />
                  <MiddleTruncate text={file.name} keep={file.keep} class="flex-1" />
                  <span class="shrink-0 text-muted-foreground tabular-nums">{humanBytes(file.size)}</span>
                </label>
              </li>
            {/each}
          {/each}
        </ul>
      </div>

      <Dialog.Footer class="flex-row justify-end">
        <Button variant="outline" onclick={() => oncancel(torrent)}>Cancel</Button>
        <Button
          disabled={chosen.length === 0 || !root.trim()}
          onclick={() => onstart(torrent, root.trim(), $state.snapshot(selected))}
        >
          Download
        </Button>
      </Dialog.Footer>
    {/if}
  </Dialog.Content>
</Dialog.Root>
