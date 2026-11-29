<script lang="ts">
  // Asks, for a torrent that has just become known, which of its files to download and
  // where. Nothing is on disk or downloading until Download is pressed (`Session::start`);
  // closing the dialog any other way takes the torrent out again.
  import { Button } from '$lib/components/ui/button'
  import * as Dialog from '$lib/components/ui/dialog'
  import { Input } from '$lib/components/ui/input'
  import { Label } from '$lib/components/ui/label'
  import { choose, type FilePriority, type TorrentRow } from './api'
  import { humanBytes } from './format'
  import FileTree from './FileTree.svelte'

  type Choosing = Extract<TorrentRow, { kind: 'choosing' }>

  let {
    torrent,
    onstart,
    oncancel,
  }: {
    /** the torrent waiting for an answer; the dialog is open while there is one */
    torrent: Choosing | undefined
    onstart: (torrent: Choosing, root: string, selected: boolean[], priorities: FilePriority[]) => void
    oncancel: (torrent: Choosing) => void
  } = $props()

  /// one flag per file of the torrent, padding included (it's never shown, and always "selected")
  let selected = $state<boolean[]>([])
  let priorities = $state<FilePriority[]>([])
  let root = $state('')
  /// the torrent the two above were set up for: polls bring the same one again and again,
  /// and must not undo what the user has ticked since
  let showing: number | undefined

  $effect(() => {
    if (torrent && torrent.id !== showing) {
      showing = torrent.id
      selected = torrent.files.map((f) => f.selected)
      priorities = torrent.files.map((f) => f.priority)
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
    const dir = await choose('folder', root)
    if (dir !== null) root = dir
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
        <!-- padded like the rows below (theirs, plus the list's border, and on the right the
             room of their priorities), so its checkbox and figures line up with theirs -->
        <div class="flex items-center gap-2 pr-[calc(1.5rem+1px)] pl-[calc(0.5rem+1px)]">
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
        <FileTree
          name={torrent.name}
          files={torrent.files}
          {selected}
          {priorities}
          onchange={(next) => (selected = next)}
          onpriorities={(next) => (priorities = next)}
          class="min-h-9 overflow-y-auto rounded-md border bg-popover"
        />
      </div>

      <Dialog.Footer class="flex-row justify-end">
        <Button variant="outline" onclick={() => oncancel(torrent)}>Cancel</Button>
        <Button
          disabled={chosen.length === 0 || !root.trim()}
          onclick={() => onstart(torrent, root.trim(), $state.snapshot(selected), $state.snapshot(priorities))}
        >
          Download
        </Button>
      </Dialog.Footer>
    {/if}
  </Dialog.Content>
</Dialog.Root>
