<script lang="ts">
  // The categories: making one, saying where its torrents go, and deleting it. A category's
  // folder is where a torrent *added* in it is put unless told otherwise; neither changing
  // the folder nor putting a torrent in the category later moves anything.
  import Trash2 from '@lucide/svelte/icons/trash-2'
  import { Button } from '$lib/components/ui/button'
  import * as Dialog from '$lib/components/ui/dialog'
  import { Input } from '$lib/components/ui/input'
  import { Label } from '$lib/components/ui/label'
  import * as api from './api'
  import type { Category } from './api'

  let {
    open,
    onOpenChange,
    categories,
    downloadDir,
    assign = null,
    onchanged,
  }: {
    open: boolean
    onOpenChange: (open: boolean) => void
    categories: Category[]
    /** where a category without a folder puts its torrents */
    downloadDir: string
    /** asked for from some torrents' menu: the category made here is theirs, and the dialog is done */
    assign?: ((category: string) => Promise<void>) | null
    /** a category was made, changed or deleted */
    onchanged: () => Promise<void>
  } = $props()

  let name = $state('')
  let dir = $state('')
  let error = $state<string | null>(null)
  $effect(() => {
    if (open) [name, dir, error] = ['', '', null]
  })

  /// does it, says why if it couldn't be done, and shows what there is now
  async function attempt(change: () => Promise<void>): Promise<boolean> {
    error = null
    try {
      await change()
    } catch (e) {
      error = String(e)
      return false
    } finally {
      await onchanged()
    }
    return true
  }

  async function make() {
    const made = name.trim()
    if (!(await attempt(() => api.defineCategory(made, dir.trim() || null)))) return
    if (assign) {
      await assign(made)
      onOpenChange(false)
    }
    ;[name, dir] = ['', '']
  }

  const setDir = (category: Category, to: string) => to !== (category.dir ?? '') && attempt(() => api.defineCategory(category.name, to || null))

  async function browse(start: string, picked: (dir: string) => void) {
    const chosen = await api.choose('folder', start || downloadDir)
    if (chosen !== null) picked(chosen)
  }
</script>

<Dialog.Root {open} {onOpenChange}>
  <Dialog.Content class="max-h-[calc(100vh-2rem)] grid-cols-[minmax(0,1fr)] grid-rows-[auto_minmax(0,1fr)_auto] sm:max-w-xl">
    <Dialog.Header>
      <Dialog.Title>{assign ? 'New category' : 'Categories'}</Dialog.Title>
      <Dialog.Description>
        A torrent added in a category goes to the category's folder unless you say otherwise. Nothing already downloaded is moved.
      </Dialog.Description>
    </Dialog.Header>

    {#if !assign}
      <ul class="flex min-h-0 flex-col gap-2 overflow-y-auto" aria-label="categories">
        {#each categories as category (category.name)}
          <li class="grid grid-cols-[minmax(0,2fr)_minmax(0,3fr)_max-content_max-content] items-center gap-2">
            <span class="truncate" title={category.name}>
              {category.name}
              <span class="text-xs text-muted-foreground tabular-nums">{category.torrents}</span>
            </span>
            <Input
              value={category.dir ?? ''}
              placeholder={downloadDir}
              aria-label="folder of {category.name}"
              class="h-8"
              onchange={(e: Event) => setDir(category, (e.currentTarget as HTMLInputElement).value.trim())}
            />
            <Button variant="outline" size="sm" onclick={() => browse(category.dir ?? '', (to) => setDir(category, to))}>Browse…</Button>
            <Button
              variant="ghost"
              size="icon-sm"
              title="delete {category.name}; its torrents stay, in no category"
              onclick={() => attempt(() => api.removeCategory(category.name))}><Trash2 /></Button
            >
          </li>
        {:else}
          <li class="text-muted-foreground">No categories yet.</li>
        {/each}
      </ul>
    {:else}
      <div></div>
    {/if}

    <form
      class="grid grid-cols-[max-content_minmax(0,1fr)_max-content] items-center gap-x-3 gap-y-2"
      onsubmit={(e) => {
        e.preventDefault()
        void make()
      }}
    >
      <Label for="category-name">{assign ? 'Name' : 'New'}</Label>
      <Input id="category-name" bind:value={name} class="col-span-2 h-8" placeholder="Films" />
      <Label for="category-dir">Folder</Label>
      <Input id="category-dir" bind:value={dir} class="h-8" placeholder={downloadDir} />
      <Button type="button" variant="outline" size="sm" onclick={() => browse(dir, (to) => (dir = to))}>Browse…</Button>
      {#if error}<p class="col-span-3 text-destructive" role="alert">{error}</p>{/if}
      <div class="col-span-3 flex justify-end gap-2">
        <Button type="button" variant="outline" onclick={() => onOpenChange(false)}>{assign ? 'Cancel' : 'Done'}</Button>
        <Button type="submit" disabled={!name.trim()}>{assign ? 'Create' : 'Add'}</Button>
      </div>
    </form>
  </Dialog.Content>
</Dialog.Root>
