<script lang="ts" module>
  import { fraction } from './format'
  import type { TimeLeft } from './api'
  import { isKnown, type TorrentSummary } from './api'

  /** What a torrent is doing, in the words of someone waiting for a download. */
  export function stateOf(t: TorrentSummary): string {
    switch (t.kind) {
      case 'resolving':
        return 'Getting details'
      case 'choosing':
        return 'Choose files'
      case 'failed':
        return 'Failed'
      case 'checking':
        return 'Checking files'
      case 'moving':
        return 'Moving'
      case 'queued':
        return 'Waiting its turn'
      case 'paused':
        if (t.reason === 'ratio_reached') return 'Finished seeding'
        return t.completed ? 'Done' : 'Paused'
      case 'downloading':
        return t.completed ? 'Seeding' : 'Downloading'
    }
  }

  /** How far along it is, of what's known to be wanted; null where that isn't known yet. */
  export function progressOf(t: TorrentSummary): number | null {
    if (isKnown(t)) return fraction(t.verified_pieces, t.total_pieces)
    if (t.kind === 'checking') return fraction(t.checked_pieces, t.total_pieces)
    // a rename is over before there's anything to count
    return t.kind === 'moving' && t.total_bytes > 0 ? fraction(t.moved_bytes, t.total_bytes) : null
  }

  /** When it would all be here, null when nothing says. */
  export function timeLeft(t: TorrentSummary): TimeLeft | null {
    return t.kind === 'downloading' && !t.completed ? t.time_left : null
  }

  /** How a range of time left reads; alone on a line it has room to say more than in a cell. */
  export const TIME_LEFT_MEANS =
    'When it would be done: the likely time, with an error bar out to the soonest and the latest, between which the finish falls about 4 times in 5, going by how steady the download has been. A bar with no end on the right is a download that stalls too much to say when at the latest.'
</script>

<script lang="ts">
  // The torrents, one a row: what each is, how far along, how fast and how long still.
  // Sortable and arrangeable like any table here (see DataTable).
  import Pause from '@lucide/svelte/icons/pause'
  import Play from '@lucide/svelte/icons/play'
  import { Button } from '$lib/components/ui/button'
  import * as ContextMenu from '$lib/components/ui/context-menu'
  import * as Dialog from '$lib/components/ui/dialog'
  import { isMagnetUri, sourceName, type TorrentId } from './api'
  import { DataTable, type Column } from '$lib/components/ui/data-table'
  import { REVEAL, dayOf, humanBytes, percent } from './format'
  import Flip from './Flip.svelte'
  import Num from './Num.svelte'
  import Rate from './Rate.svelte'
  import Whisker from './Whisker.svelte'

  let {
    torrents,
    selected,
    onselect,
    onpause,
    onunpause,
    onrecheck,
    onmove,
    onreveal,
    oncopymagnet,
    onremove,
    categories,
    tags,
    oncategory,
    ontags,
    onnewcategory,
    onnewtag,
    oneditcategories,
  }: {
    torrents: TorrentSummary[]
    selected: TorrentId | null
    onselect: (id: TorrentId) => void
    onpause: (id: TorrentId) => void
    onunpause: (id: TorrentId) => void
    onrecheck: (id: TorrentId) => void
    /** asks where to, then moves its files there */
    onmove: (id: TorrentId) => void
    onreveal: (id: TorrentId) => void
    /** puts its magnet link on the clipboard */
    oncopymagnet: (id: TorrentId) => void
    onremove: (id: TorrentId, deleteFiles: boolean) => void
    /** the names of the categories and of the tags there are, for a row's menu to offer */
    categories: string[]
    tags: string[]
    /** puts a torrent in a category, or with null in none */
    oncategory: (id: TorrentId, category: string | null) => void
    /** replaces a torrent's tags */
    ontags: (id: TorrentId, tags: string[]) => void
    /** asks for a new category, or a new tag, for these torrents */
    onnewcategory: (ids: TorrentId[]) => void
    onnewtag: (ids: TorrentId[]) => void
    oneditcategories: () => void
  } = $props()

  /// the category they're all in, '' when that's none, and null when they differ
  const shared = (group: TorrentSummary[]) => (group.every((t) => t.category === group[0].category) ? (group[0].category ?? '') : null)
  function tag(group: TorrentSummary[], name: string, on: boolean) {
    for (const t of group) {
      if (t.tags.includes(name) !== on) ontags(t.id, on ? [...t.tags, name] : t.tags.filter((tag) => tag !== name))
    }
  }

  // a magnet's own name for itself reads better than the whole link
  /// The torrents about to be removed with their files, while that's being asked about:
  /// deleting what was downloaded can't be taken back, and is one slip away from the item
  /// above it in the menu.
  let deleting = $state<TorrentSummary[] | null>(null)
  /// a moment later: the menu is still closing under the click, and takes what opens with it
  const ask = (them: TorrentSummary[]) => setTimeout(() => (deleting = them))
  function deleteThem() {
    for (const t of deleting ?? []) onremove(t.id, true)
    deleting = null
  }

  const name = (t: TorrentSummary) => (t.kind === 'resolving' || t.kind === 'failed' ? (sourceName(t.source) ?? t.source) : t.name)
  const size = (t: TorrentSummary) => ('total_size' in t ? t.total_size : null)
  const down = (t: TorrentSummary) => (t.kind === 'downloading' && !t.completed ? t.download_bps : null)
  const up = (t: TorrentSummary) => (t.kind === 'downloading' ? t.upload_bps : null)

  /// What a torrent's bar is drawn in: the colour of the progress bar in its details while it
  /// runs, whether it's still coming or all here, and others for stopped and for broken.
  function tone(t: TorrentSummary): string {
    if (t.kind === 'failed') return 'var(--destructive)'
    if (t.kind === 'paused' || t.kind === 'queued') return 'color-mix(in oklab, var(--muted-foreground) 55%, transparent)'
    return 'var(--primary)'
  }

  const columns: Column<TorrentSummary>[] = [
    { key: 'name', label: 'Name', width: 380, class: 'truncate', value: name },
    { key: 'progress', label: 'Progress', width: 80, right: true, value: progressOf },
    { key: 'state', label: 'Status', width: 130, class: 'truncate text-muted-foreground', value: stateOf },
    { key: 'size', label: 'Size', width: 90, right: true, class: 'text-muted-foreground', value: size },
    { key: 'down', label: 'Down', width: 145, right: true, title: 'how fast it is arriving', value: down },
    { key: 'up', label: 'Up', width: 145, right: true, title: 'how fast it is being shared', class: 'text-muted-foreground', value: up },
    { key: 'left', label: 'Time left', width: 130, right: true, title: TIME_LEFT_MEANS, value: (t) => timeLeft(t)?.likely ?? null },
    // there for whoever sorts their torrents, from the headers' menu: the list is wide enough without
    { key: 'added', label: 'Added', width: 100, right: true, title: 'when it was added', class: 'text-muted-foreground', hidden: true, value: (t) => t.added },
    { key: 'category', label: 'Category', width: 110, class: 'truncate text-muted-foreground', hidden: true, value: (t) => t.category },
    { key: 'tags', label: 'Tags', width: 140, class: 'truncate text-muted-foreground', hidden: true, value: (t) => t.tags.join(', ') || null },
  ]
</script>

<DataTable
  name="torrents"
  rows={torrents}
  rowKey={(t) => String(t.id)}
  {columns}
  selected={selected === null ? null : String(selected)}
  onrow={(t) => onselect(t.id)}
  many
  actionsWidth={36}
>
  {#snippet cell(t, col)}
    {#if col.key === 'name'}
      <span title={name(t)}>{name(t)}</span>
    {:else if col.key === 'progress'}
      {@const done = progressOf(t)}
      <!-- the figure; the bar is the row's own (see `bar`) -->
      {#if done !== null}<span class={isKnown(t) && t.completed ? 'text-success' : undefined}><Num value={done * 100} format={percent} /></span>{/if}
    {:else if col.key === 'state'}
      <span class={t.kind === 'failed' ? 'text-destructive' : undefined}><Flip text={stateOf(t)} /></span>
    {:else if col.key === 'added'}
      {#if t.added !== null}<span class="tabular-nums" title={dayOf(t.added, true)}>{dayOf(t.added)}</span>{/if}
    {:else if col.key === 'category'}
      {#if t.category !== null}<span title={t.category}>{t.category}</span>{/if}
    {:else if col.key === 'tags'}
      {#if t.tags.length > 0}<span title={t.tags.join(', ')}>{t.tags.join(', ')}</span>{/if}
    {:else if col.key === 'size'}
      {@const bytes = size(t)}
      {#if bytes !== null}{humanBytes(bytes)}{/if}
    {:else if col.key === 'down'}
      {@const bps = down(t)}
      {#if bps !== null}<Rate of={`torrent ${t.id} down`} value={bps} />{/if}
    {:else if col.key === 'up'}
      {@const bps = up(t)}
      {#if bps !== null}<Rate of={`torrent ${t.id} up`} value={bps} />{/if}
    {:else}
      {@const left = timeLeft(t)}
      <!-- the likely time, and how far to trust it: the whiskers draw in as the forecast does -->
      {#if left}<span title={TIME_LEFT_MEANS}><Whisker {left} /></span>{/if}
    {/if}
  {/snippet}
  {#snippet menu(t, group)}
    {#snippet labels()}
      <ContextMenu.Sub>
        <ContextMenu.SubTrigger>Category</ContextMenu.SubTrigger>
        <ContextMenu.SubContent class="max-h-80 w-max max-w-64 overflow-y-auto">
          <ContextMenu.RadioGroup value={shared(group) ?? undefined} onValueChange={(name) => group.forEach((t) => oncategory(t.id, name || null))}>
            <ContextMenu.RadioItem value="" closeOnSelect>None</ContextMenu.RadioItem>
            {#each categories as name (name)}
              <ContextMenu.RadioItem value={name} closeOnSelect><span class="truncate">{name}</span></ContextMenu.RadioItem>
            {/each}
          </ContextMenu.RadioGroup>
          <ContextMenu.Separator />
          <ContextMenu.Item onclick={() => onnewcategory(group.map((t) => t.id))}>New category…</ContextMenu.Item>
          <ContextMenu.Item onclick={oneditcategories}>Edit categories…</ContextMenu.Item>
        </ContextMenu.SubContent>
      </ContextMenu.Sub>
      <ContextMenu.Sub>
        <ContextMenu.SubTrigger>Tags</ContextMenu.SubTrigger>
        <ContextMenu.SubContent class="max-h-80 w-max max-w-64 overflow-y-auto">
          <!-- ticked where they all have it, and a click gives it to them all or takes it from them all -->
          {#each tags as name (name)}
            {@const having = group.filter((t) => t.tags.includes(name)).length}
            <ContextMenu.CheckboxItem
              checked={having === group.length}
              indeterminate={having > 0 && having < group.length}
              onCheckedChange={(on) => tag(group, name, on)}><span class="truncate">{name}</span></ContextMenu.CheckboxItem
            >
          {/each}
          {#if tags.length > 0}<ContextMenu.Separator />{/if}
          <ContextMenu.Item onclick={() => onnewtag(group.map((t) => t.id))}>New tag…</ContextMenu.Item>
        </ContextMenu.SubContent>
      </ContextMenu.Sub>
    {/snippet}
    {#if group.length > 1}
      <!-- several picked: what can be done to them all at once, each to the ones it applies to -->
      {@const running = group.filter((t) => t.kind === 'downloading' || t.kind === 'queued')}
      {@const stopped = group.filter((t) => t.kind === 'paused')}
      {@const known = group.filter(isKnown)}
      {#if running.length > 0}
        <ContextMenu.Item onclick={() => running.forEach((t) => onpause(t.id))}>Pause {running.length}</ContextMenu.Item>
      {/if}
      {#if stopped.length > 0}
        <ContextMenu.Item onclick={() => stopped.forEach((t) => onunpause(t.id))}>Resume {stopped.length}</ContextMenu.Item>
      {/if}
      {#if known.length > 0}
        <ContextMenu.Item onclick={() => known.forEach((t) => onrecheck(t.id))}>Check files again</ContextMenu.Item>
      {/if}
      {@render labels()}
      <ContextMenu.Separator />
      <ContextMenu.Item onclick={() => group.forEach((t) => onremove(t.id, false))}>Remove {group.length}, keep files</ContextMenu.Item>
      <ContextMenu.Item variant="destructive" onclick={() => ask(group)}>Remove {group.length} and delete files…</ContextMenu.Item>
    {:else}
    {#if t.kind === 'downloading' || t.kind === 'queued'}
      <ContextMenu.Item onclick={() => onpause(t.id)}>Pause</ContextMenu.Item>
    {:else if t.kind === 'paused'}
      <ContextMenu.Item onclick={() => onunpause(t.id)}>Resume</ContextMenu.Item>
    {/if}
    {#if isKnown(t)}
      <ContextMenu.Item onclick={() => onreveal(t.id)}>{REVEAL}</ContextMenu.Item>
      <ContextMenu.Item onclick={() => onmove(t.id)}>Move to…</ContextMenu.Item>
      <ContextMenu.Item onclick={() => onrecheck(t.id)}>Check files again</ContextMenu.Item>
      <!-- a private torrent has no magnet link: the link couldn't say it's private, and would
           carry its owner's tracker URL -->
      <ContextMenu.Item
        disabled={t.private}
        title={t.private ? "A private torrent has no magnet link: the link can't say it's private, and would give away your tracker address." : undefined}
        onclick={() => oncopymagnet(t.id)}>Copy magnet link</ContextMenu.Item
      >
    {:else if 'source' in t && isMagnetUri(t.source)}
      <!-- not known yet, but the link it was added by is one already -->
      <ContextMenu.Item onclick={() => oncopymagnet(t.id)}>Copy magnet link</ContextMenu.Item>
    {/if}
    <!-- whatever it's doing: one that's still being looked up, or has failed, is sorted like any other -->
    {@render labels()}
    <ContextMenu.Separator />
    <ContextMenu.Item onclick={() => onremove(t.id, false)}>Remove, keep files</ContextMenu.Item>
    <ContextMenu.Item variant="destructive" onclick={() => ask([t])}>Remove and delete files…</ContextMenu.Item>
    {/if}
  {/snippet}
  <!-- A torrent's progress, along the foot of its row from one end of the table to the other:
       how far each has got shows down the whole list at a glance, whichever columns are there
       and however they're sorted. Made like the app's other progress bars. One that failed
       has nothing to measure and is marked all along; one not known yet has no bar. -->
  {#snippet foot(t)}
    {@const done = t.kind === 'failed' ? 1 : progressOf(t)}
    {#if done !== null}
      <div class="mx-2 mb-1.5 h-2 overflow-hidden rounded-full bg-foreground/10">
        <div
          data-bar
          class="h-full w-(--done) rounded-full bg-(--tone) transition-width duration-300 ease-linear"
          style:--done="{+(done * 100).toFixed(2)}%"
          style:--tone={tone(t)}
        ></div>
      </div>
    {/if}
  {/snippet}
  {#snippet actions(t)}
    {#if t.kind === 'downloading' || t.kind === 'queued'}
      <Button
        variant="ghost"
        size="icon-xs"
        title="pause"
        onclick={(e) => {
          e.stopPropagation()
          onpause(t.id)
        }}><Pause /></Button
      >
    {:else if t.kind === 'paused'}
      <Button
        variant="ghost"
        size="icon-xs"
        title="resume"
        onclick={(e) => {
          e.stopPropagation()
          onunpause(t.id)
        }}><Play /></Button
      >
    {/if}
  {/snippet}
</DataTable>

<Dialog.Root open={deleting !== null} onOpenChange={(open) => open || (deleting = null)}>
  <Dialog.Content class="sm:max-w-md">
    <Dialog.Header>
      <Dialog.Title>
        {deleting?.length === 1 ? 'Remove this torrent and delete its files?' : `Remove ${deleting?.length} torrents and delete their files?`}
      </Dialog.Title>
      <Dialog.Description>What was downloaded is deleted from the disk. This can't be undone.</Dialog.Description>
    </Dialog.Header>
    <ul class="max-h-40 overflow-y-auto rounded-md border px-3 py-2 text-sm">
      {#each deleting ?? [] as t (t.id)}
        <li class="truncate" title={name(t)}>{name(t)}</li>
      {/each}
    </ul>
    <Dialog.Footer>
      <Button variant="outline" onclick={() => (deleting = null)}>Cancel</Button>
      <Button variant="destructive" onclick={deleteThem}>Delete</Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>

