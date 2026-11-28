<script lang="ts" module>
  import { fraction } from './format'
  import { isKnown, type TorrentRow } from './api'

  /** What a torrent is doing, in the words of someone waiting for a download. */
  export function stateOf(t: TorrentRow): string {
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
  export function progressOf(t: TorrentRow): number | null {
    if (isKnown(t)) return fraction(t.verified_pieces, t.total_pieces)
    if (t.kind === 'checking') return fraction(t.checked_pieces, t.total_pieces)
    // a rename is over before there's anything to count
    return t.kind === 'moving' && t.total_bytes > 0 ? fraction(t.moved_bytes, t.total_bytes) : null
  }

  /** Seconds until it's all here at the rate it's coming, null when nothing says. */
  export function timeLeft(t: TorrentRow): number | null {
    return t.kind === 'downloading' && !t.completed && t.download_bps > 0 ? t.left / t.download_bps : null
  }
</script>

<script lang="ts">
  // The torrents, one a row: what each is, how far along, how fast and how long still.
  // Sortable and arrangeable like any table here (see DataTable).
  import EllipsisVertical from '@lucide/svelte/icons/ellipsis-vertical'
  import Pause from '@lucide/svelte/icons/pause'
  import Play from '@lucide/svelte/icons/play'
  import { Button } from '$lib/components/ui/button'
  import * as ContextMenu from '$lib/components/ui/context-menu'
  import * as DropdownMenu from '$lib/components/ui/dropdown-menu'
  import { sourceName, type TorrentId } from './api'
  import DataTable, { type Column } from './DataTable.svelte'
  import { REVEAL, humanBytes, rate, wait } from './format'
  import Flip from './Flip.svelte'
  import Num from './Num.svelte'
  import ProgressBar from './ProgressBar.svelte'

  let {
    torrents,
    selected,
    onselect,
    onpause,
    onunpause,
    onrecheck,
    onmove,
    onreveal,
    onremove,
  }: {
    torrents: TorrentRow[]
    selected: TorrentId | null
    onselect: (id: TorrentId) => void
    onpause: (id: TorrentId) => void
    onunpause: (id: TorrentId) => void
    onrecheck: (id: TorrentId) => void
    /** asks where to, then moves its files there */
    onmove: (id: TorrentId) => void
    onreveal: (id: TorrentId) => void
    onremove: (id: TorrentId, deleteFiles: boolean) => void
  } = $props()

  // a magnet's own name for itself reads better than the whole link
  const name = (t: TorrentRow) => (t.kind === 'resolving' || t.kind === 'failed' ? (sourceName(t.source) ?? t.source) : t.name)
  const size = (t: TorrentRow) => ('total_size' in t ? t.total_size : null)
  const down = (t: TorrentRow) => (t.kind === 'downloading' && !t.completed ? t.download_bps : null)
  const up = (t: TorrentRow) => (t.kind === 'downloading' ? t.upload_bps : null)

  const columns: Column<TorrentRow>[] = [
    { key: 'name', label: 'Name', width: 380, class: 'truncate', value: name },
    { key: 'progress', label: 'Progress', width: 190, value: progressOf },
    { key: 'state', label: 'Status', width: 130, class: 'truncate text-muted-foreground', value: stateOf },
    { key: 'size', label: 'Size', width: 90, right: true, class: 'text-muted-foreground', value: size },
    { key: 'down', label: 'Down', width: 105, right: true, title: 'how fast it is arriving', value: down },
    { key: 'up', label: 'Up', width: 105, right: true, title: 'how fast it is being shared', class: 'text-muted-foreground', value: up },
    { key: 'left', label: 'Time left', width: 100, right: true, title: 'at the speed it is arriving now', value: timeLeft },
  ]
</script>

<!-- What can be done with a torrent besides pausing it, as the items of either menu a row has:
     the one its button opens and the one a right click does. -->
{#snippet operations(t: TorrentRow, Menu: typeof DropdownMenu | typeof ContextMenu)}
  {#if isKnown(t)}
    <Menu.Item onclick={() => onreveal(t.id)}>{REVEAL}</Menu.Item>
    <Menu.Item onclick={() => onmove(t.id)}>Move to…</Menu.Item>
    <Menu.Item onclick={() => onrecheck(t.id)}>Check files again</Menu.Item>
    <Menu.Separator />
  {/if}
  <Menu.Item onclick={() => onremove(t.id, false)}>Remove, keep files</Menu.Item>
  <Menu.Item variant="destructive" onclick={() => onremove(t.id, true)}>Remove and delete files</Menu.Item>
{/snippet}

<DataTable
  name="torrents"
  rows={torrents}
  rowKey={(t) => String(t.id)}
  {columns}
  selected={selected === null ? null : String(selected)}
  onrow={(t) => onselect(t.id)}
  actionsWidth={68}
>
  {#snippet cell(t, col)}
    {#if col.key === 'name'}
      <span title={name(t)}>{name(t)}</span>
    {:else if col.key === 'progress'}
      {@const done = progressOf(t)}
      {#if done !== null}<ProgressBar fraction={done} done={isKnown(t) && t.completed} />{/if}
    {:else if col.key === 'state'}
      <span class={t.kind === 'failed' ? 'text-destructive' : undefined}><Flip text={stateOf(t)} /></span>
    {:else if col.key === 'size'}
      {@const bytes = size(t)}
      {#if bytes !== null}{humanBytes(bytes)}{/if}
    {:else if col.key === 'down'}
      {@const bps = down(t)}
      {#if bps !== null}<Num value={bps} format={rate} />{/if}
    {:else if col.key === 'up'}
      {@const bps = up(t)}
      {#if bps !== null}<Num value={bps} format={rate} />{/if}
    {:else}
      {@const secs = timeLeft(t)}
      {#if secs !== null}{wait(secs)}{/if}
    {/if}
  {/snippet}
  {#snippet menu(t)}
    {#if t.kind === 'downloading' || t.kind === 'queued'}
      <ContextMenu.Item onclick={() => onpause(t.id)}>Pause</ContextMenu.Item>
    {:else if t.kind === 'paused'}
      <ContextMenu.Item onclick={() => onunpause(t.id)}>Resume</ContextMenu.Item>
    {/if}
    {@render operations(t, ContextMenu)}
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
    <DropdownMenu.Root>
      <DropdownMenu.Trigger onclick={(e) => e.stopPropagation()}>
        {#snippet child({ props })}
          <Button {...props} variant="ghost" size="icon-xs" title="more"><EllipsisVertical /></Button>
        {/snippet}
      </DropdownMenu.Trigger>
      <!-- as wide as its longest item, where the component's own width is its trigger's: a
           small button here, which left the items to wrap -->
      <DropdownMenu.Content align="end" class="w-max">
        {@render operations(t, DropdownMenu)}
      </DropdownMenu.Content>
    </DropdownMenu.Root>
  {/snippet}
</DataTable>
