<script lang="ts">
  // The selected torrent. What someone waiting for a download wants comes first: what it
  // is, how far along, how fast, how long still, where it's going and which files. What
  // someone looking into the swarm wants (pieces, waste, peers, trackers) is shown only
  // with diagnostics on.
  import FolderOpen from '@lucide/svelte/icons/folder-open'
  import LoaderCircle from '@lucide/svelte/icons/loader-circle'
  import { Button } from '$lib/components/ui/button'
  import { Checkbox } from '$lib/components/ui/checkbox'
  import { Switch } from '$lib/components/ui/switch'
  import { Label } from '$lib/components/ui/label'
  import * as Tabs from '$lib/components/ui/tabs'
  import { isFeedUri, isKnown, isMagnetUri, sourceName, type TorrentRow } from './api'
  import { humanBytes, rate, wait } from './format'
  import Flip from './Flip.svelte'
  import Num from './Num.svelte'
  import PeerTable from './PeerTable.svelte'
  import { Requested } from './requested.svelte'
  import ProgressBar from './ProgressBar.svelte'
  import MiddleTruncate from './MiddleTruncate.svelte'
  import { progressOf, stateOf, timeLeft } from './TorrentList.svelte'
  import TrackerTable from './TrackerTable.svelte'

  let {
    torrent,
    diagnostics = false,
    onselectfiles,
    onsequential,
    onsuperseed,
    onreveal,
    onpeer,
    tab = $bindable('peers'),
  }: {
    torrent: TorrentRow
    /** whether the figures and tables for looking into the swarm show */
    diagnostics?: boolean
    /** which of the peers and trackers tables shows */
    tab?: 'peers' | 'trackers'
    onselectfiles: (selected: boolean[]) => Promise<void>
    onsequential: (on: boolean) => Promise<void>
    onsuperseed: (on: boolean) => Promise<void>
    onreveal: () => void
    onpeer?: (addr: string) => void
  } = $props()

  let name = $derived(torrent.kind === 'resolving' || torrent.kind === 'failed' ? (sourceName(torrent.source) ?? torrent.source) : torrent.name)

  /** the biggest swarm any tracker reports; trackers see overlapping slices of it */
  let swarm = $derived.by(() => {
    if (!('trackers' in torrent)) return null
    const counted = torrent.trackers.filter((t) => t.seeders !== null)
    if (counted.length === 0) return null
    const max = (pick: (t: (typeof counted)[number]) => number | null) =>
      Math.max(...counted.map((t) => pick(t) ?? 0))
    const downloaded = counted.some((t) => t.downloaded !== null) ? max((t) => t.downloaded) : null
    return { seeders: max((t) => t.seeders), leechers: max((t) => t.leechers), downloaded }
  })

  /** each file worth listing with its index; padding is neither on disk nor selectable */
  let shownFiles = $derived(
    'files' in torrent ? torrent.files.map((f, i) => [f, i] as const).filter(([f]) => !f.pad) : [],
  )

  // a second click before a poll shows the first must build on it rather than undo it
  let polledFiles = $derived(isKnown(torrent) ? torrent.files.map((f) => f.selected) : [])
  const files = new Requested(
    () => polledFiles,
    (asked, polled) => asked.every((on, i) => on === polled[i]),
  )
  const sequential = new Requested(() => isKnown(torrent) && torrent.sequential)
  const superSeed = new Requested(() => isKnown(torrent) && torrent.super_seed)

  function toggleFile(index: number, checked: boolean) {
    if (!isKnown(torrent)) return
    const selected = [...files.value]
    selected[index] = checked
    files.ask(selected, onselectfiles)
  }
</script>

<!-- a figure with what it is above it, for the row of them under the progress bar -->
{#snippet figure(label: string)}
  <dt class="text-xs text-muted-foreground">{label}</dt>
{/snippet}

<div class="flex flex-col gap-4">
  <header class="flex min-w-0 items-baseline gap-3">
    <h2 class="min-w-0 truncate text-base font-semibold select-text" title={name}>{name}</h2>
    <span class={['shrink-0', torrent.kind === 'failed' ? 'text-destructive' : 'text-muted-foreground']}><Flip text={stateOf(torrent)} /></span>
  </header>

  {#if torrent.kind === 'resolving'}
    <div class="flex items-center gap-2">
      <LoaderCircle class="size-4 animate-spin text-primary" />
      <span>{isFeedUri(torrent.source) || isMagnetUri(torrent.source) ? 'Asking other people who have it what is in it…' : 'Loading…'}</span>
      <span class="text-muted-foreground">{wait(torrent.elapsed_ms / 1000)}</span>
    </div>
    {#if isMagnetUri(torrent.source) && torrent.elapsed_ms > 20_000}
      <div class="text-muted-foreground">Nobody who has it has answered yet. It will keep trying.</div>
    {/if}
  {:else if torrent.kind === 'choosing'}
    <div class="text-muted-foreground">Waiting for you to choose its files and where they go.</div>
  {:else if torrent.kind === 'failed'}
    <div class="text-destructive select-text">{torrent.error}</div>
  {:else if torrent.kind === 'checking'}
    <ProgressBar fraction={progressOf(torrent) ?? 0} done={false} tall />
    <div class="text-muted-foreground">Making sure what is already on disk is intact.</div>
    {#if diagnostics}
      <div class="text-muted-foreground"><Num value={torrent.checked_pieces} /> / {torrent.total_pieces} pieces hashed</div>
    {/if}
  {:else}
    {@const left = timeLeft(torrent)}
    <ProgressBar fraction={progressOf(torrent) ?? 0} done={torrent.completed} tall />
    {#if torrent.kind === 'paused' && torrent.reason === 'ratio_reached'}
      <div class="text-muted-foreground">It has been shared as much as Settings asks. Raise the seeding ratio there to keep sharing it.</div>
    {/if}

    <dl class="grid grid-cols-[repeat(auto-fill,minmax(9.5rem,1fr))] gap-x-6 gap-y-3 tabular-nums">
      <div>
        {@render figure(torrent.completed ? 'Size' : 'Downloaded')}
        <dd>
          {#if torrent.completed}
            {humanBytes(torrent.total_size)}
          {:else}
            <Num value={torrent.total_size - torrent.left} format={humanBytes} /> of {humanBytes(torrent.total_size)}
          {/if}
        </dd>
      </div>
      {#if torrent.kind === 'downloading' && !torrent.completed}
        <div>
          {@render figure('Speed')}
          <dd><Num value={torrent.download_bps} format={rate} /></dd>
        </div>
        <div>
          {@render figure('Time left')}
          <dd>{left === null ? 'Unknown' : wait(left)}</dd>
        </div>
      {/if}
      <div>
        {@render figure('Shared')}
        <dd>
          <Num value={torrent.uploaded} format={humanBytes} />
          {#if torrent.kind === 'downloading'}<span class="text-muted-foreground">at <Num value={torrent.upload_bps} format={rate} /></span>{/if}
        </dd>
      </div>
      {#if torrent.kind === 'downloading'}
        <div>
          {@render figure('Connected to')}
          <dd><Num value={torrent.peers.length} /> {torrent.peers.length === 1 ? 'peer' : 'peers'}</dd>
        </div>
      {/if}
    </dl>

    <div class="flex min-w-0 items-center gap-3">
      <span class="shrink-0 text-muted-foreground">Saved in</span>
      <MiddleTruncate text={torrent.root} class="min-w-0 select-text" />
      <Button variant="outline" size="xs" class="shrink-0" onclick={onreveal}><FolderOpen />Show in Finder</Button>
    </div>

    <section class="flex flex-col gap-2">
      <h3 class="font-medium">Files <span class="font-normal text-muted-foreground">{shownFiles.length}</span></h3>
      <div class="max-h-40 overflow-auto rounded-md border">
        <ul class="p-2">
          {#each shownFiles as [file, i] (file.path)}
            <li class="flex items-center gap-2">
              <Checkbox
                checked={files.value[i]}
                onCheckedChange={(checked) => toggleFile(i, checked === true)}
                title={files.value[i] ? 'skip this file' : 'download this file'}
              />
              <MiddleTruncate text={file.path} class="select-text" />
              <span class="ml-auto text-muted-foreground tabular-nums">{humanBytes(file.size)}</span>
            </li>
          {/each}
        </ul>
      </div>
      <div class="flex items-center gap-2">
        <Switch id="sequential" checked={sequential.value} onCheckedChange={(on) => sequential.ask(on, onsequential)} />
        <Label for="sequential">Download in order</Label>
        <span class="text-muted-foreground">so a video can be watched while it arrives</span>
      </div>
    </section>

    {#if diagnostics}
      <section class="flex flex-col gap-3 border-t pt-4" aria-label="Diagnostics">
        <dl class="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 select-text">
          <dt class="font-medium">Pieces</dt>
          <dd class="tabular-nums"><Num value={torrent.verified_pieces} /> / {torrent.total_pieces} verified</dd>
          <dt class="font-medium">Downloaded</dt>
          <dd class="tabular-nums"><Num value={torrent.downloaded} format={humanBytes} /></dd>
          <dt class="font-medium">Wasted</dt>
          <dd class="tabular-nums"><Num value={torrent.wasted} format={humanBytes} /></dd>
          <dt class="font-medium">Ratio</dt>
          <dd class="tabular-nums"><Num value={torrent.total_size ? torrent.uploaded / torrent.total_size : 0} format={(n) => n.toFixed(2)} /></dd>
          {#if torrent.feed}
            <dt class="font-medium">Updates</dt>
            <dd class="tabular-nums" title="BEP 46: the torrent named by this ed25519 key's DHT item, polled hourly; key {torrent.feed.key}{torrent.feed.salt ? `, salt ` + torrent.feed.salt : ''}">
              via DHT key {torrent.feed.key.slice(0, 8)}…{#if torrent.feed.seq !== null}, seq {torrent.feed.seq}{/if}{#if torrent.feed.superseded !== null}
                · <span class="text-muted-foreground">superseded by seq {torrent.feed.superseded}, seeding until removed</span>{/if}
            </dd>
          {/if}
          {#if swarm}
            <dt class="font-medium">Swarm</dt>
            <dd class="tabular-nums" title="the largest count any tracker reports">
              <Num value={swarm.seeders} /> seeds · <Num value={swarm.leechers} /> leechers{#if swarm.downloaded !== null}{' '}· <Num value={swarm.downloaded} /> downloads{/if}
            </dd>
          {/if}
        </dl>
        <div class="flex items-center gap-2">
          <Switch id="super-seed" checked={superSeed.value} onCheckedChange={(on) => superSeed.ask(on, onsuperseed)} />
          <Label for="super-seed">Super-seeding</Label>
          <span class="text-muted-foreground">(once complete: a piece at a time per peer, for the first seeder)</span>
        </div>

        {#if torrent.kind === 'downloading'}
          <Tabs.Root bind:value={tab}>
            <Tabs.List>
              <Tabs.Trigger value="peers">Peers ({torrent.peers.length})</Tabs.Trigger>
              <Tabs.Trigger value="trackers">Trackers ({torrent.trackers.length})</Tabs.Trigger>
            </Tabs.List>
            <Tabs.Content value="trackers" class="max-h-64 overflow-auto rounded-md border">
              <TrackerTable trackers={torrent.trackers} />
            </Tabs.Content>
            <Tabs.Content value="peers" class="max-h-64 overflow-auto rounded-md border">
              <PeerTable peers={torrent.peers} {onpeer} />
            </Tabs.Content>
          </Tabs.Root>
        {/if}
      </section>
    {/if}
  {/if}
</div>
