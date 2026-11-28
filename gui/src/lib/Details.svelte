<script lang="ts">
  import LoaderCircle from '@lucide/svelte/icons/loader-circle'
  import { Checkbox } from '$lib/components/ui/checkbox'
  import { Switch } from '$lib/components/ui/switch'
  import { Label } from '$lib/components/ui/label'
  import * as Tabs from '$lib/components/ui/tabs'
  import { isFeedUri, isKnown, isMagnetUri, type TorrentRow } from './api'
  import { fraction, humanBytes, rate } from './format'
  import Flip from './Flip.svelte'
  import Num from './Num.svelte'
  import PeerTable from './PeerTable.svelte'
  import { Requested } from './requested.svelte'
  import ProgressBar from './ProgressBar.svelte'
  import MiddleTruncate from './MiddleTruncate.svelte'
  import TrackerTable from './TrackerTable.svelte'

  let {
    torrent,
    onselectfiles,
    onsequential,
    onsuperseed,
    onpeer,
    tab = $bindable('peers'),
  }: {
    torrent: TorrentRow
    /** which of the peers and trackers tables shows */
    tab?: 'peers' | 'trackers'
    onselectfiles: (selected: boolean[]) => Promise<void>
    onsequential: (on: boolean) => Promise<void>
    onsuperseed: (on: boolean) => Promise<void>
    onpeer?: (addr: string) => void
  } = $props()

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

<div class="flex flex-col gap-3">
  {#if torrent.kind === 'resolving'}
    <div class="flex items-center gap-2">
      <LoaderCircle class="size-4 animate-spin text-primary" />
      <span>{isFeedUri(torrent.source) ? 'Looking up its DHT key, then fetching metadata…' : isMagnetUri(torrent.source) ? 'Fetching metadata from peers…' : 'Loading…'}</span>
      <span class="text-muted-foreground">{Math.round(torrent.elapsed_ms / 1000)}s</span>
    </div>
    {#if isMagnetUri(torrent.source) && torrent.elapsed_ms > 20_000}
      <!-- with no DHT, a magnet whose trackers are all dead has no fallback -->
      <div class="text-muted-foreground">(still looking — needs a peer from one of the magnet's trackers)</div>
    {/if}
  {:else if torrent.kind === 'choosing'}
    <div class="text-muted-foreground">Waiting for you to choose its files and where they go.</div>
  {:else if torrent.kind === 'failed'}
    <div class="text-destructive">⚠ {torrent.error}</div>
  {:else if torrent.kind === 'checking'}
    <h2 class="text-base font-semibold">Checking files</h2>
    <ProgressBar fraction={fraction(torrent.checked_pieces, torrent.total_pieces)} done={false} tall />
    <div class="text-muted-foreground"><Num value={torrent.checked_pieces} /> / {torrent.total_pieces} pieces hashed</div>
  {:else}
    <div class="flex items-center gap-3">
      <h2 class="text-base font-semibold">
        <Flip
          text={torrent.kind === 'paused'
            ? torrent.reason === 'ratio_reached'
              ? 'Seeded to limit'
              : 'Paused'
            : torrent.kind === 'queued'
              ? 'Queued'
              : torrent.completed
                ? 'Seeding'
                : 'Downloading'}
        />
      </h2>
      {#if torrent.completed}<span class="text-emerald-600 dark:text-emerald-400">✔ complete</span>{/if}
      {#if torrent.kind === 'paused' && torrent.reason === 'ratio_reached'}
        <span class="text-muted-foreground">(raise the seed ratio limit in Settings to keep seeding)</span>
      {/if}
    </div>
    <ProgressBar fraction={fraction(torrent.verified_pieces, torrent.total_pieces)} done={torrent.completed} tall />
    <div class="text-muted-foreground"><Num value={torrent.verified_pieces} /> / {torrent.total_pieces} pieces verified</div>

    <dl class="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 select-text">
      <dt class="font-medium">Location</dt>
      <dd>{torrent.root}</dd>
      <dt class="font-medium">Downloaded</dt>
      <dd class="tabular-nums"><Num value={torrent.downloaded} format={humanBytes} />&nbsp;&nbsp;(<Num value={torrent.download_bps} format={rate} />)</dd>
      <dt class="font-medium">Uploaded</dt>
      <dd class="tabular-nums"><Num value={torrent.uploaded} format={humanBytes} />&nbsp;&nbsp;(<Num value={torrent.upload_bps} format={rate} />)</dd>
      <dt class="font-medium">Ratio</dt>
      <dd class="tabular-nums"><Num value={torrent.total_size ? torrent.uploaded / torrent.total_size : 0} format={(n) => n.toFixed(2)} /></dd>
      <dt class="font-medium">Wasted</dt>
      <dd class="tabular-nums"><Num value={torrent.wasted} format={humanBytes} /></dd>
      <dt class="font-medium">Remaining</dt>
      <dd class="tabular-nums"><Num value={torrent.left} format={humanBytes} /></dd>
      <dt class="font-medium">Total size</dt>
      <dd class="tabular-nums">{humanBytes(torrent.total_size)}</dd>
      {#if torrent.feed}
        <dt class="font-medium">Updates</dt>
        <dd class="tabular-nums select-text" title="BEP 46: the torrent named by this ed25519 key's DHT item, polled hourly; key {torrent.feed.key}{torrent.feed.salt ? `, salt ` + torrent.feed.salt : ''}">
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
      <Switch id="sequential" checked={sequential.value} onCheckedChange={(on) => sequential.ask(on, onsequential)} />
      <Label for="sequential">Sequential download</Label>
      <span class="text-muted-foreground">(pieces in order, for playing while it downloads)</span>
    </div>
    <div class="flex items-center gap-2">
      <Switch id="super-seed" checked={superSeed.value} onCheckedChange={(on) => superSeed.ask(on, onsuperseed)} />
      <Label for="super-seed">Super-seeding</Label>
      <span class="text-muted-foreground">(once complete: a piece at a time per peer, for the first seeder)</span>
    </div>

    <div class="font-medium">Files ({shownFiles.length})</div>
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
  {/if}
</div>
