<script lang="ts">
  // The selected torrent, for someone who knows what a swarm is and still wants the answer
  // first: what it is, how far along, how fast, how long still; then what it has shared and
  // the swarm, where it's going, its files, and its peers and trackers.
  import { untrack } from 'svelte'
  import FolderInput from '@lucide/svelte/icons/folder-input'
  import FolderOpen from '@lucide/svelte/icons/folder-open'
  import LayoutList from '@lucide/svelte/icons/layout-list'
  import LoaderCircle from '@lucide/svelte/icons/loader-circle'
  import TriangleAlert from '@lucide/svelte/icons/triangle-alert'
  import X from '@lucide/svelte/icons/x'
  import { Button } from '$lib/components/ui/button'
  import * as DropdownMenu from '$lib/components/ui/dropdown-menu'
  import { Switch } from '$lib/components/ui/switch'
  import { Label } from '$lib/components/ui/label'
  import * as Tabs from '$lib/components/ui/tabs'
  import { isFeedUri, isKnown, isMagnetUri, sourceName, type FilePriority, type TorrentRow } from './api'
  import { REVEAL, humanBytes, wait } from './format'
  import FileTree from './FileTree.svelte'
  import Flip from './Flip.svelte'
  import Rate from './Rate.svelte'
  import Num from './Num.svelte'
  import PeerTable from './PeerTable.svelte'
  import Reach from './Reach.svelte'
  import { Requested } from './requested.svelte'
  import ProgressBar from './ProgressBar.svelte'
  import MiddleTruncate from './MiddleTruncate.svelte'
  import { tuck } from './motion'
  import Panes from './Panes.svelte'
  import { TIME_LEFT_MEANS, progressOf, stateOf, timeLeft } from './TorrentList.svelte'
  import TrackerTable from './TrackerTable.svelte'
  import type { PieceMap } from './bus.svelte'
  import PieceBar from './PieceBar.svelte'
  import Whisker from './Whisker.svelte'
  import Skeleton from './Skeleton.svelte'

  let {
    torrent,
    pieces,
    listening = true,
    onselectfiles,
    onpriorities,
    onsequential,
    onedgesfirst,
    onsuperseed,
    onaddtracker,
    onremovetracker,
    onreannounce,
    onreveal,
    onmove,
    onrename,
    moveError = null,
    ondismissmoveerror,
    onclose,
    tab = $bindable('peers'),
  }: {
    torrent: TorrentRow
    /** which of its pieces are here, once the session has said (it does when a torrent runs) */
    pieces?: PieceMap
    /** whether peers can dial us: not through a proxy */
    listening?: boolean
    /** which of the peers and trackers tables shows */
    tab?: 'peers' | 'trackers'
    onselectfiles: (selected: boolean[]) => Promise<void>
    onpriorities: (priorities: FilePriority[]) => Promise<void>
    onsequential: (on: boolean) => Promise<void>
    onedgesfirst: (on: boolean) => Promise<void>
    onsuperseed: (on: boolean) => Promise<void>
    onaddtracker: (url: string) => Promise<void>
    onremovetracker: (tracker: string) => Promise<void>
    onreannounce: (tracker: string | null) => Promise<void>
    onreveal: () => void
    /** asks where to, then moves its files there */
    onmove: () => void
    /** gives one of its files or folders another name; rejects with why it can't */
    onrename: (path: string, name: string) => Promise<void>
    /** why its last move didn't go as asked, in the library's words */
    moveError?: string | null
    ondismissmoveerror: () => void
    onclose: () => void
  } = $props()

  /// the stack of sections, once there is one (a torrent that's still being looked up has none)
  let stack = $state<Panes>()

  const count = (n: number) => Math.round(n).toLocaleString('en-US')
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
  /// Whether the lists (files, peers, trackers) are in yet. Hundreds of files and peers take
  /// long enough to build that opening the details felt ignored: what says whose details
  /// these are is drawn first, and the lists once that is on the screen.
  let listed = $state(false)
  $effect(() => {
    let frame = requestAnimationFrame(() => (frame = requestAnimationFrame(() => (listed = true))))
    return () => cancelAnimationFrame(frame)
  })
  /// the peers a paused torrent had when it stopped
  let keptPeers = $derived(torrent.kind === 'paused' ? torrent.peers : [])
  let polledFiles = $derived(isKnown(torrent) ? torrent.files.map((f) => f.selected) : [])
  const files = new Requested(
    () => polledFiles,
    (asked, polled) => asked.every((on, i) => on === polled[i]),
  )
  let polledPriorities = $derived(isKnown(torrent) ? torrent.files.map((f) => f.priority) : [])
  const priorities = new Requested(
    () => polledPriorities,
    (asked, polled) => asked.every((p, i) => p === polled[i]),
  )
  const sequential = new Requested(() => isKnown(torrent) && torrent.sequential)
  const edgesFirst = new Requested(() => isKnown(torrent) && torrent.edges_first)
  const superSeed = new Requested(() => isKnown(torrent) && torrent.super_seed)

  // The panel stays when another torrent is shown: building it anew, tables and menus and
  // all, was most of what a click on another torrent took. What is one torrent's and not the
  // next one's goes instead: what was asked of it, where its lists were scrolled to, and (by
  // the `key` blocks below) its figures, which would otherwise roll over from the last one's.
  let root = $state<HTMLElement>()
  /// which torrent, as something that changes only when it's another one: `torrent` itself is
  /// a new object at every poll
  let shown = $derived(torrent.id)
  $effect.pre(() => {
    void shown
    for (const asked of [files, priorities, sequential, edgesFirst, superSeed]) asked.forget()
  })
  $effect(() => {
    void shown
    const top = untrack(() => root)
    for (const box of [top?.parentElement, ...(top?.querySelectorAll('*') ?? [])]) if (box?.scrollTop) box.scrollTop = 0
  })
</script>

<!-- a figure with what it is above it, for the row of them under the progress bar -->
{#snippet figure(label: string)}
  <dt class="text-xs text-muted-foreground">{label}</dt>
{/snippet}

<!-- at least as tall as the room it has, so the sections at its foot have the rest to fill -->
<div bind:this={root} class="flex min-h-full flex-col gap-4">
  <header class="flex min-w-0 items-baseline gap-3">
    <h2 class="min-w-0 truncate text-base font-semibold select-text" title={name}>{name}</h2>
    <span class={['shrink-0', torrent.kind === 'failed' ? 'text-destructive' : 'text-muted-foreground']}>{#key shown}<Flip text={stateOf(torrent)} />{/key}</span>
    <div class="ml-auto flex shrink-0 items-center gap-1 self-center">
      {#if stack}
        <!-- here and not under the sections, which keep all the room below for themselves -->
        <DropdownMenu.Root>
          <DropdownMenu.Trigger>
            {#snippet child({ props })}
              <Button {...props} variant="ghost" size="icon-xs" title="sections: which show, and back to how they came"><LayoutList /></Button>
            {/snippet}
          </DropdownMenu.Trigger>
          <DropdownMenu.Content align="end" class="w-max min-w-52">
            {#each stack.sections() as { key, label, shown } (key)}
              <DropdownMenu.CheckboxItem closeOnSelect={false} checked={shown} onCheckedChange={(on) => stack?.show(key, on)}>{label}</DropdownMenu.CheckboxItem>
            {/each}
            <DropdownMenu.Separator />
            <!-- a moment later: done at once it disables this item under the click, and a
                 click on a disabled item doesn't close the menu -->
            <DropdownMenu.Item disabled={stack.untouched()} onclick={() => setTimeout(() => stack?.reset())}>Reset sections</DropdownMenu.Item>
          </DropdownMenu.Content>
        </DropdownMenu.Root>
      {/if}
      <Button variant="ghost" size="icon-xs" title="close the details" onclick={onclose}><X /></Button>
    </div>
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
    {#key shown}
    <ProgressBar fraction={progressOf(torrent) ?? 0} done={false} tall />
    <div class="text-muted-foreground tabular-nums"><Num value={torrent.checked_pieces} /> of {count(torrent.total_pieces)} pieces checked</div>
    {/key}
  {:else if torrent.kind === 'moving'}
    {#key shown}
    <ProgressBar fraction={progressOf(torrent) ?? 0} done={false} tall />
    <div class="flex min-w-0 items-center gap-3">
      <span class="shrink-0 text-muted-foreground">Moving to</span>
      <MiddleTruncate text={torrent.to} class="min-w-0 select-text" />
    </div>
    <div class="flex min-w-0 items-center gap-3">
      <span class="shrink-0 text-muted-foreground">from</span>
      <MiddleTruncate text={torrent.root} class="min-w-0 select-text" />
    </div>
    <div class="text-muted-foreground tabular-nums">
      {#if torrent.total_bytes > 0}
        <Num value={torrent.moved_bytes} format={humanBytes} /> of {humanBytes(torrent.total_bytes)} copied. The files stay where they are until the copy is whole.
      {:else}
        Moving…
      {/if}
    </div>
    {/key}
  {:else}
    {@const left = timeLeft(torrent)}
    {#key shown}
    <ProgressBar fraction={progressOf(torrent) ?? 0} done={torrent.completed} tall />
    <!-- under the bar and as long as it, short of the figure at its end -->
    {#if pieces}<div class="-mt-1.5 mr-11"><PieceBar map={pieces} /></div>{/if}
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
        <!-- two columns' worth: the figure and its line don't fit one -->
        <div class="col-span-2">
          {@render figure('Speed')}
          <dd data-speed><Rate of={`torrent ${torrent.id} down`} value={torrent.download_bps} wide /></dd>
        </div>
        <div>
          {@render figure('Time left')}
          <dd title={TIME_LEFT_MEANS}>{#if left === null}Unknown{:else}<Whisker {left} />{/if}</dd>
        </div>
      {/if}
      <!-- two columns' worth while it's being shared: the total, and the rate with its line -->
      <div class={torrent.kind === 'downloading' ? 'col-span-2' : undefined}>
        {@render figure('Shared')}
        <dd>
          <Num value={torrent.uploaded} format={humanBytes} />
          {#if torrent.kind === 'downloading'}<span class="text-muted-foreground">at <Rate of={`torrent ${torrent.id} up`} value={torrent.upload_bps} /></span>{/if}
        </dd>
      </div>
      <div title="shared, over the torrent's size">
        {@render figure('Ratio')}
        <dd><Num value={torrent.total_size ? torrent.uploaded / torrent.total_size : 0} format={(n) => n.toFixed(2)} /></dd>
      </div>
      {#if swarm}
        <!-- two columns' worth: it's two figures, and breaking between them reads badly -->
        <div
          class="col-span-2 whitespace-nowrap"
          title="the largest counts any tracker reports{swarm.downloaded === null ? '' : `; downloaded ${count(swarm.downloaded)} times`}"
        >
          {@render figure('Swarm')}
          <dd><Num value={swarm.seeders} format={count} /> seeds, <Num value={swarm.leechers} format={count} /> leechers</dd>
        </div>
      {/if}
      <div>
        {@render figure('Pieces')}
        <dd><Num value={torrent.verified_pieces} format={count} /> of {count(torrent.total_pieces)}</dd>
      </div>
      <div title="received and thrown away: sent twice, or part of a piece that failed its check">
        {@render figure('Wasted')}
        <dd><Num value={torrent.wasted} format={humanBytes} /></dd>
      </div>
    </dl>

    {#if torrent.feed}
      <div
        class="text-muted-foreground select-text"
        title="BEP 46: the torrent named by this ed25519 key's DHT item, polled hourly; key {torrent.feed.key}{torrent.feed.salt ? `, salt ` + torrent.feed.salt : ''}"
      >
        Updates through DHT key {torrent.feed.key.slice(0, 8)}…{#if torrent.feed.seq !== null}, at seq {torrent.feed.seq}{/if}{#if torrent.feed.superseded !== null}; superseded
          by seq {torrent.feed.superseded}, seeding until removed{/if}
      </div>
    {/if}

    <div class="flex min-w-0 items-center gap-3">
      <span class="shrink-0 text-muted-foreground">Saved in</span>
      <MiddleTruncate text={torrent.root} class="min-w-0 select-text" />
      <Button variant="outline" size="xs" class="shrink-0" onclick={onreveal}><FolderOpen />{REVEAL}</Button>
      <Button variant="outline" size="xs" class="shrink-0" onclick={onmove}><FolderInput />Move to…</Button>
    </div>
    {#if moveError}
      <div role="alert" class="flex min-w-0 items-start gap-2 rounded-md border border-destructive/40 bg-destructive/5 px-3 py-2 text-destructive" transition:tuck>
        <TriangleAlert class="mt-0.5 size-4 shrink-0" />
        <p class="min-w-0 flex-1 select-text [overflow-wrap:anywhere]">{moveError}</p>
        <Button variant="ghost" size="icon-xs" class="shrink-0" title="dismiss" onclick={ondismissmoveerror}><X /></Button>
      </div>
    {/if}

    <div class="flex flex-wrap items-center gap-x-6 gap-y-2">
      <div class="flex items-center gap-2" title="pieces are fetched in order, so a video can be watched while it arrives">
        <Switch id="sequential" checked={sequential.value} onCheckedChange={(on) => sequential.ask(on, onsequential)} />
        <Label for="sequential">Download in order</Label>
      </div>
      <div class="flex items-center gap-2" title="the start and end of each file are fetched before the rest of it: a video keeps its index at one or the other, and can't be played without it">
        <Switch id="edges-first" checked={edgesFirst.value} onCheckedChange={(on) => edgesFirst.ask(on, onedgesfirst)} />
        <Label for="edges-first">First and last pieces first</Label>
      </div>
      <div class="flex items-center gap-2" title="once complete: a piece at a time to each peer, for the first seeder of a new torrent">
        <Switch id="super-seed" checked={superSeed.value} onCheckedChange={(on) => superSeed.ask(on, onsuperseed)} />
        <Label for="super-seed">Super-seeding</Label>
      </div>
    </div>
    {/key}

    <!-- the tabs wrap the stack whole: their list is one pane's heading and their panels its body -->
    <Tabs.Root bind:value={tab} class="flex flex-1 flex-col">
      <Panes
        bind:this={stack}
        name="details"
        panes={[
          { key: 'files', label: 'Files', height: 160 },
          // a torrent that isn't running announces to nobody, and has no peers but the ones a
          // paused one is remembered to have had
          ...(torrent.kind === 'downloading' || keptPeers.length > 0 ? [{ key: 'swarm', label: 'Peers and trackers', height: 256 }] : []),
        ]}
      >
        {#snippet heading(key)}
          {#if key === 'files'}
            <h3 class="font-medium">Files <span class="font-normal text-muted-foreground">{shownFiles.length}</span></h3>
          {:else if torrent.kind === 'downloading'}
            <Tabs.List>
              <Tabs.Trigger value="peers">Peers ({torrent.peers.length})</Tabs.Trigger>
              <Tabs.Trigger value="trackers">Trackers ({torrent.trackers.length})</Tabs.Trigger>
            </Tabs.List>
            {#if torrent.reach}<Reach reach={torrent.reach} {listening} />{/if}
          {:else}
            <h3 class="font-medium" title="It isn't connected to them now. They're the first it tries when it's resumed.">
              Peers when paused <span class="font-normal text-muted-foreground">{keptPeers.length}</span>
            </h3>
          {/if}
        {/snippet}
        {#snippet body(key)}
          {#if !listed}
            <!-- the lists come a frame after the rest (see `listed`); as many rows stand in for
                 one as it has, up to what a section shows -->
            {@const swarming = !isKnown(torrent) ? 0 : tab === 'trackers' && torrent.kind === 'downloading' ? torrent.trackers.length : torrent.peers.length}
            {@const coming = key === 'files' ? shownFiles.length : swarming}
            {#if coming > 0}<Skeleton rows={Math.min(coming, 8)} />{/if}
          {:else if key === 'files'}
            {#if isKnown(torrent)}
              {#key shown}
              <FileTree
                name={torrent.name}
                files={torrent.files}
                selected={files.value}
                priorities={priorities.value}
                onchange={(next) => files.ask(next, onselectfiles)}
                onpriorities={(next) => priorities.ask(next, onpriorities)}
                {onrename}
                progress
              />
              {/key}
            {/if}
          {:else if torrent.kind === 'downloading'}
            <Tabs.Content value="trackers">
              <TrackerTable
                of={shown}
                trackers={torrent.trackers}
                private={torrent.private}
                onadd={onaddtracker}
                onremove={onremovetracker}
                {onreannounce}
              />
            </Tabs.Content>
            <Tabs.Content value="peers">
              <PeerTable of={shown} peers={torrent.peers} />
            </Tabs.Content>
          {:else}
            <PeerTable of={shown} peers={keptPeers} stopped />
          {/if}
        {/snippet}
      </Panes>
    </Tabs.Root>

  {/if}
</div>
