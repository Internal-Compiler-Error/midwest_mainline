<script lang="ts">
  // Where a torrent's peers come from: its trackers and the DHT, how each is doing, and the
  // swarm as each counts it. Sortable and resizable (see DataTable). Trackers can be added
  // (not to a private torrent), taken off, and asked for peers out of turn, which a tracker
  // announced to a moment ago refuses with when it can be asked again; the DHT is no tracker.
  // Trackers that peers told us of (BEP 28) are marked, and aren't the user's to take off.
  import Plus from '@lucide/svelte/icons/plus'
  import RefreshCw from '@lucide/svelte/icons/refresh-cw'
  import X from '@lucide/svelte/icons/x'
  import { Button } from '$lib/components/ui/button'
  import { Input } from '$lib/components/ui/input'
  import type { Tracker } from './api'
  import { DataTable, type Column } from '$lib/components/ui/data-table'
  import { wait } from './format'
  import { tuck } from './motion'

  let {
    trackers,
    of,
    private: closed,
    onadd,
    onremove,
    onreannounce,
  }: {
    trackers: Tracker[]
    /** whose trackers: what was typed or said about another's doesn't carry over */
    of?: unknown
    /** BEP 27: no tracker can be added */
    private: boolean
    /** rejects with the sentence to show */
    onadd: (url: string) => Promise<void>
    onremove: (tracker: string) => Promise<void>
    /** one tracker, or with null every one; rejects with the sentence to show */
    onreannounce: (tracker: string | null) => Promise<void>
  } = $props()

  const isDht = (t: Tracker) => t.url.startsWith('DHT')
  const status = (t: Tracker) => {
    if (t.state === 'failed') return t.error ?? 'failed'
    // BEP 31's `retry in: never`
    if (t.state === 'refused') return t.error ? `told never to retry: ${t.error}` : 'told never to retry'
    return t.state === 'working' ? 'working' : 'waiting'
  }
  const count = (n: number | null) => (n === null ? '' : n.toLocaleString('en-US'))
  /** a tracker by its host, which is what tells trackers apart at a glance */
  const host = (tracker: string) => {
    try {
      return new URL(tracker).host || tracker
    } catch {
      return tracker
    }
  }

  let url = $state('')
  /// what came of the last thing asked of a tracker, until the next or a little while
  let note = $state<{ text: string; refused: boolean } | null>(null)
  let clearing: ReturnType<typeof setTimeout> | undefined
  function tell(text: string, refused: boolean) {
    note = { text, refused }
    clearTimeout(clearing)
    clearing = setTimeout(() => (note = null), 8000)
  }
  const reason = (e: unknown) => (e instanceof Error ? e.message : String(e))
  /// as something that changes only when it's another's: a prop is looked up anew whenever
  /// anything it's worked out from changes, which for a torrent is every poll
  let whose = $derived(of)
  $effect.pre(() => {
    void whose
    clearTimeout(clearing)
    ;[url, note] = ['', null]
  })

  async function add(e: SubmitEvent) {
    e.preventDefault()
    const asked = url.trim()
    if (!asked) return
    try {
      await onadd(asked)
      url = ''
      tell(`Added ${host(asked)}; asking it for peers.`, false)
    } catch (e) {
      tell(reason(e), true)
    }
  }

  async function announce(tracker: string | null) {
    try {
      await onreannounce(tracker)
      tell(tracker === null ? 'Asking every tracker for peers.' : `Asking ${host(tracker)} for peers.`, false)
    } catch (e) {
      tell(tracker === null ? reason(e) : `${host(tracker)}: ${reason(e)}`, true)
    }
  }

  let anyTracker = $derived(trackers.some((t) => t.reannounce.kind !== 'never'))

  const columns: Column<Tracker>[] = [
    { key: 'url', label: 'Source', width: 340, class: 'truncate select-text', value: (t) => t.url },
    { key: 'status', label: 'Status', width: 170, class: 'truncate', value: status },
    { key: 'peers', label: 'Peers', width: 80, right: true, title: 'peers this source has given us', value: (t) => t.peers },
    { key: 'seeds', label: 'Seeds', width: 90, right: true, title: 'peers with the whole torrent, as this source counts them', value: (t) => t.seeders },
    { key: 'leechers', label: 'Leechers', width: 90, right: true, title: 'peers still downloading, as this source counts them', value: (t) => t.leechers },
    {
      key: 'completed',
      label: 'Completed',
      width: 100,
      right: true,
      title: 'times the torrent has been downloaded in full, as this tracker counts them',
      value: (t) => t.downloaded,
    },
    { key: 'next', label: 'Next announce', width: 140, right: true, title: 'when this source is asked for peers again', value: (t) => t.next_announce_secs },
  ]
</script>

<div class="flex flex-col gap-2">
  <div class="flex flex-wrap items-center gap-2">
    {#if closed}
      <p class="min-w-0 flex-1 text-xs text-muted-foreground">
        Private torrent: its peers come only from the trackers it came with, so no other can be added.
      </p>
    {:else}
      <form class="flex min-w-48 flex-1 items-center gap-2" onsubmit={add}>
        <Input
          bind:value={url}
          data-mono
          data-compact
          class="h-7 flex-1"
          placeholder="a tracker to add: udp://… or https://…"
          aria-label="tracker to add"
          autocomplete="off"
          spellcheck={false}
        />
        <Button type="submit" variant="outline" size="xs" class="shrink-0" disabled={!url.trim()}><Plus />Add tracker</Button>
      </form>
    {/if}
    <Button
      variant="outline"
      size="xs"
      class="shrink-0"
      disabled={!anyTracker}
      title="ask every tracker for peers now, rather than at its next announce"
      onclick={() => announce(null)}><RefreshCw />Announce to all</Button
    >
  </div>
  {#if note}
    <p class={['text-xs select-text', note.refused ? 'text-destructive' : 'text-muted-foreground']} role="status" transition:tuck>{note.text}</p>
  {/if}

  <DataTable name="trackers" {of} rows={trackers} rowKey={(t) => t.url} {columns} small actionsWidth={60}>
    {#snippet cell(tracker, col)}
      {#if col.key === 'url'}
        <span title={tracker.url}>{tracker.url}</span>
        {#if tracker.from_peers}
          <span class="text-muted-foreground" title="a peer in the swarm uses this tracker; it isn't kept with the torrent"> · from peers</span>
        {/if}
      {:else if col.key === 'status'}
        <span
          class={[tracker.state === 'pending' && 'text-muted-foreground', (tracker.state === 'failed' || tracker.state === 'refused') && 'text-destructive']}
          title={status(tracker)}>{status(tracker)}</span
        >
      {:else if col.key === 'peers'}
        {count(tracker.peers)}
      {:else if col.key === 'seeds'}
        <!-- the DHT's is an estimate, from the bloom filters of the nodes nearest the hash (BEP 33) -->
        <span title={isDht(tracker) && tracker.seeders !== null ? 'an estimate' : undefined}>
          {isDht(tracker) && tracker.seeders !== null ? '~' : ''}{count(tracker.seeders)}
        </span>
      {:else if col.key === 'leechers'}
        <span title={isDht(tracker) && tracker.leechers !== null ? 'an estimate' : undefined}>
          {isDht(tracker) && tracker.leechers !== null ? '~' : ''}{count(tracker.leechers)}
        </span>
      {:else if col.key === 'completed'}
        {count(tracker.downloaded)}
      {:else}
        <span class="text-muted-foreground">{tracker.next_announce_secs === null ? '' : wait(tracker.next_announce_secs)}</span>
      {/if}
    {/snippet}
    {#snippet actions(tracker)}
      <!-- As tall as a button in every row, the ones with no button too (the DHT, a tracker
           from peers that can't be asked): a long table takes all its rows to be one height. -->
      <span class="inline-flex h-6 items-center gap-1 align-middle">
        {#if tracker.tracker !== null}
          {@const listed = tracker.tracker}
          {#if tracker.reannounce.kind !== 'never'}
            <!-- left clickable while it's too soon: the answer then says when it won't be -->
            <Button
              variant="ghost"
              size="icon-xs"
              title={tracker.reannounce.kind === 'after'
                ? `announced to a moment ago; it can be asked again in ${wait(tracker.reannounce.secs)}`
                : 'ask this tracker for peers now'}
              onclick={() => announce(listed)}><RefreshCw class={tracker.reannounce.kind === 'after' ? 'text-muted-foreground group-hover/button:text-foreground' : undefined} /></Button
            >
          {/if}
          {#if !tracker.from_peers}
            <Button variant="ghost" size="icon-xs" title="remove this tracker" onclick={() => onremove(listed)}><X /></Button>
          {/if}
        {/if}
      </span>
    {/snippet}
  </DataTable>
</div>
