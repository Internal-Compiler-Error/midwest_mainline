<script lang="ts">
  // Where a torrent's peers come from: its trackers and the DHT, how each is doing, and the
  // swarm as each counts it. Sortable and resizable (see DataTable).
  import type { Tracker } from './api'
  import DataTable, { type Column } from './DataTable.svelte'

  let { trackers }: { trackers: Tracker[] } = $props()

  const isDht = (t: Tracker) => t.url.startsWith('DHT')
  const status = (t: Tracker) => (t.state === 'failed' ? (t.error ?? 'failed') : t.state === 'working' ? 'working' : 'waiting')
  const count = (n: number | null) => (n === null ? '' : n.toLocaleString('en-US'))

  /// How long until the next announce, said as coarsely as it matters: to the minute until
  /// the last one, then to the second. A figure that ticks every second for half an hour
  /// draws the eye to the least important thing in the row.
  function wait(secs: number | null): string {
    if (secs === null) return ''
    if (secs <= 0) return 'now'
    if (secs < 60) return `${secs} s`
    const minutes = Math.round(secs / 60)
    return minutes < 60 ? `${minutes} min` : `${Math.floor(minutes / 60)} h ${minutes % 60} min`
  }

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

<DataTable name="trackers" rows={trackers} rowKey={(t) => t.url} {columns} class="text-xs">
  {#snippet cell(tracker, col)}
    {#if col.key === 'url'}
      <span title={tracker.url}>{tracker.url}</span>
    {:else if col.key === 'status'}
      <span
        class={[tracker.state === 'pending' && 'text-muted-foreground', tracker.state === 'failed' && 'text-destructive']}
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
      <span class="text-muted-foreground">{wait(tracker.next_announce_secs)}</span>
    {/if}
  {/snippet}
</DataTable>
