<script lang="ts">
  // The connected peers, in a sortable, resizable table (see DataTable). `stopped` is for the
  // peers a paused torrent had: the same table, faint, since nobody in it is connected now.
  import type { Peer } from './api'
  import { TRANSPORTS, peerFlagPlaces, peerFlags } from './api'
  import { countries } from './countries.svelte'
  import DataTable, { type Column } from './DataTable.svelte'
  import { humanBytes, percent } from './format'
  import Num from './Num.svelte'
  import Rate from './Rate.svelte'

  /// `of`: whose peers, which a table that outlives a torrent's details is told (see DataTable)
  let { peers, of, stopped = false }: { peers: Peer[]; of?: unknown; stopped?: boolean } = $props()

  $effect(() => countries.want(peers.map((p) => p.addr)))

  /** where a peer is, beside its address: there when the settings ask for it */
  const country: Column<Peer> = { key: 'country', label: 'Country', width: 72, class: 'truncate', value: (p) => countries.of(p.addr) ?? null }
  let columns = $derived<Column<Peer>[]>([
    { key: 'addr', label: 'Address', width: 200, class: 'truncate font-mono select-text', value: (p) => p.addr },
    ...(countries.on ? [country] : []),
    { key: 'client', label: 'Client', width: 150, class: 'truncate', value: (p) => p.client },
    { key: 'transport', label: 'Connection', width: 84, title: 'What carries the connection to each peer', value: (p) => TRANSPORTS[p.transport].name },
    { key: 'has', label: 'Has', width: 56, right: true, value: (p) => p.progress },
    { key: 'down', label: 'Down', width: 145, right: true, value: (p) => p.download_bps },
    { key: 'up', label: 'Up', width: 145, right: true, value: (p) => p.upload_bps },
    {
      key: 'flags',
      label: 'Flags',
      width: 64,
      title: 'What the connection to each peer is doing; hover a flag for what it means',
      class: 'font-mono',
      value: (p) => peerFlags(p),
    },
  ])
</script>

<!-- a table's columns are the ones it started with, so one more or fewer is a table anew -->
{#key countries.on}
<DataTable
  name="peers"
  {of}
  rows={peers}
  rowKey={(p) => p.addr}
  {columns}
  class={stopped ? 'text-xs text-muted-foreground' : 'text-xs'}
>
  {#snippet cell(peer, col)}
    {#if col.key === 'addr'}
      <!-- IPv4 addresses line up at the colon: the address right-aligned in room for the
           longest one, so the ports make a column of their own. An IPv6 address is far
           longer and starts at the left. -->
      {@const v4 = /^(\d+\.\d+\.\d+\.\d+)(:\d+)$/.exec(peer.addr)}
      <span title={peer.addr}>
        {#if v4}<span class="inline-block w-[15ch] text-right">{v4[1]}</span>{v4[2]}{:else}{peer.addr}{/if}
      </span>
    {:else if col.key === 'country'}
      {@const code = countries.of(peer.addr)}
      {#if code}
        <span class="inline-flex items-center gap-1.5" title={countries.name(code)}>
          {#if countries.flag(code)}
            <!-- the hairline keeps a flag with a white edge from running into a light page -->
            <img src={countries.flag(code)} alt="" class="h-3 w-4 shrink-0 rounded-[2px] object-cover ring-1 ring-foreground/15" />
          {/if}
          <span class="uppercase">{code}</span>
        </span>
      {/if}
    {:else if col.key === 'client'}
      <span title={peer.client}>{peer.client}</span>
    {:else if stopped && !peer.client}
      <!-- one from an earlier run: its address is all that was kept -->
    {:else if col.key === 'transport'}
      <span title={TRANSPORTS[peer.transport].meaning}>{TRANSPORTS[peer.transport].name}</span>
    {:else if col.key === 'has'}
      <Num value={peer.progress * 100} format={percent} />
    {:else if col.key === 'down'}
      <span title="{humanBytes(peer.downloaded)} in total"><Rate of={`peer ${of} ${peer.addr} down`} value={peer.download_bps} /></span>
    {:else if col.key === 'up'}
      <span title="{humanBytes(peer.uploaded)} in total"><Rate of={`peer ${of} ${peer.addr} up`} value={peer.upload_bps} /></span>
    {:else}
      <!-- a place per flag, so each flag is in line down the table; hovering one says what it
           means, and anywhere else in the cell says them all -->
      {@const places = peerFlagPlaces(peer)}
      <span title={places.filter((p) => p.letter).map((p) => p.meaning).join('\n')}>
        {#each places as place, at (at)}<span class="inline-block w-[1.25ch] text-center" title={place.meaning || undefined}>{place.letter}</span>{/each}
      </span>
    {/if}
  {/snippet}
</DataTable>
{/key}
