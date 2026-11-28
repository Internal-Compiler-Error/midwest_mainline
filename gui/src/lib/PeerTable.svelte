<script lang="ts">
  // The connected peers, in a sortable, resizable table (see DataTable).
  import type { Peer } from './api'
  import { peerFlags } from './api'
  import DataTable, { type Column } from './DataTable.svelte'
  import { humanBytes, percent, rate } from './format'
  import Num from './Num.svelte'

  let { peers, onpeer }: { peers: Peer[]; onpeer?: (addr: string) => void } = $props()

  const columns: Column<Peer>[] = [
    { key: 'addr', label: 'Address', width: 200, class: 'truncate font-mono select-text', value: (p) => p.addr },
    { key: 'client', label: 'Client', width: 150, class: 'truncate', value: (p) => p.client },
    { key: 'has', label: 'Has', width: 56, right: true, value: (p) => p.progress },
    { key: 'down', label: 'Down', width: 110, right: true, value: (p) => p.download_bps },
    { key: 'up', label: 'Up', width: 110, right: true, value: (p) => p.upload_bps },
    {
      key: 'flags',
      label: 'Flags',
      width: 64,
      title: 'D/d: we download from it (d: choked). U/u: it downloads from us (u: we choke it). E: encrypted. T: uTP',
      class: 'font-mono',
      value: (p) => peerFlags(p),
    },
  ]
</script>

<DataTable
  name="peers"
  rows={peers}
  rowKey={(p) => p.addr}
  {columns}
  class="text-xs"
  onrow={onpeer && ((p) => onpeer(p.addr))}
  rowTitle="show this peer in Traces"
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
    {:else if col.key === 'client'}
      <span title={peer.client}>{peer.client}</span>
    {:else if col.key === 'has'}
      <Num value={peer.progress * 100} format={percent} />
    {:else if col.key === 'down'}
      <span title="{humanBytes(peer.downloaded)} in total"><Num value={peer.download_bps} format={rate} /></span>
    {:else if col.key === 'up'}
      <span title="{humanBytes(peer.uploaded)} in total"><Num value={peer.upload_bps} format={rate} /></span>
    {:else}
      {peerFlags(peer)}
    {/if}
  {/snippet}
</DataTable>
