<script lang="ts">
  // The session at a glance, for the right of the footer: total rates, and the interface or
  // proxy everything goes through when one is chosen (a VPN user's reassurance, or their
  // warning when it's down). With diagnostics on, the DHT and whether the router forwards
  // our port as well.
  import type { Status } from './api'
  import Flip from './Flip.svelte'
  import { rate } from './format'
  import Num from './Num.svelte'

  let { status, diagnostics = false }: { status: Status; /** the DHT and the port mapping show too */ diagnostics?: boolean } = $props()

  const MAPPING: Record<Status['port_mapping'], [label: string, title: string]> = {
    off: ['no mapping', 'port mapping is off in the settings'],
    searching: ['mapping…', 'asking the router to forward the port'],
    mapped: ['mapped', 'the router forwards the port'],
    unavailable: ['not mapped', 'the router answers neither NAT-PMP nor UPnP; forward the port by hand for inbound peers'],
  }

  let mapping = $derived(MAPPING[status.port_mapping])
  let mappingTitle = $derived(
    status.port_mapping === 'mapped' && status.external_ip ? `${mapping[1]}; external address ${status.external_ip}` : mapping[1],
  )
</script>

<!-- its items wrap too, each kept whole, for a window too narrow for them in a row -->
<span class="ml-auto flex flex-wrap justify-end gap-x-4 text-xs whitespace-nowrap text-muted-foreground tabular-nums">
  <span>↓ <Num value={status.download_bps} format={rate} /> ↑ <Num value={status.upload_bps} format={rate} /></span>
  {#if status.interface}
    {#if status.interface.up}
      <span title="all traffic goes through this interface">via {status.interface.name}</span>
    {:else}
      <span class="font-medium text-destructive" title="the chosen interface is down: nothing is sent or received until it's back">
        {status.interface.name} is down
      </span>
    {/if}
  {/if}
  {#if status.proxy}
    <span
      title={`proxy ${status.proxy.address} carries ${[status.proxy.trackers && 'trackers and web seeds', status.proxy.peers && 'peers']
        .filter(Boolean)
        .join(', ') || 'nothing'}${status.proxy.peers ? '; the DHT, uTP and inbound connections are off' : ''}`}
    >
      proxied
    </span>
  {/if}
  {#if diagnostics}
    <span title="nodes in the DHT routing table">DHT {#if status.dht_nodes === null}off{:else}<Num value={status.dht_nodes} /> nodes{/if}</span>
    <span title={mappingTitle}>port {status.listen_port} · <Flip text={mapping[0]} /></span>
  {/if}
</span>
