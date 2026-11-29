<script lang="ts">
  // The session at a glance, for the right of the footer: total rates, the interface
  // everything is bound to (when one is chosen), the DHT, and whether the router forwards
  // our port.
  import type { Status } from './api'
  import Flip from './Flip.svelte'
  import Rate from './Rate.svelte'
  import Num from './Num.svelte'

  let { status }: { status: Status } = $props()

  const MAPPING: Record<Status['port_mapping'], [label: string, title: string]> = {
    off: ['no mapping', 'port mapping is off in the settings'],
    searching: ['mapping…', 'asking the router to forward the port'],
    mapped: ['mapped', 'the router forwards the port'],
    unavailable: ['not mapped', 'the router answers neither NAT-PMP nor UPnP; forward the port by hand for inbound peers'],
  }

  let blocklist = $derived(status.blocklist.file)
  let blockedTitle = $derived(
    blocklist?.state === 'loaded'
      ? `${blocklist.ranges.toLocaleString()} ranges from ${blocklist.path}${blocklist.skipped ? `, ${blocklist.skipped.toLocaleString()} lines skipped` : ''}` +
          (status.blocklist.addresses ? `, and ${status.blocklist.addresses} addresses from the settings` : '')
      : '',
  )
  /// three significant figures, like the rest of the bar; the exact count is in the tooltip
  const count = (n: number) => Math.round(n).toLocaleString(undefined, { maximumSignificantDigits: 3 })

  let mapping = $derived(MAPPING[status.port_mapping])
  let mappingTitle = $derived(
    status.port_mapping === 'mapped' && status.external_ip ? `${mapping[1]}; external address ${status.external_ip}` : mapping[1],
  )
</script>

<!-- its items wrap too, each kept whole, for a window too narrow for them in a row -->
<span class="ml-auto flex flex-wrap justify-end gap-x-4 text-xs whitespace-nowrap text-muted-foreground tabular-nums">
  <span>↓ <Rate of="session down" value={status.download_bps} /> ↑ <Rate of="session up" value={status.upload_bps} /></span>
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
  {#if blocklist?.state === 'failed'}
    <span class="font-medium text-destructive" title={`${blocklist.path} can't be read (${blocklist.error}); it blocks nothing`}>blocklist unreadable</span>
  {:else if blocklist?.state === 'loaded'}
    <span title={blockedTitle}>blocking <Num value={blocklist.ranges} format={count} /> ranges</span>
  {:else if blocklist?.state === 'loading'}
    <span title={`reading ${blocklist.path}`}>reading blocklist…</span>
  {/if}
  <span title="nodes in the DHT routing table">DHT {#if status.dht_nodes === null}off{:else}<Num value={status.dht_nodes} /> nodes{/if}</span>
  <span title={mappingTitle}>port {status.listen_port} · <Flip text={mapping[0]} /></span>
</span>
