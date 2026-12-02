<script lang="ts">
  // What became of the peers a torrent tried, beside the count of those it's connected to:
  // most of any swarm can't be reached, and without this a table of thirty peers looks like a
  // swarm of thirty. One quiet line for that; the line opens what's behind it, by reason, for
  // someone deciding whether it's their port, their network or their settings.
  import * as Popover from '$lib/components/ui/popover'
  import type { Reach } from './api'
  import Num from './Num.svelte'

  /// `listening`: whether peers can dial us at all, which they can't through a proxy
  let { reach, listening = true }: { reach: Reach; listening?: boolean } = $props()

  const count = (n: number) => Math.round(n).toLocaleString('en-US')

  /** why a dial fails, the commonest in a healthy swarm first */
  let reasons = $derived(
    [
      { key: 'no_answer', label: 'No answer', n: reach.no_answer, means: 'Nothing came back: offline by now, or behind a firewall or router that drops callers it didn’t call first.' },
      { key: 'turned_away', label: 'Turned us away', n: reach.turned_away, means: 'It answered, then hung up before the handshake was done. Mostly a peer with no room for another.' },
      { key: 'refused', label: 'Refused', n: reach.refused, means: 'The machine is there and nothing listens on that port: the client has quit.' },
      { key: 'no_route', label: 'No route', n: reach.no_route, means: 'This network can’t get to the address at all. Usually IPv6 peers, on a connection without IPv6.' },
      { key: 'other', label: 'Other', n: reach.other, means: 'Failed some other way.' },
    ].filter((r) => r.key !== 'other' || r.n > 0),
  )
  let failed = $derived(reach.no_answer + reach.turned_away + reach.refused + reach.no_route + reach.other)
  let total = $derived(reach.connected + reach.trying + failed)

  /** the one thing here that points at a setting, when the figures do */
  let hint = $derived.by(() => {
    if (reach.limit !== null && reach.connected + reach.trying >= reach.limit)
      return `At the limit of ${count(reach.limit)} peers per torrent, set in Settings; no more are tried.`
    if (listening && reach.incoming === 0 && reach.connected >= 20)
      return 'Nobody has called in. If that lasts, your port isn’t open to the outside: the status bar says how its mapping went.'
    return null
  })
</script>

{#snippet row(label: string, n: number, means: string, sub = false)}
  <div class={['contents', sub && 'text-muted-foreground']} title={means}>
    <dt class={sub ? 'pl-3' : undefined}>{label}</dt>
    <dd class="text-right"><Num value={n} format={count} /></dd>
  </div>
{/snippet}

{#if reach.trying + failed > 0}
  <Popover.Root>
    <Popover.Trigger data-reach title="what became of the peers it tried; click for why" onpointerdown={(e: PointerEvent) => e.stopPropagation()}>
      {#snippet child({ props })}
        <button
          {...props}
          class="min-w-0 cursor-pointer truncate rounded-sm px-1.5 py-0.5 text-xs text-muted-foreground tabular-nums outline-none hover:bg-muted hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring data-[state=open]:bg-muted data-[state=open]:text-foreground"
        >
          {#if reach.trying > 0}<Num value={reach.trying} format={count} /> trying{/if}{reach.trying > 0 && failed > 0 ? ' · ' : ''}{#if failed > 0}<Num value={failed} format={count} /> didn’t connect{/if}
        </button>
      {/snippet}
    </Popover.Trigger>
    <Popover.Content align="start">
      <div class="text-xs">
      <div class="mb-2 text-muted-foreground">Of <Num value={total} format={count} /> peers so far</div>
      <!-- connected, being tried, and the rest: how much of a swarm answers, at a glance -->
      <div class="mb-3 flex h-1.5 gap-px overflow-hidden rounded-full bg-muted" aria-hidden="true">
        <div class="grow-(--n) bg-primary transition-grow duration-500" style:--n={reach.connected}></div>
        <div class="grow-(--n) bg-primary/40 transition-grow duration-500" style:--n={reach.trying}></div>
        <div class="grow-(--n) bg-muted-foreground/40 transition-grow duration-500" style:--n={failed}></div>
      </div>
      <dl class="grid grid-cols-[1fr_auto] gap-x-4 gap-y-1 tabular-nums">
        {@render row('Connected', reach.connected, 'Connected now.')}
        {@render row('called us', reach.incoming, 'Of those connected, the ones that dialled us. That takes a port open to the outside.', true)}
        {@render row('Trying', reach.trying, 'Being dialled, or waiting their turn to be.')}
        {@render row('Didn’t connect', failed, 'Each is tried again later, less and less often.')}
        {#each reasons as r (r.key)}{@render row(r.label, r.n, r.means, true)}{/each}
      </dl>
      {#if hint}<p class="mt-3 border-t pt-2 text-muted-foreground">{hint}</p>{/if}
      </div>
    </Popover.Content>
  </Popover.Root>
{/if}
