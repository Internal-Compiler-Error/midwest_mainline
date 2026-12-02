<script lang="ts">
  // Edits a copy of the settings and saves on OK; the port, the interface, the proxy, the DHT, uTP and
  // port mapping switches, and the obfuscation choices only take effect after a restart, which
  // the dialog says when they changed.
  import Palette from '@lucide/svelte/icons/palette'
  import X from '@lucide/svelte/icons/x'
  import { Button } from '$lib/components/ui/button'
  import * as Dialog from '$lib/components/ui/dialog'
  import { Input } from '$lib/components/ui/input'
  import { Label } from '$lib/components/ui/label'
  import * as Select from '$lib/components/ui/select'
  import { Switch } from '$lib/components/ui/switch'
  import { openUrl } from '@tauri-apps/plugin-opener'
  import * as api from './api'
  import { countries } from './countries.svelte'
  import Licences from './Licences.svelte'
  import Limit from './Limit.svelte'
  import MiddleTruncate from './MiddleTruncate.svelte'
  import { MODES, THEMES, theme } from './theme.svelte'
  import ThemePicker from './ThemePicker.svelte'
  import Tuning from './Tuning.svelte'
  import type { ClientId, ClientIds, NetworkInterface, Proxy, Settings, ShellSettings, Status, Tunable } from './api'

  type Obfuscation = Settings['encryption']
  const OUTGOING: Record<Obfuscation['outgoing'], string> = {
    plaintext: 'Plaintext only',
    plaintext_first: 'Plaintext, obfuscated if refused',
    mse_first: 'Obfuscated, plaintext if refused',
    mse: 'Obfuscated only',
  }
  const INCOMING: Record<Obfuscation['incoming'], string> = {
    plaintext: 'Plaintext only',
    either: 'Plaintext or obfuscated',
    mse: 'Obfuscated only',
  }
  const STREAM: Record<Obfuscation['stream'], string> = {
    plaintext: 'In the clear only',
    prefer_plaintext: 'In the clear, RC4 if the peer insists',
    prefer_rc4: 'RC4, in the clear if the peer insists',
    rc4: 'RC4 only',
  }
  const DEFAULT_OBFUSCATION: Obfuscation = { outgoing: 'plaintext_first', incoming: 'either', stream: 'prefer_plaintext' }

  const FILL: Record<ClientId['peer_id_fill'], string> = {
    bytes: 'Any bytes',
    url_safe: 'Letters, digits and -_.!~*()',
    base36_sum: 'Digits and lower-case letters, summing to a multiple of 36',
  }
  const OWN = ''
  const CUSTOM = 'custom'
  const sameClient = (a: ClientId, b: ClientId) =>
    a.peer_id_prefix === b.peer_id_prefix && a.peer_id_fill === b.peer_id_fill && a.name === b.name && a.user_agent === b.user_agent

  /** What the chosen combination costs or cuts off, most serious first; nothing for the default. */
  function consequences(o: Obfuscation): string[] {
    const out: string[] = []
    const dialsMse = o.outgoing !== 'plaintext'
    const takesMse = o.incoming !== 'plaintext'
    if (!dialsMse && !takesMse) {
      out.push('Peers that require obfuscation are out of reach, both ways.')
      return out
    }
    if (o.outgoing === 'plaintext') out.push("Peers that require obfuscation can't be dialled.")
    if (o.outgoing === 'mse') out.push("Peers with obfuscation turned off can't be dialled.")
    if (o.incoming === 'plaintext') out.push('Peers that open with obfuscation are turned away.')
    if (o.incoming === 'mse') out.push('Peers that open in plaintext are turned away, which is most of them.')
    if (o.stream === 'plaintext')
      out.push(
        o.outgoing === 'mse'
          ? "qBittorrent takes only RC4 after an obfuscated opening, so its peers can't be dialled at all."
          : 'qBittorrent takes only RC4 after an obfuscated opening, so an obfuscated connection with it fails.',
      )
    if (o.stream === 'rc4') out.push("Peers set to cleartext only can't complete an obfuscated opening.")
    const rc4Likely = o.stream === 'rc4' || o.stream === 'prefer_rc4' || o.outgoing === 'mse_first' || o.outgoing === 'mse'
    if (rc4Likely)
      out.push(
        'Most connections will be RC4: about a third of a CPU core per gigabit on each end, and no more than roughly 1.4 Gbit/s over one connection.',
      )
    return out
  }

  let {
    open: isOpen = $bindable(),
    status,
    onsaved,
  }: {
    open: boolean
    /** the session's, for how the blocklist in use was read */
    status: Status | null
    onsaved: (settings: Settings) => void
  } = $props()
  let draft = $state<Settings | null>(null)
  const usesMse = $derived(!!draft && (draft.encryption.outgoing !== 'plaintext' || draft.encryption.incoming !== 'plaintext'))
  const warnings = $derived(draft ? consequences(draft.encryption) : [])
  let clients = $state<ClientIds | null>(null)
  let tunables = $state<Tunable[]>([])
  // which identity the fields amount to: this app's own, a client copied exactly, or neither
  const identity = $derived.by(() => {
    const client = draft?.client
    if (!client) return OWN
    return clients?.presets.find((p) => sameClient(p.client, client))?.label ?? CUSTOM
  })
  function identifyAs(choice: string) {
    if (!draft) return
    const preset = clients?.presets.find((p) => p.label === choice)
    if (choice === OWN) draft.client = null
    else if (preset) draft.client = { ...preset.client }
    // custom starts from whatever is showing, to be edited from there
    else draft.client ??= clients ? { ...clients.ours } : null
  }
  const identityLabel = (choice: string) => (choice === OWN ? 'Baikor (this app)' : choice === CUSTOM ? 'Custom' : choice)
  // the settings have "any port" as port 0; here it's a switch, and the field keeps the number
  // to go back to
  let anyPort = $state(false)
  let port = $state(6881)
  let shell = $state<ShellSettings | null>(null)
  /// where the app's icon is, to say so
  const iconIn = /Mac/.test(navigator.userAgent) ? 'menu bar' : 'tray'
  let downloadKib = $state(0)
  let uploadKib = $state(0)
  let error = $state('')
  let pickingTheme = $state(false)
  let showingLicences = $state(false)
  let notice = $state('')
  /// the select's value: an interface's name, or '' for none
  let boundTo = $state('')
  let interfaces = $state<NetworkInterface[]>([])
  /// the chosen one stays on offer while it's down (a VPN that isn't connected right now)
  let offered = $derived(
    boundTo && !interfaces.some((i) => i.name === boundTo) ? [...interfaces, { name: boundTo, addresses: [] }] : interfaces,
  )
  const PROXY_KIND: Record<'' | Proxy['kind'], string> = { '': 'None', socks5: 'SOCKS5', http: 'HTTP' }
  /// the select's value: '' for no proxy; the rest of `proxy` is kept while it's '' so
  /// switching back doesn't lose what was typed
  let proxyKind = $state<'' | Proxy['kind']>('')
  let proxy = $state<Proxy>({ kind: 'socks5', host: '', port: 1080, username: '', password: '', trackers: true, peers: true })
  const describe = (i: NetworkInterface) => (i.addresses.length ? `${i.name} · ${i.addresses[0]}` : `${i.name} · down`)

  /// whether there's a blocklist; its file is kept while there isn't, so switching back
  /// doesn't ask for it again
  let blocking = $state(false)
  let blocklistPath = $state('')
  /// the file the session has read, which is what `status` describes
  let savedBlocklist = $state<string | null>(null)
  let blocked = $state<string[]>([])
  let newAddress = $state('')
  let addressError = $state('')
  let readOf = $derived.by(() => {
    const file = status?.blocklist.file
    if (!blocking || !blocklistPath) return null
    if (blocklistPath !== savedBlocklist || !file || file.path !== blocklistPath) return { text: 'Read when saved', failed: false }
    const n = (count: number, one: string) => `${count.toLocaleString()} ${one}${count === 1 ? '' : 's'}`
    switch (file.state) {
      case 'loading':
        return { text: 'Reading…', failed: false }
      case 'loaded':
        return { text: n(file.ranges, 'range') + (file.skipped ? ` · ${n(file.skipped, 'line')} skipped` : ''), failed: false }
      case 'failed':
        return { text: `Can't be read, so it blocks nothing: ${file.error}`, failed: true }
    }
  })

  $effect(() => {
    if (isOpen) {
      error = ''
      notice = ''
      api.interfaces().then((found) => (interfaces = found))
      api.clientIds().then((known) => (clients = known))
      api.tunables().then((described) => (tunables = described))
      api.shellSettings().then((s) => (shell = s))
      api.settings().then((s) => {
        draft = s
        anyPort = s.listen_port === 0
        if (!anyPort) port = s.listen_port
        boundTo = s.interface ?? ''
        proxyKind = s.proxy?.kind ?? ''
        if (s.proxy) proxy = { ...s.proxy }
        blocking = s.blocklist !== null
        if (s.blocklist) blocklistPath = s.blocklist
        savedBlocklist = s.blocklist
        blocked = [...s.blocked_addresses]
        newAddress = ''
        addressError = ''
        downloadKib = Math.round(s.download_limit / 1024)
        uploadKib = Math.round(s.upload_limit / 1024)
      })
    }
  })

  async function pickDir() {
    if (!draft) return
    const dir = await api.choose('folder', draft.download_dir)
    if (dir !== null && draft) draft.download_dir = dir
  }

  async function pickBlocklist() {
    const file = await api.choose('blocklist', blocklistPath || undefined)
    if (file !== null) blocklistPath = file
    return file !== null
  }

  /// switched on for the first time, it asks for the file, and stays off if none is chosen
  async function toggleBlocklist(on: boolean) {
    blocking = on
    if (on && !blocklistPath && !(await pickBlocklist())) blocking = false
  }

  /// Adds what's typed to the blocked addresses; false if it isn't an address.
  function addAddress(): boolean {
    if (!newAddress.trim()) return true
    const address = ipAddress(newAddress)
    if (address === null) {
      addressError = `${newAddress.trim()} isn't an IP address.`
      return false
    }
    if (!blocked.includes(address)) blocked = [...blocked, address]
    newAddress = ''
    addressError = ''
    return true
  }

  async function save() {
    if (!draft) return
    if (proxyKind && !proxy.host.trim()) {
      error = 'The proxy needs a host.'
      return
    }
    // an address typed and not yet added is meant to be in the list
    if (!addAddress()) return
    const settings: Settings = {
      // a snapshot: `encryption` is an object, and spread alone would hand on its proxy
      ...$state.snapshot(draft),
      listen_port: anyPort ? 0 : Math.min(65535, Math.max(1, Math.round(port) || 6881)),
      download_limit: Math.max(0, downloadKib) * 1024,
      upload_limit: Math.max(0, uploadKib) * 1024,
      interface: boundTo || null,
      proxy: proxyKind ? { ...proxy, kind: proxyKind, host: proxy.host.trim() } : null,
      blocklist: blocking && blocklistPath ? blocklistPath : null,
      blocked_addresses: [...blocked],
    }
    try {
      if (shell) await api.updateShellSettings($state.snapshot(shell))
      const restart = await api.updateSettings(settings)
      savedBlocklist = settings.blocklist
      onsaved(settings)
      if (restart) {
        notice = 'Some of these changes take effect after a restart.'
      } else {
        isOpen = false
      }
    } catch (e) {
      error = String(e)
    }
  }
</script>

<script lang="ts" module>
  /** `text` as the address the session will take, or null if it isn't one: IPv4 in four
   * decimal octets (leading zeros dropped), or IPv6 in any form the URL parser accepts. */
  export function ipAddress(text: string): string | null {
    const s = text.trim()
    if (/^\d{1,3}(\.\d{1,3}){3}$/.test(s)) {
      const octets = s.split('.').map(Number)
      return octets.every((o) => o <= 255) ? octets.join('.') : null
    }
    if (!s.includes(':') || /[[\]/%]/.test(s)) return null
    try {
      return new URL(`http://[${s}]/`).hostname.slice(1, -1)
    } catch {
      return null
    }
  }
</script>

<Dialog.Root bind:open={isOpen}>
  <!-- wide enough for the longest label beside a control. In a window shorter than its
       rows the form scrolls between the title and the buttons, which stay in view -->
  <Dialog.Content class="max-h-[calc(100vh-2rem)] grid-cols-[minmax(0,1fr)] grid-rows-[auto_minmax(0,1fr)_auto] sm:max-w-xl">
    <Dialog.Header>
      <Dialog.Title>Settings</Dialog.Title>
      <Dialog.Description class="sr-only">How downloads are saved, connected and limited.</Dialog.Description>
    </Dialog.Header>
    <!-- the padding and the negative margin leave room for the controls' focus rings, which
         a scrolling box would otherwise clip at its edges; more of both on the right, so the
         scrollbar is in the dialog's margin and not over the controls where it's drawn on top -->
    <div class="-m-1 -mr-5 flex min-h-0 flex-col gap-3 overflow-y-auto p-1 pr-5">
    {#if draft}
      <!-- minmax(0, …): the controls' column shrinks to what's left of the dialog; with a
           plain 1fr a wide control widens the grid past the dialog's edge. Every row is at
           least a field's height, so a row with only a switch is spaced like the others -->
      <div class="grid auto-rows-[minmax(2rem,auto)] grid-cols-[max-content_minmax(0,1fr)] items-center gap-x-4 gap-y-2">
        <Label for="download-dir">Download to</Label>
        <div class="flex gap-2">
          <Input id="download-dir" bind:value={draft.download_dir} class="h-8" />
          <Button variant="outline" size="sm" onclick={pickDir}>Browse…</Button>
        </div>

        <Label for="listen-port">Listen port</Label>
        <div class="flex flex-wrap items-center gap-x-4 gap-y-2">
          {#if anyPort}
            <Input id="listen-port" value="" placeholder="random" disabled class="h-8 w-28" />
          {:else}
            <Input id="listen-port" type="number" min="1" max="65535" bind:value={port} class="h-8 w-28" />
          {/if}
          <span
            class="flex items-center gap-2"
            title="A free port is found at each start, and the status bar shows which. Port mapping follows it; a port forwarded by hand on the router can't, and needs a fixed one."
          >
            <Switch id="any-port" bind:checked={anyPort} />
            <Label for="any-port"><span class="font-normal">A different one each start</span></Label>
          </span>
        </div>

        <Label
          for="interface"
          title="Everything is sent through this interface and nothing is while it's down; choose a VPN's so no traffic leaves outside it. Port mapping and local discovery are off with one chosen."
          >Network interface</Label
        >
        <Select.Root type="single" bind:value={boundTo}>
          <!-- min-w-0 and the truncating span: in a narrow window the text gives way, where
               otherwise it holds the column, and the form with it, wider than the dialog -->
          <Select.Trigger id="interface" size="sm" class="w-full min-w-0">
            <span class="truncate">
              {boundTo ? describe(offered.find((i) => i.name === boundTo) ?? { name: boundTo, addresses: [] }) : 'Any (the system chooses)'}
            </span>
          </Select.Trigger>
          <Select.Content>
            <Select.Item value="" label="Any (the system chooses)" />
            {#each offered as i (i.name)}
              <Select.Item value={i.name} label={describe(i)} />
            {/each}
          </Select.Content>
        </Select.Root>

        <Label for="proxy-kind" title="Send traffic through a proxy; it's never gone around when it can't be reached.">Proxy</Label>
        <Select.Root type="single" bind:value={proxyKind}>
          <Select.Trigger id="proxy-kind" size="sm" class="w-40 max-w-full">{PROXY_KIND[proxyKind]}</Select.Trigger>
          <Select.Content>
            {#each Object.entries(PROXY_KIND) as [value, label] (value)}
              <Select.Item {value} {label} />
            {/each}
          </Select.Content>
        </Select.Root>
        {#if proxyKind}
          <Label for="proxy-host">Proxy address</Label>
          <div class="flex gap-2">
            <Input id="proxy-host" bind:value={proxy.host} placeholder="host" class="h-8" />
            <Input type="number" min="1" max="65535" bind:value={proxy.port} aria-label="proxy port" class="h-8 w-24" />
          </div>

          <Label for="proxy-user">Proxy login</Label>
          <div class="flex gap-2">
            <Input id="proxy-user" bind:value={proxy.username} placeholder="user (optional)" autocomplete="off" class="h-8" />
            <Input type="password" bind:value={proxy.password} placeholder="password" aria-label="proxy password" autocomplete="off" class="h-8" />
          </div>

          <Label for="proxy-trackers" title="Tracker announces and web seeds. UDP trackers are skipped: a proxy can't carry them."
            >Proxy trackers and web seeds</Label
          >
          <Switch id="proxy-trackers" bind:checked={proxy.trackers} />

          <Label
            for="proxy-peers"
            title="Peers see the proxy's address, not yours. The DHT, uTP, inbound connections, port mapping and local discovery are off, since they'd reveal yours or can't go through a proxy."
            >Proxy peer connections</Label
          >
          <Switch id="proxy-peers" bind:checked={proxy.peers} />
        {/if}

        <Label
          for="blocklist"
          class="mt-1.5 self-start"
          title="Address ranges never dialled or accepted: a file of P2P lines (name:first-last) or CIDR ones (1.2.3.0/24). Read again whenever it's chosen."
          >Blocklist</Label
        >
        <div class="flex min-w-0 flex-col gap-1">
          <div class="flex min-h-8 min-w-0 flex-wrap items-center gap-x-3 gap-y-1">
            <Switch id="blocklist" checked={blocking} onCheckedChange={toggleBlocklist} />
            {#if blocking && blocklistPath}
              <!-- the file is the button: a click chooses another -->
              <Button
                variant="outline"
                size="sm"
                class="min-w-0 flex-[1_1_9rem] shrink justify-start"
                aria-label="blocklist file, click to choose another"
                onclick={pickBlocklist}
              >
                <span class="contents font-normal"><MiddleTruncate text={blocklistPath} tail={12} /></span>
              </Button>
            {:else}
              <span class="text-muted-foreground">None</span>
            {/if}
          </div>
          {#if readOf}
            <p data-testid="blocklist-read" class={['text-xs', readOf.failed ? 'text-destructive' : 'text-muted-foreground']}>{readOf.text}</p>
          {/if}
        </div>

        <Label for="blocked-address" class="mt-1.5 self-start" title="Single addresses never dialled or accepted, besides the blocklist's"
          >Blocked addresses</Label
        >
        <div class="flex min-w-0 flex-col gap-2">
          <div class="flex gap-2">
            <Input
              id="blocked-address"
              bind:value={newAddress}
              placeholder="203.0.113.7 or 2001:db8::7"
              autocomplete="off"
              spellcheck={false}
              aria-invalid={addressError ? true : undefined}
              oninput={() => (addressError = '')}
              onkeydown={(e) => {
                if (e.key === 'Enter') {
                  e.preventDefault()
                  addAddress()
                }
              }}
              class="h-8"
            />
            <Button variant="outline" size="sm" onclick={addAddress}>Add</Button>
          </div>
          {#if addressError}<p class="text-xs text-destructive">{addressError}</p>{/if}
          {#if blocked.length}
            <ul class="flex flex-wrap gap-1.5" aria-label="blocked addresses">
              {#each blocked as address (address)}
                <li class="flex h-6 max-w-full min-w-0 items-center gap-0.5 rounded-md border bg-muted/50 pl-2 text-xs tabular-nums">
                  <span class="truncate" title={address}>{address}</span>
                  <Button
                    variant="ghost"
                    size="icon-xs"
                    aria-label={`unblock ${address}`}
                    onclick={() => (blocked = blocked.filter((a) => a !== address))}><X /></Button
                  >
                </li>
              {/each}
            </ul>
          {/if}
        </div>

        <Label for="dht">DHT</Label>
        <Switch id="dht" bind:checked={draft.dht} />

        <Label for="dht-read-only" title="asks but never answers; for a host that can't take inbound UDP (BEP 43)"
          >DHT read-only</Label
        >
        <Switch id="dht-read-only" bind:checked={draft.dht_read_only} disabled={!draft.dht} />

        <Label for="utp">uTP</Label>
        <Switch id="utp" bind:checked={draft.utp} />

        <Label for="port-mapping">Port mapping (NAT-PMP / UPnP)</Label>
        <Switch id="port-mapping" bind:checked={draft.port_mapping} />

        <Label for="max-active" title="Torrents downloading at once; the rest wait their turn. Seeding doesn't count.">Limit active downloads</Label>
        <Limit id="max-active" bind:value={draft.max_active_downloads} start={3} label="active downloads" />

        <Label for="max-peers">Limit peers per torrent</Label>
        <Limit id="max-peers" bind:value={draft.max_peers_per_torrent} start={100} label="peers per torrent" />

        <Label for="down-limit">Limit download speed</Label>
        <Limit id="down-limit" bind:value={downloadKib} start={1024} unit="KiB/s" label="download speed in KiB/s" />

        <Label for="up-limit">Limit upload speed</Label>
        <Limit id="up-limit" bind:value={uploadKib} start={256} unit="KiB/s" label="upload speed in KiB/s" />

        <Label for="ratio" title="Uploaded over downloaded: at 2, seeding stops once twice the torrent's size has been uploaded.">Stop seeding at a ratio</Label>
        <Limit id="ratio" bind:value={draft.seed_ratio_limit} start={2} step={0.1} label="seeding ratio" />

        <!-- obfuscation is three choices that only make sense together, with what the
             combination costs said under them and the reasoning one click away -->
        <div class="col-span-2 mt-2 text-sm font-medium">Obfuscation (MSE)</div>

        <Label for="obfuscation-outgoing" title="How a connection we dial starts. The two that try both dial a second time when a peer refuses the first way, and remember what each peer took."
          >Connections we open</Label
        >
        <Select.Root type="single" bind:value={draft.encryption.outgoing}>
          <Select.Trigger id="obfuscation-outgoing" size="sm" class="w-full min-w-0">
            <span class="truncate">{OUTGOING[draft.encryption.outgoing]}</span>
          </Select.Trigger>
          <Select.Content>
            {#each Object.entries(OUTGOING) as [value, label] (value)}
              <Select.Item {value} label={value === DEFAULT_OBFUSCATION.outgoing ? `${label} (default)` : label} />
            {/each}
          </Select.Content>
        </Select.Root>

        <Label for="obfuscation-incoming" title="Which ways of starting a connection are taken from peers that dial us.">Connections we accept</Label>
        <Select.Root type="single" bind:value={draft.encryption.incoming}>
          <Select.Trigger id="obfuscation-incoming" size="sm" class="w-full min-w-0">
            <span class="truncate">{INCOMING[draft.encryption.incoming]}</span>
          </Select.Trigger>
          <Select.Content>
            {#each Object.entries(INCOMING) as [value, label] (value)}
              <Select.Item {value} label={value === DEFAULT_OBFUSCATION.incoming ? `${label} (default)` : label} />
            {/each}
          </Select.Content>
        </Select.Root>

        <Label
          for="obfuscation-stream"
          title="What follows an obfuscated opening: the data in the clear, or all of it through the RC4 cipher. The peer that was dialled chooses among what both sides allow, so a preference only counts for connections we accept."
          >After an obfuscated opening</Label
        >
        <Select.Root type="single" bind:value={draft.encryption.stream} disabled={!usesMse}>
          <Select.Trigger id="obfuscation-stream" size="sm" class="w-full min-w-0">
            <span class="truncate">{STREAM[draft.encryption.stream]}</span>
          </Select.Trigger>
          <Select.Content>
            {#each Object.entries(STREAM) as [value, label] (value)}
              <Select.Item {value} label={value === DEFAULT_OBFUSCATION.stream ? `${label} (default)` : label} />
            {/each}
          </Select.Content>
        </Select.Root>

        <div class="col-span-2 flex flex-col gap-2 text-xs text-muted-foreground">
          {#if warnings.length}
            <ul class="flex list-disc flex-col gap-1 pl-4 text-foreground" aria-label="what this choice costs">
              {#each warnings as warning (warning)}
                <li>{warning}</li>
              {/each}
            </ul>
          {:else}
            <p>The default: every peer can be reached, and nothing is paid for a cipher unless a peer insists on one.</p>
          {/if}
          <details class="rounded-md border px-3 py-2 [&[open]>summary]:mb-2">
            <summary class="cursor-pointer text-foreground select-none">Why the default, and why you probably don't want RC4</summary>
            <div class="flex flex-col gap-2 leading-relaxed">
              <p>
                Obfuscation (Message Stream Encryption) dates from 2006. Its one job is to get BitTorrent past network equipment that slows
                or blocks connections it recognises by their first bytes. It is not privacy:
              </p>
              <ul class="flex list-disc flex-col gap-1 pl-4">
                <li>
                  Neither side proves who it is, and the keys come from a 768-bit exchange plus the torrent's info hash, which trackers and
                  the DHT give to anyone who asks. RC4 itself has been banned from TLS since 2015.
                </li>
                <li>
                  Every peer in the swarm sees your address and what you have. So do the trackers and the DHT, and none of that goes
                  through the obfuscation. Hiding from them takes a VPN (the network interface setting) or a proxy.
                </li>
                <li>Only the opening is padded. After it, the sizes and timing of what's sent are still BitTorrent's.</li>
              </ul>
              <p>
                RC4 has a price on every byte, at both ends. Measured on one core of a Ryzen 2600X, this app's RC4 does 344 MiB/s; OpenSSL's
                hand-tuned assembly does 441, and other libraries land in between or below. The cipher works one byte after another, so a
                faster implementation, more cores or vector instructions don't help a connection. On a local test one RC4 connection carried
                170 to 210 MiB/s where a plain one carried 420 to 750. Real encryption is far cheaper: TLS 1.3 with AES-GCM ran at about
                2900 MiB/s on the same core. Below about a gigabit per connection you won't see RC4 in the speed, only in CPU use and battery.
              </p>
              <p>So the default avoids RC4 without locking anyone out:</p>
              <ul class="flex list-disc flex-col gap-1 pl-4">
                <li>
                  <strong class="font-medium text-foreground">Open in plaintext first.</strong> Opening obfuscated would mean RC4 with nearly
                  everyone: qBittorrent accepts nothing but RC4 after an obfuscated opening, and Transmission picks RC4 unless told to prefer
                  cleartext. Both accept plaintext as they come. A peer that requires obfuscation hangs up, is dialled once more with it,
                  and is remembered.
                </li>
                <li><strong class="font-medium text-foreground">Accept either.</strong> Turning peers away gains nothing.</li>
                <li>
                  <strong class="font-medium text-foreground">In the clear afterwards, when the peer allows it.</strong> The opening is
                  disguised and the rest isn't. That hides next to nothing; it's there so peers that open obfuscated still connect, at no
                  cost.
                </li>
              </ul>
              <p>
                Change it if your network throttles or blocks BitTorrent, which looks like peers that never connect, or transfers that
                crawl on that network and not on others. Then choose "Obfuscated, plaintext if refused" and "RC4, in the clear if the peer
                insists": that is what this was built for. "Obfuscated only", both ways, with "RC4 only" is what other apps call "require
                encryption", and it cuts you off from every peer that has it turned off.
              </p>
            </div>
          </details>
        </div>

        <!-- like a browser's user agent string: what the client says it is, with other
             clients' answers ready to pick, and what copying one doesn't cover said outright -->
        <div class="col-span-2 mt-2 text-sm font-medium">Client identity</div>

        <Label
          for="identity"
          title="What this app tells peers, trackers and web seeds it is. A copied client is named for the exact version its answers were taken from."
          >Identify as</Label
        >
        <Select.Root type="single" bind:value={() => identity, identifyAs}>
          <Select.Trigger id="identity" size="sm" class="w-full min-w-0">
            <span class="truncate">{identityLabel(identity)}</span>
          </Select.Trigger>
          <Select.Content>
            <Select.Item value={OWN} label={`${identityLabel(OWN)} (default)`} />
            {#each clients?.presets ?? [] as preset (preset.label)}
              <Select.Item value={preset.label} label={preset.label} />
            {/each}
            <Select.Item value={CUSTOM} label="Custom" />
          </Select.Content>
        </Select.Root>

        {#if draft.client}
          <Label for="identity-prefix" title="The first characters of the 20-byte peer id, sent in every handshake and tracker announce. Most clients use -XX1234-: two letters for the client, four for its version."
            >Peer id starts with</Label
          >
          <Input id="identity-prefix" bind:value={draft.client.peer_id_prefix} maxlength={20} spellcheck={false} data-mono class="h-8" />

          <Label for="identity-fill" title="How the rest of the peer id is made up, fresh at each start. Clients differ, and a tracker can see the difference."
            >Rest of the peer id</Label
          >
          <Select.Root type="single" bind:value={draft.client.peer_id_fill}>
            <Select.Trigger id="identity-fill" size="sm" class="w-full min-w-0">
              <span class="truncate">{FILL[draft.client.peer_id_fill]}</span>
            </Select.Trigger>
            <Select.Content>
              {#each Object.entries(FILL) as [value, label] (value)}
                <Select.Item {value} {label} />
              {/each}
            </Select.Content>
          </Select.Root>

          <Label for="identity-name" title="The name and version peers are told once connected (the extended handshake's v), which other clients show in their peer lists.">Name told to peers</Label>
          <Input id="identity-name" bind:value={draft.client.name} maxlength={64} spellcheck={false} class="h-8" />

          <Label for="identity-agent" title="The User-Agent header of requests to HTTP trackers and web seeds.">User-Agent</Label>
          <Input id="identity-agent" bind:value={draft.client.user_agent} maxlength={128} spellcheck={false} class="h-8" />
        {/if}

        <div class="col-span-2 flex flex-col gap-1 text-xs text-muted-foreground">
          {#if draft.client}
            <p class="text-foreground">
              Only these names change. The order of what's sent to trackers, the handshake's feature bits and the list of extensions stay
              this app's, so a tracker that looks closely can still tell. One that restricts which clients may connect can treat this as
              breaking its rules.
            </p>
          {:else if clients}
            <p>
              Peers and trackers are told <span class="font-mono">{clients.ours.name}</span>, with peer ids starting
              <span class="font-mono">{clients.ours.peer_id_prefix}</span>. It follows the app's version.
            </p>
          {/if}
        </div>

        {#if shell}
          <Label
            for="quit-on-close"
            title={`When it's off, closing the window leaves downloads and seeding running, and the icon in the ${iconIn} brings the window back, pauses or resumes everything, or quits.`}
            >Quit when the window is closed</Label
          >
          <Switch id="quit-on-close" bind:checked={shell.quit_on_close} />
        {/if}

        <!-- how the window looks is the page's own, not the session's: it takes effect as it's
             chosen, Save or no Save, and Cancel doesn't take it back -->
        <Label for="theme">Colour scheme</Label>
        <!-- opens the schemes laid out as previews: a name tells nobody what a scheme looks like -->
        <Button id="theme" variant="outline" size="sm" class="w-48 max-w-full min-w-0 justify-between" onclick={() => (pickingTheme = true)}>
          <span class="truncate font-normal">{THEMES.find((t) => t.id === theme.current)?.name}</span>
          <Palette class="text-muted-foreground" />
        </Button>
        <ThemePicker bind:open={pickingTheme} />

        <Label for="mode" title={theme.only ? `this scheme comes in a ${theme.only} form only` : undefined}>Appearance</Label>
        <Select.Root type="single" bind:value={theme.mode} disabled={theme.only !== null}>
          <Select.Trigger id="mode" size="sm" class="w-48 max-w-full min-w-0">
            <span class="truncate">{MODES.find(([id]) => id === (theme.only ?? theme.mode))?.[1]}</span>
          </Select.Trigger>
          <Select.Content>
            {#each MODES as [id, label] (id)}
              <Select.Item value={id} {label} />
            {/each}
          </Select.Content>
        </Select.Root>

        <Label
          for="peer-countries"
          title="Each peer's address is looked up in DB-IP's country database, on this computer. The database (about 4 MB) is downloaded when this is turned on, and again when a newer one is out."
          >Show peers' countries</Label
        >
        <div class="flex min-w-0 items-center gap-2">
          <Switch id="peer-countries" bind:checked={countries.on} />
          <!-- what the database's licence asks: that its makers be named, with a way to them -->
          <span class="min-w-0 truncate text-xs text-muted-foreground" aria-live="polite">
            {#if countries.phase === 'loading'}
              Getting the country database…
            {:else if countries.phase === 'ready' && countries.built}
              IP geolocation by
              <button type="button" class="cursor-pointer underline underline-offset-2 hover:text-foreground" onclick={() => openUrl('https://db-ip.com')}>DB-IP</button
              >, {countries.built.toLocaleDateString(undefined, { month: 'long', year: 'numeric', timeZone: 'UTC' })}
            {:else if countries.phase === 'failed'}
              <span class="text-destructive" title={countries.error}>The country database couldn't be downloaded.</span>
              <button type="button" class="cursor-pointer underline underline-offset-2 hover:text-foreground" onclick={countries.retry}>Try again</button>
            {/if}
          </span>
        </div>

        <!-- last, and shut until asked for: eighty-odd figures most people never need -->
        {#if tunables.length}
          <Tuning bind:tuning={draft.tuning} described={tunables} />
        {/if}
      </div>
      {#if error}<p class="text-destructive">{error}</p>{/if}
      {#if notice}<p class="text-muted-foreground">{notice}</p>{/if}
    {/if}
    </div>
    <Dialog.Footer class="flex-row items-center justify-end">
      <Button variant="quiet" size="sm" class="mr-auto -ml-2.5" onclick={() => (showingLicences = true)}>Licences</Button>
      <Licences bind:open={showingLicences} />
      <Button variant="outline" onclick={() => (isOpen = false)}>Cancel</Button>
      <Button onclick={save} disabled={!draft}>Save</Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
