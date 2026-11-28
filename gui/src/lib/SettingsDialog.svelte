<script lang="ts">
  // Edits a copy of the settings and saves on OK; the port, the interface, the proxy, the DHT, uTP and
  // port mapping switches, and the encryption policy only take effect after a restart, which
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
  import type { NetworkInterface, Proxy, Settings, ShellSettings, Status } from './api'

  const ENCRYPTION: Record<Settings['encryption'], string> = { disabled: 'Disabled', prefer: 'Prefer', require: 'Require' }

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
      ...draft,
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
            <Label for="any-port" class="font-normal">A different one each start</Label>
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
          class="self-start pt-1.5"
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
                class="min-w-0 flex-[1_1_9rem] shrink justify-start font-normal"
                aria-label="blocklist file, click to choose another"
                onclick={pickBlocklist}
              >
                <MiddleTruncate text={blocklistPath} tail={12} />
              </Button>
            {:else}
              <span class="text-muted-foreground">None</span>
            {/if}
          </div>
          {#if readOf}
            <p data-testid="blocklist-read" class={['text-xs', readOf.failed ? 'text-destructive' : 'text-muted-foreground']}>{readOf.text}</p>
          {/if}
        </div>

        <Label for="blocked-address" class="self-start pt-1.5" title="Single addresses never dialled or accepted, besides the blocklist's"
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

        <Label for="encryption">Encryption</Label>
        <Select.Root type="single" bind:value={draft.encryption}>
          <Select.Trigger id="encryption" size="sm" class="w-40 max-w-full">{ENCRYPTION[draft.encryption]}</Select.Trigger>
          <Select.Content>
            {#each Object.entries(ENCRYPTION) as [value, label] (value)}
              <Select.Item {value} {label} />
            {/each}
          </Select.Content>
        </Select.Root>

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
        <Button id="theme" variant="outline" size="sm" class="w-48 max-w-full min-w-0 justify-between font-normal" onclick={() => (pickingTheme = true)}>
          <span class="truncate">{THEMES.find((t) => t.id === theme.current)?.name}</span>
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
      </div>
      {#if error}<p class="text-destructive">{error}</p>{/if}
      {#if notice}<p class="text-muted-foreground">{notice}</p>{/if}
    {/if}
    </div>
    <Dialog.Footer class="flex-row items-center justify-end">
      <Button variant="link" size="sm" class="mr-auto px-0 text-muted-foreground" onclick={() => (showingLicences = true)}>Licences</Button>
      <Licences bind:open={showingLicences} />
      <Button variant="outline" onclick={() => (isOpen = false)}>Cancel</Button>
      <Button onclick={save} disabled={!draft}>Save</Button>
    </Dialog.Footer>
  </Dialog.Content>
</Dialog.Root>
