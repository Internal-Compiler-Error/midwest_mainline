<script lang="ts">
  // Edits a copy of the settings and saves on OK; the port, the interface, the proxy, the DHT, uTP and
  // port mapping switches, and the encryption policy only take effect after a restart, which
  // the dialog says when they changed.
  import Palette from '@lucide/svelte/icons/palette'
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
  import { MODES, THEMES, theme } from './theme.svelte'
  import ThemePicker from './ThemePicker.svelte'
  import type { NetworkInterface, Proxy, Settings } from './api'

  const ENCRYPTION: Record<Settings['encryption'], string> = { disabled: 'Disabled', prefer: 'Prefer', require: 'Require' }

  let { open: isOpen = $bindable(), onsaved }: { open: boolean; onsaved: (settings: Settings) => void } = $props()
  let draft = $state<Settings | null>(null)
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

  $effect(() => {
    if (isOpen) {
      error = ''
      notice = ''
      api.interfaces().then((found) => (interfaces = found))
      api.settings().then((s) => {
        draft = s
        boundTo = s.interface ?? ''
        proxyKind = s.proxy?.kind ?? ''
        if (s.proxy) proxy = { ...s.proxy }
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

  async function save() {
    if (!draft) return
    if (proxyKind && !proxy.host.trim()) {
      error = 'The proxy needs a host.'
      return
    }
    const settings: Settings = {
      ...draft,
      download_limit: Math.max(0, downloadKib) * 1024,
      upload_limit: Math.max(0, uploadKib) * 1024,
      interface: boundTo || null,
      proxy: proxyKind ? { ...proxy, kind: proxyKind, host: proxy.host.trim() } : null,
    }
    try {
      const restart = await api.updateSettings(settings)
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

<Dialog.Root bind:open={isOpen}>
  <!-- wide enough for the longest label beside a control. In a window shorter than its
       rows the form scrolls between the title and the buttons, which stay in view -->
  <Dialog.Content class="max-h-[calc(100vh-2rem)] grid-cols-[minmax(0,1fr)] grid-rows-[auto_minmax(0,1fr)_auto] sm:max-w-xl">
    <Dialog.Header>
      <Dialog.Title>Settings</Dialog.Title>
      <Dialog.Description class="sr-only">How downloads are saved, connected and limited.</Dialog.Description>
    </Dialog.Header>
    <!-- the padding and the negative margin leave room for the controls' focus rings, which
         a scrolling box would otherwise clip at its edges -->
    <div class="-m-1 flex min-h-0 flex-col gap-3 overflow-y-auto p-1">
    {#if draft}
      <!-- minmax(0, …): the controls' column shrinks to what's left of the dialog; with a
           plain 1fr a wide control widens the grid past the dialog's edge -->
      <div class="grid grid-cols-[max-content_minmax(0,1fr)] items-center gap-x-4 gap-y-2">
        <Label for="download-dir">Download to</Label>
        <div class="flex gap-2">
          <Input id="download-dir" bind:value={draft.download_dir} class="h-8" />
          <Button variant="outline" size="sm" onclick={pickDir}>Browse…</Button>
        </div>

        <Label for="listen-port">Listen port</Label>
        <Input id="listen-port" type="number" min="1" max="65535" bind:value={draft.listen_port} class="h-8 w-28" />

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
