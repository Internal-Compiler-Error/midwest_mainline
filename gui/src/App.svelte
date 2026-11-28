<script lang="ts">
  // Layout and state only: what's shown comes from `torrents()` every 250 ms, and every
  // user action is one command to the Tauri side (see lib/api.ts).
  import { listen } from '@tauri-apps/api/event'
  import { getCurrentWebview } from '@tauri-apps/api/webview'
  import { isPermissionGranted, requestPermission, sendNotification } from '@tauri-apps/plugin-notification'
  import { revealItemInDir } from '@tauri-apps/plugin-opener'
  import Activity from '@lucide/svelte/icons/activity'
  import { ModeWatcher } from 'mode-watcher'
  import { Button } from '$lib/components/ui/button'
  import * as Resizable from '$lib/components/ui/resizable'
  import { Separator } from '$lib/components/ui/separator'
  import * as api from './lib/api'
  import { isKnown, type Resumable, type Status, type TorrentId, type TorrentRow } from './lib/api'
  import { Insights } from './lib/bus.svelte'
  import { subscribe as subscribeEvents } from './lib/events'
  import { Logs } from './lib/logs.svelte'
  import { Traces } from './lib/spans.svelte'
  import { every } from './lib/poll'
  import AddDialog from './lib/AddDialog.svelte'
  import ConsolePane from './lib/Console.svelte'
  import Details from './lib/Details.svelte'
  import InsightsPane from './lib/Insights.svelte'
  import ResumableList from './lib/Resumable.svelte'
  import SettingsDialog from './lib/SettingsDialog.svelte'
  import StatusBar from './lib/StatusBar.svelte'
  import Toolbar from './lib/Toolbar.svelte'
  import TorrentList from './lib/TorrentList.svelte'
  import TracesPane from './lib/Traces.svelte'

  let torrents = $state<TorrentRow[]>([])
  let selected = $state<TorrentId | null>(null)
  let selectedTorrent = $derived(torrents.find((t) => t.id === selected))
  /// where the next torrent goes; the folder picker starts here and updates it
  let downloadDir = $state('')
  let resumable = $state<Resumable[]>([])
  const PANES = [
    ['console', 'Console'],
    ['insights', 'Insights'],
    ['traces', 'Traces'],
  ] as const
  type Pane = (typeof PANES)[number][0] | null
  /// Whether the views for looking into the client itself show: the charts, traces and log,
  /// and a torrent's piece and waste counts. Off until asked for, and then remembered. What
  /// a power user reads a torrent by (its peers, trackers, swarm and ratio, the DHT and the
  /// port mapping) is not among them and always shows.
  let diagnostics = $state(remembered('diagnostics') === 'on')
  /// what the bottom pane shows while diagnostics are on; the choice survives a restart
  let pane = $state<Pane>(PANES.find(([p]) => p === remembered('pane'))?.[0] ?? null)
  function remembered(key: string): string | null {
    try {
      return localStorage.getItem(key)
    } catch {
      return null
    }
  }
  $effect(() => {
    try {
      localStorage.setItem('diagnostics', diagnostics ? 'on' : 'off')
      localStorage.setItem('pane', pane ?? 'none')
    } catch {}
  })
  let showing = $derived(diagnostics ? pane : null)
  /// the bottom pane of the splitter, collapsed when nothing is shown in it
  let bottom = $state<Resizable.Pane>()
  $effect(() => {
    if (!bottom) return
    if (showing === null) bottom.collapse()
    else if (bottom.isCollapsed()) bottom.expand()
  })
  const insights = new Insights()
  const traces = new Traces()
  const logs = new Logs()
  // only polled while the pane is open, and only for the selected torrent
  $effect(() => {
    traces.follow(showing === 'traces' && selectedTorrent ? api.infoHashOf(selectedTorrent) : null)
  })
  let showSettings = $state(false)
  /// the details panel's tab; only the run driver starts it anywhere but on the peers
  let detailsTab = $state<'peers' | 'trackers'>('peers')
  let status = $state<Status | null>(null)

  /// ids seen complete already, so finishing is announced once
  let announced = new Set<TorrentId>()
  let notifyReady = false

  function notifyCompletions() {
    for (const t of torrents) {
      if (t.kind === 'downloading' && t.completed && !announced.has(t.id)) {
        announced.add(t.id)
        if (notifyReady) sendNotification({ title: 'Download complete', body: t.name })
      }
    }
  }

  function pauseAll() {
    for (const t of torrents) if (t.kind === 'downloading' || t.kind === 'queued') api.pauseTorrent(t.id)
  }

  function resumeAll() {
    for (const t of torrents) if (t.kind === 'paused') api.unpauseTorrent(t.id)
  }

  function reveal(id: TorrentId) {
    const t = torrents.find((t) => t.id === id)
    if (t && isKnown(t)) {
      // a multi-file torrent is a directory named after it, a single-file one is the file
      revealItemInDir(`${t.root}/${t.files.length > 1 ? t.name : t.files[0]?.path ?? t.name}`)
    }
  }

  /// bumped whenever an add, resume or removal lands, so a poll that was already under way
  /// (and so doesn't show it yet) is dropped rather than undoing the new selection
  let changes = 0

  async function refresh() {
    const asked = changes
    const [rows, now] = await Promise.all([api.torrents(), api.status()])
    if (asked !== changes) return
    torrents = rows
    status = now
    notifyCompletions()
    // torrents that were there at startup (resumed, or given on the command line) get the
    // details panel too, without a click, and so does the next one when the selected one goes
    if (!torrents.some((t) => t.id === selected)) selected = torrents[0]?.id ?? null
    if (showing === 'console') await logs.poll()
  }

  async function rescan() {
    resumable = await api.resumable()
  }

  /// A removal or a resume changes the resume dir in the background; look again shortly.
  function rescanSoon() {
    setTimeout(rescan, 1000)
  }

  $effect(() => {
    api.settings().then((s) => (downloadDir = s.download_dir))
    api.shownAtStart().then((shown) => {
      showSettings = shown.includes('settings')
      if (shown.includes('diagnostics')) diagnostics = true
      if (shown.includes('trackers')) detailsTab = 'trackers'
    })
    rescan()
    // torrents complete at startup were complete before; only later ones get a notification
    api.torrents().then((initial) => {
      for (const t of initial) if (isKnown(t) && t.completed) announced.add(t.id)
      isPermissionGranted()
        .then((granted) => (granted ? 'granted' : requestPermission()))
        .then((state) => (notifyReady = state === 'granted'))
    })
    const stopPolling = every(250, refresh)
    // the library's event bus feeds the insights panel, whether or not it's showing
    const unlistenEvents = subscribeEvents((batch) => insights.ingest(batch))
    // .torrent files dropped on the window are added to the default download dir
    const unlisten = getCurrentWebview().onDragDropEvent((event) => {
      if (event.payload.type === 'drop') {
        for (const path of event.payload.paths) if (path.toLowerCase().endsWith('.torrent')) add(path)
      }
    })
    // links clicked and files opened elsewhere; the first call takes what arrived before the
    // page was up (the link that launched the app)
    const takeOpened = () => api.takeOpened().then((sources) => sources.forEach(add))
    const unlistenOpened = listen('opened', takeOpened)
    takeOpened()
    return () => {
      stopPolling()
      unlisten.then((stop) => stop())
      unlistenOpened.then((stop) => stop())
      unlistenEvents.then((stop) => stop())
    }
  })

  /// Adds a torrent that waits for the add dialog: as soon as it's known (at once for a
  /// .torrent file, after the metadata fetch for a magnet, which shows in the list meanwhile)
  /// the dialog asks which files and where. Several at once are asked about in turn.
  async function add(source: string) {
    selected = await api.addTorrentAsking(source, downloadDir)
    changes++
  }

  type Choosing = Extract<TorrentRow, { kind: 'choosing' }>
  /// answered in the dialog, though the next poll may still show them waiting
  let answered = $state(new Set<TorrentId>())
  /// the torrent the add dialog is asking about
  let choosing = $derived(torrents.find((t): t is Choosing => t.kind === 'choosing' && !answered.has(t.id)))

  async function start(torrent: Choosing, root: string, files: boolean[]) {
    answered = new Set(answered).add(torrent.id)
    downloadDir = root
    selected = torrent.id
    await api.startTorrent(torrent.id, root, files)
    changes++
  }

  function turnDown(torrent: Choosing) {
    answered = new Set(answered).add(torrent.id)
    remove(torrent.id, false)
  }

  async function remove(id: TorrentId, deleteFiles: boolean) {
    await api.removeTorrent(id, deleteFiles)
    changes++
    torrents = torrents.filter((t) => t.id !== id)
    if (selected === id) selected = torrents[0]?.id ?? null
    rescanSoon()
  }

  async function resume(path: string) {
    selected = await api.resumeTorrent(path)
    changes++
    rescanSoon()
  }
</script>

<ModeWatcher />

<div class="flex h-screen flex-col text-sm select-none">
  <Toolbar onadd={add} onsettings={() => (showSettings = true)} onpauseall={pauseAll} onresumeall={resumeAll} />
  <SettingsDialog bind:open={showSettings} onsaved={(s) => (downloadDir = s.download_dir)} />
  <AddDialog torrent={choosing} onstart={start} oncancel={turnDown} />

  <Resizable.PaneGroup direction="vertical" class="flex-1">
    <Resizable.Pane defaultSize={70} minSize={25}>
      <main class="h-full overflow-auto p-3">
        {#if torrents.length === 0}
          <div class="flex flex-col items-center gap-1 py-12 text-center">
            <p class="text-base font-medium">Nothing downloading yet</p>
            <p class="text-muted-foreground">Open a .torrent file, paste a magnet link above, or drop a .torrent file on this window.</p>
          </div>
        {:else}
          <TorrentList
            {torrents}
            {selected}
            onselect={(id) => (selected = id)}
            onpause={api.pauseTorrent}
            onunpause={api.unpauseTorrent}
            onrecheck={api.recheckTorrent}
            onreveal={reveal}
            onremove={remove}
          />
        {/if}

        {#if selectedTorrent}
          <Separator class="my-3" />
          <!-- a fresh panel per torrent: its figures would otherwise glide over from the last one's -->
          {#key selectedTorrent.id}
            <Details
              torrent={selectedTorrent}
              {diagnostics}
              bind:tab={detailsTab}
              onreveal={() => reveal(selectedTorrent.id)}
              onselectfiles={(files) => api.selectFiles(selectedTorrent.id, files)}
              onsequential={(on) => api.setSequential(selectedTorrent.id, on)}
              onsuperseed={(on) => api.setSuperSeed(selectedTorrent.id, on)}
              onpeer={(addr) => {
                traces.focus = addr
                ;[diagnostics, pane] = [true, 'traces']
              }}
            />
          {/key}
        {/if}

        {#if resumable.length > 0}
          <Separator class="my-3" />
          <ResumableList entries={resumable} onresume={resume} onrescan={rescan} />
        {/if}
      </main>
    </Resizable.Pane>
    <!-- always mounted: a pane added to the group later gets no size, so a closed pane is
         a collapsed one -->
    <Resizable.Handle withHandle class={showing === null ? 'hidden' : ''} />
    <Resizable.Pane bind:this={bottom} defaultSize={showing === null ? 0 : 35} minSize={10} collapsible collapsedSize={0}>
      {#if showing === 'console'}
        <ConsolePane lines={logs.lines} first={logs.first} />
      {:else if showing === 'insights'}
        <InsightsPane {insights} />
      {:else if showing === 'traces'}
        {#if selectedTorrent}
          <TracesPane {traces} />
        {:else}
          <p class="p-3 text-sm text-muted-foreground">Select a torrent to see its traces.</p>
        {/if}
      {/if}
    </Resizable.Pane>
  </Resizable.PaneGroup>

  <!-- wraps: in a narrow window the status doesn't fit beside the pane buttons, and takes a
       line of its own rather than running out of the window -->
  <footer class="flex flex-wrap items-center gap-x-3 gap-y-1 border-t bg-card px-3 py-1">
    <Button
      variant={diagnostics ? 'secondary' : 'ghost'}
      size="xs"
      aria-pressed={diagnostics}
      title="charts, per-peer traces and the log, for looking into what the client is doing"
      onclick={() => (diagnostics = !diagnostics)}
    >
      <Activity />Diagnostics
    </Button>
    {#if diagnostics}
      <Separator orientation="vertical" class="h-4!" />
      {#each PANES as [id, label] (id)}
        <Button variant={pane === id ? 'secondary' : 'ghost'} size="xs" aria-pressed={pane === id} onclick={() => (pane = pane === id ? null : id)}>
          {label}
        </Button>
      {/each}
      {#if pane === 'console'}
        <span class="text-xs text-muted-foreground">{logs.lines.length} lines</span>
        <Button variant="ghost" size="xs" onclick={() => logs.clear()}>clear</Button>
      {:else if pane === 'insights'}
        <span class="text-xs text-muted-foreground">{insights.received} events</span>
      {/if}
    {/if}
    {#if status}
      <StatusBar {status} />
    {/if}
  </footer>
</div>
