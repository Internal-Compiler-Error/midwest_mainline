<script lang="ts">
  // Layout and state only: what's shown comes from `torrents()` every 250 ms, and every
  // user action is one command to the Tauri side (see lib/api.ts).
  import { SvelteSet } from 'svelte/reactivity'
  import { listen } from '@tauri-apps/api/event'
  import { getCurrentWebview } from '@tauri-apps/api/webview'
  import { isPermissionGranted, requestPermission, sendNotification } from '@tauri-apps/plugin-notification'
  import { revealItemInDir } from '@tauri-apps/plugin-opener'
  import Activity from '@lucide/svelte/icons/activity'
  import Search from '@lucide/svelte/icons/search'
  import ArrowLeft from '@lucide/svelte/icons/arrow-left'
  import { ModeWatcher, mode, theme as scheme } from 'mode-watcher'
  import { Button } from '$lib/components/ui/button'
  import * as Dialog from '$lib/components/ui/dialog'
  import { Input } from '$lib/components/ui/input'
  import { Separator } from '$lib/components/ui/separator'
  import * as api from './lib/api'
  import { isKnown, type Resumable, type Status, type TorrentId, type TorrentRow, type TorrentSummary } from './lib/api'
  import { Insights } from './lib/bus.svelte'
  import { subscribe as subscribeEvents } from './lib/events'
  import { Logs } from './lib/logs.svelte'
  import { rise } from './lib/motion'
  import { every } from './lib/poll'
  import { record } from './lib/rates.svelte'
  import AddDialog from './lib/AddDialog.svelte'
  import CategoriesDialog from './lib/CategoriesDialog.svelte'
  import Filters, { NONE, nothingPicked } from './lib/Filters.svelte'
  import ConsolePane from './lib/Console.svelte'
  import Details from './lib/Details.svelte'
  import ResumableList from './lib/Resumable.svelte'
  import SettingsDialog from './lib/SettingsDialog.svelte'
  import StatusBar from './lib/StatusBar.svelte'
  import Toolbar from './lib/Toolbar.svelte'
  import TorrentList, { stateOf } from './lib/TorrentList.svelte'

  // The page's colour is kept for the next start, when index.html gives it to the window
  // before the styles are there to (and to the window now, behind the page, where a scroll
  // past the end shows it).
  $effect(() => {
    void [mode.current, scheme.current]
    const frame = requestAnimationFrame(() => {
      const colour = getComputedStyle(document.body).backgroundColor
      document.documentElement.style.backgroundColor = colour
      try {
        localStorage.setItem('background', colour)
      } catch {
        // storage that's full or switched off costs the next start its colour, nothing else
      }
    })
    return () => cancelAnimationFrame(frame)
  })

  let torrents = $state<TorrentSummary[]>([])

  /// What's typed in the filter box, and the torrents it leaves: the ones whose name, or
  /// what they're doing ("paused", "seeding"), has every word of it, whatever the case.
  let filter = $state('')
  let filterBox = $state<HTMLInputElement | null>(null)
  /// the chips picked beside it (see Filters): a torrent has to fit them and the words
  let picked = $state(nothingPicked())
  let narrowed = $derived(filter.trim() !== '' || picked.state !== null || picked.category !== null || picked.tag !== null)
  let listed = $derived.by(() => {
    const words = filter.toLowerCase().split(/\s+/).filter(Boolean)
    if (!narrowed) return torrents
    return torrents.filter((t) => {
      if (picked.state !== null && stateOf(t) !== picked.state) return false
      if (picked.category !== null && (t.category ?? NONE) !== picked.category) return false
      if (picked.tag !== null && !t.tags.includes(picked.tag)) return false
      const name = t.kind === 'resolving' || t.kind === 'failed' ? (api.sourceName(t.source) ?? t.source) : t.name
      const text = `${name} ${stateOf(t)}`.toLowerCase()
      return words.every((word) => text.includes(word))
    })
  })

  /// The categories as the session lists them, asked for again whenever one is made, changed
  /// or deleted here; a torrent's menu offers these and any other a torrent turns up with.
  let categories = $state<api.Category[]>([])
  const loadCategories = async () => void (categories = await api.categories())
  const sorted = (names: Iterable<string>) => [...new Set(names)].sort((a, b) => a.localeCompare(b))
  let categoryNames = $derived(sorted([...categories.map((c) => c.name), ...torrents.flatMap((t) => (t.category === null ? [] : [t.category]))]))
  let tagNames = $derived(sorted(torrents.flatMap((t) => t.tags)))
  let showCategories = $state(false)
  /// the torrents a new category, or a new tag, was asked for from: it's theirs once made
  let categoryFor = $state<TorrentId[] | null>(null)
  let tagFor = $state<TorrentId[] | null>(null)
  let newTag = $state('')
  let tagError = $state<string | null>(null)

  /// shown at once, where the next poll would otherwise say it a moment later
  function relabel(id: TorrentId, change: Partial<api.Labels>) {
    torrents = torrents.map((t) => (t.id === id ? { ...t, ...change } : t))
    changes++
  }
  async function setCategory(id: TorrentId, category: string | null) {
    await api.setCategory(id, category)
    relabel(id, { category })
  }
  async function setTags(id: TorrentId, tags: string[]) {
    await api.setTags(id, tags)
    relabel(id, { tags: sorted(tags) })
  }
  async function addTag() {
    const name = newTag.trim()
    tagError = null
    try {
      for (const id of tagFor ?? []) {
        const t = torrents.find((t) => t.id === id)
        if (t && !t.tags.includes(name)) await setTags(id, [...t.tags, name])
      }
      tagFor = null
    } catch (e) {
      tagError = String(e)
    }
  }
  let selected = $state<TorrentId | null>(null)
  /// The torrent whose details show, with the lists the rows above don't have; asked for by
  /// itself, as often as the list is. For the moment after another row is clicked it's still
  /// the last one's, and then the clicked one's: a panel that showed nothing in between
  /// would blink.
  let detail = $state.raw<TorrentRow | null>(null)
  async function loadDetail(id: TorrentId) {
    const row = await api.torrent(id)
    if (selected !== id || !row) return
    if ('peers' in row)
      for (const peer of row.peers) {
        record(`peer ${id} ${peer.addr} down`, peer.download_bps)
        record(`peer ${id} ${peer.addr} up`, peer.upload_bps)
      }
    detail = row
  }
  $effect(() => {
    if (selected === null) detail = null
  })
  /// The details were closed, and stay closed (from one run to the next, too) until a torrent
  /// is asked for by a click or arrives by being added. While they aren't, a torrent is
  /// always selected: the first, when nothing else says which.
  let detailsClosed = $state(remembered('details') === 'closed')

  function show(id: TorrentId) {
    selected = id
    detailsClosed = false
    void loadDetail(id)
  }

  function closeDetails() {
    selected = null
    detailsClosed = true
  }

  /// How much of the window's middle the details take, the list having the rest; set by
  /// dragging the divider between them, and remembered. A share and not a height, so it
  /// holds as the window is resized.
  const SHARES = [0.2, 0.85] as const
  let detailsShare = $state(share(Number(remembered('details-share') ?? 0.6)))
  function share(of: number): number {
    return Number.isFinite(of) ? Math.max(SHARES[0], Math.min(SHARES[1], of)) : 0.6
  }
  let main = $state<HTMLElement>()

  function dragDivider(e: PointerEvent) {
    if (!main) return
    e.preventDefault()
    ;(e.currentTarget as HTMLElement).focus()
    const box = main.getBoundingClientRect()
    const move = (m: PointerEvent) => (detailsShare = share((box.bottom - m.clientY) / box.height))
    const stop = () => {
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', stop)
    }
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', stop)
  }

  function nudgeDivider(e: KeyboardEvent) {
    const by = e.key === 'ArrowUp' ? 1 : e.key === 'ArrowDown' ? -1 : 0
    if (!by) return
    e.preventDefault()
    detailsShare = share(detailsShare + by * (e.shiftKey ? 0.1 : 0.02))
  }
  /// where the next torrent goes; the folder picker starts here and updates it
  let downloadDir = $state('')
  let resumable = $state<Resumable[]>([])
  const PANES = [
    ['console', 'Console'],
    ['insights', 'Insights'],
  ] as const
  type Pane = (typeof PANES)[number][0]
  /// Whether the window shows the client's own diagnostics (the charts, the log) in place of
  /// the torrents. They are a view of their own and take the whole window while they're up,
  /// so they never sit over part of a torrent. Off until asked for, and then remembered.
  let diagnostics = $state(remembered('diagnostics') === 'on')
  /// which of them; the choice survives a restart
  let pane = $state<Pane>(PANES.find(([p]) => p === remembered('pane'))?.[0] ?? 'insights')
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
      localStorage.setItem('pane', pane)
      localStorage.setItem('details', detailsClosed ? 'closed' : 'open')
      localStorage.setItem('details-share', String(detailsShare))
    } catch {
      // storage that's full or switched off costs these their memory, nothing else
    }
  })
  const insights = new Insights()
  const logs = new Logs()
  let showSettings = $state(false)
  /// the details panel's tab; only the run driver starts it anywhere but on the peers
  let detailsTab = $state<'peers' | 'trackers'>('peers')
  let status = $state<Status | null>(null)

  /// ids seen complete already, so finishing is announced once
  // eslint-disable-next-line svelte/prefer-svelte-reactivity -- a note of what was said, which nothing is drawn from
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

  /// why a torrent's last move didn't go as asked, shown in its details until dismissed or
  /// moved again
  let moveErrors = $state<Record<TorrentId, string>>({})

  /// Asks where to, starting from where its files are, and moves them there. A failure opens
  /// its details, where it's said.
  async function move(id: TorrentId) {
    const t = torrents.find((t) => t.id === id)
    if (!t || !isKnown(t)) return
    const to = await api.choose('folder', t.root)
    if (to === null) return
    delete moveErrors[id]
    try {
      await api.moveTorrent(id, to)
    } catch (e) {
      moveErrors[id] = String(e)
      show(id)
    }
  }

  /// Puts a torrent's magnet link on the clipboard: its own once it's known, and until then
  /// the link it was added by, if it was added by one.
  async function copyMagnet(id: TorrentId) {
    const t = torrents.find((t) => t.id === id)
    const link = (await api.magnetLink(id)) ?? (t && 'source' in t && api.isMagnetUri(t.source) ? t.source : null)
    if (link) await navigator.clipboard.writeText(link)
  }

  async function reveal(id: TorrentId) {
    // which of the two it is takes its files, which the list's rows don't have
    const t = detail?.id === id ? detail : await api.torrent(id)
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
    for (const row of rows) {
      if (!('download_bps' in row)) continue
      record(`torrent ${row.id} down`, row.download_bps)
      record(`torrent ${row.id} up`, row.upload_bps)
    }
    record('session down', now.download_bps)
    record('session up', now.upload_bps)
    torrents = rows
    status = now
    notifyCompletions()
    // torrents that were there at startup (resumed, or given on the command line) get the
    // details panel too, without a click, and so does the next one when the selected one goes
    if (!torrents.some((t) => t.id === selected)) selected = detailsClosed ? null : (torrents[0]?.id ?? null)
    if (selected !== null) await loadDetail(selected)
    if (diagnostics && pane === 'console') await logs.poll()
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
    void loadCategories()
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
    // slower while nobody can see it (minimised, or put away in the tray): the polls are then
    // for the completion notice alone
    const stopPolling = every(() => (document.hidden ? 2000 : 250), refresh)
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
    show(await api.addTorrentAsking(source, downloadDir))
    changes++
  }

  type Choosing = Extract<TorrentSummary, { kind: 'choosing' }>
  /// answered in the dialog, though the next poll may still show them waiting
  const answered = new SvelteSet<TorrentId>()
  /// the torrent the add dialog is asking about
  let choosing = $derived(torrents.find((t): t is Choosing => t.kind === 'choosing' && !answered.has(t.id)))

  // what the add dialog offers is what there is when it opens
  $effect(() => {
    if (choosing?.id !== undefined) void loadCategories()
  })

  async function start(torrent: Choosing, root: string, files: boolean[], priorities: api.FilePriority[], labels: api.Labels) {
    answered.add(torrent.id)
    // a category's own folder is where that category goes, not where the next torrent does
    if (root !== categories.find((c) => c.name === labels.category)?.dir) downloadDir = root
    show(torrent.id)
    await api.startTorrent(torrent.id, root, files, priorities)
    if (labels.category !== torrent.category) await api.setCategory(torrent.id, labels.category)
    if (labels.tags.join() !== torrent.tags.join()) await api.setTags(torrent.id, labels.tags)
    changes++
  }

  function turnDown(torrent: Choosing) {
    answered.add(torrent.id)
    remove(torrent.id, false)
  }

  async function remove(id: TorrentId, deleteFiles: boolean) {
    await api.removeTorrent(id, deleteFiles)
    changes++
    torrents = torrents.filter((t) => t.id !== id)
    if (selected === id) {
      selected = detailsClosed ? null : (torrents[0]?.id ?? null)
      if (selected !== null) void loadDetail(selected)
    }
    rescanSoon()
  }

  async function resume(path: string) {
    show(await api.resumeTorrent(path))
    changes++
    rescanSoon()
  }
</script>

<!-- Ctrl (Cmd on a Mac) with F is the filter box, where a browser's would be find-in-page -->
<svelte:window
  onkeydown={(e) => {
    if (e.key === 'f' && (e.ctrlKey || e.metaKey) && !e.altKey && filterBox) {
      e.preventDefault()
      filterBox.focus()
      filterBox.select()
    }
  }}
/>
<ModeWatcher />

<div class="flex h-screen flex-col text-sm select-none">
  <Toolbar onadd={add} onsettings={() => (showSettings = true)} onpauseall={pauseAll} onresumeall={resumeAll} />
  <SettingsDialog bind:open={showSettings} {status} onsaved={(s) => (downloadDir = s.download_dir)} />
  <AddDialog torrent={choosing} {categories} onstart={start} oncancel={turnDown} />
  <CategoriesDialog
    open={showCategories || categoryFor !== null}
    onOpenChange={(open) => {
      if (!open) [showCategories, categoryFor] = [false, null]
    }}
    {categories}
    {downloadDir}
    assign={categoryFor && ((category) => Promise.all((categoryFor ?? []).map((id) => setCategory(id, category))).then(() => {}))}
    onchanged={loadCategories}
  />
  <Dialog.Root
    open={tagFor !== null}
    onOpenChange={(open) => {
      if (!open) tagFor = null
    }}
  >
    <Dialog.Content class="sm:max-w-sm">
      <Dialog.Header>
        <Dialog.Title>New tag</Dialog.Title>
        <Dialog.Description>{tagFor?.length === 1 ? 'For this torrent' : `For these ${tagFor?.length} torrents`}; a tag is there for as long as a torrent has it.</Dialog.Description>
      </Dialog.Header>
      <form
        class="flex flex-col gap-3"
        onsubmit={(e) => {
          e.preventDefault()
          void addTag()
        }}
      >
        <Input bind:value={newTag} aria-label="tag" class="h-8" placeholder="to watch" />
        {#if tagError}<p class="text-destructive" role="alert">{tagError}</p>{/if}
        <Dialog.Footer>
          <Button type="button" variant="outline" onclick={() => (tagFor = null)}>Cancel</Button>
          <Button type="submit" disabled={!newTag.trim()}>Add</Button>
        </Dialog.Footer>
      </form>
    </Dialog.Content>
  </Dialog.Root>

  {#if diagnostics}
    <section class="flex min-h-0 flex-1 flex-col" aria-label="Diagnostics">
      <div class="flex items-center gap-2 border-b px-3 py-1.5">
        {#each PANES as [id, label] (id)}
          <Button variant={pane === id ? 'secondary' : 'ghost'} size="xs" aria-pressed={pane === id} onclick={() => (pane = id)}>{label}</Button>
        {/each}
        {#if pane === 'console'}
          <span class="text-xs text-muted-foreground">{logs.lines.length} lines</span>
          <Button variant="ghost" size="xs" onclick={() => logs.clear()}>clear</Button>
        {:else}
          <span class="text-xs text-muted-foreground">{insights.received} events</span>
        {/if}
        <Button variant="ghost" size="xs" class="ml-auto" onclick={() => (diagnostics = false)}><ArrowLeft />Back to torrents</Button>
      </div>
      <div class="min-h-0 flex-1 overflow-auto">
        {#if pane === 'console'}
          <ConsolePane lines={logs.lines} first={logs.first} />
        {:else}
          <!-- the charts are most of what the app is made of, and nobody sees them until they
               ask: they're fetched then, and the window opens without them -->
          {#await import('./lib/Insights.svelte') then { default: InsightsPane }}
            <InsightsPane {insights} />
          {/await}
        {/if}
      </div>
    </section>
  {:else}
    <!-- clipped, so the details on their way up or down aren't drawn over the footer -->
    <main bind:this={main} class="relative flex min-h-0 flex-1 flex-col overflow-hidden">
      <!-- the list and the details each scroll by themselves, either side of a divider -->
      <!-- the gutter is kept for the same reason as a pane's (see Panes.svelte) -->
      <div class="min-h-16 flex-1 overflow-auto p-3 [scrollbar-gutter:stable]">
        {#if torrents.length === 0}
          <div class="flex flex-col items-center gap-1 py-12 text-center">
            <p class="text-base font-medium">Nothing downloading yet</p>
            <p class="text-muted-foreground">Open a .torrent file, paste a magnet link above, or drop a .torrent file on this window.</p>
          </div>
        {:else}
          <!-- narrows the list to the torrents whose name or state has every word typed -->
          <div class="mb-2 flex flex-wrap items-center gap-x-4 gap-y-2">
            <div class="relative w-64 max-w-full">
              <Search class="pointer-events-none absolute top-1/2 left-2 size-3.5 -translate-y-1/2 text-muted-foreground" />
              <Input
                bind:ref={filterBox}
                bind:value={filter}
                type="search"
                placeholder="Filter torrents"
                aria-label="filter torrents"
                data-leading
                class="h-8"
                onkeydown={(e: KeyboardEvent) => {
                  if (e.key === 'Escape' && filter) {
                    e.stopPropagation()
                    filter = ''
                  }
                }}
              />
            </div>
            <Filters {torrents} {categories} bind:picked />
            {#if narrowed}
              <span class="text-xs text-muted-foreground tabular-nums" role="status">{listed.length} of {torrents.length}</span>
            {/if}
          </div>
          {#if listed.length === 0}
            <p class="py-8 text-center text-muted-foreground">
              {#if filter.trim()}No torrent's name or state has “{filter.trim()}”{:else}No torrent is all of that{/if}{filter.trim() && (picked.state ?? picked.category ?? picked.tag) !== null ? ' among the ones picked' : ''}.
            </p>
          {/if}
          <TorrentList
            torrents={listed}
            {selected}
            onselect={(id) => (id === selected ? closeDetails() : show(id))}
            onpause={api.pauseTorrent}
            onunpause={api.unpauseTorrent}
            onrecheck={api.recheckTorrent}
            onmove={move}
            onreveal={reveal}
            oncopymagnet={copyMagnet}
            onremove={remove}
            categories={categoryNames}
            tags={tagNames}
            oncategory={setCategory}
            ontags={setTags}
            onnewcategory={(ids) => setTimeout(() => (categoryFor = ids))}
            onnewtag={(ids) => setTimeout(() => ([newTag, tagError, tagFor] = ['', null, ids]))}
            oneditcategories={() => setTimeout(() => (showCategories = true))}
          />
        {/if}

        {#if resumable.length > 0}
          <Separator class="my-3" />
          <ResumableList entries={resumable} onresume={resume} onrescan={rescan} />
        {/if}
      </div>

      {#if detail}
        {@const shown = detail}
        <!-- The details and the divider at their head are one sheet, which rises from the foot
             of the window and sinks back the same way; the divider is its top edge and goes
             with it, where on its own it stood at the top waiting for the rest to arrive. -->
        <div class="flex h-(--share) min-h-24 shrink-0 flex-col bg-background" style:--share="{detailsShare * 100}%" transition:rise>
          <!-- taller than the line it draws, so it's easy to take hold of; the arrow keys move
               it too. A focusable separator is a widget (ARIA's window splitter), which
               Svelte's checks don't know -->
          <!-- svelte-ignore a11y_no_noninteractive_tabindex, a11y_no_noninteractive_element_interactions -->
          <div
            role="separator"
            aria-orientation="horizontal"
            aria-label="details height"
            aria-valuenow={Math.round(detailsShare * 100)}
            aria-valuemin={Math.round(SHARES[0] * 100)}
            aria-valuemax={Math.round(SHARES[1] * 100)}
            tabindex={0}
            class="relative z-10 -my-1 h-2 shrink-0 cursor-row-resize outline-none after:absolute after:inset-x-0 after:top-1/2 after:h-px after:bg-border hover:after:h-0.5 hover:after:bg-primary focus-visible:after:h-0.5 focus-visible:after:bg-primary"
            onpointerdown={dragDivider}
            onkeydown={nudgeDivider}
          ></div>
          <div class="min-h-0 flex-1 overflow-auto p-3">
            <!-- one panel for whichever torrent is shown: what is a torrent's own it resets itself -->
              <Details
                torrent={shown}
                pieces={'info_hash' in shown ? insights.pieces.get(shown.info_hash) : undefined}
                listening={!status?.proxy?.peers}
                bind:tab={detailsTab}
                onclose={closeDetails}
                onreveal={() => reveal(shown.id)}
                onmove={() => move(shown.id)}
                onrename={(path, name) => api.renameFile(shown.id, path, name).then(() => loadDetail(shown.id))}
                moveError={moveErrors[shown.id] ?? null}
                ondismissmoveerror={() => delete moveErrors[shown.id]}
                onselectfiles={(files) => api.selectFiles(shown.id, files)}
                onpriorities={(priorities) => api.setFilePriorities(shown.id, priorities)}
                onsequential={(on) => api.setSequential(shown.id, on)}
                onedgesfirst={(on) => api.setEdgesFirst(shown.id, on)}
                onsuperseed={(on) => api.setSuperSeed(shown.id, on)}
                onaddtracker={(url) => api.addTracker(shown.id, url)}
                onremovetracker={(tracker) => api.removeTracker(shown.id, tracker)}
                onreannounce={(tracker) => api.reannounce(shown.id, tracker)}
              />
          </div>
        </div>
      {/if}
    </main>
  {/if}

  <!-- wraps: in a narrow window the status doesn't fit beside the button, and takes a line
       of its own rather than running out of the window -->
  <footer class="flex flex-wrap items-center gap-x-3 gap-y-1 border-t bg-card px-3 py-1">
    <Button
      variant={diagnostics ? 'secondary' : 'ghost'}
      size="xs"
      aria-pressed={diagnostics}
      title="charts and the log, for looking into what the client is doing"
      onclick={() => (diagnostics = !diagnostics)}
    >
      <Activity />Diagnostics
    </Button>
    {#if status}
      <StatusBar {status} />
    {/if}
  </footer>
</div>
