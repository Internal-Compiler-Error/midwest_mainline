<script lang="ts">
  // The colour schemes, each shown as what it does to a window: a small mock of one, wearing
  // the scheme. A name in a list says nothing about a scheme to anyone who doesn't know it
  // already. A click puts the scheme on, there and then, for the whole app behind the dialog
  // as well.
  //
  // A mock wears its scheme by the same means the page does: `data-theme` on it (and `dark`,
  // when the page is dark), which sets the scheme's colours for everything inside it.
  import { mode } from 'mode-watcher'
  import * as Dialog from '$lib/components/ui/dialog'
  import { GROUPS, THEMES, theme } from './theme.svelte'

  let { open = $bindable() }: { open: boolean } = $props()

  let dark = $derived(mode.current === 'dark')
</script>

<Dialog.Root bind:open>
  <!-- as wide as a good many mocks side by side; the grid scrolls under the title in a
       window too short for all of them -->
  <Dialog.Content class="max-h-[calc(100vh-2rem)] grid-cols-[minmax(0,1fr)] grid-rows-[auto_minmax(0,1fr)] sm:max-w-4xl">
    <Dialog.Header>
      <Dialog.Title>Colour scheme</Dialog.Title>
      <Dialog.Description>
        Each is shown in its {dark ? 'dark' : 'light'} form, which is the one in use; Appearance in Settings chooses between them.
      </Dialog.Description>
    </Dialog.Header>
    <div class="-m-1 -mr-5 flex min-h-0 flex-col gap-4 overflow-y-auto p-1 pr-5">
      {#each GROUPS as group (group)}
        <section class="flex flex-col gap-2">
          {#if group}<h3 class="text-xs font-medium text-muted-foreground">{group}</h3>{/if}
          <div class="grid grid-cols-[repeat(auto-fill,minmax(9.5rem,1fr))] gap-3">
            {#each THEMES.filter((t) => t.group === group) as { id, name } (id)}
              {@const worn = theme.current === id}
              <!-- the ring is the page's, so the one in use is picked out in the colours the
                   user is looking at; everything inside the button is the scheme's own -->
              <div class={['rounded-lg ring-offset-2 ring-offset-popover', worn && 'ring-2 ring-primary']}>
                <button
                  type="button"
                  data-theme={id}
                  aria-pressed={worn}
                  class={[
                    'flex w-full cursor-pointer flex-col overflow-hidden rounded-lg border border-border bg-background text-left text-foreground outline-none focus-visible:ring-2 focus-visible:ring-ring',
                    dark && 'dark',
                  ]}
                  onclick={() => (theme.current = id)}
                >
                  <!-- a window in little: its bar with the button that leads, two torrents with
                       their progress, one of them done, and the foot with something wrong -->
                  <span class="flex items-center gap-1 border-b border-border bg-card px-2 py-1.5" aria-hidden="true">
                    <span class="h-1.5 flex-1 rounded-full bg-input"></span>
                    <span class="h-2.5 w-5 rounded-sm bg-primary"></span>
                  </span>
                  <span class="flex flex-col gap-1.5 px-2 py-2" aria-hidden="true">
                    <span class="flex items-center gap-1.5 rounded-sm bg-muted px-1 py-1">
                      <span class="h-1.5 w-9 rounded-full bg-foreground"></span>
                      <span class="h-1.5 flex-1 overflow-hidden rounded-full bg-foreground/10"><span class="block h-full w-2/5 bg-primary"></span></span>
                    </span>
                    <span class="flex items-center gap-1.5 px-1">
                      <span class="h-1.5 w-12 rounded-full bg-muted-foreground"></span>
                      <span class="h-1.5 flex-1 rounded-full bg-primary"></span>
                      <span class="size-1.5 rounded-full bg-success"></span>
                    </span>
                    <span class="flex items-center gap-1.5 px-1">
                      <span class="h-1.5 w-6 rounded-full bg-muted-foreground"></span>
                      <span class="h-1.5 w-8 rounded-full bg-destructive"></span>
                    </span>
                  </span>
                  <span class="truncate border-t border-border bg-card px-2 py-1 text-xs text-card-foreground" title={name}>{name}</span>
                </button>
              </div>
            {/each}
          </div>
        </section>
      {/each}
    </div>
  </Dialog.Content>
</Dialog.Root>
