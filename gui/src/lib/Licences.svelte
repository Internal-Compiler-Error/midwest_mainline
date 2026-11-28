<script lang="ts">
  // The licences of what the app carries of other people's: its fonts and the definitions of
  // its colour schemes. One line each, saying whose and under what terms, which is what most
  // who look want to know; the text of any one opens under its line.
  //
  // The texts are a good hundred kilobytes that few will ever read, so they're fetched (from
  // the app itself) when the view is first opened and not with the page.
  import ChevronRight from '@lucide/svelte/icons/chevron-right'
  import * as Dialog from '$lib/components/ui/dialog'
  import { tuck } from './motion'

  let { open = $bindable() }: { open: boolean } = $props()

  type Licence = (typeof import('virtual:licences'))['LICENCES'][number]
  let licences = $state<Licence[]>([])
  let groups = $derived([...new Set(licences.map((l) => l.group))])
  /** the name of the one whose text is showing */
  let reading = $state<string | null>(null)

  $effect(() => {
    if (open && !licences.length) import('virtual:licences').then((found) => (licences = found.LICENCES))
    if (!open) reading = null
  })
</script>

<Dialog.Root bind:open>
  <Dialog.Content class="max-h-[calc(100vh-2rem)] grid-cols-[minmax(0,1fr)] grid-rows-[auto_minmax(0,1fr)] sm:max-w-2xl">
    <Dialog.Header>
      <Dialog.Title>Licences</Dialog.Title>
      <Dialog.Description>The fonts, colour scheme definitions and pictures this app includes, each under its own licence.</Dialog.Description>
    </Dialog.Header>
    <div class="-m-1 -mr-5 flex min-h-0 flex-col gap-4 overflow-y-auto p-1 pr-5">
      {#each groups as group (group)}
        <section class="flex flex-col gap-1">
          <h3 class="text-xs font-medium text-muted-foreground">{group}</h3>
          <ul class="divide-y rounded-md border">
            {#each licences.filter((l) => l.group === group) as { name, terms, text } (name)}
              {@const shown = reading === name}
              <li>
                <button
                  type="button"
                  data-licence={name}
                  aria-expanded={shown}
                  class="flex w-full cursor-pointer items-center gap-2 px-2 py-1.5 text-left text-sm outline-none hover:bg-muted/50 focus-visible:bg-muted"
                  onclick={() => (reading = shown ? null : name)}
                >
                  <ChevronRight class={['size-4 shrink-0 text-muted-foreground transition-transform duration-200', shown && 'rotate-90']} />
                  <span class="min-w-0 flex-1 truncate">{name}</span>
                  <span class="shrink-0 text-xs text-muted-foreground">{terms}</span>
                </button>
                {#if shown}
                  <!-- a text keeps to a height of its own and scrolls there, so the lines after it
                       stay within reach -->
                  <div transition:tuck>
                    <pre class="max-h-72 overflow-y-auto border-t bg-muted/40 px-3 py-2 font-sans text-xs leading-5 whitespace-pre-wrap text-muted-foreground select-text">{text}</pre>
                  </div>
                {/if}
              </li>
            {/each}
          </ul>
        </section>
      {/each}
    </div>
  </Dialog.Content>
</Dialog.Root>
