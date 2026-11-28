<script lang="ts">
  // Rows standing in for a list that takes a moment to build: the room it will take is
  // spoken for, and it's plain that something is coming and what shape it has.
  let { rows = 6 }: { rows?: number } = $props()

  /// how long each row's name is, so they don't read as a block
  const NAMES = ['w-2/5', 'w-1/3', 'w-1/2', 'w-1/4', 'w-3/5', 'w-1/3']
</script>

<div role="status" aria-label="loading" class="flex animate-pulse flex-col gap-2.5 p-2.5 motion-reduce:animate-none">
  {#each { length: rows } as _, row (row)}
    <div class="flex items-center gap-3">
      <span class={['h-3 rounded-sm bg-foreground/10', NAMES[row % NAMES.length]]}></span>
      <span class="ml-auto h-3 w-12 rounded-sm bg-foreground/10"></span>
      <span class="h-3 w-16 rounded-sm bg-foreground/10"></span>
    </div>
  {/each}
</div>
