<script lang="ts">
  import { Progress } from '$lib/components/ui/progress'
  import { percent } from './format'
  import Num from './Num.svelte'

  let { fraction, done = false, tall = false }: { fraction: number; done?: boolean; tall?: boolean } = $props()
</script>

<div class="flex items-center gap-2">
  <Progress value={fraction * 100} class={['bg-foreground/10 [&>[data-slot=progress-indicator]]:duration-[280ms] [&>[data-slot=progress-indicator]]:ease-settle motion-reduce:[&>[data-slot=progress-indicator]]:transition-none', tall ? 'h-3' : 'h-2']} />
  <span class={['w-9 shrink-0 text-right text-xs tabular-nums', done && 'text-success']}>
    <Num value={fraction * 100} format={percent} />
  </span>
</div>
