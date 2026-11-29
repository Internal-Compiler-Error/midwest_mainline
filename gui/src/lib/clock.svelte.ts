// A slow shared beat for what mustn't move often: the order of sorted rows. Figures have
// a quicker one of their own (`beat` in rates.svelte.ts).
export const REORDER_MS = 2000

export const clock = $state({ tick: 0 })

setInterval(() => clock.tick++, REORDER_MS)
