<script lang="ts">
  // Text that gives up its middle when there isn't room, not its end: the end of a file name
  // (the part, the extension) is what tells one from the next, and its start says what it is.
  //
  // In a list of names that share a long start and end ("Show.S01E01.1080p.WEB-GRP.mkv",
  // "Show.S01E02.1080p.WEB-GRP.mkv", …) the middle is exactly what differs, so the caller can
  // name the stretch to `keep`: what the names have in common gives way on both sides of it.
  let {
    text,
    keep,
    tail = 16,
    class: className = '',
  }: {
    text: string
    /** `[from, to)` of the text that stays whole; see `distinct` */
    keep?: [number, number]
    /** how many characters at the end always show */
    tail?: number
    class?: string
  } = $props()

  /// where the always-shown end starts: `tail` characters back, then on to the next word so
  /// none is cut in half. Short text has no middle worth giving up.
  let end = $derived.by(() => {
    if (text.length <= tail * 2) return text.length
    let at = text.length - tail
    while (at < text.length - 1 && !SEPARATORS.test(text[at])) at++
    return at
  })
  let kept = $derived(keep && keep[0] < keep[1] && keep[1] <= end ? keep : undefined)
</script>

<script lang="ts" module>
  const SEPARATORS = /[\s._\-()[\]]/

  /** For names listed together, the stretch of each that tells it from the others: what's
   * left after the start and end they all share, widened to whole words ("S01E01", not the
   * "1" that happens to differ). Undefined for a lone name, or names with nothing in common. */
  export function distinct(names: string[]): ([number, number] | undefined)[] {
    if (names.length < 2) return names.map(() => undefined)
    const first = names[0]
    let prefix = 0
    while (prefix < first.length && names.every((n) => n[prefix] === first[prefix])) prefix++
    let suffix = 0
    const shortest = Math.min(...names.map((n) => n.length))
    while (
      suffix < shortest - prefix &&
      names.every((n) => n[n.length - 1 - suffix] === first[first.length - 1 - suffix])
    )
      suffix++
    // back to the start of the word the difference begins in, on to the end of the one it ends in
    while (prefix > 0 && !SEPARATORS.test(first[prefix - 1])) prefix--
    while (suffix > 0 && !SEPARATORS.test(first[first.length - suffix])) suffix--
    if (prefix === 0 && suffix === 0) return names.map(() => undefined)
    return names.map((n) => [prefix, n.length - suffix])
  }
</script>

<!-- whitespace-pre on the pieces, where a space on either side of a cut is part of the name;
     on the row it would make boxes of the line breaks between the pieces in this markup, and
     show them as gaps in the name -->
<!-- for the room so small that what never gives way doesn't fit either: the name is cut at
     its own edge, not drawn over what follows it in the row, and it's the start that goes.
     Packed to the end, a row too long for its box runs out of its start; the empty last piece
     takes the room a short name leaves, so that one still sits at the start. -->
<span class={['flex min-w-0 justify-end overflow-hidden *:whitespace-pre', className]} title={text}>
  {#if kept}
    <!-- what's shared gives way on both sides; the kept stretch never does -->
    <span class="min-w-[3ch] truncate">{text.slice(0, kept[0])}</span>
    <span class="shrink-0">{text.slice(kept[0], kept[1])}</span>
    <span class="min-w-0 truncate">{text.slice(kept[1], end)}</span>
  {:else}
    <span class="min-w-0 truncate">{text.slice(0, end)}</span>
  {/if}
  <span class="shrink-0">{text.slice(end)}</span>
  <span class="flex-1"></span>
</span>
