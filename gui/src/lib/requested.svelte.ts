/** A setting of a torrent's that the user changes and a poll reports: shown as last asked until
 * a poll shows it, since the torrent applies it a moment later and a poll from before then
 * would flip it back. Create it while a component initializes; it clears itself with an effect. */
export class Requested<T> {
  #asked = $state.raw<{ value: T } | null>(null)
  #polled: () => T
  #same: (a: T, b: T) => boolean

  constructor(polled: () => T, same: (a: T, b: T) => boolean = (a, b) => a === b) {
    this.#polled = polled
    this.#same = same
    $effect(() => {
      if (this.#asked && this.#same(this.#asked.value, this.#polled())) this.#asked = null
    })
  }

  /** what to show: the request under way, or else what the last poll said */
  get value(): T {
    return this.#asked ? this.#asked.value : this.#polled()
  }

  /** Drops what was asked: the poll's word is about something else now. */
  forget() {
    this.#asked = null
  }

  /** Shows `value` and sends it; if sending fails, the poll's word stands again. */
  ask(value: T, send: (value: T) => Promise<unknown>) {
    const asked = { value }
    this.#asked = asked
    send(value).catch(() => {
      if (this.#asked === asked) this.#asked = null
    })
  }
}
