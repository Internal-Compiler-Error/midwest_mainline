// The system's file chooser, which the app keeps one of and shows again each time (see
// src-tauri/src/chooser.rs): that the same one comes up, answers and goes away, time after
// time, for a file and for a folder. No page can reach into it, so it's dismissed by the app's
// own cancel command.
import { invoke, reset } from './app'

type Page = { answered?: string; __TAURI_INTERNALS__: { invoke: (command: string, args: unknown) => Promise<string | null> } }

/// Asks for a chooser without waiting for it: it's modal, and answers when it closes.
function ask(kind: 'torrent' | 'folder') {
  return browser.execute((kind) => {
    const page = window as unknown as Page
    page.answered = 'still up'
    setTimeout(() => page.__TAURI_INTERNALS__.invoke('choose', { kind, start: null }).then((path) => (page.answered = path ?? 'cancelled')), 0)
  }, kind)
}
const answered = () => browser.execute(() => (window as unknown as Page).answered)

describe('the file chooser', () => {
  beforeEach(reset)

  it('comes up and is dismissed, again and again, for files and for folders', async () => {
    for (const kind of ['torrent', 'folder', 'torrent', 'folder'] as const) {
      await ask(kind)
      // up, and staying up: nothing has answered for it
      await browser.pause(800)
      expect(await answered()).toBe('still up')
      await invoke('cancel_chooser')
      await browser.waitUntil(async () => (await answered()) === 'cancelled', { timeoutMsg: `the ${kind} chooser never went away` })
    }
    // the page is none the worse for it
    await expect($('button[title="settings"]')).toBeClickable()
  })
})
