// Closing the window hides it and the client goes on; the window comes back as it was. The
// menu-bar icon that brings it back can't be reached from here, so the window is shown again
// the way the icon's Show Window does it, by Tauri's own call.
import { createServer, type Server } from 'node:http'
import { invoke, reset, torrents } from './app'
import { downloads, small } from './torrents'

/// An HTTP tracker that keeps the `event` of every announce it gets.
function tracker(heard: string[]): Promise<Server> {
  const server = createServer((request, response) => {
    heard.push(/[?&]event=([^&]*)/.exec(request.url ?? '')?.[1] ?? '')
    response.end('d8:intervali1800e5:peers0:e')
  })
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server)))
}

/// Calls a method of the app's window through Tauri's own API, global in a test build.
const ownWindow = (method: 'close' | 'show' | 'isVisible') =>
  browser.execute(
    (method) => (window as unknown as { __TAURI__: { window: { getCurrentWindow(): Record<string, () => Promise<unknown>> } } }).__TAURI__.window.getCurrentWindow()[method](),
    method,
  )
const visible = () => ownWindow('isVisible') as Promise<boolean>

describe('closing the window', () => {
  const heard: string[] = []
  let server: Server
  before(async () => {
    server = await tracker(heard)
  })
  beforeEach(reset)
  after(async () => {
    await ownWindow('show')
    await reset()
    server.close()
  })

  it('hides it, and the session goes on without it', async () => {
    expect(await visible()).toBe(true)
    await ownWindow('close')
    await browser.waitUntil(async () => !(await visible()), { timeoutMsg: 'the window is still showing' })

    // a torrent added with the window away starts, and its tracker hears of it
    const { port } = server.address() as { port: number }
    await invoke('add_torrent', { source: small(`http://127.0.0.1:${port}/announce`).path, root: downloads() })
    await browser.waitUntil(async () => (await torrents()).some((t) => t.kind === 'downloading'), {
      timeoutMsg: 'the torrent never started',
    })
    await browser.waitUntil(async () => heard.includes('started'), { timeoutMsg: 'the tracker heard nothing' })
    expect(await visible()).toBe(false)

    await ownWindow('show')
    await browser.waitUntil(visible, { timeoutMsg: 'the window never came back' })
    await expect($('main')).toHaveText(expect.stringContaining('small-test-torrent'))
  })
})
