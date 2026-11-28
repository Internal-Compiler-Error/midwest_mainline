// The Trackers tab of the details panel, against a tracker (a local one, answering as a
// busy public one would) whose counts are as wide as counts get.
import { createServer, type Server } from 'node:http'
import { SIZES, invoke, layoutProblems, reset, resize, torrents } from './app'
import { downloads, small } from './torrents'

const COUNTS = { complete: 73_215, incomplete: 71_142, downloaded: 4_293_887 }

/// An HTTP tracker with no peers and a great many of them counted; scrapes included.
function tracker(): Promise<Server> {
  const server = createServer((request, response) => {
    const url = request.url ?? ''
    if (url.startsWith('/scrape')) {
      // the hash as the client sent it: percent-encoded bytes, to be echoed raw as the key
      const sent = /[?&]info_hash=([^&]*)/.exec(url)?.[1] ?? ''
      const hash = Buffer.from(sent.replace(/%([0-9a-f]{2})|(.)/gi, (_, hex, ch) => hex ?? ch.charCodeAt(0).toString(16).padStart(2, '0')), 'hex')
      const stats = `d8:completei${COUNTS.complete}e10:downloadedi${COUNTS.downloaded}e10:incompletei${COUNTS.incomplete}ee`
      response.end(Buffer.concat([Buffer.from('d5:filesd20:'), hash, Buffer.from(`${stats}ee`)]))
    } else {
      response.end(`d8:completei${COUNTS.complete}e10:incompletei${COUNTS.incomplete}e8:intervali1800e5:peers0:e`)
    }
  })
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server)))
}

describe('the trackers tab', () => {
  let server: Server
  before(async () => {
    server = await tracker()
  })
  beforeEach(reset)
  after(async () => {
    await reset()
    server.close()
  })

  it("shows a tracker's counts without one column running into the next, at every window size", async () => {
    const { port } = server.address() as { port: number }
    const torrent = small(`http://127.0.0.1:${port}/announce`)
    await invoke('add_torrent', { source: torrent.path, root: downloads() })
    await browser.waitUntil(async () => (await torrents()).some((t) => t.kind === 'downloading'))

    await $(`//td[normalize-space()="${torrent.name}"]`).click()
    // the trackers are diagnostics, which a window starts without
    const diagnostics = $('footer').$('button*=Diagnostics')
    if ((await diagnostics.getAttribute('aria-pressed')) !== 'true') {
      expect(await $('main').getText()).not.toContain('Trackers')
      await diagnostics.click()
    }
    await $('//button[@role="tab"][starts-with(normalize-space(), "Trackers")]').click()
    const panel = '[role="tabpanel"][data-state="active"]'
    for (const count of [COUNTS.complete, COUNTS.incomplete, COUNTS.downloaded]) {
      await expect($(panel)).toHaveText(expect.stringContaining(count.toLocaleString('en-US')), { wait: 15_000 })
    }

    for (const size of SIZES) {
      await resize(size)
      expect(await layoutProblems(panel)).toEqual([])
    }
  })
})
