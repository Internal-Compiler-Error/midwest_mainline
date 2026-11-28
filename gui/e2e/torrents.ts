// .torrent files made for the tests, so the app can be shown exactly the awkward cases
// (hundreds of files, very long names) without a swarm that happens to have them.
import { createHash } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { join } from 'node:path'

type Bencodable = number | string | Buffer | Bencodable[] | { [key: string]: Bencodable }

function bencode(value: Bencodable): Buffer {
  if (typeof value === 'number') return Buffer.from(`i${value}e`)
  if (typeof value === 'string') return bencode(Buffer.from(value))
  if (Buffer.isBuffer(value)) return Buffer.concat([Buffer.from(`${value.length}:`), value])
  if (Array.isArray(value)) return Buffer.concat([Buffer.from('l'), ...value.map(bencode), Buffer.from('e')])
  // keys in byte order, as the app's strict decoder wants
  const keys = Object.keys(value).sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)))
  return Buffer.concat([Buffer.from('d'), ...keys.flatMap((k) => [bencode(k), bencode(value[k])]), Buffer.from('e')])
}

export const home = () => process.env.E2E_HOME!
export const downloads = () => join(home(), 'downloads')

/** Writes a multi-file torrent whose data nobody has; enough to list and choose from. */
export function writeTorrent(name: string, files: { path: string[]; length: number }[], announce?: string): string {
  const pieceLength = 4 * 1024 * 1024
  const total = files.reduce((sum, f) => sum + f.length, 0)
  const info = { files, name, 'piece length': pieceLength, pieces: Buffer.alloc(20 * Math.ceil(total / pieceLength)) }
  const torrent = bencode(announce ? { announce, info } : { info })
  const path = join(home(), `${createHash('sha1').update(name).digest('hex').slice(0, 12)}.torrent`)
  writeFileSync(path, torrent)
  return path
}

/** Four seasons of sixty episodes with names as long as release names get, and a readme. */
export function longShow(): { path: string; name: string; files: number; perSeason: number } {
  const name = 'The Extremely Long Show Title That Goes On And On (Complete Series) [2160p WEB-DL HEVC]'
  const files = []
  for (let season = 1; season <= 4; season++) {
    for (let episode = 1; episode <= 60; episode++) {
      const s = String(season).padStart(2, '0')
      const e = String(episode).padStart(2, '0')
      files.push({
        length: 350_000_000 + episode * 1000,
        path: [
          `Season ${s}`,
          `The.Extremely.Long.Show.Title.That.Goes.On.And.On.S${s}E${e}.A.Rather.Descriptive.Episode.Name.2160p.WEB-DL.DDP5.1.Atmos.HEVC-GROUP.mkv`,
        ],
      })
    }
  }
  files.push({ length: 1234, path: ['readme.txt'] })
  return { path: writeTorrent(name, files), name, files: files.length, perSeason: 60 }
}

/** Two small files, for a download that's allowed to start. */
export function small(announce?: string): { path: string; name: string } {
  const name = 'small-test-torrent'
  const files = [
    { length: 70_000, path: ['first.bin'] },
    { length: 50_000, path: ['second.bin'] },
  ]
  return { path: writeTorrent(name, files, announce), name }
}
