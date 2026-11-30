---
name: bencat
description: Read bencoded data from the shell with `bencat`, the jq-style pretty-printer and path query tool from the juicy_bencode project. Use when asked to look inside, dump, inspect or debug a .torrent file, a `.resume` file of this client, a tracker's announce or scrape response, a captured DHT (KRPC) packet or extension handshake, or any other bencode; when a parser rejects some bencode and you need to see why; and instead of writing a throwaway Python or Rust decoder.
---

`bencat` prints bencode as indented, JSON-looking text and picks parts out of it with a
jq-style path. It is a separate crate in the `juicy_bencode` repository (the bencode parser
this workspace uses), published on crates.io.

```sh
command -v bencat || cargo install bencat      # ask before installing
bencat --version
```

If the sibling checkout `../juicy_bencode` is there, it can be run from source with no
install: `cargo run -q --manifest-path ../juicy_bencode/Cargo.toml -p bencat -- <args>`.

## Use

```sh
bencat FILE...                 # the whole value of each file
bencat PATH FILE...            # part of it
curl -s URL | bencat           # standard input when there is no file, or the file is -
```

```sh
bencat some.torrent
bencat .info.name some.torrent                 # "album"
bencat -r .info.name some.torrent              # album
bencat '.info."piece length"' some.torrent     # 16384
bencat '.info.files[0].path[-1]' some.torrent  # the first file's name
bencat '.announce-list[0]' some.torrent
```

Output for a whole file:

```text
{
  "announce": "http://tracker.example/announce",
  "info": {
    "length": 12,
    "name": "hello.txt",
    "piece length": 16384,
    "pieces": <20 bytes 2259 6363 b3de 40b0 6f98 1fb8 5d82 312e 8c0e d511>
  }
}
```

## Paths

A path is the first argument when it starts with `.`; anything else there is a file, and so
is an argument that starts with `./` or `../`. A file whose own name starts with a dot is
the one to watch: give it as `./.hidden`, or after a path (`bencat . .hidden`).

| Path | Picks |
| --- | --- |
| `.` | the whole value (the default) |
| `.info.name` | dict keys; a bare key may hold letters, digits, `_` and `-` |
| `.info."piece length"` | any other key, quoted; `\" \\ \n \t \r \xNN` escape |
| `.announce-list[0]` | list items from 0; `[-1]` is the last |

That is all of it: a path, not a language. There are no pipes, no `.[]`, no `keys`, no
`select`. To go over a list, print it and read it, or loop over indices in the shell:

```sh
for i in 0 1 2; do bencat -r ".info.files[$i].path[-1]" x.torrent; done
```

A path that doesn't match exits 1 and says what is there, in the same syntax, so it can be
pasted back:

```text
bencat: x.torrent: no key `nme` in `.info` (did you mean `.info.name`?)
```

Quote paths with brackets or quotes in them for the shell: `'.info."piece length"'`.

## Options

| Option | Does |
| --- | --- |
| `-r`, `--raw-output` | a selected string as it is: text with a newline, binary as the exact bytes |
| `--full` | binary strings whole, where they are otherwise cut to 32 bytes |
| `--lenient` | accept dicts whose keys aren't sorted (duplicates are still refused) |
| `-M`, `--monochrome`, `--color=never`, `NO_COLOR` | no colour |
| `-C`, `--color=always` | colour even into a pipe |

Short flags combine (`-rM`). After `--` everything is a file.

Colour is on only when the stream is a terminal, so output captured by a tool is plain
already; pass `-M` when in doubt.

## How values print

- Integers as numbers, lists and dicts as JSON arrays and objects, with a dict's keys sorted
  (as they must be in the file; under `--lenient` the printed order is not the file's).
- A byte string that is UTF-8 text as a JSON string. This includes binary that happens to
  be valid UTF-8: twenty `A` bytes of piece hashes print as `"AAAAAAAAAAAAAAAAAAAA"`.
- Any other byte string as `<N bytes hex…>`, cut to the first 32 bytes unless `--full`. That
  form is not JSON, so the output of a file with binary in it does not go through `jq`.

For the bytes themselves, use `-r` and a hex tool:

```sh
bencat -r .info.pieces x.torrent | xxd | head     # the SHA-1 piece hashes
bencat -r .info.pieces x.torrent | wc -c          # 20 per piece
```

## Errors

Input that isn't valid bencode prints a report to stderr with a caret under the problem
and exits 1. With several files it goes on to the next and still exits 1.

```text
bencat: <stdin>: dict key "a" comes after "b", but keys must be in ascending order at byte 7

    d1:bi1e1:ai2ee
           ^^^
```

The parser is strict, as BEP 3 is: unsorted keys, leading zeros and bytes after the end of
the value are all errors. Real peers break the first rule (uTorrent's extension handshake
does), so retry with `--lenient` before concluding that a capture is corrupt. A strict
failure is itself the finding when the question is why this client refused something:
`downloader` parses with the same library.

## What there is to read in this workspace

| What | Where | Worth looking at |
| --- | --- | --- |
| A torrent | any `.torrent` | `.info.name`, `.info."piece length"`, `.info.files`, `.info.private`, `.announce`, `.announce-list`, `.url-list`; v2 and hybrid ones have `.info."meta version"`, `.info."file tree"` and `."piece layers"` |
| This client's resume file | `<data dir>/resume/<info hash>.resume` | `.paused`, `.root`, `.trackers`, `.uploaded`, `.skip`, `.priority`, `.version`; `.verified` is the piece bitfield, `.peers` and `.peers6` the compact addresses of the peers it had when it stopped, `.info` the torrent's own info dict |
| A tracker's answer | `curl -s '<announce URL>?…' \| bencat` | `.interval`, `.complete`, `.incomplete`, `."failure reason"`; `.peers` is compact (6 bytes each), so read it with `-r` and `xxd -c 6` |
| A DHT packet | a KRPC datagram saved to a file | `.y` (`q`, `r` or `e`), `.q`, `.t`, `.a`, `.r`, `.e`; node ids and `nodes` are binary |

The data directory is `$DOWNLOADER_DATA_DIR` when that is set, as it is for anything started
by the `run-midwest-mainline` skill's driver, and otherwise the platform's local data
directory plus `baikor` (`~/.local/share/baikor` on Linux,
`~/Library/Application Support/baikor` on macOS). The files in the user's own data
directory are theirs: read them, never write them.

```sh
bencat .paused ~/.local/share/baikor/resume/*.resume
bencat -r .peers some.resume | xxd -c 6     # one peer a line: 4 bytes of address, 2 of port
bencat -r .verified some.resume | xxd -b | head
```

`settings.json` and `gui.json` are JSON, not bencode: those are for `jq`. They are in the
config directory (`~/.config/baikor` on Linux), or in `$DOWNLOADER_DATA_DIR` when that is set;
`docs/api.md` has the table of what is where.
