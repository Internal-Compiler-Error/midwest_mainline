# Fuzz targets

Each target feeds one parser the bytes a stranger could send it, millions of times, mutated
towards code it has not reached yet. A panic, a hang or runaway memory is a finding.

| Target | What it reads | What must hold |
|---|---|---|
| `krpc_decode` | a DHT packet (`Krpc::decode`) | no panic; a message that decodes encodes, and that encoding decodes to a message that encodes the same |
| `parse_torrent` | a .torrent file (`parse_torrent`) | no panic |
| `parse_magnet` | a magnet link (`parse_magnet`, `parse_feed`) | no panic, nor in applying its file selection |
| `peer_wire` | a peer's messages after the handshake (`BtCodec`) | no panic; each message read is written back as bytes that read as the same message |

The property tests beside the codecs (`dht/src/message/proptests.rs`,
`downloader/src/wire/proptests.rs`) check the other direction, from generated messages to
bytes and back, and run with `cargo test`.

## Running one

It needs a nightly compiler and cargo-fuzz:

```sh
rustup toolchain install nightly
cargo install cargo-fuzz
```

From the repository root:

```sh
RUSTFLAGS="--cfg tokio_unstable" cargo +nightly fuzz run krpc_decode \
    fuzz/corpus/krpc_decode fuzz/seeds/krpc_decode -- -dict=fuzz/bencode.dict -max_total_time=300
```

- `RUSTFLAGS` is needed because cargo-fuzz sets its own, and those replace the ones in
  `.cargo/config.toml` that the DHT crate does not build without.
- `fuzz/corpus/<target>` is where the fuzzer keeps the inputs that reached new code. It is not
  in git, and a run picks up where the last one stopped.
- `fuzz/seeds/<target>` is the inputs it starts from: one valid example of each kind, in git.
  A test in each crate (`the_fuzz_seeds_are_...`) checks they still parse.
- `-dict=fuzz/bencode.dict` gives it the tokens of bencode; leave it out for `parse_magnet`
  and `peer_wire`, which read none.
- Without `-max_total_time` (seconds) it runs until it finds something or is stopped.

## All of them, and CI

`fuzz/run-all.sh [seconds]` runs every target in turn for that long each (60 by default), and
after each cuts its corpus down to the inputs that still reach something the others do not.

The Fuzz workflow (`.github/workflows/fuzz.yml`) runs that script: a minute a target when a
change touches the crates or `fuzz/`, ten minutes a target every night. It keeps the corpus in
the Actions cache, so each run starts where the last one stopped. When a target finds
something the job fails, and the input is in the run's `fuzz-artifacts` download.

## When it finds something

The input is written to `fuzz/artifacts/<target>/crash-<hash>`, and the run prints the panic.
To see it again, and to cut the input down to the smallest that still fails:

```sh
RUSTFLAGS="--cfg tokio_unstable" cargo +nightly fuzz run krpc_decode fuzz/artifacts/krpc_decode/crash-<hash>
RUSTFLAGS="--cfg tokio_unstable" cargo +nightly fuzz tmin krpc_decode fuzz/artifacts/krpc_decode/crash-<hash>
```

Fix the bug with a unit test that holds the input, in the crate, so `cargo test` keeps it fixed.

## Adding a target

A file in `fuzz_targets/`, a `[[bin]]` for it in `Cargo.toml`, a few valid inputs in
`seeds/<target>/`. What it calls has to be public: for code that is not, export an entry point
under `#[cfg(fuzzing)]`, as `downloader::fuzz_peer_wire` is.
