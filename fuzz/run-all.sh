#!/usr/bin/env bash
# Runs every fuzz target for a number of seconds each (default 60), then cuts its corpus down
# to the inputs that still reach something the others do not. Stops at the first target that
# finds something, with the input under fuzz/artifacts/. What the Fuzz workflow runs.
set -euo pipefail
cd "$(dirname "$0")/.."

seconds=${1:-60}
# cargo-fuzz's flags replace .cargo/config.toml's, which the DHT crate does not build without
export RUSTFLAGS="--cfg tokio_unstable ${RUSTFLAGS:-}"

for target in $(cargo +nightly fuzz list); do
    corpus=fuzz/corpus/$target
    mkdir -p "$corpus"
    options=(-max_total_time="$seconds" -timeout=10)
    case $target in
        krpc_decode | parse_torrent) options+=(-dict=fuzz/bencode.dict) ;;
    esac
    echo "::group::$target"
    cargo +nightly fuzz run "$target" "$corpus" "fuzz/seeds/$target" -- "${options[@]}"
    cargo +nightly fuzz cmin "$target" "$corpus"
    echo "::endgroup::"
done
