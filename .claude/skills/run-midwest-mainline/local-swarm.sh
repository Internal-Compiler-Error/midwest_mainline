#!/bin/bash
# A seed of the Arch ISO (complete in $RUN/seed-download) and N leechers on loopback that know
# only the seed. Everything is kept under target/, which a restart doesn't wipe, and a monitor
# writes the machine's state every 5 s and syncs it, so a freeze leaves a record.
# usage: local-swarm.sh <tag> <leechers> <seed upload limit, bytes/s> <leecher download limit, bytes/s> <seconds> [leecher peer limit]
# With a peer limit of 1 a leecher has the seed and nobody else; without one the leechers
# find each other through the seed (PEX) and trade, and what they take of the seed swings.
# SEED_TUNING is the seed's `tuning` setting as JSON, say '{"sharing": {"slot_rate": 65536}}'.
#
# A run writes what the leechers download, and forty whole copies are 60 GB: one that went
# ahead with no limit on either side filled the disk. So a run that could write more than
# MAX_GB (8) isn't started, nothing is started unless the settings were written, and the
# monitor stops every downloader once the disk has less than MIN_FREE_GB (15) left.
set -eu
TAG=$1 N=$2 UP=$3 DOWN=$4 SECS=$5 PEERS=${6:-0}
ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
RUN=$ROOT/target/local-swarm
BIN=$ROOT/target/release/downloader
SWARM=$RUN/swarm-$TAG

# the most the leechers can write: what the seed may send, or what they may take, whichever
# is the less (0 is no limit)
WORST=$(python3 - "$N" "$UP" "$DOWN" "$SECS" <<'PY'
import sys
n, up, down, secs = map(int, sys.argv[1:])
rates = [r for r in (up, n * down) if r > 0]
print(-1 if not rates else min(rates) * secs // 2**30 + 1)
PY
)
if [ "$WORST" -lt 0 ] || [ "$WORST" -gt "${MAX_GB:-8}" ]; then
  echo "not started: with these limits the leechers could write ${WORST/-1/any number of} GB (the most allowed is ${MAX_GB:-8}; give the seed or the leechers a limit, or fewer seconds)" >&2
  exit 1
fi
if [ -e "$SWARM" ]; then
  echo "not started: $SWARM is there already; a run wants a tag of its own, so its leechers start with nothing" >&2
  exit 1
fi
mkdir -p "$SWARM"

SEED_TUNING=${SEED_TUNING:-} python3 - "$RUN/seed-data/settings.json" "$UP" "$RUN/seed-download" <<'PY'
import json, os, sys
tuning = json.loads(os.environ["SEED_TUNING"] or "{}")
json.dump({"listen_port": 51001, "download_dir": sys.argv[3], "dht": False, "port_mapping": False,
           "upload_limit": int(sys.argv[2]), "tuning": tuning}, open(sys.argv[1], "w"))
PY
for i in $(seq 1 "$N"); do
  mkdir -p "$SWARM/l$i/data" "$SWARM/l$i/dl"
  python3 - "$SWARM/l$i" "$i" "$DOWN" "$PEERS" <<'PY'
import json, sys
d, i, down = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
json.dump({"listen_port": 52000 + 2 * i, "download_dir": d + "/dl", "dht": False, "port_mapping": False,
           "download_limit": down, "max_peers_per_torrent": int(sys.argv[4])}, open(d + "/data/settings.json", "w"))
PY
done
# from here a failure is a downloader's, which is what the logs are for
set +e

python3 - "$SWARM/monitor.log" "$((SECS + 20))" "${MIN_FREE_GB:-15}" "$ROOT" <<'PY' &
import os, shutil, subprocess, sys, time
out = open(sys.argv[1], "a")
end = time.time() + int(sys.argv[2])
least, root = int(sys.argv[3]), sys.argv[4]
def run(cmd):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=4).stdout.strip()
    except Exception as e:
        return f"({e})"
while time.time() < end:
    free = shutil.disk_usage(root).free // 2**30
    line = " | ".join([
        time.strftime("%H:%M:%S"),
        "load " + run("sysctl -n vm.loadavg"),
        f"disk free {free} GiB",
        "mem " + run("memory_pressure | tail -1 | grep -o '[0-9]*%'") + " free",
        "procs " + run("pgrep -x downloader | wc -l"),
        "rss_mib " + run("ps -axo rss=,comm= | awk '/release\\/downloader/ {s+=$1} END {print int(s/1024)}'"),
    ])
    if free < least:
        line += f" | under {least} GiB free: stopping every downloader"
        run("pkill -INT -f target/release/downloader")
    out.write(line + "\n")
    out.flush()
    os.fsync(out.fileno())
    time.sleep(5)
PY

DOWNLOADER_DATA_DIR=$RUN/seed-data RUST_LOG=warn,downloader::choke=debug \
  timeout -s INT $((SECS + 15)) "$BIN" --seed "$RUN/seed-data/resume/f45add9d1a5185d8588df7dd6cd89993dd0174fa.resume" \
  > "$SWARM/seed.log" 2>&1 &

MAGNET='magnet:?xt=urn:btih:f45add9d1a5185d8588df7dd6cd89993dd0174fa&x.pe=127.0.0.1:51001'
for i in $(seq 1 "$N"); do
  DOWNLOADER_DATA_DIR=$SWARM/l$i/data RUST_LOG=warn timeout -s INT "$SECS" "$BIN" "$MAGNET" "$SWARM/l$i/dl" \
    > "$SWARM/l$i/log" 2>&1 &
done
wait
sed 's/\x1b\[[0-9;]*m//g' "$SWARM/seed.log" | grep "interested," | sed -E 's/^ *[0-9-]+T([0-9:]+)\.[0-9]+Z.*choke: /\1 /'
echo "-- machine"
cat "$SWARM/monitor.log"
du -sh "$SWARM"
