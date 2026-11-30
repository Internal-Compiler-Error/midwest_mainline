#!/bin/bash
# A seed of the Arch ISO (complete in $RUN/seed-download) and N leechers on loopback that know
# only the seed. Everything is kept under target/, which a restart doesn't wipe, and a monitor
# writes the machine's state every 5 s and syncs it, so a freeze leaves a record.
# usage: local-swarm.sh <tag> <leechers> <seed upload limit, bytes/s> <leecher download limit, bytes/s> <seconds>
set -u
TAG=$1 N=$2 UP=$3 DOWN=$4 SECS=$5
ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
RUN=$ROOT/target/local-swarm
BIN=$ROOT/target/release/downloader
SWARM=$RUN/swarm-$TAG
mkdir -p "$SWARM"

python3 - "$RUN/seed-data/settings.json" "$UP" "$RUN/seed-download" <<'PY'
import json, sys
json.dump({"listen_port": 51001, "download_dir": sys.argv[3], "dht": False,
           "port_mapping": False, "upload_limit": int(sys.argv[2])}, open(sys.argv[1], "w"))
PY

python3 - "$SWARM/monitor.log" "$((SECS + 20))" <<'PY' &
import os, subprocess, sys, time
out = open(sys.argv[1], "a")
end = time.time() + int(sys.argv[2])
def run(cmd):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=4).stdout.strip()
    except Exception as e:
        return f"({e})"
while time.time() < end:
    line = " | ".join([
        time.strftime("%H:%M:%S"),
        "load " + run("sysctl -n vm.loadavg"),
        "free " + run("memory_pressure | tail -1"),
        "mbufs " + run("netstat -m | head -2 | tr '\\n' ' '"),
        "procs " + run("pgrep -x downloader | wc -l"),
        "rss_mib " + run("ps -axo rss=,comm= | awk '/release\\/downloader/ {s+=$1} END {print int(s/1024)}'"),
        "fds " + run("lsof -n -c downloader 2>/dev/null | wc -l"),
    ])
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
  mkdir -p "$SWARM/l$i/data" "$SWARM/l$i/dl"
  python3 - "$SWARM/l$i" "$i" "$DOWN" <<'PY'
import json, sys
d, i, down = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
json.dump({"listen_port": 52000 + 2 * i, "download_dir": d + "/dl", "dht": False, "port_mapping": False,
           "download_limit": down}, open(d + "/data/settings.json", "w"))
PY
  DOWNLOADER_DATA_DIR=$SWARM/l$i/data RUST_LOG=warn timeout -s INT "$SECS" "$BIN" "$MAGNET" "$SWARM/l$i/dl" \
    > "$SWARM/l$i/log" 2>&1 &
done
wait
sed 's/\x1b\[[0-9;]*m//g' "$SWARM/seed.log" | grep "interested," | sed -E 's/^ *[0-9-]+T([0-9:]+)\.[0-9]+Z.*choke: /\1 /'
echo "-- machine"
cut -c1-230 "$SWARM/monitor.log"
du -sh "$SWARM"
