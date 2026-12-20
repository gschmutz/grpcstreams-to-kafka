#!/bin/bash
# Local producer-settings matrix: Asset Hub Proxy + Load client as plain JVMs, Platys Kafka stack in Docker.
# Per run: fresh ingest-events topic, fresh Asset Hub Proxy with the given producer settings, one direct ingest
# ramp with the telemetry profile and a loss check. Rounds repeat the whole matrix (order shuffled per round).
# Usage: loadtest-matrix.sh --round N [--dir DIR] [--max-load X]
#   --dir       results folder (default loadtest-results/matrix-<timestamp>); reuse it across rounds
#   --max-load  wait until the 1-minute load average is below X before each run (default 4)
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
JAVA=${JAVA_HOME:-/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home}/bin/java
V=0.1.0-SNAPSHOT
HUB=$ROOT/asset-hub-proxy/target/asset-hub-proxy-$V.jar
LOAD=$ROOT/asset-hub-proxy-loadtest/target/asset-hub-proxy-loadtest-$V.jar
ROUND=; DIR=; MAXLOAD=4
while [ $# -gt 0 ]; do
  case "$1" in
    --round) ROUND=$2; shift ;; --dir) DIR=$2; shift ;; --max-load) MAXLOAD=$2; shift ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac; shift
done
[ -n "$ROUND" ] || { echo "--round is required" >&2; exit 2; }
DIR=${DIR:-$ROOT/loadtest-results/matrix-$(date -u +%Y-%m-%dT%H-%M-%SZ)}
mkdir -p "$DIR"

# name linger.ms batch.size
CONFIGS=(
  "nobatch 0 0"
  "l5-b64k 5 65536"   "l5-b128k 5 131072"   "l5-b256k 5 262144"
  "l10-b64k 10 65536" "l10-b128k 10 131072" "l10-b256k 10 262144"
  "l15-b64k 15 65536" "l15-b128k 15 131072" "l15-b256k 15 262144"
)
ORDER=$(for i in "${!CONFIGS[@]}"; do echo "$i"; done | sort -R)

recreate_topic() {
  docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:19092 --delete --topic ingest-events >/dev/null 2>&1 || true
  for _ in $(seq 1 30); do
    docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:19092 --create --topic ingest-events \
      --partitions 3 --replication-factor 3 \
      --config min.insync.replicas=2 --config cleanup.policy=delete \
      --config retention.ms=7200000 --config segment.bytes=134217728 >/dev/null 2>&1 && return
    sleep 2
  done
  echo "could not create ingest-events" >&2; return 1
}

for i in $ORDER; do
  read -r NAME LINGER BATCH <<<"${CONFIGS[$i]}"
  RUN="$DIR/r$ROUND-$NAME"; mkdir -p "$RUN"
  while :; do
    L=$(uptime | sed 's/.*load averages*: *//' | awk '{gsub(",","",$1); print $1}')
    awk "BEGIN{exit !($L < $MAXLOAD)}" && break
    echo "$(date +%T) load $L >= $MAXLOAD, waiting"; sleep 30
  done
  echo "$(date +%T) round $ROUND $NAME linger.ms=$LINGER batch.size=$BATCH load=$L"
  echo "load_1min=$L" > "$RUN/env.txt"
  recreate_topic
  "$JAVA" -Xmx2g -jar "$HUB" \
    --ingest.kafka.producer.linger.ms="$LINGER" --ingest.kafka.producer.batch.size="$BATCH" \
    > "$RUN/proxy.log" 2>&1 < /dev/null &
  PID=$!
  for _ in $(seq 1 60); do
    curl -fs localhost:8080/actuator/health 2>/dev/null | grep -q UP && break
    sleep 2
  done
  "$JAVA" -Xmx12g -jar "$LOAD" --telemetry --warmup 10s --measure 30s \
    --bootstrap-servers localhost:9092 --results-dir "$RUN" > "$RUN/client.log" 2>&1 || echo "client failed in $NAME" >&2
  kill "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true
  tail -n 4 "$RUN/client.log"
done
echo "round $ROUND done: $DIR"
