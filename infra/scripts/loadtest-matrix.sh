#!/bin/bash
# Local producer-settings matrix with the same tests and arguments as infra/cloud/run.sh, but everything on this
# machine (Asset Hub Proxy, ATU Proxy and Load client as plain JVMs, Platys Kafka stack in Docker; one cluster
# holds both the source topic atu-data and the target topics).
# Per run: fresh topics (atu-data, atu-data.dlq, ingest-events), fresh Asset Hub Proxy with the given producer
# settings, then atu-drain, atu-latency and the direct ingest ramp (16 streams, telemetry profile), each with its loss
# check. Rounds repeat the whole matrix (order shuffled per round).
# Usage: loadtest-matrix.sh --round N [--dir DIR] [--max-load X]
#   --dir       results folder (default loadtest-results/matrix-<timestamp>); reuse it across rounds
#   --max-load  wait until the 1-minute load average is below X before each run (default 4)
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# Java 21 explicitly: JAVA_HOME in a shell can point to Java 17 (the jars are built for 21). Override with MATRIX_JAVA.
JAVA=${MATRIX_JAVA:-/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home/bin/java}
V=0.1.0-SNAPSHOT
HUB=$ROOT/asset-hub-proxy/target/asset-hub-proxy-$V.jar
ATU=$ROOT/atu-proxy/target/atu-proxy-$V.jar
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
  "l5-b64k 5 65536"   "l5-b256k 5 262144"
  "l20-b64k 20 65536" "l20-b256k 20 262144"
  "l50-b64k 50 65536" "l50-b256k 50 262144"
)
ORDER=$(for i in "${!CONFIGS[@]}"; do echo "$i"; done | sort -R)

create_topic() { # name partitions retention-ms
  for _ in $(seq 1 30); do
    docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:19092 --create --topic "$1" \
      --partitions "$2" --replication-factor 3 --config min.insync.replicas=2 --config cleanup.policy=delete \
      --config "retention.ms=$3" --config segment.bytes=134217728 >/dev/null 2>&1 && return
    sleep 2
  done
  echo "could not create $1" >&2; return 1
}
recreate_topics() {
  for t in ingest-events atu-data atu-data.dlq; do
    docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:19092 --delete --topic $t >/dev/null 2>&1 || true
  done
  create_topic ingest-events 3 7200000; create_topic atu-data 3 7200000; create_topic atu-data.dlq 1 604800000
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
  recreate_topics
  "$JAVA" -Xmx4g -jar "$HUB" \
    --assethub.kafka.producer.linger.ms="$LINGER" --assethub.kafka.producer.batch.size="$BATCH" \
    > "$RUN/proxy.log" 2>&1 < /dev/null &
  PID=$!
  for _ in $(seq 1 60); do
    curl -fs localhost:8080/actuator/health 2>/dev/null | grep -q UP && break
    sleep 2
  done
  ATUARGS="--bootstrap-servers localhost:9092 --target-bootstrap-servers localhost:9092 --atu-proxy-jar $ATU --atu-proxy-target localhost:9090 --results-dir $RUN"
  echo "$(date +%T)   drain"
  "$JAVA" -Xmx8g -jar "$LOAD" atu-drain $ATUARGS > "$RUN/atu-drain.out" 2>&1 || echo "drain failed in $NAME" >&2
  echo "$(date +%T)   latency"
  "$JAVA" -Xmx8g -jar "$LOAD" atu-latency $ATUARGS > "$RUN/atu-latency.out" 2>&1 || echo "latency failed in $NAME" >&2
  echo "$(date +%T)   ingest"
  "$JAVA" -Xmx8g -jar "$LOAD" --target localhost:9090 --streams 16 --telemetry \
    --bootstrap-servers localhost:9092 --results-dir "$RUN" > "$RUN/ingest.out" 2>&1 || echo "ingest failed in $NAME" >&2
  kill "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true
  grep -h -E "loss check|sustainable|drain rate|steady" "$RUN"/*.out | cut -c1-160 || true
done
echo "round $ROUND done: $DIR"
