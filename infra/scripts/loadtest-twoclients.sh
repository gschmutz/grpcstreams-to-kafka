#!/bin/bash
# Is the Load client the limit of the direct ingest test? Runs the direct ingest test against one Asset Hub Proxy
# (default producer settings) with one Load client and with two Load clients that share the same total streams, and
# compares the totals. Everything on this machine, like infra/scripts/loadtest-matrix.sh.
#   1 ceiling-one   closed-loop ceiling, one client with 16 streams
#   2 ceiling-two   closed-loop ceiling, two clients with 8 streams each, at the same time
#   3 rates-one     open-loop stages 60k, 80k, 100k, 120k msg/s from one client (16 streams)
#   4 rates-two     the same total rates from two clients (8 streams, half the rate each), at the same time
# Usage: [ONLY=rates] loadtest-twoclients.sh [--dir DIR]   (ONLY=rates skips the two ceiling steps)
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
JAVA=${MATRIX_JAVA:-/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home/bin/java}
V=0.1.0-SNAPSHOT
HUB=$ROOT/asset-hub-proxy/target/asset-hub-proxy-$V.jar
LOAD=$ROOT/asset-hub-proxy-loadtest/target/asset-hub-proxy-loadtest-$V.jar
DIR=$ROOT/loadtest-results/twoclients-$(date -u +%Y-%m-%dT%H-%M-%SZ)
[ "${1:-}" = "--dir" ] && DIR=$2
mkdir -p "$DIR"

recreate_topic() {
  docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:19092 --delete --topic ingest-events >/dev/null 2>&1 || true
  for _ in $(seq 1 30); do
    docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:19092 --create --topic ingest-events \
      --partitions 3 --replication-factor 3 --config min.insync.replicas=2 --config cleanup.policy=delete \
      --config retention.ms=7200000 --config segment.bytes=134217728 >/dev/null 2>&1 && return
    sleep 2
  done
  echo "could not create ingest-events" >&2; return 1
}
start_hub() { # name
  recreate_topic
  "$JAVA" -Xmx4g -jar "$HUB" > "$DIR/$1-proxy.log" 2>&1 < /dev/null &
  HUBPID=$!
  for _ in $(seq 1 60); do curl -fs localhost:8080/actuator/health 2>/dev/null | grep -q UP && return; sleep 2; done
}
stop_hub() { kill "$HUBPID" 2>/dev/null || true; wait "$HUBPID" 2>/dev/null || true; }
client() { # name id args...
  local n=$1 id=$2; shift 2
  "$JAVA" -Xmx8g -jar "$LOAD" --target localhost:9090 --telemetry --results-dir "$DIR/$n-$id" "$@" > "$DIR/$n-$id.out" 2>&1 || true
}
CEIL="--warmup 10s --ceiling-measure 20s --fractions 0.25 --measure 10s --cooldown 2s --refine-steps 0"
RATE="--skip-ceiling --warmup 10s --measure 30s --cooldown 5s --refine-steps 0"

if [ "${ONLY:-}" != rates ]; then
echo "$(date +%T) ceiling-one"; start_hub ceiling-one
client ceiling-one a --streams 16 $CEIL; stop_hub
echo "$(date +%T) ceiling-two"; start_hub ceiling-two
client ceiling-two a --streams 8 $CEIL & PA=$!
client ceiling-two b --streams 8 $CEIL & PB=$!
wait $PA $PB; stop_hub
fi
echo "$(date +%T) rates-one"; start_hub rates-one
client rates-one a --streams 16 $RATE --rates 60000,80000,100000,120000; stop_hub
echo "$(date +%T) rates-two"; start_hub rates-two
client rates-two a --streams 8 $RATE --rates 30000,40000,50000,60000 & PA=$!
client rates-two b --streams 8 $RATE --rates 30000,40000,50000,60000 & PB=$!
wait $PA $PB; stop_hub
echo "done: $DIR"
