#!/bin/bash
# Runs the load tests across the two machines and copies the results back to loadtest-results/cloud-<timestamp>/.
#   source machine: source cluster, ATU Proxy, Load client
#   target machine: Asset Hub Proxy, target cluster (target topic and dead-letter topic), Schema Registry
# Usage: run.sh [--no-build] [--tests drain,latency,ingest]
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
ROOT="$(cd "$CLOUD_DIR/../.." && pwd)"

BUILD=1; TESTS=drain,latency,ingest
while [ $# -gt 0 ]; do
  case "$1" in
    --no-build) BUILD=0 ;;
    --tests) TESTS=$2; shift ;;
    *) die "unknown option $1" ;;
  esac
  shift
done
load_state

VERSION=0.1.0-SNAPSHOT
HUB_JAR=$ROOT/asset-hub-proxy/target/asset-hub-proxy-$VERSION.jar
ATU_JAR=$ROOT/atu-proxy/target/atu-proxy-$VERSION.jar
LOAD_JAR=$ROOT/asset-hub-proxy-loadtest/target/asset-hub-proxy-loadtest-$VERSION.jar
if [ "$BUILD" = 1 ]; then
  (cd "$ROOT" && mvn -q package -DskipTests)
fi
for jar in "$HUB_JAR" "$ATU_JAR" "$LOAD_JAR"; do [ -f "$jar" ] || die "missing $jar; build first"; done

SRC_KAFKA=localhost:9092,localhost:9093,localhost:9094           # as seen from the source machine
TGT_KAFKA=$TGT_PRIVATE:9092,$TGT_PRIVATE:9093,$TGT_PRIVATE:9094  # as seen from the source machine
STAMP=$(date -u +%Y-%m-%dT%H-%M-%SZ)
OUT="$ROOT/loadtest-results/cloud-$STAMP"; mkdir -p "$OUT"

echo "== copying files"
on source 'mkdir -p loadtest'; on target 'mkdir -p loadtest'
copy_to source "$CLOUD_DIR/kafka-compose.yml" "$CLOUD_DIR/create-topics.sh" "$ATU_JAR" "$LOAD_JAR" loadtest/
copy_to target "$CLOUD_DIR/kafka-compose.yml" "$CLOUD_DIR/create-topics.sh" "$HUB_JAR" loadtest/

wait_for_kafka() {
  for _ in $(seq 1 60); do
    on "$1" 'docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:19092 --list >/dev/null 2>&1' && return
    sleep 5
  done
  die "Kafka on the $1 machine did not come up"
}
echo "== starting the Kafka clusters"
on source "cd ~/loadtest && HOST_IP=$SRC_PRIVATE docker compose -f kafka-compose.yml up -d"
on target "cd ~/loadtest && HOST_IP=$TGT_PRIVATE docker compose -f kafka-compose.yml --profile target up -d"
wait_for_kafka source; wait_for_kafka target
on source 'cd ~/loadtest && ./create-topics.sh source'
on target 'cd ~/loadtest && ./create-topics.sh target'

echo "== starting the Asset Hub Proxy on the target machine"
stop_hub() { on target 'cd ~/loadtest && [ -f hub.pid ] && kill "$(cat hub.pid)" 2>/dev/null; rm -f hub.pid; true'; }
stop_hub
on target "cd ~/loadtest && nohup java -Xmx4g -jar asset-hub-proxy-$VERSION.jar \
  --ingest.kafka.bootstrap-servers=localhost:9092,localhost:9093,localhost:9094 \
  --ingest.kafka.schema-registry-url=http://localhost:8081 > asset-hub-proxy.log 2>&1 < /dev/null & echo \$! > hub.pid"
for _ in $(seq 1 60); do
  on target 'curl -fsS http://localhost:8080/actuator/health | grep -q UP' 2>/dev/null && break; sleep 3
done
on target 'curl -fsS http://localhost:8080/actuator/health | grep -q UP' || die "the Asset Hub Proxy did not become healthy"

echo "== checking the network from the source machine to the target machine"
for port in 9090 9092 9093 9094; do
  on source "timeout 5 bash -c '</dev/tcp/$TGT_PRIVATE/$port'" || die "the source machine cannot reach $TGT_PRIVATE:$port; check the firewall rules"
done

echo "== recording the environment"
{
  echo "run $STAMP, bundle $BUNDLE_ID, region $REGION ($AVAILABILITY_ZONE), git $(git -C "$ROOT" rev-parse --short HEAD)"
  for role in source target; do
    echo; echo "--- $role machine"
    on $role 'lscpu | grep -E "Model name|^CPU\(s\)|Thread"; free -g | head -2; df -h / | tail -1; java -version 2>&1 | head -1; docker --version'
  done
  echo; echo "--- round trip source -> target (ms)"
  on source "ping -c 10 -q $TGT_PRIVATE | tail -1" || true
} | tee "$OUT/environment.txt"

LOAD="java -Xmx8g -jar ~/loadtest/asset-hub-proxy-loadtest-$VERSION.jar"
ATU="--atu-proxy-jar ~/loadtest/atu-proxy-$VERSION.jar --atu-proxy-target $TGT_PRIVATE:9090"
CLUSTERS="--bootstrap-servers $SRC_KAFKA --target-bootstrap-servers $TGT_KAFKA"
check_disk() { # fail early when a broker disk is nearly full (3 replicas share one disk per machine)
  for role in source target; do
    free=$(on $role "df -BG --output=avail / | tail -1 | tr -dc 0-9")
    [ "$free" -ge "${1:-20}" ] || die "only ${free} GB free on the $role machine"
  done
}

fail=0
for test in ${TESTS//,/ }; do
  check_disk 20
  echo "== $test"
  case "$test" in
    drain)   on source "cd ~/loadtest && $LOAD atu-drain $CLUSTERS $ATU" | tee "$OUT/atu-drain.out" || fail=1 ;;
    latency) on source "cd ~/loadtest && $LOAD atu-latency $CLUSTERS $ATU" | tee "$OUT/atu-latency.out" || fail=1 ;;
    ingest)  on source "cd ~/loadtest && $LOAD --target $TGT_PRIVATE:9090 --streams 16 --payload-bytes 1024 --bootstrap-servers $TGT_KAFKA" \
               | tee "$OUT/ingest.out" || fail=1 ;;
    *) die "unknown test $test" ;;
  esac
done

echo "== collecting results"
copy_from source loadtest/loadtest-results "$OUT/"
copy_from target loadtest/asset-hub-proxy.log "$OUT/"
stop_hub
echo "results in $OUT"
exit $fail
