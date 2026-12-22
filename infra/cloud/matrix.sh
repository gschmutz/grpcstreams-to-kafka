#!/bin/bash
# Producer-settings matrix on the two Lightsail machines: the same configurations, rounds, tests and arguments as
# infra/scripts/loadtest-matrix.sh runs on one laptop. Calls run.sh once per configuration (fresh topics, drain,
# latency and the ingest ramp with the telemetry profile, CPU and disk sampling) and carries on if one run fails.
# Usage: matrix.sh [--rounds 1,2,3]   (the machines must be provisioned already; results land in
#        loadtest-results/cloud-<timestamp>-r<round>-<name>/)
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROUNDS="1 2 3"
while [ $# -gt 0 ]; do
  case "$1" in --rounds) ROUNDS=${2//,/ }; shift ;; *) echo "unknown option $1" >&2; exit 2 ;; esac; shift
done
# name linger.ms batch.size
CONFIGS=(
  "nobatch 0 0"
  "l5-b64k 5 65536"   "l5-b256k 5 262144"
  "l20-b64k 20 65536" "l20-b256k 20 262144"
  "l50-b64k 50 65536" "l50-b256k 50 262144"
)
for round in $ROUNDS; do
  for i in $(for n in "${!CONFIGS[@]}"; do echo "$n"; done | sort -R); do
    read -r NAME LINGER BATCH <<<"${CONFIGS[$i]}"
    echo "$(date +%T) round $round $NAME linger.ms=$LINGER batch.size=$BATCH"
    "$HERE/run.sh" --no-build --fresh-topics --sample --label "r$round-$NAME" \
      --hub-arg "--assethub.kafka.producer.linger.ms=$LINGER" --hub-arg "--assethub.kafka.producer.batch.size=$BATCH" \
      || echo "run failed: round $round $NAME" >&2
  done
done
echo "matrix done"
