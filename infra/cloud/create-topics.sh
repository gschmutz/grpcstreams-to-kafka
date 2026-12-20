#!/bin/bash
# Creates the topics of one machine inside its kafka-1 container, with the settings of
# infra/scripts/jikkou/topics-spec.yml. Usage: create-topics.sh source|target
set -euo pipefail
role=${1:?usage: create-topics.sh source|target}

create() { # name partitions retention-ms
  docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:19092 --create --if-not-exists --topic "$1" \
    --partitions "$2" --replication-factor 3 --config min.insync.replicas=2 --config cleanup.policy=delete \
    --config "retention.ms=$3" --config segment.bytes=134217728
}

case "$role" in
  source) create atu-data 3 7200000 ;;
  target) create ingest-events 3 7200000; create atu-data.dlq 1 604800000 ;;
  *) echo "unknown role $role" >&2; exit 2 ;;
esac
