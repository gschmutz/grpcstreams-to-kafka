#!/bin/bash
# Creates the two Lightsail instances (source machine and target machine) in one availability zone, a key pair for
# this test, and the firewall rules. Costs money from the moment it runs; teardown.sh stops that.
# Usage: provision.sh [--yes]
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_aws
[ ! -f "$STATE_FILE" ] || die "machines already provisioned (see $STATE_FILE); run teardown.sh first"

if [ -z "$SOURCE_BUNDLE_ID" ] || [ -z "$TARGET_BUNDLE_ID" ]; then
  echo "SOURCE_BUNDLE_ID or TARGET_BUNDLE_ID is not set in config.env. Plans with at least 4 vCPU and 16 GB RAM in $REGION:"
  lightsail get-bundles --query 'bundles[?cpuCount>=`4` && ramSizeInGb>=`16` && isActive].[bundleId,cpuCount,ramSizeInGb,diskSizeInGb,instanceType,price]' --output table
  echo "Pick plans that are not burstable, set them in config.env and run provision.sh again."
  exit 2
fi
for bundle in "$SOURCE_BUNDLE_ID" "$TARGET_BUNDLE_ID"; do
  lightsail get-bundles --query "bundles[?bundleId=='$bundle'].bundleId" --output text | grep -q . \
    || die "unknown bundle $bundle in $REGION"
done

MY_IP=$(curl -fsS https://checkip.amazonaws.com | tr -d '[:space:]')
echo "AWS account $ACCOUNT, region $REGION ($AVAILABILITY_ZONE)"
echo "Will create $SRC_NAME ($SOURCE_BUNDLE_ID), $TGT_NAME ($TARGET_BUNDLE_ID) and the key pair $KEY_PAIR_NAME."
echo "SSH will be open to $MY_IP only; Kafka and gRPC only to the source machine's private IP."
if [ "${1:-}" != "--yes" ]; then
  read -r -p "Create them now? Type yes: " answer
  [ "$answer" = yes ] || die "cancelled"
fi

mkdir -p "$STATE_DIR"; chmod 700 "$STATE_DIR"
umask 077
lightsail create-key-pair --key-pair-name "$KEY_PAIR_NAME" --query privateKeyBase64 --output text > "$KEY_FILE"
head -1 "$KEY_FILE" | grep -q "BEGIN" || die "the key pair did not come back as a PEM file; see $KEY_FILE"
chmod 600 "$KEY_FILE"

for pair in "$SRC_NAME:$SOURCE_BUNDLE_ID" "$TGT_NAME:$TARGET_BUNDLE_ID"; do
  lightsail create-instances --instance-names "${pair%%:*}" --availability-zone "$AVAILABILITY_ZONE" \
    --blueprint-id "$BLUEPRINT_ID" --bundle-id "${pair##*:}" --key-pair-name "$KEY_PAIR_NAME" \
    --ip-address-type ipv4 --user-data "file://$CLOUD_DIR/userdata.sh" >/dev/null
done
# The state file exists from here on, so teardown.sh finds the machines even if a later step fails.
echo "NAMES_CREATED=1" > "$STATE_FILE"

field() { lightsail get-instance --instance-name "$1" --query "instance.$2" --output text; }
for name in "$SRC_NAME" "$TGT_NAME"; do
  until [ "$(field "$name" state.name)" = running ]; do sleep 5; done
done
SRC_PUBLIC=$(field "$SRC_NAME" publicIpAddress);  SRC_PRIVATE=$(field "$SRC_NAME" privateIpAddress)
TGT_PUBLIC=$(field "$TGT_NAME" publicIpAddress);  TGT_PRIVATE=$(field "$TGT_NAME" privateIpAddress)

lightsail put-instance-public-ports --instance-name "$SRC_NAME" \
  --port-infos "fromPort=22,toPort=22,protocol=tcp,cidrs=$MY_IP/32" >/dev/null
lightsail put-instance-public-ports --instance-name "$TGT_NAME" --port-infos \
  "fromPort=22,toPort=22,protocol=tcp,cidrs=$MY_IP/32" \
  "fromPort=9090,toPort=9090,protocol=tcp,cidrs=$SRC_PRIVATE/32" \
  "fromPort=9092,toPort=9094,protocol=tcp,cidrs=$SRC_PRIVATE/32" >/dev/null

cat > "$STATE_FILE" <<STATE
SRC_PUBLIC=$SRC_PUBLIC
SRC_PRIVATE=$SRC_PRIVATE
TGT_PUBLIC=$TGT_PUBLIC
TGT_PRIVATE=$TGT_PRIVATE
SOURCE_BUNDLE_ID=$SOURCE_BUNDLE_ID
TARGET_BUNDLE_ID=$TARGET_BUNDLE_ID
STATE
echo "source machine $SRC_PUBLIC (private $SRC_PRIVATE), target machine $TGT_PUBLIC (private $TGT_PRIVATE)"

echo "waiting for SSH and the first-boot setup (Docker, Java 21) ..."
for role in source target; do
  for _ in $(seq 1 60); do
    on $role 'test -f /var/tmp/setup-done' 2>/dev/null && break
    sleep 10
  done
  on $role 'test -f /var/tmp/setup-done' || die "$role machine did not finish its setup; see /var/log/cloud-init-output.log on it"
done
echo "ready. Next: run.sh"
