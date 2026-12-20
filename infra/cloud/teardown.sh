#!/bin/bash
# Deletes both instances and the key pair, and the local key and state. Everything on the machines is lost, so
# copy the results first (run.sh does that at the end of each run). Usage: teardown.sh [--yes]
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_aws
echo "Will delete the instances $SRC_NAME and $TGT_NAME and the key pair $KEY_PAIR_NAME in $REGION (account $ACCOUNT)."
if [ "${1:-}" != "--yes" ]; then
  read -r -p "Delete them? Everything on them is lost. Type yes: " answer
  [ "$answer" = yes ] || die "cancelled"
fi
for name in "$SRC_NAME" "$TGT_NAME"; do
  lightsail delete-instance --instance-name "$name" --force-delete-add-ons >/dev/null 2>&1 \
    && echo "deleted $name" || echo "$name was not found"
done
lightsail delete-key-pair --key-pair-name "$KEY_PAIR_NAME" >/dev/null 2>&1 \
  && echo "deleted key pair $KEY_PAIR_NAME" || echo "key pair $KEY_PAIR_NAME was not found"
rm -rf "$STATE_DIR"
echo "done"
