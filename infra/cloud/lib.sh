# Shared by provision.sh, run.sh and teardown.sh. Source it, do not run it.
CLOUD_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE_DIR="$CLOUD_DIR/.state"            # git-ignored: the private key, the machines' addresses
STATE_FILE="$STATE_DIR/machines.env"
KEY_FILE="$STATE_DIR/loadtest-key.pem"
KNOWN_HOSTS="$STATE_DIR/known_hosts"
# shellcheck disable=SC1091
source "$CLOUD_DIR/config.env"
SRC_NAME="$NAME_PREFIX-source"
TGT_NAME="$NAME_PREFIX-target"
KEY_PAIR_NAME="$NAME_PREFIX-key"

die() { echo "error: $*" >&2; exit 1; }

require_aws() {
  command -v aws >/dev/null || die "the AWS CLI is not installed; install it and sign in first (aws configure, or aws sso login)"
  ACCOUNT=$(aws sts get-caller-identity --query Account --output text 2>/dev/null) \
    || die "the AWS CLI has no valid credentials; sign in first"
}

lightsail() { aws lightsail --region "$REGION" "$@"; }

load_state() {
  [ -f "$STATE_FILE" ] || die "no machines found; run provision.sh first"
  # shellcheck disable=SC1090
  source "$STATE_FILE"
}

ssh_opts() {
  echo "-i $KEY_FILE -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=$KNOWN_HOSTS -o ConnectTimeout=10 -o ServerAliveInterval=30"
}
# on <source|target> <command...>: run a command on a machine
on() {
  local ip; [ "$1" = source ] && ip=$SRC_PUBLIC || ip=$TGT_PUBLIC; shift
  # shellcheck disable=SC2046
  ssh $(ssh_opts) "ubuntu@$ip" "$@"
}
# copy_to <source|target> <local files...> <remote dir>
copy_to() {
  local ip; [ "$1" = source ] && ip=$SRC_PUBLIC || ip=$TGT_PUBLIC; shift
  local args=("$@"); local dest=${args[-1]}; unset 'args[-1]'
  # shellcheck disable=SC2046
  scp -q $(ssh_opts) "${args[@]}" "ubuntu@$ip:$dest"
}
# copy_from <source|target> <remote path> <local dir>
copy_from() {
  local ip; [ "$1" = source ] && ip=$SRC_PUBLIC || ip=$TGT_PUBLIC
  # shellcheck disable=SC2046
  scp -q -r $(ssh_opts) "ubuntu@$ip:$2" "$3"
}
