#!/bin/bash
# cloud-init user data, runs once as root at first boot: Docker with the compose plugin and Java 21.
set -euxo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y docker.io docker-compose-v2 openjdk-21-jre-headless
systemctl enable --now docker
usermod -aG docker ubuntu
touch /var/tmp/setup-done
