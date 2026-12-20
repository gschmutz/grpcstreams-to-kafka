#!/bin/bash
# cloud-init user data, runs once as root at first boot (Lightsail runs it with sh, so no bashisms): Docker with the compose plugin and Java 21.
set -eux
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y docker.io docker-compose-v2 openjdk-21-jre-headless sysstat
systemctl enable --now docker
usermod -aG docker ubuntu
touch /var/tmp/setup-done
