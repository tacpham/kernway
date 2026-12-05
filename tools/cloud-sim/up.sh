#!/usr/bin/env bash
# Start the simulated cloud, and give the VPS joy-pos's environment
# (/opt/joypos/shared/env — what an operator writes once on a real host).
set -euo pipefail
cd "$(dirname "$0")"
[ -f .ssh/id_ed25519 ] || { mkdir -p .ssh; ssh-keygen -q -t ed25519 -N '' -C cloud-sim -f .ssh/id_ed25519; }
cp .ssh/id_ed25519.pub authorized_keys
docker compose up -d --build
ssh_vps() { ssh -q -i .ssh/id_ed25519 -p 2222 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o BatchMode=yes deploy@localhost "$@"; }
for _ in $(seq 1 60); do ssh_vps true && break; sleep 1; done
ssh_vps 'mkdir -p /opt/joypos/shared && [ -s /opt/joypos/shared/env ] || cat > /opt/joypos/shared/env' <<ENV
ROLE=cloud
KW_DB__URL=mysql://joypos:joypos-sim@db:3306/joy_pos_master
KW_JWT__SECRET=$(openssl rand -hex 32)
KW_APP__ENCRYPTION_KEY=$(openssl rand -hex 32)
KW_APP__BASE_DOMAIN=joypos.localhost
KW_APP__ADMIN_PASSWORD=cloudsim-admin
KW_SERVER__PORT=8080
ENV
echo "vps ready: ssh -i $(pwd)/.ssh/id_ed25519 -p 2222 deploy@localhost"
echo "deploy:    kernway -f $(pwd)/joypos.properties deploy sim"
