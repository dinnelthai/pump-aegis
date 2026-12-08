#!/usr/bin/env bash
set -euo pipefail

# Pump-Aegis v2.2 One-Click VPS Deploy Script
# Safely syncs code & static seed data WITHOUT overwriting remote .env, config/live.toml, secrets/, or runtime_data/

VPS_HOST="${VPS_HOST:-root@198.84.126.51}"
SSH_KEY="${SSH_KEY:-$HOME/.ssh/id_ed25519}"
REMOTE_DIR="/opt/pump-aegis"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

SSH_OPTS="-i ${SSH_KEY} -o BatchMode=yes"

echo "==> [1/3] Preparing ${REMOTE_DIR} on ${VPS_HOST}..."
ssh ${SSH_OPTS} "${VPS_HOST}" "mkdir -p ${REMOTE_DIR}/runtime_data ${REMOTE_DIR}/secrets && chmod 700 ${REMOTE_DIR}/secrets"

echo "==> [2/3] Syncing code (preserving remote .env, config/live.toml, secrets/, runtime_data/)..."
rsync -az --delete \
  --exclude '.git/' \
  --exclude '.venv/' \
  --exclude '.pytest_cache/' \
  --exclude '__pycache__/' \
  --exclude '*.so' \
  --exclude '.env' \
  --exclude 'config/live.toml' \
  --exclude 'secrets/' \
  --exclude 'runtime_data/' \
  --exclude 'tests/' \
  -e "ssh ${SSH_OPTS}" \
  "${REPO_ROOT}/" "${VPS_HOST}:${REMOTE_DIR}/"

echo "==> [3/3] Updating package & restarting pump-aegis.service..."
ssh ${SSH_OPTS} "${VPS_HOST}" "
  export PATH=\"\$HOME/.local/bin:\$PATH\"
  cd ${REMOTE_DIR}
  if [ -x .venv/bin/python ]; then
    uv pip install --python .venv/bin/python -e .
    .venv/bin/python -c "import pump_aegis._accel_loader"
  fi
  cp scripts/pump-aegis.service /etc/systemd/system/pump-aegis.service
  systemctl daemon-reload
  if systemctl is-enabled --quiet pump-aegis.service 2>/dev/null; then
    systemctl restart pump-aegis.service
    sleep 2
    systemctl --no-pager --full status pump-aegis.service | head -n 18
  fi
"
echo "==> Done."
