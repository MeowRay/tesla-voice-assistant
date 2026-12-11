#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [ -f "$ROOT_DIR/scripts/.deploy.env" ]; then
  # shellcheck disable=SC1091
  source "$ROOT_DIR/scripts/.deploy.env"
fi

TARGET_HOST="${TARGET_HOST:-}"
TARGET_DIR="${TARGET_DIR:-/opt/tesla-voice-service}"
SYNC_COMPOSE="${SYNC_COMPOSE:-0}"
TEST_ONLY=0

if [ "${1:-}" = "--test-only" ]; then
  TEST_ONLY=1
fi

echo "==> Running Go unit tests (quic-gateway)..."
(
  cd "$ROOT_DIR/quic-gateway"
  go test -v ./...
)

echo "==> Running Python syntax checks (app)..."
python3 -m py_compile \
  "$ROOT_DIR/app/server.py" \
  "$ROOT_DIR/app/ble_tools.py" \
  "$ROOT_DIR/app/ha_tools.py" \
  "$ROOT_DIR/app/web_search.py" \
  "$ROOT_DIR/app/client.py"

if [ "$TEST_ONLY" -eq 1 ]; then
  echo "==> Test-only complete."
  exit 0
fi

if [ -z "$TARGET_HOST" ]; then
  echo "ERROR: Set TARGET_HOST env var or create scripts/.deploy.env (see scripts/.deploy.env.example)." >&2
  exit 1
fi

SYNC_ITEMS=(
  Dockerfile
  .dockerignore
  .env.example
  requirements.txt
  ha_devices.example.json
  README.md
  app
  quic-gateway
)
if [ "$SYNC_COMPOSE" = "1" ]; then
  SYNC_ITEMS+=(compose.yml)
fi

echo "==> Syncing source to ${TARGET_HOST}:${TARGET_DIR} (preserving remote .env, ha_devices.json, compose.override.yml, and models/)..."
tar -C "$ROOT_DIR" \
  --exclude='.git' \
  --exclude='.env' \
  --exclude='models' \
  --exclude='deploy' \
  --exclude='samples' \
  --exclude='scripts' \
  --exclude='__pycache__' \
  --exclude='*.pyc' \
  -cf - "${SYNC_ITEMS[@]}" \
| ssh -o BatchMode=yes -o ConnectTimeout=8 "$TARGET_HOST" "tar -C '$TARGET_DIR' -xf -"

echo "==> Rebuilding and starting containers on ${TARGET_HOST}..."
ssh -o BatchMode=yes -o ConnectTimeout=8 "$TARGET_HOST" "timeout -k 10 300 bash -s" <<EOF
set -euo pipefail
cd "$TARGET_DIR"
docker compose up -d --build tesla-voice-service tesla-voice-quic
for i in \$(seq 1 30); do
  s1=\$(docker inspect -f '{{.State.Health.Status}}' tesla-voice-service 2>/dev/null || echo starting)
  s2=\$(docker inspect -f '{{.State.Health.Status}}' tesla-voice-quic 2>/dev/null || echo starting)
  echo "wait \$i: service=\$s1 quic=\$s2"
  if [ "\$s1" = "healthy" ] && [ "\$s2" = "healthy" ]; then
    break
  fi
  sleep 2
done
docker exec tesla-voice-service python3 -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:18765/healthz', timeout=3).read().decode())"
docker exec tesla-voice-quic curl -fsS http://127.0.0.1:18114/healthz
echo ""
EOF
