#!/bin/sh
# e2e против изолированного SFU в контейнере: tools/e2e-docker.sh node|rust [аргументы tests/voice/e2e_sfu.py]
# Образы: node - dev-docker-mediasoup-1:latest ($E2E_NODE_IMAGE), rust - lv-n1-sfu-rust:latest ($E2E_RUST_IMAGE, собирается
# из mediasoup-server `Dockerfile.rust`). Общий dev-стенд не трогается: свои имена, порты и backend.
# PYTHON - интерпретатор, в котором стоит lolka.py с нативным ядром, aiohttp, av и numpy.
set -eu
KIND="${1:?usage: e2e-docker.sh node|rust [e2e args]}"
shift
PYTHON="${PYTHON:-python3}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NAME="lolka-e2e-$KIND-$$"
WS_PORT="${E2E_WS_PORT:-18190}"
RTC_PORT="${E2E_RTC_PORT:-40100}"
BACKEND_PORT="${E2E_BACKEND_PORT:-19999}"
case "$KIND" in
  node) IMAGE="${E2E_NODE_IMAGE:-dev-docker-mediasoup-1:latest}"; CMD="node src/index.js";;
  rust) IMAGE="${E2E_RUST_IMAGE:-lv-n1-sfu-rust:latest}"; CMD="mediasoup-server";;
  *) echo "unknown kind $KIND" >&2; exit 2;;
esac
cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT INT TERM
docker run -d --name "$NAME" --entrypoint "" \
  -p "$WS_PORT:8190" -p "$RTC_PORT:$RTC_PORT/udp" \
  -e INSTANCE_ID=e2e -e TYPE=any -e PORT=8190 -e PUBLIC_WS_URL="ws://127.0.0.1:$WS_PORT" \
  -e BACKEND_URL="http://host.docker.internal:$BACKEND_PORT" -e INTERNAL_API_KEY=k -e ADMIN_API_KEY=k \
  -e ANNOUNCED_IP=127.0.0.1 -e RTC_LISTEN_PORT="$RTC_PORT" -e NUM_WORKERS=1 \
  "$IMAGE" $CMD >/dev/null
"$PYTHON" "$ROOT/tests/voice/e2e_sfu.py" --sfu "ws://127.0.0.1:$WS_PORT" --backend-port "$BACKEND_PORT" "$@"
