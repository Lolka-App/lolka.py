#!/bin/sh
# Замер 100 комнат в одном процессе: SFU (node|rust) в контейнере, бот в контейнере lv-linux в его сетевом пространстве при
# --cpus 2. Нужен образ lv-linux (lolka-voice/scripts/docker/linux.Dockerfile) и собранное колесо lolka.py:
#   uv build --wheel --out-dir /tmp/lolka-wheel .   (в колесе должны лежать бинари linux-<arch> под Python образа)
# Использование: tools/bench-docker.sh node|rust [-n 100] [--seconds 60]
set -eu
KIND="${1:?usage: bench-docker.sh node|rust [bench args]}"
shift
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WHEEL_DIR="${LOLKA_WHEEL_DIR:-/tmp/lolka-wheel}"
PYTHON="${PYTHON:-python3}"
BACKEND_PORT="${E2E_BACKEND_PORT:-19998}"
case "$KIND" in
  node) IMAGE="${E2E_NODE_IMAGE:-dev-docker-mediasoup-1:latest}"; RUN="node src/index.js";;
  rust) IMAGE="${E2E_RUST_IMAGE:-lv-n1-sfu-rust:latest}"; RUN="mediasoup-server";;
  *) echo "unknown kind $KIND" >&2; exit 2;;
esac
SFU="lolka-bench-sfu-$$"
"$PYTHON" "$ROOT/tests/voice/e2e/fake_backend.py" "$BACKEND_PORT" &
BACKEND=$!
cleanup() { docker rm -f "$SFU" >/dev/null 2>&1 || true; kill "$BACKEND" 2>/dev/null || true; }
trap cleanup EXIT INT TERM
docker run -d --name "$SFU" --entrypoint "" -e INSTANCE_ID=bench -e TYPE=any -e PORT=8190 -e PUBLIC_WS_URL=ws://127.0.0.1:8190 \
  -e BACKEND_URL="http://host.docker.internal:$BACKEND_PORT" -e INTERNAL_API_KEY=k -e ADMIN_API_KEY=k -e ANNOUNCED_IP=127.0.0.1 \
  -e RTC_LISTEN_PORT=40100 -e NUM_WORKERS=1 "$IMAGE" $RUN >/dev/null
sleep 4
docker run --rm --network "container:$SFU" --cpus 2 -v "$ROOT/tests/voice":/tests:ro -v "$WHEEL_DIR":/wheel:ro lv-linux sh -ec '
python -m venv /tmp/bench && /tmp/bench/bin/pip install -q psutil /wheel/*.whl >/dev/null 2>&1
cd /tmp && /tmp/bench/bin/python /tests/bench_rooms.py --sfu ws://127.0.0.1:8190 '"$*"'
'
