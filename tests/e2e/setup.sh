#!/usr/bin/env bash
# Prepares tests/e2e/.work: a Python 3.12 venv with this package, and a real OpenTelemetry Collector. Needs uv, curl and redis-server.
set -euo pipefail
cd "$(dirname "$0")"; W="${E2E_WORK:-$PWD/.work}"; V=0.135.0; mkdir -p "$W"
case "$(uname -m)" in
  x86_64) A=amd64; SUM=43132748eb0effb56b9d508ca789149684bf7ab6ade5d65cd0b22c4d265a30c0 ;;
  aarch64) A=arm64; SUM=f1f65f915e73c0b95e25d42c9b2ba2cf57fb01be37c3e266505ee78000686570 ;;
  *) echo "unsupported machine"; exit 1 ;;
esac
if [ ! -x "$W/otelcol-contrib" ]; then
  curl -fsSL --retry 3 -o "$W/c.tgz" "https://github.com/open-telemetry/opentelemetry-collector-releases/releases/download/v$V/otelcol-contrib_${V}_linux_$A.tar.gz"
  echo "$SUM  $W/c.tgz" | sha256sum -c -
  tar -xzf "$W/c.tgz" -C "$W" otelcol-contrib; rm "$W/c.tgz"
fi
command -v redis-server >/dev/null || { echo "redis-server is missing (apt-get install redis-server)"; exit 1; }
uv venv -q --clear -p 3.12 "$W/venv"
uv pip install -q -p "$W/venv/bin/python" -r requirements.txt "${1:-../..}"
echo "ready"
