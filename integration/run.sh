#!/usr/bin/env bash
set -euo pipefail

suite=${1:-tigerbeetle}
if (($#)); then shift; fi
tools=(go node npm restate-server)
case "$suite" in
  quickstart) tools+=(python3 redpanda-connect) ;;
  tigerbeetle) tools+=(python3 tigerbeetle redpanda-connect-cgo); suite=ledger ;;
  routing) tools+=(python3 tigerbeetle redpanda-connect-cgo) ;;
  kafka) tools+=(uv docker redpanda-connect) ;;
  replica-failover) tools+=(python3 tigerbeetle redpanda-connect-cgo); suite=replica_failover ;;
  restate-failover) tools+=(python3 tigerbeetle redpanda-connect-cgo restatectl); suite=restate_failover ;;
  auth) tools+=(python3 openssl tigerbeetle redpanda-connect-cgo) ;;
  offsets) tools+=(python3) ;;
  sqs) tools+=(uv redpanda-connect) ;;
  *) echo "Usage: run.sh [quickstart [http|grpc]|tigerbeetle|routing|kafka|replica-failover|restate-failover|auth|offsets|sqs]" >&2; exit 2 ;;
esac
for cmd in "${tools[@]}"; do
  command -v "$cmd" >/dev/null || { echo "Missing $cmd in PATH" >&2; exit 1; }
done

source_dir=$(cd "$(dirname "$0")" && pwd)
repo=$(dirname "$source_dir")
work=$(mktemp -d)
work=$(cd "$work" && pwd -P)
runtime_tmp=
cleanup() {
  if [[ -n ${suite_pid:-} ]]; then
    kill -TERM "$suite_pid" 2>/dev/null || true
    wait "$suite_pid" || true
  fi
  rm -rf -- "$work"
  if [[ -n $runtime_tmp ]]; then
    rm -rf -- "$runtime_tmp"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ "$suite" != offsets ]]; then
  mkdir "$work/bin"
  (cd "$repo" && go build -o "$work/bin/restate-connect" ./cmd/restate-connect)
fi
# Connect creates its Unix socket under TMPDIR. Keep the socket path short
# even when the caller puts the ledger and other test data on a deep path.
runtime_tmp=$(mktemp -d /tmp/restate-it.XXXXXXXX)
export TMPDIR="$runtime_tmp"
cd "$work"
service="$source_dir/service.cjs"
if [[ "$suite" == quickstart ]]; then
  service="$repo/examples/quickstart/service.cjs"
fi
cp "$service" "$source_dir"/{package.json,package-lock.json} .
npm ci --ignore-scripts --no-fund --no-audit >&2
python=python3
if [[ "$suite" == sqs || "$suite" == kafka ]]; then
  uv venv --python 3.12 .venv >&2
  python=.venv/bin/python
  uv pip install --python "$python" --quiet --require-hashes --only-binary=:all: \
    -r "$source_dir/requirements-$suite.txt"
  if [[ "$suite" == sqs ]]; then suite=verify; fi
fi
export PATH="$work/bin:$PATH" DO_NOT_TRACK=1 AWS_EC2_METADATA_DISABLED=true
export NO_PROXY=127.0.0.1,localhost no_proxy=127.0.0.1,localhost
"$python" -E -B -u "$source_dir/$suite.py" "$@" &
suite_pid=$!
wait "$suite_pid"
suite_pid=
