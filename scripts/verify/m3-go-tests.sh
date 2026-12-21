#!/usr/bin/env bash
set -euo pipefail
umask 077
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$ROOT"

report_root="${1:?Pass the directory for the M3 Go test report.}"
shared_root="${2:-}"
mkdir -p "$report_root"
if [[ -n "$shared_root" ]]; then
  if [[ ! -f "$shared_root/checkout" || -L "$shared_root/checkout" ||
        "$(cat "$shared_root/checkout")" != "$(git rev-parse HEAD)" ||
        ! -s "$shared_root/go-test.jsonl" || -L "$shared_root/go-test.jsonl" ]]; then
    echo 'M3 shared Go test evidence is missing or belongs to another checkout' >&2
    exit 1
  fi
  cp "$shared_root/go-test.jsonl" "$report_root/go-test.jsonl"
  exit 0
fi

python3 scripts/verify/go-module-lock.py
scripts/dev/go-m0.sh test -count=1 -json ./... > "$report_root/go-test.jsonl" 2> "$report_root/go-test.stderr" || {
  tail -n 100 "$report_root/go-test.jsonl" >&2
  tail -n 100 "$report_root/go-test.stderr" >&2
  exit 1
}
git rev-parse HEAD > "$report_root/checkout"
