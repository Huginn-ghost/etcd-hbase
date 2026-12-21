#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"

case "$#:${1:-}" in
  0:) exec bash "$ROOT/scripts/verify/storage-validation.sh" J11 ;;
  1:--with-m1) exec bash "$ROOT/scripts/verify/storage-validation.sh" J11 J17 ;;
  *) echo 'usage: j11.sh [--with-m1]' >&2; exit 2 ;;
esac
