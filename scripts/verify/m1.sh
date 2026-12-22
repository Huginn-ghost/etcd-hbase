#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"

if [[ $# != 2 || "$1" != --through || ! "$2" =~ ^J1[2-7]$ ]]; then
  echo 'usage: m1.sh --through J12..J17' >&2
  exit 2
fi
exec bash "$ROOT/scripts/verify/storage-validation.sh" "$2"
