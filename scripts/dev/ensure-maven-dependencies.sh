#!/usr/bin/env bash
# Validate the repository actually used by this runner before relying on the shared cache.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$ROOT"
complete() {
  python3 scripts/verify/maven-lock.py --mode artifacts --require-all \
    --repository "${ETCD_HBASE_MAVEN_REPOSITORY:-$HOME/.m2/repository}" &&
    scripts/dev/mvn21.sh -o -N validate &&
    scripts/dev/mvn21.sh -B -ntp -U -Dmaven.artifact.threads=1 -o \
      org.apache.maven.plugins:maven-dependency-plugin:3.11.0:go-offline \
      -DexcludeReactor=true
}
if [[ "${1:-}" == --check-only ]]; then
  if [[ "$#" -ne 1 ]]; then
    echo 'Usage: ensure-maven-dependencies.sh [--check-only]' >&2
    exit 2
  fi
  if complete; then
    exit 0
  fi
  echo 'Maven repository is incomplete; check-only mode did not repair it' >&2
  exit 1
fi
if [[ "$#" -ne 0 ]]; then
  echo 'Usage: ensure-maven-dependencies.sh [--check-only]' >&2
  exit 2
fi
if ! complete; then
  echo 'Maven cache incomplete; repairing this runner repository' >&2
  python3 scripts/dev/prepare-maven-dependencies.py
  if ! complete; then
    echo 'Consumer offline check still incomplete; repairing its exact dependency graph' >&2
    python3 scripts/dev/prepare-maven-dependencies.py --repair-consumer-offline
    complete
  fi
fi
