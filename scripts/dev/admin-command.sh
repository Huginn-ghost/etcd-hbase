#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
source "$REPO_ROOT/scripts/dev/admin-package.sh"
run_packaged_admin_command "$REPO_ROOT" true "$@"
