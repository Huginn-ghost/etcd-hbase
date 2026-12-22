#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$ROOT"
# Keep one source of truth for the J10 contract classes and its report check.
required=(
  io.etcdhbase.core.bytes.ByteKeyTest
  io.etcdhbase.core.bytes.KeyRangeTest
  io.etcdhbase.hbase.codec.RowKeyCodecTest
  io.etcdhbase.hbase.codec.StorageMessagesTest
)
if [[ $# -gt 1 ]]; then
  echo 'usage: j10.sh [--with-full-unit-provider]' >&2
  exit 2
fi
maven=(scripts/dev/mvn21.sh -B -ntp -pl hbase -am)
case "${1:-}" in
  '') ;;
  --with-full-unit-provider)
    # The CI summary also requires the full provider for this checkout.
    selectors="$(IFS=,; echo "${required[*]}")"
    maven+=("-Dtest=$selectors" -Dsurefire.failIfNoSpecifiedTests=false)
    ;;
  *) echo 'usage: j10.sh [--with-full-unit-provider]' >&2; exit 2 ;;
esac
"${maven[@]}" clean verify
python3 - "${required[@]}" <<'PYTHON'
from pathlib import Path
import sys

sys.path.insert(0, str(Path("scripts/verify").resolve()))
from evidence import java_reports

java_reports(Path.cwd(), set(sys.argv[1:]), ("spi", "core", "hbase"), report_kinds=("surefire-reports",))
java_reports(Path.cwd(), {"io.etcdhbase.hbase.probe.LocalHBaseProbeIT"}, ("hbase",),
             report_kinds=("failsafe-reports",))
print("J10 byte, row-key and storage message contracts passed without skips")
PYTHON
git diff --check
