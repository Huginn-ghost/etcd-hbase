#!/usr/bin/env bash
set -euo pipefail
umask 077
export PYTHONDONTWRITEBYTECODE=1

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$ROOT"

if (($#)); then
  echo 'J53.1 verification does not accept arguments' >&2
  exit 2
fi

: "${ETCD_HBASE_JDK21_HOME:?Set ETCD_HBASE_JDK21_HOME to the pinned Temurin JDK 21 home.}"
[[ -x "$ETCD_HBASE_JDK21_HOME/bin/java" ]] || {
  echo 'ETCD_HBASE_JDK21_HOME does not contain an executable java binary' >&2
  exit 2
}
"$ETCD_HBASE_JDK21_HOME/bin/java" -version

python3 scripts/verify/test_j53_1_report.py
# Keep server unit tests separate so the HBase-only Failsafe profile cannot fail on an empty server IT selection.
scripts/dev/mvn21.sh -B -ntp -pl server -am clean test \
  -Dtest=PreparationGcCycleTest,GcCycleDispatcherTest \
  -Dsurefire.failIfNoSpecifiedTests=false
J53_IT_METHODS='HBaseSystemRecordClosureIT#unselectedSealedGraphResumesAndRetainsMissingChildren+closedLegacyInvocationReprovesItsPreparationBeforeRetirement+onlineClosureReclaimsLargeResultPagesAfterWindowAndKeepsInvocationFence,HBaseSystemRecordRetirementIT#onlineCheckpointRecoversUnknownAckAndFencesTheOldWorkerOnTakeover+lostRetirementAcknowledgementRequiresMatchingStrongTombstoneReadback'
scripts/dev/mvn21.sh -B -ntp -pl hbase -am clean verify -Pm5-j52-public -DforkCount=1 \
  -Dtest=PreparationGcCycleTest,GcCycleDispatcherTest \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dit.test="$J53_IT_METHODS" \
  -Dfailsafe.failIfNoSpecifiedTests=false
python3 scripts/verify/j53_1_report.py
