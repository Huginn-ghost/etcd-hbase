#!/usr/bin/env python3
"""Strict M5 task registry and current-run Java test evidence validator."""

from __future__ import annotations

import argparse
import copy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import uuid
import xml.etree.ElementTree as ET
from m0_evidence import validate_runtime as validate_j09_runtime


REPO = Path(__file__).resolve().parents[2]
REGISTRY = REPO / "testkit/cases/m5"
KNOWN_TASKS = {f"J{number}" for number in range(50, 60)} | {"J56.2", "J56.3"}
TASK_SCHEMA = "etcd-hbase-m5-task/v1"
RUN_SCHEMA = "etcd-hbase-m5-run/v1"
PROTOCOL = "etcd-v3.5.23"
TASK_KEYS = {
    "schema", "task", "status", "scope", "execution_profile", "maven_reactor",
    "maven_profiles", "backend_adapters", "layouts", "scenarios", "tests",
}
J56_TASK_KEYS = {"schema", "task", "status", "scope", "execution_profile", "maven_reactor", "package_contract"}
TEST_KEYS = {"module", "kind", "class", "methods"}
COMMANDS = {"registry-check", "report-tests", "maven-verify", "report-verify"}
J57_TASK_PATH = Path(__file__).resolve().with_name("j57-task.json")
J57_COMMANDS = {"registry-check", "report-tests", "maven-verify", "report-verify"}
J56_PACKAGE_COMMANDS = {
    "registry-check", "report-tests", "package-build", "package-stage",
    "packaged-runtime", "runtime-image", "report-verify",
}
J56_RUNTIME_PACKAGE_TASKS = {"J56.2", "J56.3"}
J56_RUNTIME_PACKAGE_COMMANDS = {"j56-package-source"}
MODULES = {"protocol", "spi", "core", "hbase", "grpc", "admin", "server"}
TEST_KINDS = {"surefire", "failsafe"}
J56_PACKAGE_CONTRACT = {
    "build": {"profile": "m0-public", "phase": "install", "runs": 2,
              "identical_jar_hashes": True, "artifact_only": True, "test_execution": "not-run"},
    "runtime": {"source": "installed-jars", "start": True, "graceful_shutdown": True,
                 "grpc_probe": "Unimplemented"},
    "image": {"user": "65532:65532", "read_only_root": True, "network": "none",
              "memory_bytes": 536870912, "pids_limit": 256,
              "tmpfs": {"path": "/tmp", "size_bytes": 67108864, "exec": True, "nosuid": True},
              "secret_mount": {"destination": "/run/secrets/j56-test", "type": "bind", "read_only": True,
                               "synthetic_fixture_only": True},
              "declared_volumes": [], "application_persistent_mounts": [],
              "tls_handshake": "not-run", "kubernetes_pvc_manifest": "not-run"},
}
J56_2_SCENARIOS = {
    "independent-table-group-capability-readiness",
    "tls-authenticate-during-recovery-data-rpc-unavailable-until-ready",
    "same-candidate-j56-runtime-package",
}
J56_2_REQUIRED_TESTS = {
    ("server", "surefire", "io.etcdhbase.server.RuntimeLifecycleTest"):
        {"projectsIndependentGroupCapabilitiesOnlyAfterRecovery"},
    ("server", "surefire", "io.etcdhbase.server.BootstrapTest"):
        {"failedStartupDrainsAuthenticatedRequestBeforeClosingGroupResources"},
    ("server", "surefire", "io.etcdhbase.server.M3RuntimeGroupsTest"):
        {"failedStartupWaitsForRequestAndRecoveryPhysicalDrainBeforeClosingResources"},
    ("server", "failsafe", "io.etcdhbase.server.M5AuthenticateGatewayProcessIT"):
        {"authenticatesDuringRecoveryAndGatesDataUntilReady"},
}
J56_2_PACKAGE_INPUT_SCHEMA = "etcd-hbase-m5-j56.2-package-input/v1"
J56_3_PACKAGE_INPUT_SCHEMA = "etcd-hbase-m5-j56.3-package-input/v1"
J56_3_SCENARIOS = {
    "readiness-and-member-advertisement-withdraw-before-admission-closes",
    "shared-shutdown-deadline-bounds-member-revocation-and-cleanup",
    "keepalive-children-and-watch-creates-stop-after-propagation-window",
    "unselected-requests-cancel-and-selected-publication-keeps-service-scope",
    "shutdown-deadline-stops-owner-renewal-without-rewriting-the-durable-fence",
    "selected-invocation-decision-root-survive-until-higher-epoch-recovery-on-both-layouts",
    "production-shutdown-budget-expiry-stops-owner-renewal-before-forced-exit-and-recovery",
    "candidate-package-sigterm-at-prepared-selected-and-post-publication-stages",
    "same-candidate-j56-package-sigterm-completes-production-shutdown-hook",
}
J56_3_REQUIRED_TESTS = {
    ("server", "surefire", "io.etcdhbase.server.RuntimeShutdownBudgetTest"):
        {"allShutdownPhasesAndOperationScopesUseTheSameAbsoluteDeadline",
         "expiredDeadlineCannotGiveAWaiterANewBudget"},
    ("server", "surefire", "io.etcdhbase.server.RuntimeRpcAdmissionTest"):
        {"withdrawsReadinessBeforeClosingAdmissionAfterTheDrainWindow"},
    ("server", "surefire", "io.etcdhbase.server.M3RuntimeGroupsTest"):
        {"memberAdvertisementRequiresExplicitIdentityAndUsableClientUrl",
         "memberAdvertisementShutdownWaitsForServiceScopeAndPhysicalProducer",
         "halfOpenedResourceRetriesOnlyItsFailedCloseStep",
         "backendFactoryWaitsForRuntimeScannerAndRequestDrain",
         "runtimeStartupListenerStopsAdmissionOnFailure",
         "startupRollbackSharesItsDeadlineAndStopsOwnersRegisteredBeforeAndAfterExpiry",
         "memberAdvertisementDrainPreservesCleanupAndProducerFailuresAfterWorkIsRemoved",
         "startupFailureStopsAuthAdmissionAndWaitsForRequestDrainBeforeClosingGroupResources",
         "failedStartupKeepsResourcesOpenWhenAdmissionCannotBeStopped",
         "failedStartupKeepsResourcesOpenWhenListenerReturnsNullDrain"},
    ("server", "surefire", "io.etcdhbase.server.RuntimeServerTest"):
        {"startsMultipleLoopbackAliasesAndClosesIdempotently"},
    ("server", "surefire", "io.etcdhbase.server.commit.BoundedPublicationHandoffTest"):
        {"closeWaitsForAcceptedWorkAndActualServiceCleanup",
         "closedRequestCancelsBeforeTransferWithoutStartingServiceWork",
         "transferredPhysicalProducerKeepsParentAndHandoffCapacityUntilItStops"},
    ("server", "surefire", "io.etcdhbase.server.commit.M3OwnerLeaseTest"):
        {"shutdownDeadlineStopsRenewalButKeepsTheDurableFenceForHigherEpochRecovery"},
    ("server", "surefire", "io.etcdhbase.server.commit.M3TableGroupRuntimeWorkerLifecycleTest"):
        {"shutdownDeadlineStopsResolvedAndLateOwnerLeases",
         "repeatedCloseContinuesIndependentReleaseStepsAfterFailures",
         "lateTailerIsClosedAfterTheRuntimeHasStartedDraining"},
    ("server", "surefire", "io.etcdhbase.server.M3ProcessRecoveryIT"):
        {"selectedPutIsRecoveredAfterPublisherProcessExits",
         "selectedDeleteIsRecoveredAfterPublisherProcessExits",
         "selectedPutSurvivesForcedExitAfterShutdownBudgetExpires",
         "sigtermAtPreparedAndPostPublicationStages"},
    ("server", "surefire", "io.etcdhbase.server.M3PutCommitIT"):
        {"drainWaitsForRealGrpcResponseSerialization"},
    ("grpc", "surefire", "io.etcdhbase.grpc.RequestScopeInterceptorTest"):
        {"drainDefersTransportCloseUntilResponseSendReturns",
         "drainKeepsRequestAdmittedUntilItsPhysicalProducerStops",
         "drainRejectsKeepAliveChildrenButAllowsWatchCancellation",
         "drainStopsNewCallsAndCancelsExistingStreamScopes"},
    ("server", "failsafe", "io.etcdhbase.server.M5AuthenticateGatewayProcessIT"):
        {"sigtermCompletesShutdownHookAfterWithdrawingTheConfiguredMemberAdvertisement",
         "sigtermDuringPackagedPutResponseFramingPreservesCommittedResult",
         "shutdownBudgetExpiryStopsOwnerRenewalBeforeForcedExitAndRecovery"},
}
J50_SCENARIOS = {
    "opaque-token-and-encrypted-credential-envelope",
    "actual-user-authentication-and-permission-check",
    "two-user-identity-isolation",
    "independent-process-session-resolution",
    "full-process-stop-and-token-reactivation",
    "persisted-delegation-token-session-across-process-restart",
    "persisted-password-sasl-session-across-process-restart",
    "scope-mismatch-rejected",
    "ordinary-user-denied-auth-control-read",
    "authenticate-rpc-to-non-owner-kv-txn-owner-revalidation",
    "authenticate-on-a-b-real-rpc-kv-owner-forwarding-full-stop-restart",
    "authenticated-delete-range-through-non-owner-to-current-owner",
    "provider-capacity-retained-until-physical-producer-drain",
    "deployment-binding-lifecycle-with-real-j50-identity",
    "missing-or-zero-test-report-fails",
}
J50_REQUIRED_TESTS = {
    ("hbase", "failsafe", "io.etcdhbase.hbase.storage.HBaseAuthControlIT"):
        {"provisionsExactDescriptorAndPersistsSessionAuthorityAndSlotCas"},
    ("server", "failsafe", "io.etcdhbase.server.M5AuthProcessIT"):
        {"sessionsActivateAllRegisteredHBaseMechanismsAcrossProcessesAndFullRestart"},
    ("server", "failsafe", "io.etcdhbase.server.M5AuthenticateGatewayProcessIT"):
        {"authenticatesOnAThenUsesBGetPutTxnAndReactivatesAfterFullStop",
         "activeRuntimeRequiresItsActualAuthControlBindingBeforeRecovery"},
    ("server", "failsafe", "io.etcdhbase.server.membership.DeploymentBindingLifecycleIT"):
        {"gatesByDescriptorAndRecoversTheWinningMutationAfterUnknownAcknowledgement"},
    ("server", "surefire", "io.etcdhbase.server.auth.AuthSessionServiceTest"):
        {"authenticatesPersistsOnlyDigestAndEnvelopeAndResolvesOnAnotherReplica",
         "undeliveredTokenCleanupRetiresOnlyItsSessionAndSlotGeneration",
         "undeliveredCleanupRetainsTheSlotWhenTheSessionIdentityIsUncertain",
         "failedRestorableVerificationDiscardsIdentityAndReleasesSlot",
         "synchronousRestorableFailureDiscardsIdentityAndReleasesSlot",
         "cancelledRpcReleasesReservationAfterRealProducerDrains",
         "cancelledAuthenticationKeepsItsSlotUntilPhysicalProducersDrain",
         "unknownSessionWriteOutcomeKeepsTheGlobalSlotReserved",
         "revokedAuthorityRejectsAnOtherwiseActiveToken"},
    ("server", "surefire", "io.etcdhbase.server.auth.ProviderSessionIdentityManagerTest"):
        {"concurrentBorrowsShareColdActivationAndRetireOnlyAfterTheLastRelease",
         "cancellingOneBorrowDoesNotCancelTheSharedColdActivation",
         "lateActivationWithoutBorrowersIsClosedBeforeCapacityIsReused"},
    ("server", "surefire", "io.etcdhbase.server.commit.AuthenticatedRequestIdentityDrainTest"):
        {"cancelledRequestRetainsProviderCapacityUntilExceptionalPhysicalDrain"},
    ("server", "surefire", "io.etcdhbase.server.auth.AuthenticateRpcHandlerTest"):
        {"authenticatesAndReturnsOnlyTheIssuedOpaqueToken",
         "mapsCredentialRejectionWithoutReturningATokenOrSecret",
         "cancellationBeforeAuthenticateTokenSendRetiresTheUndeliveredSession"},
    ("server", "surefire", "io.etcdhbase.server.commit.SessionAuthorizationResolverTest"):
        {"ownerRejectsReferenceWithReusedSlotGenerationAndReleasesResolvedIdentity",
         "ownerRejectsIdentityFromAnotherTableGroupAndReleasesIt",
         "unauthenticatedPeerCannotResolveSession"},
    ("server", "surefire", "io.etcdhbase.server.commit.AuthenticatedRequestIdentityResolverTest"):
        {"missingTokenIsRejectedWhenAuthenticationIsEnabled",
         "unauthenticatedModeUsesServiceIdentityForOrdinaryProvider",
         "suppliedTokenWithoutSessionServiceRemainsUnavailable"},
    ("server", "surefire", "io.etcdhbase.server.commit.TxnGatewayAuthenticationTest"):
        {"rangeUsesResolvedSessionIdentityAndReleasesOnlyAfterPhysicalReadDrains",
         "unauthenticatedRangeUsesServiceIdentityForOrdinaryProvider"},
    ("server", "surefire", "io.etcdhbase.server.commit.M5GatewayAuthenticationRpcTest"):
        {"authenticateOnAThenBRangeAndOwnerForwardingUseRevalidatedIdentityUntilPhysicalDrain",
         "noTokenPutAndTxnSucceedWithServiceIdentityWhenAuthenticationIsDisabled"},
    ("server", "surefire", "io.etcdhbase.server.commit.OwnerForwardingProtocolMapperTest"):
        {"roundTripsInvalidTokenFailureWithoutDowngradingItsCategory"},
    ("grpc", "surefire", "io.etcdhbase.grpc.protocol.ErrorProjectionTest"):
        {"keepsAuthenticationFailureDistinctFromPermissionDenied",
         "mapsAuthSessionFailuresToSafeClientErrors"},
    ("grpc", "surefire", "io.etcdhbase.grpc.RequestScopeInterceptorTest"):
        {"carriesEtcdTokenMetadataOnlyInsideTheRequestContext",
         "rejectsDuplicateEtcdTokenMetadataWithoutEnteringTheService"},
    ("hbase", "surefire", "io.etcdhbase.hbase.codec.AuthMessagesTest"):
        {"eachControlRecordRoundTripsWithoutSerializingBearerOrBackendHandle"},
}


J51_SCENARIOS = {
    "identity-retirement-and-acl-recheck",
    "single-group-revocation-recovery-and-publication-fencing",
    "deployment-registry-and-cross-group-revocation-mock",
    "queued-read-and-cache-invalidation",
    "lease-expiry-owner-handoff",
    "watch-and-keepalive-revalidation",
    "unsupported-auth-management-wire",
}
J51_REQUIRED_TESTS = {
    ("server", "surefire", "io.etcdhbase.server.AuthRegistryAdminCommandTest"):
        {"commandPersistsInventoryAndWorkersRecoverAnUnknownUpdateBeforeStatusChanges",
         "productionLeaseRequiresVersionedSecureIdentityAndIsolatedRecovery",
         "disabledGroupCanRecoverLaterConfigurationUpdates",
         "timedOutWriteKeepsControlResourcesUntilItsPhysicalProducerDrains",
         "inventoryRejectsDifferentControlBindingsAndDuplicateGroupsBeforeBackendAccess"},
    ("server", "surefire", "io.etcdhbase.server.AuthRegistryInventoryTest"):
        {"inventoryUsesTheRuntimeDatasetAndConfigurationBindings"},
    ("core", "surefire", "io.etcdhbase.core.auth.AuthDeploymentRegistryAdminTest"):
        {"explicitInitializationAndUpdateUseFullInventoryAndRejectInFlightRevocation",
         "reserveDoesNotPublishTheReplacementOrPermitAnotherOperation"},
    ("core", "surefire", "io.etcdhbase.core.auth.AuthConfigurationUpdateExecutorTest"):
        {"workersResumePartialFailureAndSwitchOnlyAfterAllOldGroupsAreFenced"},
    ("core", "surefire", "io.etcdhbase.core.auth.AuthDeploymentRegistryTest"):
        {"configurationReservationExcludesRevocationAndRequiresEveryBarrierBeforeSwitch"},
    ("hbase", "surefire", "io.etcdhbase.hbase.codec.AuthDeploymentRegistryMessagesTest"):
        {"preservesPartiallyInstalledConfigurationUpdate"},
    ("core", "surefire", "io.etcdhbase.core.auth.RegistryRevocationStoreTest"):
        {"reservationAndConfigurationUpdateCompeteOnTheSameRow",
         "staleReservationRetriesAfterAnotherOperationOrConfigurationUpdate"},
    ("core", "surefire", "io.etcdhbase.core.auth.RegistryAuthConfigurationStoreTest"):
        {"projectsDeploymentGenerationFromTheRegistry"},
    ("core", "surefire", "io.etcdhbase.core.auth.AuthorizationRevocationExecutorTest"):
        {"partialFailureKeepsTheSnapshotAndRestartResumesTheSameBarriers",
         "unknownCasOutcomeIsRecoveredFromTheSameDurableOperation",
         "workersForDifferentGroupsCooperateWithoutReleasingBeforeAllBarriers"},
    ("hbase", "surefire", "io.etcdhbase.hbase.storage.HBaseAuthDeploymentRegistryStoreTest"):
        {"usesStrongReadsAndExactDurableCasAndRejectsInvalidTransitions"},
    ("server", "surefire", "io.etcdhbase.server.auth.TargetAuthorizationBarriersTest"):
        {"partialFailureAndRestartFenceAndReleaseEveryRegisteredGroup"},
    ("server", "surefire", "io.etcdhbase.server.auth.DeploymentAuthorizationAdmissionTest"):
        {"blocksOnlyAffectedSubjectsAndRejectsStaleIncarnations",
         "rejectsAllSubjectsWhileConfigurationBarriersAreInstalling"},
    ("server", "surefire", "io.etcdhbase.server.auth.AuthorizationRevocationSnapshotTest"):
        {"snapshotsAllAndOnlyRegisteredFamilyScopesWithTheirIncarnations"},
    ("server", "surefire", "io.etcdhbase.server.auth.VersionedHBaseAuthenticatorTest"):
        {"configuredCredentialIsBoundToItsVersionAndDelegatesCleanup",
         "oldSecretCannotBePromotedToTheNewGeneration",
         "unconfiguredOrMissingVersionDoesNotBecomeAClaimedGeneration",
         "mismatchedBackendUserIsClosedWithoutAttestingAVersion"},
    ("server", "surefire", "io.etcdhbase.server.M3RuntimeGroupsTest"):
        {"secureGroupWaitsForRecoveryAndDrainsItsProducerBeforeClosing"},
    ("server", "surefire", "io.etcdhbase.server.auth.AuthDeploymentRecoveryWorkerTest"):
        {"retriesARecoveredOperationAfterFailure",
         "stopCancelsTheScopeAndWaitsForThePhysicalProducer",
         "cleanupFailureStopsRecoveryAndIsReportedToTheOwner"},
    ("core", "surefire", "io.etcdhbase.core.commit.AuthorizationBarrierInstallerTest"):
        {
            "allocatesTargetAfterCallerHasMadeRevocationDurableAndInstallsIt",
            "resolvesUnknownCasOnlyAfterStrongReadShowsTheTarget",
        },
    ("core", "surefire", "io.etcdhbase.core.commit.CommitPublisherTest"):
        {
            "installedRevocationBarrierRejectsASelectionUsingAnEarlierControlSnapshot",
            "configurationUpdateFencesAnAlreadyAuthorizedSelection",
            "selectedPublicationRemainsSelectedWhenRevocationInstallsBeforeCasReply",
            "timedOutSelectionIsResolvedAfterRevocationWithoutReauthorization",
            "deniedReauthorizationAfterBarrierAdvanceDoesNotAttemptAnotherCas",
        },
    ("core", "surefire", "io.etcdhbase.core.commit.ReadViewRecordStoreTest"):
        {
            "invalidationPreventsAnInFlightPhysicalReadFromRefillingTheCache",
            "invalidationRejectsAnInFlightCacheProof",
        },
    ("core", "surefire", "io.etcdhbase.core.kv.RangeResultCacheTest"):
        {
            "invalidationEvictsOnlyItsAuthorizationAndFencesEarlierFills",
            "entryCannotCrossAuthorizationOrBarrierAndHitSurvivesEvictionOnlyWhileCharged",
        },
    ("hbase", "surefire", "io.etcdhbase.hbase.identity.HBaseBackendIdentityProviderTest"):
        {
            "retirementStopsNewBorrowsAndWaitsForExistingBorrowToDrain",
            "identityCleanupFailureKeepsCapacityAndCanBeRetried",
            "accessRecheckUsesTheRealConnectionAndRetiresOnPermissionLoss",
        },
    ("server", "surefire", "io.etcdhbase.server.auth.AuthSessionServiceTest"):
        {
            "rotationResumesAfterAnUnknownAuthorityWriteAtEveryPersistedPhase",
            "rotationResumesAfterAnUnknownRegistryWriteAtEveryPersistedPhase",
            "failedBarrierInstallationIsRecoveredByAnotherRuntimeFromTheSameRegistry",
            "newerRotationFencesAnOlderRotationWaitingForBarrierCas",
            "deploymentRotationBlocksBothGroupsUntilTheirBarriersComplete",
            "independentGroupServicesResumeOnlyTheirOwnRegisteredBarriers",
            "localServicesCooperativelyRecoverConfigurationBarriers",
            "registryBindingMustMatchBeforeAuthenticationCanChangeAuthority",
            "authStatusConfigurationMustMatchThePersistedBridge",
        },
    ("server", "surefire", "io.etcdhbase.server.auth.ProviderSessionIdentityManagerTest"):
        {
            "explicitRetirementStopsNewBorrowsAndWaitsForExistingOnes",
            "rechecksReusedIdentityAndRejectsNewBorrowsAfterPermissionLoss",
        },
    ("server", "surefire", "io.etcdhbase.server.commit.SessionAuthorizationResolverTest"):
        {
            "userSessionCannotAuthorizeInternalLeaseExpiryStep",
            "ownerRetiresCapturedIdentityWhenPublicationRecheckFindsRevokedSession",
        },
    ("server", "surefire", "io.etcdhbase.server.commit.LocalLeaseExpiryAuthorizationResolverTest"):
        {
            "localCurrentOwnerCanResolveExpiryButCannotAuthorizeOtherMutations",
            "queuedExpiryIsFencedOnOwnerChangeAndNewOwnerCanContinue",
        },
    ("server", "surefire", "io.etcdhbase.server.commit.TxnGatewayAuthenticationTest"):
        {
            "queuedReadsOnBothGatewaysRejectSharedSessionRevocation",
            "queuedReadRevalidatesBeforeDeliveryAndRejectsRevokedSession",
        },
    ("server", "surefire", "io.etcdhbase.server.commit.LeaseKeepAliveStreamTest"):
        {
            "rejectsZeroTtlWhenIdentityRevalidationFails",
            "discardsValidationThatSpansAnOutboundNotReadyTransition",
        },
    ("server", "surefire", "io.etcdhbase.server.commit.WatchGatewayTest"):
        {
            "periodicRevalidationUsesResolvedIdentityAndDefersReleaseUntilSessionDrain",
        },
    ("server", "surefire", "io.etcdhbase.server.AuthManagementWireTest"):
        {
            "configuredAuthServiceRejectsEveryUnsupportedManagementMethodOverWire",
            "authStatusReturnsThePersistedBridgeRevisionAndUnavailableWhenMissing",
        },
}


class ReportError(Exception):
    """A task registry or evidence contract is invalid."""


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ReportError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _read_json(path: Path) -> dict[str, object]:
    if path.is_symlink() or not path.is_file():
        raise ReportError(f"required JSON file is missing or unsafe: {path.name}")
    try:
        value = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise ReportError(f"invalid JSON file: {path.name}") from error
    if not isinstance(value, dict):
        raise ReportError(f"JSON root must be an object: {path.name}")
    return value


def _write_json(path: Path, value: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".m5-", suffix=".json", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False, sort_keys=True, indent=2)
            stream.write("\n")
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def _legal_task(task_id: object) -> str:
    if not isinstance(task_id, str) or task_id not in KNOWN_TASKS:
        raise ReportError(f"unknown M5 task ID: {task_id}")
    return task_id


def _load_task(task_id: str, registry: Path = REGISTRY) -> dict[str, object]:
    task_id = _legal_task(task_id)
    path = (registry.parents[2] / "scripts/verify/j57-task.json"
            if task_id == "J57" else registry / f"{task_id}.json")
    task = _read_json(path)
    _validate_task(task, path, registry.parents[2])
    return task


def _validate_registry(registry: Path = REGISTRY) -> dict[str, dict[str, object]]:
    if registry.is_symlink() or not registry.is_dir():
        raise ReportError("M5 task registry directory is missing or unsafe")
    files = sorted(registry.iterdir())
    task_files: dict[str, Path] = {}
    for path in files:
        if path.is_symlink() or not path.is_file() or path.suffix != ".json":
            raise ReportError(f"unexpected or unsafe M5 registry entry: {path.name}")
        task_id = path.stem
        _legal_task(task_id)
        if task_id in task_files:
            raise ReportError(f"duplicate registered M5 task: {task_id}")
        task_files[task_id] = path
    result: dict[str, dict[str, object]] = {}
    for task_id, path in task_files.items():
        task = _read_json(path)
        if task.get("task") != task_id:
            raise ReportError(f"registry filename and task ID disagree: {path.name}")
        _validate_task(task, path, registry.parents[2])
        result[task_id] = task
    if registry.resolve() == REGISTRY.resolve():
        task = _read_json(J57_TASK_PATH)
        if task.get("task") != "J57":
            raise ReportError("J57 task contract filename and task ID disagree")
        _validate_task(task, J57_TASK_PATH, registry.parents[2])
        result["J57"] = task
    return result


def _validate_task(task: dict[str, object], path: Path, repo: Path) -> None:
    task_id = _legal_task(task.get("task"))
    expected_keys = J56_TASK_KEYS if task_id == "J56" else TASK_KEYS
    if set(task) != expected_keys:
        raise ReportError(f"task fields are missing or unknown in {path.name}")
    if task.get("schema") != TASK_SCHEMA or task.get("status") != "executable" or task.get("scope") != "public":
        raise ReportError(f"task metadata is invalid in {path.name}")
    if task_id == "J56":
        _validate_j56(task)
        return
    if task_id == "J57":
        _validate_j57(task, repo)
        return
    if task_id == "J56.3":
        if (task.get("maven_reactor") != "server"
                or task.get("execution_profile") != "m5-j56.3-public"):
            raise ReportError("J56.3 task metadata is invalid")
        _validate_j56_3(task, repo)
        return
    if task.get("maven_reactor") != "server":
        raise ReportError(f"task metadata is invalid in {path.name}")
    profile = task.get("execution_profile")
    if not isinstance(profile, str) or profile != f"m5-{task_id.lower()}-public":
        raise ReportError(f"execution profile is missing or mismatched in {path.name}")
    if task_id == "J50":
        _validate_j50(task, path, repo)
    elif task_id == "J51":
        _validate_j51(task, repo)
    elif task_id == "J52":
        _validate_j52(task, repo)
    elif task_id == "J53":
        _validate_j53(task, repo)
    elif task_id == "J54":
        _validate_j54(task, repo)
    elif task_id == "J55":
        _validate_j55(task, repo)
    elif task_id == "J56.2":
        _validate_j56_2(task, repo)
    else:
        raise ReportError(f"registered task lacks an implemented verifier contract: {task_id}")


J57_SCENARIOS = {
    "real-hbase-snapshot-export-and-acl-denial",
    "isolated-target-import-on-separate-history-layout",
    "isolated-target-import-on-native-cell-version-layout",
    "same-operation-recovery-after-connection-failure-before-first-write",
    "recovery-after-real-hbase-write-with-lost-acknowledgement",
    "read-only-verify-rechecks-artifacts-progress-root-and-control-without-writes",
    "missing-corrupt-legacy-unsupported-schema-and-name-conflict-rejections",
    "source-cut-closure-includes-history-lease-event-index-and-compact-boundary",
    "candidate-bound-measured-rpo-and-rto-by-layout",
}
J57_REQUIRED_TESTS = {
    ("admin", "surefire", "io.etcdhbase.admin.BackupRestoreOperationsTest"):
        {"restoreTableNamesAreDeterministicPerOperationAndDistinctByRoleAndTable"},
    ("admin", "failsafe", "io.etcdhbase.admin.backup.BackupRestoreImportIT"):
        {"importsPublishedBackupIntoSeparateHistoryTableAndResumes",
         "importsPublishedBackupWithNativeCellVersionHistoryLayout"},
    ("admin", "failsafe", "io.etcdhbase.admin.backup.BackupSnapshotExportIT"):
        {"executesExportSnapshotAndRejectsAnIdentityWithoutTableAdminPermission"},
    ("admin", "surefire", "io.etcdhbase.admin.BackupRestoreImportTest"):
        {"parserRequiresExplicitNewOperationAndSelectedJ55Layout",
         "verifyActionRequiresTheSameExplicitOperationAndSelectedLayout"},
}


def _validate_j57(task: dict[str, object], repo: Path) -> None:
    profiles = [{"module": "admin", "id": "m5-j57-public"}]
    if (task.get("execution_profile") != "m5-j57-hbase-public"
            or task.get("maven_reactor") != "admin"
            or task.get("backend_adapters") != ["acl-enabled-temporary-minidfs-hbase"]
            or task.get("layouts") != ["SEPARATE_HISTORY_TABLE", "NATIVE_CELL_VERSIONS"]
            or task.get("maven_profiles") != profiles):
        raise ReportError("J57 must use the admin reactor, actual ACL-enabled MiniDFS/HBase, and both layouts")
    _validate_maven_profile(repo, "admin", "m5-j57-public")
    scenarios = task.get("scenarios")
    if (not isinstance(scenarios, list) or any(not isinstance(value, str) for value in scenarios)
            or len(scenarios) != len(set(scenarios)) or set(scenarios) != J57_SCENARIOS):
        raise ReportError("J57 restore, failure, and measurement scenarios are incomplete")
    found = _validate_suites(task, repo, "J57", J57_REQUIRED_TESTS, {"admin"})
    if found.keys() != set(J57_REQUIRED_TESTS):
        raise ReportError("J57 must run exactly the registered admin restore and real snapshot suites")


def _validate_j56(task: dict[str, object]) -> None:
    if task.get("execution_profile") != "m5-j56-package-only" or task.get("maven_reactor") != "root":
        raise ReportError("J56 must be registered as the root-reactor package-only gate")
    if task.get("package_contract") != J56_PACKAGE_CONTRACT:
        raise ReportError("J56 package contract is incomplete or differs from the verifier")


def _validate_j56_2(task: dict[str, object], repo: Path) -> None:
    if task.get("backend_adapters") != ["kerberos-password"]:
        raise ReportError("J56.2 must use the real Kerberos password authentication adapter")
    if task.get("layouts") != ["auth-control", "secure-hbase-data"]:
        raise ReportError("J56.2 must cover the real auth-control and secure HBase data layouts")
    scenarios = task.get("scenarios")
    if (not isinstance(scenarios, list) or any(not isinstance(value, str) for value in scenarios)
            or len(scenarios) != len(set(scenarios)) or set(scenarios) != J56_2_SCENARIOS):
        raise ReportError("J56.2 startup readiness scenarios are incomplete or unknown")
    profiles = [{"module": "server", "id": "m5-j56.2-public"}]
    if task.get("maven_profiles") != profiles:
        raise ReportError("J56.2 must declare its isolated server execution profile")
    for entry in profiles:
        _validate_maven_profile(repo, entry["module"], entry["id"])
    found = _validate_suites(task, repo, "J56.2", J56_2_REQUIRED_TESTS, {"server"})
    if ("server", "failsafe", "io.etcdhbase.server.M5AuthenticateGatewayProcessIT") not in found:
        raise ReportError("J56.2 must execute the real packaged-process readiness integration test")


def _validate_j56_3(task: dict[str, object], repo: Path) -> None:
    if task.get("backend_adapters") != ["kerberos-password"]:
        raise ReportError("J56.3 must use the real Kerberos password authentication adapter")
    if task.get("layouts") != ["auth-control", "secure-hbase-data"]:
        raise ReportError("J56.3 must cover the real auth-control and secure HBase data layouts")
    scenarios = task.get("scenarios")
    if (not isinstance(scenarios, list) or any(not isinstance(value, str) for value in scenarios)
            or len(scenarios) != len(set(scenarios)) or set(scenarios) != J56_3_SCENARIOS):
        raise ReportError("J56.3 drain and SIGTERM scenarios are incomplete or unknown")
    # Reuse the already locked Failsafe profile and included process suite; do not edit server/pom.xml.
    profiles = [{"module": "server", "id": "m5-j56.2-public"}]
    if task.get("maven_profiles") != profiles:
        raise ReportError("J56.3 must reuse the isolated J56.2 server execution profile")
    for entry in profiles:
        _validate_maven_profile(repo, entry["module"], entry["id"])
    found = _validate_suites(task, repo, "J56.3", J56_3_REQUIRED_TESTS, {"grpc", "server"})
    if ("server", "failsafe", "io.etcdhbase.server.M5AuthenticateGatewayProcessIT") not in found:
        raise ReportError("J56.3 must execute the real packaged-process SIGTERM test")


def _validate_j50(task: dict[str, object], path: Path, repo: Path) -> None:
    if task.get("backend_adapters") != [
            "kerberos-password", "delegation-token", "password-sasl"]:
        raise ReportError("J50 must register each real backend authentication adapter")
    if task.get("layouts") != ["auth-control", "secure-hbase-data"]:
        raise ReportError("J50 layout registration changed or is incomplete")
    scenarios = task.get("scenarios")
    if (not isinstance(scenarios, list) or len(scenarios) != len(set(scenarios))
            or set(scenarios) != J50_SCENARIOS):
        raise ReportError("J50 required scenario registration is missing, duplicated, or unknown")

    profiles = task.get("maven_profiles")
    expected_profiles = [{"module": "hbase", "id": "m5-j50-public"},
                         {"module": "server", "id": "m5-j50-public"}]
    if profiles != expected_profiles:
        raise ReportError("J50 must declare exactly the hbase and server execution profiles")
    for entry in expected_profiles:
        _validate_maven_profile(repo, entry["module"], entry["id"])

    found = _validate_suites(task, repo, "J50", J50_REQUIRED_TESTS, {"grpc", "hbase", "server"})
    if ("hbase", "failsafe", "io.etcdhbase.hbase.storage.HBaseAuthControlIT") not in found:
        raise ReportError("J50 must execute the real auth-control storage integration test")
    if ("server", "failsafe", "io.etcdhbase.server.M5AuthProcessIT") not in found:
        raise ReportError("J50 must execute the independent secure process integration test")
    if ("server", "failsafe",
            "io.etcdhbase.server.membership.DeploymentBindingLifecycleIT") not in found:
        raise ReportError("J50 must execute the real deployment binding lifecycle integration test")


def _validate_j51(task: dict[str, object], repo: Path) -> None:
    if task.get("backend_adapters") != ["mock-identity"]:
        raise ReportError("J51 backend adapter registration changed or is incomplete")
    if task.get("layouts") != ["mock-storage"]:
        raise ReportError("J51 layout registration changed or is incomplete")
    scenarios = task.get("scenarios")
    if (not isinstance(scenarios, list) or any(not isinstance(value, str) for value in scenarios)
            or len(scenarios) != len(set(scenarios)) or set(scenarios) != J51_SCENARIOS):
        raise ReportError("J51 required scenario registration is missing, duplicated, or unknown")
    if task.get("maven_profiles") != []:
        raise ReportError("J51 mock gate must not require a real-cluster Maven profile")
    _validate_suites(task, repo, "J51", J51_REQUIRED_TESTS, {"core", "hbase", "server"})


J52_REQUIRED_TESTS = {
    ('core', 'surefire', 'io.etcdhbase.core.commit.PagedWorksetIndexTest'): {
        'pagesLargeOperationAndReadsOnlyCompletedBucketKeyOrder',
        'incompleteOperationNeverChangesTheCommittedRootAndFailureFencesTheAttempt',
        'detectsCorruptPagesAndDoesNotReuseAnotherTransaction',
        'durableStartPreventsBlindReplayOfAnUnfinishedInvocation',
        'laterCompletedOperationReplacesOneKeyButKeepsAllEventOrdinals',
        'cancelledCursorFutureDoesNotReleaseItsInFlightReadOrSuppressFailure',
    },
    ('core', 'surefire', 'io.etcdhbase.core.commit.ResultCatalogLoadTest'): {
        'revokedProtectionStopsBeforeTheNextPageAndReturnsNoPartialResult',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.M3RuntimeIT'): {
        'longDeadlinePutAndTxnResolveTheirCommittedResultsWithAShorterPinLease',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.codec.InvocationMessagesTest'): {
        'queryFenceAndClosingStateRoundTripAndMalformedNonceIsRejected',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.InvocationResultErrorRpcTest'): {
        'distinguishesClosedWindowsProtectionAdmissionAndCorruptionOverRpc',
    },
    ('server', 'surefire', 'io.etcdhbase.server.config.M3RuntimeConfigurationTest'): {
        'resultWindowDefaultsToThirtyMinutesAndAcceptsOnlyBoundedExplicitDurations',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.InvocationWindowEvidenceTest'): {
        'roundTripsOnlyBoundedCompleteEvidenceAndRejectsMissingOrCorruptTime',
        'absentTrustedClockIsFailClosedAndRetentionIsExplicitlyBounded',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.SystemRecordGcTargetTest'): {
        'metadataOnlyDecisionSharesItsPreparedResultWindowRatherThanBlockingThePreviousRevision',
        'keyChangingAndTerminalDecisionsKeepTheirActualPublicationBounds',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.CompactForwarderTest'): {
        'logicalReceiptWaitsForPhysicalDrainAndCannotHideCleanupFailure',
        'boundedCommandPreservesNegativeZeroAndPhysicalWithoutProtoUnknownFields',
        'returnedOperationMustMatchInvocationRequestAuthorizationProfileRevisionAndTerminalStage',
        'unknownSendOutcomeNeverAllocatesAnotherAttempt',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.CompactOwnerLaneTest'): {
        'compactUsesItsOwnOperationReceiptAndNeverCreatesAnInvocationBinding',
        'peerContextGroupHopAndEpochAreCheckedBeforeSelection',
        'queuedCompactRechecksOwnerAndCancellationCannotDispatchIt',
    },
    ('core', 'surefire', 'io.etcdhbase.core.commit.InvocationResultResolverTest'): {
        'closedWindowHasAnExplicitFailureForEveryResolutionEntryPoint',
        'longAndUnboundedRequestDeadlinesCanRegisterExactResultProtection',

        'resultQueryProtectionAcceptsTerminalRevisionAndSequence',
        'failedProducerDrainKeepsThePinAndSurfacesCleanupFailure',
        'resolvesLostTransitionAcknowledgementAndReplaysTheSamePersistedBytes',
        'refusesMissingResultWrongAuthorizationAndClosedQueryWindow',
        'replaysTheSameNoChangeResultWithoutReadingACommitDecision',
        'resolvesEitherDurableInvocationOutcomeForProtocolProjection',
        'noChangeReplayRejectsMissingPagesAndAWindowClosedDuringLoad',
        'transactionResolutionDistinguishesNoChangeFromMetadataOnlyPublication',
        'selectedAndNoChangeQueriesHoldExactTransactionUntilMaterialization',
        'resultQueriesRemainAvailableAfterBothRegistrationFloorsAdvance',
        'expiredOrRevokedQueryCannotDeliverMaterializedBytes',
        'cancelledQueryKeepsDurableProtectionUntilTheActualProducerStops',
        'cancelledProducerIsRenewedAcrossItsOriginalLeaseUntilPhysicalDrain',
        'longDeadlineStillResolvesTheAlreadyFinalizedOriginalResult',
        'lostQueryFenceAcknowledgementAndFreshReplayKeepDistinctAdmissionNonces',
        'lostAdmissionAckCanFinishAfterClosureStartsButNewQueriesCannotEnter',
        'revokedDuringControlReadDoesNotDispatchTheCollectableDecision',
    },
    ("hbase", "surefire", "io.etcdhbase.hbase.storage.J52RetentionDescriptorTest"): {
        "rejectsFiniteTtlForEveryLayout",
        "rejectsSingleVersionForNativeLayout",
        "historyDescriptorDefaultsToOneVersionAndForeverTtl",
        "nativeDescriptorDefaultsTo64AndAccepts128Versions",
    },
    ("core", "surefire", "io.etcdhbase.core.commit.CommitStateTest"): {
        "authorizationBarrierAdvancesMonotonicallyWithoutReplacingSelectedPublication",
        "ownerEpochFencesOldOwnersAndExpiredLeaseCanBeClaimed",
    },
    ("core", "surefire", "io.etcdhbase.core.commit.SnapshotPinManagerTest"): {
        "durableFloorsProtectExistingViewsAndRejectNewOlderViews",
        "registrationRacesFloorAdvanceOnTheSameShardCas",
        "completionCasLosingToDurableRevocationCannotReportSuccess",
        'resultOnlyTransactionPinUsesExplicitShardFormatAndRejectsLegacyLabelling',
    },
    ("core", "surefire", "io.etcdhbase.core.commit.EventIndexMaterializerTest"): {
        "persistsSelectedIndexAndReplaysIdentically",
    },
    ("core", "surefire", "io.etcdhbase.core.commit.EventIndexBackfillMaterializerTest"): {
        "initialPreflightStillRejectsOwnerCompactAndCapturedUpperChanges",
    },
    ("hbase", "surefire", "io.etcdhbase.hbase.storage.HBaseMaterializationStoreTest"): {
        "requiresSystemAndDataTablesToBelongToTheSameProvisionedGroup",
    },
    ("hbase", "surefire", "io.etcdhbase.hbase.storage.HBaseCommitControlStoreTest"): {
        "authorizationBarrierTransitionIsIndependentOfEventRegistryFormat",
    },
    ("hbase", "surefire", "io.etcdhbase.hbase.codec.SystemRecordKeyCodecTest"): {
        "binaryIdentityRoundTripsForEveryRecordDomain",
    },
    ('core', 'surefire', 'io.etcdhbase.core.commit.CompactionServiceTest'): {
        'deniedAuthorizationCannotCreateACompactionRecord',
        'authorizationBarrierRaceRevalidatesAndUsesExactFullState',
        'matchesNativeZeroRepeatedFutureAndNegativeBoundariesWithoutKvCommit',
        'ownerTakeoverAndInvocationConflictCannotSelectAPreparedOperation',
        'permissionFailureIsNotHiddenByReadbackAndCancellationStopsNewSelection',
        'persistsPreviousSelectionBeforeReplacingItsControlIdentity',
        'recoversUnknownCreateControlAndOperationAcknowledgements',
        'refreshesResponseBarrierAfterConcurrentControlChange',
        'strictRecordCodecRejectsMalformedAndUnknownStages',
        'refusesLegacyControlBeforeCreatingAnOperationWithoutAnAuthorizationBarrier',
        'unknownCasBeforeWriteDoesNotBecomeSuccessFromAHigherUnrelatedCompact',
    },
    ('core', 'surefire', 'io.etcdhbase.core.commit.GcCoordinatorTest'): {
        'requiresConfirmedLogicalOperationAndBothIndependentPinFloors',
        'staleOwnerCannotObtainDeletionPermissionEvenAfterLogicalSelection',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.HBaseCommitControlStoreTest'): {
        'authorizationBarrierTransitionIsIndependentOfEventRegistryFormat',
        'physicalSummaryCannotBeDroppedRewrittenOrPublishedTogetherWithAnOwnerChange',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.codec.CommitControlMessagesTest'): {
        'physicalSummaryRoundTripsWithoutWeakeningStrictControlDecoding',
        'authorizationBarrierPresenceIsIndependentOfControlFormatAndEventRegistry',
        'auxiliaryControlFormatRoundTripsWithoutChangingLegacyBytes',
        'compactIdentitySurvivesOwnerPublicationAndAuthorizationUpdates',
        'decoderRejectsControlMessagesAboveTheByteLimit',
        'initialAndPendingPublicationStatesRoundTrip',
        'manifestRootAcceptsItsMaximumAndRejectsTheNextByte',
        'missingRequiredFieldsAndCorruptNestedValuesAreRejected',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.SystemTableBindingTest'): {
        'acceptsTheExactDurableSingleVersionSystemTable',
        'resultCapabilityIsExplicitAndDoesNotChangeLegacyValidation',
        'compactRecordsRequireExplicitDescriptorCapability',
        'gcFencingRequiresAnExplicitDurableIsolatedFamily',
        'rejectsTableFamilyProfileCategoryAndDurabilityMismatches',
        'rejectsExpiringOrMultiVersionFamilies',
        'rejectsDifferentRoutingParametersWithTheSameProfileId',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.HBaseSystemRecordStoreScanTest'): {
        'rejectsGcActivationAndWritesBeforeUsingAnOlderTable',
        'cancelledScanRetainsPhysicalOwnershipUntilHBaseSignalsCompletion',
        'validatesPhysicalRowOrderForLengthFramedIdentities',
        'rejectsBackwardPhysicalRowsEvenWhenLogicalIdentitiesAreIncreasing',
        'rejectsCompactRecordsBeforeTouchingAnUndeclaredTable',
        'rejectsAuxiliaryAccessBeforeTouchingAnOlderSystemTable',
        'rejectsLeaseBindingsWhenOnlyJ40AuxiliaryCapabilityIsPresent',
        'rejectsEventIndexWhenOnlyLeaseExpiryCapabilityIsPresent',
    },
    ('hbase', 'failsafe', 'io.etcdhbase.hbase.storage.J52HistoryCollectionIT'): {
        'nativeAdmissionPreservesPinnedHistoryWhileRawVersionEvictionIgnoresPins',
        'finiteTtlExpiresWallClockCellsAndImmediatelyHidesRevisionTimestampsInBothLayouts',
        'unfencedLatePutCanReappearAfterItsDeleteMarkerIsCompacted',
        'activeReadPinPreventsDeletionUntilReleaseInBothLayouts',
        'enumeratesEveryKeyWithBucketLocalExclusiveResumePoints',
        'boundsKeyEnumerationToOneDurableBucketInBothLayouts',
        'doesNotEndEnumerationInsideAHighChurnKey',
        'resumesAcrossSaltBucketsWithoutComparingGlobalLogicalOrder',
        'cancellationRetainsPhysicalProducerUntilLateDeleteDrains',
        'preservesPinnedBaselineTombstoneNewerWritesAndRetiredGuardsInBothLayouts',
        'rejectsPermissionFromAnotherPinRegistryBeforeDeletingData',
        'rejectsCompactControlWithoutDescriptorCapabilityAndDuringInitialization',
        'resolvesLostDeleteAcknowledgementAndReplansWhenANewerNativeWriteWins',
    },
    ('core', 'surefire', 'io.etcdhbase.core.commit.SystemRecordRetirementPermitTest'): {
        'compactTargetRemainsFixedAcrossPinLimitsAndLaterPublications',
        'permitRejectsNegativeCompactTargets',
        'derivedPermitOnlyNarrowsBoundsAndKeepsAuthorityProtectionsAndScope',
        'ordinaryCallersCannotMintRetirementPermits',
        'permitBindsProfileRegistryOperationGenerationAndBoundary',
        'permitFailsClosedForAnotherProfileScopeOrAfterItsScopeCloses',
        'permitRejectsAnUnaccountedGenerationOrNegativeBoundary',
        'tombstoneRequiresAnExactDigestAndAccountedBoundary',
    },
    ('core', 'surefire', 'io.etcdhbase.core.commit.SystemRecordPageTest'): {
        'preservesStorageOrderForLengthFramedIdentities',
        'rejectsDuplicateIdentitiesRegardlessOfStorageEncoding',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.HBaseSystemRecordDecodeTest'): {
        'rejectsOversizedCellBeforeCopyingItsValue',
        'aMalformedRetirementPayloadCannotBeReportedAsAbsent',
        'acceptsExpectedSingleCell',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.HBaseSystemRecordRetirementApiTest'): {
        'publicStoreApiCannotBypassTheClosureDecision',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.HBaseSystemRecordClosureTest'): {
        'auxiliaryPayloadUsesPreparationRevisionEvenWhenItsSequenceIsOld',
        'aPublicationMidPagePreservesOnlyTheConfirmedPrefix',
        'aPublicationBeforeTheFirstRecordCannotPublishAProgressPage',
        'aPublicationAfterReferenceScanningPreservesProofAcrossWorkerRecreation',
        'anAuthorityFailureAfterReferenceScanningCannotPublishProof',
        'orphanProofBeyondTheRowBudgetResumesAcrossWorkerRecreation',
        'retiredTargetAfterALostCheckpointCasDiscardsItsSavedProof',
        'auxiliaryDirectoryAndPageProtectTheirActualChildren',
        'auxiliaryScanIncludesTheEnvelopeOutsideTheMaximumPayload',
        'resultPageChecksOnlyItsCanonicalDirectoryAndRejectsDifferentOrMalformedPreparations',
        'malformedRecordAfterACompletedPrefixStillAbortsThePage',
        'metadataOnlyDecisionStaysOutsideThePreviousWindowAndCollectsAfterItsReferencesDrain',
        'newerManifestPagesUseRootOrPermanentInvocationBoundsWithoutBlockingOldCompletion',
        'exactRootProtectionCountsAsPendingEvenAboveNumericFloors',
        'changedRetirementOutcomeRemainsPending',
        'terminalPreparedCountersRemainAtTheNonRetireableUpperBound',
        'preparationPageReadBudgetStopsBeforeUnprocessedInvocationRoot',
        'retainsCandidateReferencedByManifestPage',
        'retainsEventReferencedByEventPage',
        'retainsResultReferencedByManifestRoot',
        'followsReferencePagesIncludingAnEmptyTombstonePage',
        'resumesFromPhysicalCursorWithoutRestartingEarlierBuckets',
        'aFullLastBucketCanStillBeExhausted',
        'preparingInvocationProtectsRecordsBeforeItsManifestIsWritten',
        'closedInvocationDoesNotRetainItsTransactionForever',
        'unselectedInvocationProtectsRecordsUntilItsClosureIsProven',
        'lookaheadRowsDoNotMakeTheRemainingPageBudgetNegative',
        'byteLimitedPageDoesNotEndCollectionBeforeTheContinuation',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.PreparationClosurePageBudgetTest'): {
        'readCountBudgetIsSharedAcrossInvocationRootsAndResetsForANewPage',
        'maximumReadByteBudgetIsSharedAcrossInvocationRoots',
    },
    ('hbase', 'failsafe', 'io.etcdhbase.hbase.storage.HBaseSystemRecordRetirementIT'): {
        'selectedPublicationStopsRetirementBeforeAnyMutation',
        'retirementAcknowledgementRequiresStrongTombstoneReadbackBeforeSuccess',
        'retirementHandlesLargeCandidateIdentityWithoutAllowingResurrection',
        'lostWindowCloseAcknowledgementIsConfirmedByTheDurableClosedBinding',
        'successorRowFenceRejectsAnAlreadyDispatchedWindowClose',
        'descriptorChangesAfterOpenRejectFenceAndRetirementWithoutMutations',
        'legacyCompactTableRejectsGcWithoutAutomaticSchemaMutation',
        'fencePreservesLegacyPayloadGetScanAndConditionalWriteLayouts',
        'lostFenceAcknowledgementAndPartialRestartNeverActivateAnIncompleteShard',
        'lateRetirementIsFencedBeforeSuccessorStartsCollection',
        'retirementReplacesTheValueAndBlocksEveryRecreationPath',
        'retirementIsIdempotentForTheSamePlanAndRejectsAChangedValue',
        'repeatedCreateCannotOverwriteAnExistingImmutableRecord',
        'absentCasCannotReplaceALiveValue',
        'staleRetirementCannotDeleteAReplacementValue',
        'bucketScanAdvancesAcrossTombstonesAndReturnsFollowingLiveRecord',
        'permitIsUnusableAfterItsScopeClosesAndForAnotherProfile',
        'staleOwnerCannotRetireOrCloseAnInvocationWindow',
        'durableRegistryDamageRejectsAnAlreadyIssuedPermit',
    },
    ('hbase', 'failsafe', 'io.etcdhbase.hbase.storage.HBaseSystemRecordClosureIT'): {
        'auxiliaryClosureReleasesOldLeaseVersionsWhileKeepingSequenceBaselines',
        'keepsAReferencedManifestAndCollectsAnUnreferencedOne',
        'corruptReferenceStopsPageWithoutRetirement',
        'manifestPagesAndRootsProtectRealCandidateEventAndResultRecords',
    },
    ('hbase', 'failsafe', 'io.etcdhbase.hbase.storage.InvocationWindowCloserIT'): {
        'floorAdvanceCannotCloseAnUndeclaredOrUnexpiredWindowAndUnhealthyClockRetainsIt',

        'retainsResolvedWindowsAtTheTerminalCounters',
        'runtimeClosureWaitsForADurableResultQueryThenKeepsTheNonReplayBinding',
        'closesAFinalizedSealedInvocationWithoutRequiringAClientReplay',
        'closesTheWindowFirstAndKeepsTheDigestsNeededToRejectAReplay',
        'anUnresolvedInvocationIsRetainedRatherThanClosed',
        'closingAWindowRetainsAResultStillReferencedByAManifest',
        'retainedWindowCanBeQueriedAboveFloorsAndItsQueryFenceRejectsAnOlderClose',
    },

    ('core', 'surefire', 'io.etcdhbase.core.commit.GcCheckpointStoreTest'): {
        'proofCursorSurvivesEncodingRefencingAndTakeoverButNotANewPlan',
        'aCompletedLowerBoundRemainsTrueWhileOtherShardsMoveToStrongerPlans',
        'rejectsNegativePendingAndInvalidCompletionReceipts',
        'pendingPrefixSurvivesTakeoverAndCleanEofDoesNotPublishCompletion',
        'completionSurvivesRestartStrongerCompactAndOwnerTakeover',
        'zeroBoundsNeedAPositiveCompletedGeneration',
        'rejectsChangedRegistryBindingAndReusedGeneration',
        'durableScanAndFenceCursorsMustBelongToTheNamedBucket',
        'initialLeaseAndTakeoverRequireTheWholeDurableFencePass',
        'wideningBoundsDuringOneCompactDoesNotResetAnUnfinishedSweep',
        'roundTripsEveryDomainAndMaximumGroupAndCursor',
        'rejectsUnknownPhaseMalformedCursorsUtf8AndTrailingBytes',
        'rejectsTopologyChangesOnResumeAndTakeover',
        'sameEpochResumesAndTakeoverPreservesProgressWhileStaleCasLoses',
        'exhaustedSweepAndNewOperationRevisitPrefixesWhileWiderBoundsWait',
        'rejectsRowValueShardMismatchInClaimAndRead',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.GcCheckpointCycleTest'): {
        'laterPublicationsCannotEnlargeTheSelectedCompactionTask',
        'completedTaskIsNotReopenedByLaterPublicationsOrAnOwnerTakeover',
        'releasedPinRequiresWorkBeyondTheOlderCompletedBounds',
        'anExistingWiderUnfinishedSweepKeepsItsAuthorizedBounds',
        'aCompletedReceiptCannotSkipAnotherGenerationOrAFutureOwner',
        'savedProofResumesAndOnlySuccessfulDrainCanPublishItsContinuation',
        'checkpointWaitsForPhysicalProducerAndCleanupBeforeMetadataCas',
        'failedProducerOrCleanupCannotPublishCheckpointProgress',
        'durableOwnerChangeDuringDrainCannotAdvanceEvenWithAnUnchangedLocalToken',
        'failedFencePageCannotAdvanceOrStartRetirement',
        'metadataLeaseRunsOnlyTheFencePhaseBeforeCollection',
        'resumedSweepUsesOnlyANarrowerDerivativeOfTheFreshAuthority',
        'aBusyBucketYieldsTheNextPageToTheNextShard',
        'nonOwnerNeverAdmitsOrTouchesStorage',
        'absentCompactWaitsWithoutCallingAuthorityOrCreatingCheckpoints',
        'regularAdmissionFailureYieldsAndRecordsGcBacklogWithoutUsingReserve',
        'authorizationFailureCannotCreateOrAdvanceACheckpoint',
        'ownerLossAfterCollectionCannotAdvanceDurableProgressAndAdmissionWaitsForProducer',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.GcCheckpointWorkerTest'): {
        'queuedCycleDoesNotStartIoAfterStop',
        'stopWaitsForPhysicalProducerAndActualCleanupAfterLogicalCompletion',
        'cancellationReachesLogicalIoButDoesNotPretendPhysicalDrain',
        'physicalAndCleanupFailuresSurviveStop',
        'executorRejectionClosesScopeAndRetriesWithoutLeakingOutstandingWork',
        'schedulerRejectionIsVisibleAndStopBeforeStartCannotResurrectWorker',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.commit.GcCheckpointCycleIT'): {
        'durableCompletionNeedsAnotherSweepAfterTheReferenceChainDrains',
        'realWorkerProtectsPinnedEventsThenRestartCollectsBothBucketsAndFencesOldCheckpoint',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.M3TableGroupRuntimeWorkerLifecycleTest'): {
        'ownerLossStopsInstalledGcAndRejectsReplacement',
        'historyMaintenanceRunsWithoutLeaseAndOwnerLossRejectsLateInstallation',
        'failedHistoryStopStillClosesWaitersSystemGcAndTailerOnOwnerLoss',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.SystemRecordGcFenceTest'): {
        'newerOwnerDominatesEveryOlderCompactGeneration',
        'rejectsCorruptDuplicateOrUnknownMaintenanceCells',
        'payloadReaderKeepsTheBaseLayoutAndRejectsInlineFences',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.CompactGatewayAuthorizationTest'): {
        'forwardedCompactResolvesTheSessionAndRechecksUserAdminBeforeBothWrites',
        'missingAndInvalidTokensCannotCreateOperationsOrAdvanceControl',
        'revokedSessionIsRejectedBeforeCreatingAnOperation',
        'ordinaryUserCannotCompactEvenWhenPhysicalCollectionIsUnavailable',
        'authenticationDisabledStillRequiresBackendAdminPermission',
        'unavailableManagementPermissionCheckCannotPersistWork',
        'authorizedManagerSelectsWithItsOwnIdentityAndChecksEveryTableTwice',
        'managementPermissionRevokedBeforeSelectionCannotAdvanceControl',
        'sessionRevokedBeforeSelectionCannotAdvanceControl',
        'cancellationRetainsUserBorrowUntilLateConnectionDrains',
        'cancellationRetainsUserBorrowUntilLatePermissionRpcDrains',
        'rpcMetadataSelectsTheRequestSessionInsteadOfTheBackgroundIdentity',
    },
    ('core', 'surefire', 'io.etcdhbase.core.commit.HistoryGcCheckpointStoreTest'): {
        'encodingDistinguishesAnEmptyBusinessKeyFromAnAbsentCursor',
        'rejectsTruncatedOversizedAndTrailingCheckpointBytes',
        'restartResumesTheExactActiveVersionPageAfterAnUnknownIntentAcknowledgement',
        'incompleteVersionsCannotAdvanceTheKeyOrPublishCompletion',
        'aNewOwnerFencesOldProgressButKeepsTheConfirmedCursor',
        'strongerFloorsWaitForTheNextSweepAndKeepThePreviousCompletionReceipt',
        'foreignBucketKeysCannotBecomeDurableWorkOrCompletion',
        'permitRestrictionCannotWidenBoundsOrEscapeItsScope',
        'aDifferentProfileOrPinRegistryCannotClaimHistoryProgress',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.HistoryGcCycleTest'): {
        'zeroRevisionPersistsCompletionWithoutEnumeratingANonemptyBucket',
        'ownerLossBeforeZeroRevisionClaimReturnsCannotPublishCompletion',
        'persistsActiveKeyIntentBeforeAnyDeletionCanStart',
        'resumesOnlyOneConfirmedVersionPageUnderTheFrozenSafeBounds',
        'unknownDeletionCannotAdvanceTheDurableVersionCursor',
        'onlyBackendEofAfterTheLastCompleteKeyPublishesTheBucketWatermark',
        'ownerLossBeforeDeleteReadbackCannotPublishProgress',
        'maintenanceAdmissionDoesNotReleaseUntilTheActualProducerDrains',
        'unavailableMaintenanceCapacityStartsNoStorageWork',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.LeaseExpiryWorkerTest'): {
        'publishesEmptyWindowsAndDoesNotDelayDueCandidates',
        'cleanupExecutorRejectionStillWaitsForPhysicalProducerDrain',
    },
    ('core', 'surefire', 'io.etcdhbase.core.commit.PhysicalCompactionSummaryTest'): {
        'encodingBindsBothTopologiesAndRejectsTruncatedForeignOrIncompleteReceipts',
        'laterOperationMustDominateEveryBoundAndRegistryAndBothTopologies',
        'equalGenerationCannotCoverAnotherOperation',
        'publishingPreservesPublicationAndLogicalStateAndSurvivesTakeoverAndLaterSelection',
        'staleOwnerAuthorizationOperationOrNamespaceCannotPublish',
        'anOperationSummaryCannotBeChangedOrRegressAfterPublication',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.PhysicalGcSummaryCycleTest'): {
        'durableReceiptsSurviveOwnerTakeoverAndAnUnfinishedRefence',
        'receiptsFromAFutureOwnerCannotBeSealed',
        'kvCompletionAloneCannotCompleteAnySystemDomain',
        'everyDomainAndBucketNeedsBothTargetBounds',
        'eofAndDefaultZeroBoundsAreNotCompletionReceipts',
        'conservativePinBoundsDoNotCompleteTheRequestedTarget',
        'defaultZeroCountersAreNotACompletedZeroRevisionSweep',
        'bothRevisionAndSequenceAndEveryBucketMustBeConfirmed',
        'mixedOperationGenerationsCannotBeCombinedIntoASummary',
        'profileRegistriesNamespaceAndTopologyCannotTransferCompletion',
        'finalReceiptCannotPublishBeforePhysicalProducersAndCleanupDrain',
        'ownerChangeDuringFinalDrainCannotPublishWithAnOldLocalToken',
        'cleanupFailureAndUnappliedControlCasCannotPublishASummary',
        'cancellationStillDrainsTheLastReceiptButCannotPublish',
        'aLostSummaryAcknowledgementIsRecoveredFromTheDurableControlValue',
        'verifiedShardsDoNotCompleteAnRpcBeforeTheSummaryIsDurable',
        'anOperationOrAuthorizationChangeDuringDrainCannotSealStaleReceipts',
        'historyAndSystemTopologiesAreAggregatedIndependently',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.PhysicalGcCompletionReaderTest'): {
        'durableOlderReceiptSurvivesANewerPendingSweepAndOwnerTakeover',
        'storageFailureAndForeignTargetCannotBecomeCompletion',
        'successorSummaryMustDominateBothBoundsAndBothTopologies',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.PhysicalGcMaintenanceCycleTest'): {
        'historyProducersAndCleanupDrainBeforeSummaryWorkStarts',
        'failedHistoryCleanupCannotStartSummaryWork',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.PhysicalCompactionWaiterTest'): {
        'waitsForDurableProgressAndGivesEachCallerAnIndependentScan',
        'cancellationDetachesTheRpcButRetainsAdmissionUntilTheRealReadDrains',
        'deadlineTerminatesEvenWhenTheReadFutureNeverResponds',
        'successWaitsForCleanupAndCleanupFailureCannotFollowASuccessResponse',
        'shutdownRejectsWaitersAndPreventsQueuedPollsFromStartingStorageWork',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.J52PhysicalCompactIT'): {
        'pinnedGoClientVerifiesCompactRangeAndWatchOnBothLayouts',
        'kvOnlyRuntimeCannotReportFullPhysicalCompletion',
        'eventProtectionKeepsPhysicalRpcWaitingAfterKvCompletionInBothLayouts',
        'resultQueryPinKeepsPhysicalRpcWaitingUntilItsPageAndAllSystemReceiptsDrainInBothLayouts',
        'zeroRevisionOnANonemptyTablePersistsCompletionWithoutBusinessScansInBothLayouts',
        'physicalRpcWaitsForAnOldPinThenConfirmsEveryEligibleVersionInBothLayouts',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.J52PhysicalCompactRecoveryIT'): {
        'standbyForwardsCompactOverMtlsAndKeepsWaitingAcrossOwnerTakeoverInBothLayouts',
        'cancelledPhysicalRpcResumesAfterOwnerProcessDeathAndLogicalOnlyRegistration',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.M5AuthenticateGatewayProcessIT'): {
        'ordinaryUserCompactViaStandbyIsDeniedWithoutPersistingWork',
        'forwardedCompactRequiresActualAdminAndRejectsRevocation',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.CompactGatewayTest'): {
        'nonOwnerForwardsOutsideTheLocalLaneAndWaitsForItsOwnReceipts',
        'emptyEncodedZeroRequestCanEnterTheRealOwnerLane',
        'realLaneRejectionReturnsAnErrorInsteadOfHanging',
        'dispatchedServiceScopeCannotSendSuccessAfterTheRpcScopeIsCancelled',
        'realLaneSuccessWaitsForServiceCleanup',
        'realLaneCleanupFailureCannotFollowAnAlreadySentSuccess',
        'logicalSelectionReturnsTheResponseRevisionAndItsServingHeader',
        'physicalWaitDoesNotHoldTheOwnerLane',
        'physicalCompactWaitsForItsOwnBoundedHistoryDeletion',
        'physicalCompactReportsFailureWhenHistoryDeletionFails',
        'physicalCompactFailsClosedWhenNoHistoryCollectorIsWired',
        'logicalCompactStillSucceedsWithoutAHistoryCollector',
        'repeatedCompactIsReportedAsCompactedRatherThanSucceeding',
        'futureCompactIsRejectedWithoutAdvancingTheBoundary',
        'missingOwnerFailsClosedWithoutAttemptingAControlWrite',
        'cancelledRequestDoesNotSendAResponse',
    },

    ("core", "surefire", "io.etcdhbase.core.commit.SealedEventCursorTest"): {
        "retainedRevisionPinIgnoresMetadataFloorButStillRejectsCompactedHistory",
        "idleTailerResumesAtCompactBoundaryWithoutDiscardingItsRetainedEvent",
        "tailerCannotSilentlySkipHistoryRequiredByAnExistingSubscription",
    },
    ("server", "surefire", "io.etcdhbase.server.commit.WatchHistoryReplayTest"): {
        "replaysInclusiveStartInRevisionAndOrdinalOrder",
        "replayToLiveHandoffDropsTheWholeBarrierSequenceWithoutGapsOrDuplicates",
        "registrationFloorRejectionAfterIndexLookupUsesCommittedCompactBoundary",
    },
    ("server", "surefire", "io.etcdhbase.server.commit.WatchGatewayTest"): {
        "cancellingStreamRemovesInstalledTailerSubscriptionBeforeBarrierReadCompletes",
        "passesInclusiveStartRevisionToTailerSoEarlierEventsDoNotConsumeWatchBudget",
    },
}

def _validate_j52(task: dict[str, object], repo: Path) -> None:
    if task.get("backend_adapters") != ["minicluster-simple", "minicluster-kerberos"] or task.get("layouts") != ["HISTORY", "NATIVE"]:
        raise ReportError("J52 storage gate must cover both real MiniCluster layouts")
    expected_scenarios = {
        "logical-selection-and-unknown-outcome", "independent-pin-floors",
        "exact-kv-version-delete-and-baseline-retention", "late-materializer-new-write-and-cancellation",
        "native-v3.5.23-compact-range-watch-oracle",
        "go-java-compact-range-watch-both-layouts",
        "forwarded-compact-real-admin-and-revocation",
        "durable-system-retirement-and-reference-closure",
        "invocation-window-close-before-result-retirement",
        "bucket-checkpoint-restart-pin-retention-and-physical-drain",
        "durable-system-domain-completion-and-drained-checkpoint",
        "durable-kv-bucket-version-progress-and-target-completion",
        "physical-rpc-old-pin-owner-lane-and-exact-delete",
        "cancelled-rpc-owner-process-death-and-logical-only-resume",
        "complete-kv-and-system-receipts-with-event-pin-blocking",
        "bounded-proof-prefix-and-canonical-result-directory",
        "mtls-compact-forwarding-owner-takeover-and-drained-identity",
        "mtls-ordinary-user-compact-denied-before-control-write",
        "result-query-page-pin-blocks-physical-completion-in-both-layouts",
        "cancelled-older-compact-does-not-overwrite-newer-operation",
        "native-capacity-admission-and-raw-pinned-version-eviction",
        "finite-ttl-wall-clock-and-revision-timestamp-expiry",
        "actual-major-compaction-active-hfiles-and-late-put-guards",
    }
    scenarios = task.get("scenarios", [])
    if (not isinstance(scenarios, list) or any(not isinstance(value, str) for value in scenarios)
            or len(scenarios) != len(set(scenarios)) or set(scenarios) != expected_scenarios):
        raise ReportError("J52 storage scenarios are incomplete")
    if task.get("maven_profiles") != [
            {"module": "hbase", "id": "m5-j52-public"},
            {"module": "server", "id": "m5-j52-public"}]:
        raise ReportError("J52 must execute its real storage integration profile")
    _validate_maven_profile(repo, "hbase", "m5-j52-public")
    _validate_maven_profile(repo, "server", "m5-j52-public")
    found = _validate_suites(task, repo, "J52", J52_REQUIRED_TESTS, {"core", "hbase", "server"})


J53_LAYOUTS = ["system-record-hbase", "CURRENT", "HISTORY", "NATIVE"]
J53_SCENARIOS = {
    "closed-window-finalized-sequence-and-owner-fences",
    "durable-progress-cas-conflict-and-retry",
    "durable-tombstone-confirmation-and-cursor-recovery",
    "excluded-recovery-and-maintenance-checkpoints",
    "lease-renewal-and-protected-view-retention",
    "operation-budget-stops-before-each-hbase-operation",
    "persisted-restore-root-and-binding-rejection",
    "protected-view-fanout-is-deduplicated-and-bounded",
    "retained-lease-state-and-retirement-tombstone",
    "same-minicluster-current-history-native-import",
    "scan-row-byte-budget-is-admitted-before-scan",
    "system-page-cas-failure-retries-exact-target-rows",
}
J53_REQUIRED_TESTS = {
    ("admin", "failsafe", "io.etcdhbase.admin.J53GenerationRebuildIT"): {
        "durableProgressCasFailurePreservesTheWinningCursorAndAllowsRetry",
        "importsRetainedClosureAcrossSaltProfilesAndPersistsVerifiedRestoreRoot",
        "refusesToPersistRestoreRootWithPageReceiptsDifferentFromDurableProgress",
        "rejectsBindingCodecAndDescriptorMismatchesBeforeProgressOrTargetWrites",
        "rejectsOversizedSourceRowWithoutAdvancingThePageOrPublishingRoot",
        "resumesAfterSecondSystemPageCasFailureWithExactRowsAndNoEarlyRoot",
        "resumesV4RootFromEveryDurableImportStage",
        "rejectsNewSystemDomainDuringV4ResumeWithoutChangingRootOrProgress",
        "resumesV5RootFromEveryDurableImportStage",
        "v6ProvesButDoesNotCopyActiveMarker",
        "v5ResumePreservesRootAndRejectsActiveOutsideHistoricalDomain",
    },
    ("admin", "surefire", "io.etcdhbase.admin.HBaseGenerationRebuildImporterTest"): {
        "descriptorDigestChangesWhenAColumnFamilyDescriptorChanges",
        "descriptorDigestDoesNotDependOnInputOrder",
        "descriptorDigestRejectsAnEmptyDescriptorSet",
        "descriptorDigestRejectsDuplicateTableNames",
    },
    ("core", "surefire", "io.etcdhbase.core.commit.SystemRecordRetirementPermitTest"): {
        "permitCanBeNarrowlyBoundToItsDirectlyDerivedPageScope",
    },
    ("core", "surefire", "io.etcdhbase.core.lease.LeaseExpiryCandidateGcPlannerTest"): {
        "absentRevokedOrReusedLeaseCanRetireOnlyTheCandidateAfterAllFences",
        "candidateVersionAheadOfAuthorityIsNotTreatedAsStale",
        "checkpointFromPreviousOwnerCanBeResumedAfterOwnershipChanges",
        "checkpointReadBarrierMustIncludeCandidateSequence",
        "matchingActiveLeaseCandidateIsNeverRetiredByIndexGc",
        "openOrUnscannedExpiryWindowAndInconsistentCurrentVersionAreRetained",
        "pendingWorkUnfinalizedStateOrFutureOwnerCheckpointRetainsCandidate",
        "referencedOrUnfinalizedProtectedViewRetainsCandidate",
        "rejectsEvidenceForAnotherLeaseOrWindow",
        "renewalMakesOldCandidateRetirableOnlyAfterProtectionAndClosureEvidence",
    },
    ("core", "surefire", "io.etcdhbase.core.maintenance.GenerationRebuildPlanTest"): {
        "canonicalizesTableOrderAndCopiesCallerLists",
        "keepsSystemRecordsInTheirOwnBindingAndRetentionContract",
        "rejectsInvalidAndDuplicateTableIdentities",
        "rejectsReusedNamesAndGenerationOrProfile",
        "requiresUniqueMappingsCoveringBothPhysicalTableSets",
    },
    ("core", "surefire", "io.etcdhbase.core.maintenance.GenerationRebuildProgressTest"): {
        "bindsProgressToThePlanAndClosedSourceCut",
        "codecRoundTripsProgressAndRejectsChangedIdentityOrBytes",
        "pageCheckpointsAdvanceInSourceOrderAndRequireExplicitStreamCompletion",
        "recordsOnlyTheOrderedImportStagesAndRetriesIdentically",
        "replayRejectsCompletedImportWithoutEveryCompletePlannedStream",
    },
    ("core", "surefire", "io.etcdhbase.core.maintenance.RestoreRootTest"): {
        "encodingBindsStorageAndSystemClosureBindingsCutAndPageReceipts",
        "keepsTheVersionedRecordAllowlistAndExcludesControlAndMaintenanceState",
        "rejectsLogicalDamageMismatchedDerivedStateAndInvalidPhysicalProofs",
        "rejectsMissingDuplicateAndUnplannedTablePairsAndIncompleteSystemEvidence",
        "rejectsTamperingWrongPlanWrongBindingFormatAndAnotherSourceCut",
    },
    ("core", "surefire", "io.etcdhbase.core.request.RequestScopeTest"): {
        "operationGateChildUsesItsOwnDeadlineCappedByTheParent",
        "scanRpcStartsAreReportedOnlyAfterAdmission",
        "storageOperationGateAdmitsBeforeStartAndOnlyCountsStartedOperations",
    },
    ("hbase", "failsafe", "io.etcdhbase.hbase.storage.HBaseLeaseExpiryCandidateGcIT"): {
        "cancelledPageRetainsParentAdmissionUntilProducerDrains",
        "candidateBeyondFinalizedSequenceIsRetained",
        "checkpointWithAnotherBucketLayoutFailsClosed",
        "closedPageRetainsParentAdmissionUntilProducerDrains",
        "completedPageReleasesParentAdmissionAfterProducerDrains",
        "exhaustingOneBucketDoesNotCompleteTheExpiryWindowForOtherBuckets",
        "openExpiryWindowRetainsAStaleCandidate",
        "operationBudgetStopsAfterLastConfirmedCandidateAndFreshBudgetResumes",
        "operationBudgetStopsBeforeRetirementAndBeforeTombstoneConfirmation",
        "protectedEventViewRetainsTheLeaseVersionThatReferencesItsCandidate",
        "protectedViewFanoutIsDeduplicatedAndBounded",
        "renewalDuringRetirementKeepsTheNewestLeaseAndExpiryCandidate",
        "restartAfterLostRetirementAcknowledgementAdvancesThroughDurableTombstone",
        "scanBudgetIsReservedBeforeScanAndExhaustionLeavesTheCursorUnchanged",
        "selectedPublicationBlocksLeaseExpiryGcBeforeScanning",
        "staleOwnerCannotAdvanceOrRetireAnExpiryCandidate",
        "unscannedEmptyPageCannotCompleteAnExpiryWindow",
    },
    ("hbase", "surefire", "io.etcdhbase.hbase.storage.SystemRecordGcFenceTest"): {
        "scannedPayloadReaderBindsRetirementTombstonesToTheirRow",
    },
}


def _validate_j53(task: dict[str, object], repo: Path) -> None:
    if (task.get("backend_adapters") != ["minicluster-simple"]
            or task.get("layouts") != J53_LAYOUTS):
        raise ReportError(
            "J53 must cover the HBase system-record layout and all three import layouts")
    scenarios = task.get("scenarios")
    if (not isinstance(scenarios, list) or any(not isinstance(value, str) for value in scenarios)
            or len(scenarios) != len(set(scenarios)) or set(scenarios) != J53_SCENARIOS):
        raise ReportError("J53 Lease GC and import scenarios are incomplete")
    expected_profiles = [
        {"module": "hbase", "id": "m5-j53-public"},
        {"module": "admin", "id": "m5-j53-public"},
    ]
    if task.get("maven_profiles") != expected_profiles:
        raise ReportError("J53 must execute both HBase GC and admin import profiles")
    for entry in expected_profiles:
        _validate_maven_profile(repo, entry["module"], entry["id"])
    found = _validate_suites(
        task, repo, "J53", J53_REQUIRED_TESTS, {"core", "hbase", "admin"})
    required_integration_suites = {
        ("hbase", "failsafe", "io.etcdhbase.hbase.storage.HBaseLeaseExpiryCandidateGcIT"),
        ("admin", "failsafe", "io.etcdhbase.admin.J53GenerationRebuildIT"),
    }
    if not required_integration_suites.issubset(found):
        raise ReportError("J53 must execute both the real Lease GC and import MiniCluster suites")

J54_SCENARIOS = {
    'immutable-pages-and-root-cas',
    'authorization-read-acl',
    'two-endpoint-go-sync-and-etcdctl-member-list',
    'durable-revocation-fence',
    'expired-member-removal',
    'fresh-manifest-directory-and-m4-upgrade-compatibility',
    'unsupported-rpc-rejection',
    'deployment-binding-registration-renewal-and-revocation',
    'dynamic-owner-forwarding-to-expanded-member',
    'alarm-persistence-and-confirmed-sources',
    'alarm-get-filtering-authorization-and-etcdctl',
    'status-owner-alarm-size-and-etcdctl',
    'status-table-group-isolation',
}
J54_REQUIRED_TESTS = {
    ('core', 'surefire', 'io.etcdhbase.core.membership.MemberDirectoryLifecycleTest'): {
        'publishesAndReadsUnsignedOrderedMembersAcrossPages',
        'publishesMemberDeltasAndRefreshesRenewedFences',
        'withdrawsRevokedMemberAndLeavesEmptyDirectoryUnavailable',
        'staleWithdrawalCannotRemoveANewerIncarnation',
        'anotherMemberMutationDoesNotAdvertiseAnUnpublishedIncarnation',
        'concurrentMemberPublicationsRetryAgainstTheNewRootWithoutLosingUpdates',
        'rejectsEmptyOrCrossDomainPublicationRequests',
        'revocationAfterPublisherValidationCannotReturnThePublishedMember',
        'strongReadsRejectRevokedAndRenewedBindingVersions',
        'expiredAndMissingDirectoriesFailClosed',
        'missingPagesAndDigestMismatchesAreReportedAsCorruption',
        'concurrentPublishersCannotOverwriteTheSameObservedRoot',
        'unknownRootCasOutcomeIsNotReportedAsSuccess',
        'revisionReadUsesOneRootGenerationAndRejectsPublicationDuringTheRead',
        'scopeTimeoutAndCloseKeepTheirBackendFailureCategories',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.MemberListGatewayTest'): {
        'returnsOneRevisionedSnapshotWithControlledClientUrlsForEitherLinearizableValue',
        'resolvesJ50IdentityAndChecksItsReadPermissionBeforeAndAfterDirectoryRead',
        'permissionDenialDoesNotReadDirectoryOrRevision',
        'invalidTokenDoesNotReadDirectoryOrCheckHBasePermissions',
        'emptyOrRevokedDirectoryFailsClosedWithoutReturningMemberUrls',
        'corruptStoredDirectoryDataMapsToDataLossWithoutReturningMembers',
        'revisionBarrierFailureIsUnavailableAndDoesNotReturnMembers',
        'unsupportedDirectoryCapabilityReturnsUnavailableWithoutReadingRevision',
    },
    ('hbase', 'failsafe', 'io.etcdhbase.hbase.storage.J54MemberDirectoryStoreIT'): {
        'rejectsStoredRootAndPageIdentityMismatchesAsCorrupt',
        'persistsImmutablePagesAndPublishesRootsWithExactCas',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.commit.J54MemberListAuthorizationIT'): {
        'memberListRejectsAnIdentityWithoutTableReadAcl',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.J54MemberDirectorySyncIT'): {
        'goClientSyncsDirectoryAndRemovesExpiredAndRevokedEndpoints',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.membership.J54MemberDirectoryRevocationIT'): {
        'durableRevocationBetweenFenceReadAndRootCasMakesStalePublicationUnreadable',
        'activeMemberRenewalRemovesAnExpiredMemberFromThePersistedDirectory',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.M3TableGroupRuntimeIT'): {
        'configuredMemberAdvertisementUpgradesJ54CapabilitiesBeforeAssembly',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.SystemTableBindingTest'): {
        'memberDirectoryCapabilityRequiresBothRecordCategoriesAndKnownFormat',
    },
    ('admin', 'surefire', 'io.etcdhbase.admin.BootstrapTableGroupCompatibilityEvaluatorTest'): {
        'legacyDescriptorsRemainReadableButNeverBecomeWriteCompatible',
        'unknownCapabilityFormatMarkersFailClosedForBothHistoryLayouts',
        'unknownCapabilityFormatsRemainUnknownWithKnownExtendedCategoriesForBothLayouts',
        'knownCapabilityFormatMarkersRequireMatchingDescriptorCapabilities',
        'supportedSystemCapabilityDeclarationsRemainCompatibleForBothHistoryLayouts',
        'missingCapabilityFormatMarkerConflictsWithDeclaredCapability',
        'manifestDeclarationsMustMatchDescriptorCategories',
    },
    ('grpc', 'surefire', 'io.etcdhbase.grpc.service.J54UnsupportedRpcMatrixTest'): {
        'unsupportedClusterMemberMutationsReturnUnimplementedWithoutResponses',
        'unsupportedMaintenanceRpcsReturnUnimplementedWithoutResponses',
        'lockAndElectionMethodsAreUnregisteredAndReturnUnimplemented',
    },
    ('grpc', 'surefire', 'io.etcdhbase.grpc.service.MaintenanceServiceTest'): {
        'getAllAlarmsRetainsHeaderAndRevalidatesAfterRead',
        'memberIdFiltersCallsToAlarmReader',
        'noSpaceAndCorruptRequestsSelectTheirTypedReaders',
        'unknownEnumValuesAreInvalidArgument',
        'alarmWritesRemainUnimplemented',
        'authorizationDenialIsProjectedBeforeReading',
        'revalidationDenialDoesNotReturnAlarmData',
        'statusUsesJ50AccessAndRevalidatesAfterReading',
        'statusAuthorizationDenialOccursBeforeReading',
        'statusRevalidationDenialDoesNotReturnStatusData',
        'protocolOnlyConstructorRemainsUnimplemented',
        'cancellationBeforeAuthorizationDrainsAndReleasesLateAccess',
        'cancellationDuringReadPreventsRevalidationAndWaitsForDrain',
        'cancellationDuringRevalidationSuppressesLateResponse',
        'cancellationAndOutboundDeliveryAreOrderedByScope',
    },
    ('core', 'surefire', 'io.etcdhbase.core.membership.DeploymentBindingTest'): {
        'requires32ByteDigestsForAllIdentityFields',
        'validatesConfiguredIdentifiersAndNonBlankPermissions',
        'copiesCollectionsAndExposesOnlyUnmodifiableViews',
        'acceptsOnlyAbsoluteHttpEndpointsWithoutCredentialsQueryOrFragment',
        'doesNotImposeUnspecifiedPermissionUrlCountOrUrlLengthCaps',
        'treatsTheExpiryInstantAsExpiredAndNotAcceptingNewOperations',
        'renewalExtendsExpiryAndPreservesIdentityAndPermissions',
        'permitsOnlyMonotoneRevocationTransitionsAndNeverRevives',
        'rejectsVersionOverflowInsteadOfWrapping',
        'redactsIdentityPermissionsUrlsAndDigestsFromToString',
    },
    ('core', 'surefire', 'io.etcdhbase.core.membership.MaintenanceAlarmReaderTest'): {
        'rejectsUnboundedOrUnclassifiedEvidence',
        'readsOnlyPresentAlarmTypesInStableOrder',
    },
    ('core', 'surefire', 'io.etcdhbase.core.membership.MaintenanceAlarmServiceTest'): {
        'keepsOneImmutableAlarmAcrossDuplicateAndDistinctEvidence',
        'resolvesAnUnknownCreateAcknowledgementByReadingThePersistedWinner',
        'leavesUnknownWhenExactReadbackFindsNoDurableAlarm',
        'preservesPermissionDenialWithoutAttemptingReadback',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.codec.DeploymentBindingKeyCodecTest'): {
        'scopesStableMemberRowsByTrustDomainGroupAndMemberId',
        'routesTheBindingIdentityThroughTheDedicatedSystemRecordType',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.codec.DeploymentBindingMessagesTest'): {
        'roundTripsEveryLifecyclePhaseWithCanonicalBoundedEncoding',
        'rejectsChecksumTamperingUnknownFieldsTruncationAndOversizedRecords',
        'enforcesTheEncodedByteBudgetWithoutAddingCollectionCapsToTheValueModel',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.codec.MaintenanceAlarmMessagesTest'): {
        'alarmTypeCodesAreStable',
        'roundTripsBoundedAlarmEvidence',
        'acceptsTheMaximumBoundedSourceAndRejectsOversizedOrUnknownRecords',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.HBaseMaintenanceAlarmStoreTest'): {
        'mapsAlarmTypesToOneCasBackedSystemRecordAndReadsTheWinner',
        'preservesPermissionDenialFromTheUnderlyingSystemRecordStore',
    },
    ('hbase', 'failsafe', 'io.etcdhbase.hbase.storage.HBaseMaintenanceAlarmStoreIT'): {
        'storesBoundedAlarmsAndRecoversAnUnknownCreateAcknowledgement',
    },
    ('hbase', 'surefire', 'io.etcdhbase.hbase.storage.MaterializationAlarmSignalsTest'): {
        'recordsNospaceOnlyForExactRemoteSpaceLimitAndPreservesWriteFailure',
        'doesNotRecordOrdinaryIoTransientBudgetOrDifferentRemoteFailures',
        'recordsCorruptWhenThePersistedRowIntegrityCheckRejectsData',
        'retiredFenceRejectionDoesNotCreateCorruptionAlarm',
        'unrelatedIllegalArgumentDoesNotCreateCorruptionAlarm',
        'alarmWriteFailureDoesNotReplaceTheOriginalQuotaFailure',
    },
    ('server', 'surefire', 'io.etcdhbase.server.membership.DeploymentBindingLifecycleTest'): {
        'registersIdempotentlyRenewsAndCompletesOnlyTheFencedRevocation',
        'refusesExpiredRenewalAndSameIncarnationReactivationButAllowsANewerIncarnation',
        'rejectsOldIncarnationWithoutChangingTheCurrentBinding',
        'competingRevocationFencesAnInFlightRenewal',
        'readsBackTheExactReplacementAfterAnUnknownCasResponse',
        'preservesSynchronousStoreValidationFailureWithoutAnUnknownOutcomeReadback',
        'doesNotRetryOrReadBackADefinitiveBackendPermissionFailure',
        'retriesAnUnknownCasOnlyAfterStrongReadConfirmsTheExpectedValueRemains',
        'authorizationFailureDoesNotReadOrWriteStorage',
        'malformedClientUrlCannotBeLoadedIntoTrustedMemberConfiguration',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.membership.DeploymentBindingLifecycleIT'): {
        'gatesByDescriptorAndRecoversTheWinningMutationAfterUnknownAcknowledgement',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.DynamicOwnerForwardingIT'): {
        'oldReplicaForwardsWriteToExpandedOwnerUsingPublishedPodIdentity',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.M5MaintenanceAlarmSourceIT'): {
        'persistsOnlyConfirmedMaterializationCorruption',
        'persistsCorruptForHistoryFenceRevisionMismatch',
        'persistsRealNoWritesQuotaAlarmAcrossRuntimeRestart',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.M5MaintenanceAlarmGetIT'): {
        'rawGrpcAndEtcdctlReadPersistedAlarmsWithoutChangingCatalogOrRevision',
        'statusAndAlarmReadsStayIsolatedBetweenTableGroups',
        'rawGrpcAuthorizationDenialDoesNotReadAlarmRecords',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.M3TableGroupRuntimeMaintenanceServiceTest'): {
        'readsExistingAlarmRecordsWithJ50AuthorizationAndAuthoritativeHeader',
        'keepsAlarmUnimplementedWhenSystemRecordCapabilityIsAbsent',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.M3MaintenanceStatusReaderTest'): {
        'projectsTheAuthoritativeHeaderLocalOwnerAlarmsAndScopedSizes',
        'olderSizeReadCompletingLaterDoesNotReplaceTheNewerStatusSample',
        'resolvesARemoteOwnerByItsDurableInstanceDigest',
        'preservesUnsignedClusterAndMemberIdsWithTheHighBitSet',
        'unavailableOwnerAlarmAndSizeDataAreProjectedWithoutInventingHealthyValues',
        'expiredOwnerIsReportedUnavailableWithoutLookingUpAStaleMember',
        'requestTimeoutIsNotConvertedIntoAnUnavailableMetricSample',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.HBaseTableGroupSizeReaderTest'): {
        'readsOnlyConfiguredPrimaryRegionsFromTheirHostingServers',
        'treatsRealEmptyTablesDifferentlyFromMissingRegionMetrics',
        'returnsUnavailableForUnassignedRegionsDuplicateMetricsAndOverflow',
        'cancellationWaitsForLocationProducerAndDoesNotStartMetrics',
        'cancellationWaitsForMetricsProducerWithoutCancellingSharedConnection',
    },
    ('server', 'failsafe', 'io.etcdhbase.server.commit.M3MaintenanceNoOwnerStatusIT'): {
        'rawGrpcAndEtcdctlProjectNoOwnerWithoutInventingRaftLeadership',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.OwnerIncarnationTest'): {
        'recoversTheStableOwnerDigestFromAValidIncarnation',
        'rejectsLegacyMalformedAndNonCanonicalOwnerInstances',
    },
    ('server', 'surefire', 'io.etcdhbase.server.commit.ApplicationBuildVersionTest'): {
        'loadsTheFilteredMavenVersionForStatusResponses',
    },
    ('server', 'surefire', 'io.etcdhbase.server.observability.RequestMetricsTest'): {
        'recordsTheLatestBoundedTableGroupSizeSampleWithItsScopeAndTime',
        'olderSampleCompletingLaterCannotReplaceNewerStatusSample',
    },
}


def _validate_j54(task: dict[str, object], repo: Path) -> None:
    if (task.get("backend_adapters") != ["minicluster-simple", "minicluster-authorized"]
            or task.get("layouts") != ["system-record-hbase"]):
        raise ReportError("J54 backend or layout coverage is incomplete")
    scenarios = task.get("scenarios")
    if (not isinstance(scenarios, list) or any(not isinstance(value, str) for value in scenarios)
            or len(scenarios) != len(J54_SCENARIOS) or set(scenarios) != J54_SCENARIOS):
        raise ReportError("J54 scenarios are incomplete")
    profiles = [{"module": "hbase", "id": "m5-j54-public"},
                {"module": "server", "id": "m5-j54-public"}]
    if task.get("maven_profiles") != profiles:
        raise ReportError("J54 must execute HBase and server integration profiles")
    for entry in profiles:
        _validate_maven_profile(repo, entry["module"], entry["id"])
    _validate_suites(
        task, repo, "J54", J54_REQUIRED_TESTS, {"core", "hbase", "grpc", "admin", "server"})


J55_LAYOUTS = ["system-record-hbase", "HISTORY", "NATIVE"]
J55_SCENARIOS = {
    "active-marker-controls-runtime-admission",
    "active-v4-runtime-selects-event-index-and-registry-formats",
    "event-index-backfill-resumes-after-reopen-on-both-layouts",
    "event-index-upgrade-fences-old-writers",
    "event-index-upgrade-resolves-unknown-and-conflicting-cas",
    "legacy-format-is-readable-but-not-writable",
    "partial-ddl-and-unknown-result-resume",
    "partial-metadata-j50-auth-control-and-provider-reopen",
    "preprovisioned-registry-auth-and-concurrent-claims",
}
J55_REQUIRED_TESTS = {
    ("core", "surefire", "io.etcdhbase.core.commit.EventIndexFormatUpgradeTest"):
        {"competingControlRowChangeCannotBeReportedAsSuccessfulUpgrade",
         "upgradeFencesExpiryWriterAndResolvesLostControlCasResponse"},
    ("admin", "failsafe", "io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryIT"):
        {"acceptedCasWithClientVisibleUnknownRecoversByStrongReadOfSameRow",
         "bootstrapRecoversWhenMiniClusterCreatesTableButClientSeesUnknownResult",
         "bootstrapResumesAfterMiniClusterHasOnlyTheFirstTable",
         "bootstrapUsesTheDedicatedDdlReferenceAndStopsAtTablesCreated",
         "claimCannotPersistTablesCreatedWithoutVerifiedTableCreation",
         "concurrentDifferentPlansCannotStealTheSameTargetKey",
         "concurrentSamePlanClaimsPersistOneOperationAndReuseIt",
         "dataIdentityCanWriteItsTargetButCannotReadWriteOrEscalateOnRegistry",
         "everyRequiredDescriptorPropertyIsCheckedWithoutChangingTheTable",
         "missingPreProvisionedTableFailsClosedWithoutCreatingIt",
         "registryWriterCannotHaveBroaderCellScopeOrTablePrivileges",
         "registryWriterMustHaveBothCellPermissions",
         "retryReturnsTheOperationIdPersistedByTheWinningClaim",
         "runtimeDataIdentityCannotCreateBootstrapTables",
         "tablesCreatedPhaseUsesExactCasAndRecoversUnknownAcknowledgement",
         "unknownCasWithDifferentPersistedOperationIdFailsClosed"},
    ("admin", "failsafe", "io.etcdhbase.admin.BootstrapTableGroupCompatibilityIT"):
        {"evaluatesPersistedEvidenceAndRejectsCellAuthorizedAdmission"},
    ("admin", "failsafe", "io.etcdhbase.admin.M3BootstrapMetadataIT"):
        {"resumesPartialMetadataAndPreservesExistingStateForBothLayouts"},
    ("hbase", "failsafe", "io.etcdhbase.hbase.storage.J44EventIndexControlStoreIT"):
        {"eventRegistryUpgradeResolvesLostAcknowledgementAfterStrongReadAndStoreReopen",
         "rejectsEventRegistryFormatDowngradeOnRealHBaseStore",
         "requiresDescriptorAndReopenedStoreForFencedControlUpgrade"},
    ("server", "failsafe", "io.etcdhbase.server.M3TableGroupRuntimeIT"):
        {"configuredMemberAdvertisementUpgradesJ54CapabilitiesBeforeAssembly",
         "activeV4RuntimeUpgradesEventIndexAndRegistryOnBothLayouts",
         "configuredRuntimeRequiresAndReadsBackActiveMarkerForBothLayouts"},
    ("server", "failsafe", "io.etcdhbase.server.commit.EventBackfillPublicationIT"):
        {"publishesAndReopensLegacyBackfillOnBothLayouts",
         "resumesBackfillCycleAfterReopeningBothLayouts",
         "rejectsMissingEventPageWithoutAdvancingBackfillOnBothLayouts"},
}


def _validate_j55(task: dict[str, object], repo: Path) -> None:
    if (task.get("backend_adapters") != ["minicluster-kerberos", "minicluster-simple"]
            or task.get("layouts") != J55_LAYOUTS):
        raise ReportError("J55 must cover both data layouts and secure/simple MiniCluster adapters")
    scenarios = task.get("scenarios")
    if (not isinstance(scenarios, list) or any(not isinstance(value, str) for value in scenarios)
            or len(scenarios) != len(set(scenarios)) or set(scenarios) != J55_SCENARIOS):
        raise ReportError("J55 bootstrap, format-upgrade, and downgrade scenarios are incomplete")
    expected_profiles = [
        {"module": "admin", "id": "m5-j55-public"},
        {"module": "hbase", "id": "m5-j55-public"},
        {"module": "server", "id": "m5-j55-public"},
    ]
    if task.get("maven_profiles") != expected_profiles:
        raise ReportError("J55 must execute admin, HBase, and runtime integration profiles")
    for entry in expected_profiles:
        _validate_maven_profile(repo, entry["module"], entry["id"])
    found = _validate_suites(task, repo, "J55", J55_REQUIRED_TESTS,
                             {"admin", "core", "hbase", "server"})
    required_integration_suites = {
        ("admin", "failsafe", "io.etcdhbase.admin.bootstrap.registry.BootstrapRegistryIT"),
        ("admin", "failsafe", "io.etcdhbase.admin.BootstrapTableGroupCompatibilityIT"),
        ("admin", "failsafe", "io.etcdhbase.admin.M3BootstrapMetadataIT"),
        ("hbase", "failsafe", "io.etcdhbase.hbase.storage.J44EventIndexControlStoreIT"),
        ("server", "failsafe", "io.etcdhbase.server.M3TableGroupRuntimeIT"),
        ("server", "failsafe", "io.etcdhbase.server.commit.EventBackfillPublicationIT"),
    }
    if not required_integration_suites.issubset(found):
        raise ReportError("J55 must run the bootstrap, compatibility, format, and backfill MiniCluster suites")

def _verify_j52_oracle(commands: list[dict[str, object]], artifact_root: Path) -> None:
    oracle = [entry for entry in commands if entry.get("name") == "native-oracle"]
    if len(oracle) != 1 or oracle[0].get("exit_code") != 0:
        raise ReportError("J52 requires a successful native oracle command")
    path = artifact_root / str(oracle[0].get("stdout"))
    if path.is_symlink() or not path.is_file():
        raise ReportError("J52 native oracle report is missing")
    try:
        events = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    except (ValueError, UnicodeError) as error:
        raise ReportError("J52 native oracle report is invalid") from error
    if any(not isinstance(event, dict) for event in events):
        raise ReportError("J52 native oracle events must be objects")
    expected = {"TestM5CompactPinnedNativeBoundaries"} | {
        f"TestM5CompactPinnedNativeBoundaries/watch/{revision}" for revision in (3, 4, 5, 0, -1)
    }
    passed = {event.get("Test") for event in events if event.get("Action") == "pass"}
    if not expected.issubset(passed) or any(event.get("Action") in {"skip", "fail"} for event in events):
        raise ReportError("J52 native oracle tests are missing, failed or skipped")


def _validate_suites(task: dict[str, object], repo: Path, task_id: str,
                     required_tests: dict[tuple[str, str, str], set[str]],
                     allowed_modules: set[str]) -> dict[tuple[str, str, str], set[str]]:

    tests = task.get("tests")
    if not isinstance(tests, list) or not tests:
        raise ReportError(f"{task_id} must register one or more non-empty test suites")
    found: dict[tuple[str, str, str], set[str]] = {}
    for entry in tests:
        if not isinstance(entry, dict) or set(entry) != TEST_KEYS:
            raise ReportError(f"{task_id} test suite has missing or unknown fields")
        module, kind, class_name, methods = (
            entry.get("module"), entry.get("kind"), entry.get("class"), entry.get("methods"))
        if (not isinstance(module, str) or module not in MODULES or module not in allowed_modules
                or not isinstance(kind, str) or kind not in TEST_KINDS
                or not isinstance(class_name, str)
                or not re.fullmatch(r"[A-Za-z0-9_.]+", class_name)
                or not isinstance(methods, list) or not methods
                or any(not isinstance(method, str) or not re.fullmatch(r"[A-Za-z_$][A-Za-z0-9_$]*", method)
                       for method in methods)
                or len(methods) != len(set(methods))):
            raise ReportError(f"{task_id} test suite has an invalid module, class, kind, or method list")
        key = (module, kind, class_name)
        if key in found:
            raise ReportError(f"duplicate registered test suite: {class_name}")
        found[key] = set(methods)
    for key, methods in required_tests.items():
        if not methods.issubset(found.get(key, set())):
            raise ReportError(f"{task_id} required test methods are missing: {key[2]}")
    for (module, _kind, class_name), methods in found.items():
        source = repo / module / "src/test/java" / Path(*class_name.split(".")).with_suffix(".java")
        if source.is_symlink() or not source.is_file():
            raise ReportError(f"registered {task_id} test source is missing or unsafe: {class_name}")
        try:
            source_text = source.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as error:
            raise ReportError(f"registered {task_id} test source cannot be read: {class_name}") from error
        absent = sorted(method for method in methods
                        if not re.search(rf"\bvoid\s+{re.escape(method)}\s*\(", source_text))
        if absent:
            raise ReportError(f"registered {task_id} methods are absent from source: {class_name}: {absent}")
    return found


def _validate_maven_profile(repo: Path, module: str, profile_id: str) -> None:
    pom = repo / module / "pom.xml"
    if pom.is_symlink() or not pom.is_file():
        raise ReportError(f"Maven profile POM is missing or unsafe: {module}")
    try:
        root = ET.parse(pom).getroot()
    except ET.ParseError as error:
        raise ReportError(f"Maven POM is malformed: {module}") from error
    namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
    profiles = root.findall("m:profiles/m:profile", namespace)
    matching = [profile for profile in profiles
                if profile.findtext("m:id", namespaces=namespace) == profile_id]
    if len(matching) != 1:
        raise ReportError(f"required Maven execution profile is absent or duplicated: {module}/{profile_id}")
    plugin = matching[0].find(
        "m:build/m:plugins/m:plugin[m:artifactId='maven-failsafe-plugin']", namespace)
    if plugin is None:
        raise ReportError(f"execution profile has no Failsafe gate: {module}/{profile_id}")
    configuration = plugin.find("m:configuration", namespace)
    if configuration is None or configuration.findtext("m:skipITs", namespaces=namespace) != "false":
        raise ReportError(f"execution profile can silently skip integration tests: {module}/{profile_id}")
    includes = {include.text for include in configuration.findall("m:includes/m:include", namespace)}
    required = {
        ("m5-j50-public", "hbase"): {"**/HBaseAuthControlIT.java"},
        ("m5-j50-public", "server"): {
            "**/M5AuthProcessIT.java", "**/M5AuthenticateGatewayProcessIT.java",
            "**/DeploymentBindingLifecycleIT.java",
        },
        ("m5-j51-public", "server"): {"**/M5AuthenticateGatewayProcessIT.java"},
        ("m5-j52-public", "server"): {
            "**/GcCheckpointCycleIT.java", "**/J52PhysicalCompactIT.java",
            "**/J52PhysicalCompactRecoveryIT.java",
            "**/M3RuntimeIT.java", "**/M5AuthenticateGatewayProcessIT.java",
        },
        ("m5-j56.2-public", "server"): {"**/M5AuthenticateGatewayProcessIT.java"},
        ("m5-j52-public", "hbase"): {
            "**/J52HistoryCollectionIT.java", "**/HBaseSystemRecordRetirementIT.java",
            "**/HBaseSystemRecordClosureIT.java", "**/InvocationWindowCloserIT.java",
        },
        ("m5-j53-public", "hbase"): {"**/HBaseLeaseExpiryCandidateGcIT.java"},
        ("m5-j53-public", "admin"): {"**/J53GenerationRebuildIT.java"},
        ("m5-j54-public", "hbase"): {"**/J54MemberDirectoryStoreIT.java",
                                      "**/HBaseMaintenanceAlarmStoreIT.java"},
        ("m5-j54-public", "server"): {"**/J54MemberListAuthorizationIT.java",
                                      "**/J54MemberDirectorySyncIT.java",
                                      "**/J54MemberDirectoryRevocationIT.java",
                                      "**/DynamicOwnerForwardingIT.java",
                                      "**/DeploymentBindingLifecycleIT.java",
                                      "**/M3TableGroupRuntimeIT.java",
                                      "**/M5MaintenanceAlarmSourceIT.java",
                                      "**/M5MaintenanceAlarmGetIT.java",
                                      "**/M3MaintenanceNoOwnerStatusIT.java"},
        ("m5-j55-public", "admin"): {
            "**/BootstrapRegistryIT.java", "**/BootstrapTableGroupCompatibilityIT.java",
            "**/M3BootstrapMetadataIT.java",
        },
        ("m5-j55-public", "hbase"): {"**/J44EventIndexControlStoreIT.java"},
        ("m5-j55-public", "server"): {
            "**/EventBackfillPublicationIT.java", "**/M3TableGroupRuntimeIT.java",
        },
        ("m5-j57-public", "admin"): {
            "**/BackupRestoreImportIT.java", "**/BackupSnapshotExportIT.java",
        },
    }.get((profile_id, module), set())
    if not required.issubset(includes):
        raise ReportError(f"execution profile does not include required IT: {module}/{profile_id}")
    if (module == "server" and profile_id in {
            "m5-j50-public", "m5-j51-public", "m5-j52-public", "m5-j56.2-public"}
            and configuration.findtext("m:reuseForks", namespaces=namespace) != "false"):
        raise ReportError(f"{profile_id[3:6].upper()} server profile must isolate Kerberos MiniKDC tests by JVM")
    if (module == "admin" and profile_id in {"m5-j55-public", "m5-j57-public"}
            and configuration.findtext("m:reuseForks", namespaces=namespace) != "false"):
        raise ReportError("admin profiles must isolate secure MiniCluster tests by JVM")
    if (module == "server" and profile_id == "m5-j52-public"
            and configuration.findtext("m:forkCount", namespaces=namespace) != "1"):
        raise ReportError("J52 server profile must use exactly one isolated JVM fork")


def _validate_all(registered: dict[str, dict[str, object]]) -> None:
    missing = sorted(KNOWN_TASKS - registered.keys())
    if missing:
        raise ReportError("M5 --all is unavailable; missing task profiles: " + ", ".join(missing))


J52_SHARD_SUITES = {
    "physical": "io.etcdhbase.server.J52PhysicalCompactIT",
    "recovery": "io.etcdhbase.server.J52PhysicalCompactRecoveryIT",
}


def j52_shard_task(task: dict[str, object], shard: str) -> dict[str, object]:
    if shard == "full":
        return task
    if task.get("task") != "J52" or not isinstance(shard, str) or shard not in {"storage", *J52_SHARD_SUITES}:
        raise ReportError("invalid J52 validation shard")
    tests = task["tests"]
    for classname in J52_SHARD_SUITES.values():
        matching = [entry for entry in tests if entry["class"] == classname]
        if len(matching) != 1 or matching[0]["module"] != "server" or matching[0]["kind"] != "failsafe":
            raise ReportError(f"J52 shard requires a registered server Failsafe suite: {classname}")
    if shard == "storage":
        selected = [entry for entry in tests if entry["class"] not in J52_SHARD_SUITES.values()]
        if not any(entry["module"] == "hbase" and entry["kind"] == "failsafe" for entry in selected):
            raise ReportError("J52 storage shard must cover the HBase module")
    else:
        selected = [entry for entry in tests if entry["class"] == J52_SHARD_SUITES[shard]]
    return {**task, "tests": selected}


def _maven_selectors(task: dict[str, object]) -> tuple[str, str]:
    if task.get("task") == "J56":
        raise ReportError("J56 is package-only and has no Maven test selectors")
    surefire: set[str] = set()
    failsafe: dict[str, set[str]] = {}
    for entry in task["tests"]:
        class_name = entry["class"].rsplit(".", 1)[-1]
        if entry["kind"] == "surefire":
            surefire.add(class_name)
        else:
            failsafe.setdefault(class_name, set()).update(entry["methods"])
    integration = [f"{name}#{'+'.join(sorted(methods))}"
                   for name, methods in sorted(failsafe.items())]
    return ",".join(sorted(surefire)), ",".join(integration)


def _git(repo: Path, *arguments: str) -> str:
    completed = subprocess.run(["git", "-C", str(repo), *arguments],
                               check=False, capture_output=True, text=True)
    if completed.returncode != 0:
        raise ReportError("could not capture source control metadata")
    return completed.stdout.rstrip("\n")


def _source_snapshot(repo: Path) -> dict[str, object]:
    head = _git(repo, "rev-parse", "HEAD")
    tree = _git(repo, "rev-parse", "HEAD^{tree}")
    parents = _git(repo, "show", "-s", "--format=%P", "HEAD").split()
    status = _git(repo, "status", "--porcelain=v1", "--untracked-files=all")
    changed: list[dict[str, str]] = []
    source_status: list[str] = []
    excluded = (".artifacts/", "target/", "/target/", "scripts/verify/__pycache__/", ".pyc")
    for line in status.splitlines():
        relative = line[3:].split(" -> ")[-1]
        if any(part in relative for part in excluded):
            continue
        source_status.append(line)
        candidate = repo / relative
        if not candidate.is_file() or candidate.is_symlink():
            continue
        changed.append({"path": relative, "sha256": hashlib.sha256(candidate.read_bytes()).hexdigest()})
    changed.sort(key=lambda value: value["path"])
    snapshot = {"head": head, "tree": tree, "parents": parents,
                "working_tree_clean": not source_status, "changed_files": changed}
    source_hash = hashlib.sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()
    snapshot["source_sha256"] = source_hash
    base = None
    remotes = set(_git(repo, "remote").splitlines())
    for remote in ("upstream", "origin"):
        if remote not in remotes:
            continue
        reference = f"refs/remotes/{remote}/main"
        result = subprocess.run(["git", "-C", str(repo), "merge-base", "HEAD", reference],
                                check=False, capture_output=True, text=True)
        if result.returncode == 0:
            base = result.stdout.strip()
            break
    snapshot["base_sha"] = base
    return snapshot


def _java_version(repo: Path) -> str:
    java_home = os.environ.get("ETCD_HBASE_JDK21_HOME")
    executable = Path(java_home) / "bin/java" if java_home else Path("java")
    result = subprocess.run([str(executable), "-version"], check=False,
                            capture_output=True, text=True)
    if result.returncode != 0:
        raise ReportError("locked Java 21 version could not be recorded")
    return (result.stderr or result.stdout).strip().splitlines()[0]


def init_run(repo: Path, task_id: str, scope: str, artifact_root: Path, shard: str = "full") -> None:
    task = j52_shard_task(_load_task(task_id, repo / "testkit/cases/m5"), shard)
    if scope != "public":
        raise ReportError("M5 run scope must be public")
    if artifact_root.is_symlink() or not artifact_root.is_dir() or any(artifact_root.iterdir()):
        raise ReportError("M5 run requires a new empty artifact directory")
    if task_id in ({"J52", "J53", "J54", "J55", "J57"} | J56_RUNTIME_PACKAGE_TASKS):
        for entry in task["tests"]:
            report = (repo / entry["module"] / "target" / f"{entry['kind']}-reports"
                      / f"TEST-{entry['class']}.xml")
            if report.is_symlink():
                raise ReportError(f"{task_id} selected report must not be a symbolic link")
            report.unlink(missing_ok=True)
    registry_path = (repo / "scripts/verify/j57-task.json" if task_id == "J57"
                     else repo / "testkit/cases/m5" / f"{task_id}.json")
    if task_id == "J56":
        run = {
            "schema": RUN_SCHEMA,
            "run_id": str(uuid.uuid4()),
            "task": task_id,
            "scope": scope,
            "status": "running",
            "started_at": _utc_now(),
            "finished_at": None,
            "source": _source_snapshot(repo),
            "execution_profile": task["execution_profile"],
            "package_contract": task["package_contract"],
            "toolchain": _java_version(repo),
            "registry_sha256": hashlib.sha256(registry_path.read_bytes()).hexdigest(),
            "test_execution": "not-run",
            "commands": [],
            "reports": [],
        }
        _write_json(artifact_root / "run.json", run)
        return
    profiles = task["maven_profiles"]
    run = {
        "schema": RUN_SCHEMA,
        "run_id": str(uuid.uuid4()),
        "task": task_id,
        "scope": scope,
        "status": "running",
        "started_at": _utc_now(),
        "finished_at": None,
        "source": _source_snapshot(repo),
        "protocol": PROTOCOL,
        "backend_adapters": task["backend_adapters"],
        "layouts": task["layouts"],
        "execution_profile": task["execution_profile"],
        "maven_profiles": profiles,
        "toolchain": _java_version(repo),
        "registry_sha256": hashlib.sha256(registry_path.read_bytes()).hexdigest(),
        "commands": [],
        "reports": [],
    }
    if task_id == "J51":
        run["unverified"] = [
            "operator inventory completeness, credential rotation and real HBase behavior",
            "target-environment clock, ACL and Lease acceptance",
            "real cross-process cache invalidation and target-environment acceptance",
        ]
    if task_id == "J52":
        if shard != "full":
            run["j52_shard"] = shard
        run["unverified"] = [
            "production-environment management authorization and deployment-specific mTLS configuration",
            "target-environment acceptance and HFile space reclamation",
        ]
    if task_id == "J53":
        run["unverified"] = [
            "source-writer fencing and closed-cut authentication",
            "full selected and not-selected closure export, binding activation, and old-generation isolation",
            "generation retirement, deletion, and recovery across every task phase",
            "long-running layout churn, target-environment acceptance, and full J53 GC completion",
        ]
    if task_id == "J54":
        run["unverified"] = [
            "real authenticated maintenance requests against secured HBase and target-environment acceptance",
            "J56 automatic advertisement and online member-directory page reclamation",
        ]
    if task_id == "J55":
        run["unverified"] = [
            "bootstrap recovery after all application JVMs stop and restart",
            "bootstrap recovery after all Pods are recreated",
            "target-environment acceptance",
        ]
    if task_id == "J56.2":
        run["unverified"] = [
            "automatic member-directory advertisement and withdrawal under the J54 contract",
            "Kubernetes probes, rolling behavior, and target-environment acceptance",
        ]
    if task_id == "J56.3":
        run["unverified"] = [
            "J56.3b forced termination and new-owner takeover from persisted decisions",
            "J56.3c complete resource release, late resource cleanup, and provider retirement",
            "Kubernetes shutdown, rolling behavior, and target-environment acceptance",
        ]
    if task_id == "J57":
        run["unverified"] = [
            "production wall-clock RPO under active writes; this gate measures lost finalized revisions at the closed cut",
            "production restore RTO, data volume, cluster topology, storage throughput, and endpoint cutover time",
            "deployment-specific ACL, HDFS permissions, fencing of every external writer, and operator failover procedure",
        ]
    _write_json(artifact_root / "run.json", run)


def record_command(run_file: Path, name: str, exit_code: int,
                   started_at: str, finished_at: str, stdout: str, stderr: str) -> None:
    run = _read_json(run_file)
    if run.get("schema") != RUN_SCHEMA or run.get("status") != "running":
        raise ReportError("M5 command cannot be attached to a non-running report")
    task_id = _legal_task(run.get("task"))
    allowed_commands = (J56_PACKAGE_COMMANDS if task_id == "J56"
                        else J57_COMMANDS if task_id == "J57"
                        else COMMANDS | {"native-oracle", "etcdctl-install", "etcdctl-version"})
    if task_id in J56_RUNTIME_PACKAGE_TASKS:
        allowed_commands |= J56_RUNTIME_PACKAGE_COMMANDS
    if name not in allowed_commands:
        raise ReportError(f"unknown M5 verification command: {name}")
    commands = run.get("commands")
    if not isinstance(commands, list) or any(item.get("name") == name for item in commands):
        raise ReportError(f"duplicate or invalid M5 command record: {name}")
    for relative in (stdout, stderr):
        if Path(relative).is_absolute() or ".." in Path(relative).parts:
            raise ReportError("M5 command log path must be relative to the artifact root")
    commands.append({"name": name, "exit_code": exit_code,
                     "started_at": started_at, "finished_at": finished_at,
                     "stdout": stdout, "stderr": stderr})
    run["commands"] = commands
    _write_json(run_file, run)


def _testcase_method_name(name: str) -> str:
    match = re.fullmatch(r"([A-Za-z_$][A-Za-z0-9_$]*)(?:\([^)]*\))?(?:\[\d+\])?", name)
    return match.group(1) if match else name


def _test_report(path: Path) -> tuple[int, int, int, int, set[str]]:
    if path.is_symlink() or not path.is_file():
        raise ReportError(f"registered Maven test report is missing: {path.name}")
    try:
        root = ET.parse(path).getroot()
    except ET.ParseError as error:
        raise ReportError(f"registered Maven test report is invalid: {path.name}") from error
    suites = [root] if root.tag == "testsuite" else (
        root.findall("testsuite") if root.tag == "testsuites" else [])
    if not suites or any(suite.tag != "testsuite" for suite in suites):
        raise ReportError(f"Maven report has no test suites: {path.name}")
    testcase_names: set[str] = set()
    tests = failures = errors = skipped = 0
    for suite in suites:
        try:
            counters = {name: int(suite.attrib[name])
                        for name in ("tests", "failures", "errors", "skipped")}
        except (KeyError, ValueError) as error:
            raise ReportError(f"Maven test counters are invalid: {path.name}") from error
        cases = suite.findall("testcase")
        actual = {name: sum(case.find(tag) is not None for case in cases)
                  for name, tag in (("failures", "failure"), ("errors", "error"),
                                    ("skipped", "skipped"))}
        if (any(value < 0 for value in counters.values()) or counters["tests"] != len(cases)
                or any(counters[name] != count for name, count in actual.items())
                or any(not case.get("name") or sum(case.find(tag) is not None
                           for tag in ("failure", "error", "skipped")) > 1 for case in cases)):
            raise ReportError(f"Maven test counters do not match testcase results: {path.name}")
        tests += counters["tests"]
        failures += counters["failures"]
        errors += counters["errors"]
        skipped += counters["skipped"]
        testcase_names.update(_testcase_method_name(case.attrib["name"]) for case in cases)
    if tests <= 0:
        raise ReportError(f"registered Maven report contains zero tests: {path.name}")
    if failures or errors or skipped:
        raise ReportError(f"registered Maven suite failed, errored, or skipped tests: {path.name}")
    return tests, failures, errors, skipped, testcase_names


def _reject_artifact_symlinks(directory: Path) -> None:
    if directory.is_symlink() or not directory.is_dir():
        raise ReportError(f"J56 package evidence directory is missing or unsafe: {directory.name}")
    for path in directory.rglob("*"):
        if path.is_symlink():
            raise ReportError(f"J56 package evidence contains a symbolic link: {path.name}")


def _validate_j56_build(run: dict[str, object], artifact_root: Path) -> dict[str, object]:
    source = run.get("source")
    if (not isinstance(source, dict) or source.get("working_tree_clean") is not True
            or source.get("changed_files") != []):
        raise ReportError("J56 package build must start from a committed, clean source tree")
    summary = _read_json(artifact_root / "reproducible/summary.json")
    if (summary.get("phase") != "J09-artifact-only" or summary.get("artifact_only") is not True
            or summary.get("test_execution") != "not-run" or summary.get("identical_jars") is not True
            or summary.get("tracked_dirty") is not False or summary.get("checkout") != source.get("head")
            or summary.get("source_tree") != source.get("tree")):
        raise ReportError("J56 artifact build is not reproducible evidence for this clean checkout")
    expected_command = ["-B", "-ntp", "-U", "-Pm0-public", "-DskipTests=true", "-DskipITs=true",
                        "-Dj03.skipWire=true", "clean", "install"]
    if summary.get("command") != expected_command:
        raise ReportError("J56 artifact-only Maven command must skip Surefire and Failsafe execution")
    expected_builds = [
        {"run": run_number, "test_execution": "not-run",
         "test_report_files": [], "test_summary_lines": 0}
        for run_number in (1, 2)
    ]
    if summary.get("builds") != expected_builds:
        raise ReportError("J56 requires two artifact-only builds with no Maven test reports or run summaries")
    jars = summary.get("jars")
    expected_modules = MODULES | {"testkit"}
    if not isinstance(jars, dict) or len(jars) != 9:
        raise ReportError("J56 reproducible build JAR inventory is incomplete")
    if any(not isinstance(path, str) or Path(path).is_absolute() or ".." in Path(path).parts
           or not path.endswith(".jar") or not isinstance(digest, str)
           or not re.fullmatch(r"[0-9a-f]{64}", digest) for path, digest in jars.items()):
        raise ReportError("J56 reproducible build contains an invalid JAR path or digest")
    module_paths = {Path(path).parts[0] for path in jars}
    if module_paths != expected_modules or sum(path.endswith("-tests.jar") for path in jars) != 1:
        raise ReportError("J56 reproducible build does not contain the locked project module JAR set")
    for run_number in (1, 2):
        build = _read_json(artifact_root / f"reproducible/run-{run_number}/summary.json")
        forbidden = {"tests", "failures", "errors", "skipped", "suites"}
        if (build.get("run") != run_number or build.get("jars") != jars
                or build.get("test_execution") != "not-run"
                or build.get("test_report_files") != []
                or type(build.get("test_summary_lines")) is not int
                or build.get("test_summary_lines") != 0
                or forbidden.intersection(build)):
            raise ReportError("J56 artifact-only run contains missing or misleading test evidence")
    runtime_manifest = _read_json(artifact_root / "runtime/runtime-dependencies.json")
    if (runtime_manifest.get("source_checkout") != summary.get("checkout")
            or runtime_manifest.get("source_tree") != summary.get("source_tree")):
        raise ReportError("J56 runtime package does not match the verified source tree")
    return summary


def _validate_j56_image(repo: Path, image: dict[str, object], command_exit: int) -> str:
    if image.get("status") == "unavailable":
        if (command_exit != 2 or image.get("image_test_passed") is not False
                or image.get("reason") not in {"docker-cli-unavailable", "default-local-docker-daemon-unavailable"}):
            raise ReportError("J56 Docker availability must remain an explicit not-run result")
        return "incomplete"
    lock = _read_json(repo / "build/dependency-lock.json").get("runtimeImage")
    if not isinstance(lock, dict):
        raise ReportError("J56 locked runtime image metadata is missing")
    if (image.get("status") != "passed" or command_exit != 0
            or image.get("scope") != "j56-package-image-contract"
            or image.get("image_test_passed") is not True
            or image.get("user") != "65532:65532" or image.get("read_only") is not True
            or image.get("network") != "none" or image.get("owned_resources_removed") is not True
            or image.get("backend_semantics_verified") is not False
            or image.get("formal_image_published") is not False
            or image.get("grpc_code") != "Unimplemented"
            or image.get("base") != lock.get("reference") or image.get("platform") != lock.get("platform")
            or image.get("exit_code") not in (0, 143)
            or type(image.get("attempts")) is not int or image.get("attempts", 0) < 1
            or not isinstance(image.get("image_id"), str)
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", image.get("image_id", ""))):
        raise ReportError("J56 runtime image evidence is missing its startup, identity, or cleanup proof")
    java = image.get("java")
    if (not isinstance(java, dict) or java.get("specification") != "21"
            or java.get("runtime") not in {lock.get("javaRelease"), str(lock.get("javaRelease")) + "-LTS"}
            or java.get("vendor") != lock.get("javaVendor")):
        raise ReportError("J56 container JVM does not match the locked Java 21 image")
    contract = image.get("security_contract")
    if not isinstance(contract, dict):
        raise ReportError("J56 container security contract is missing")
    tmpfs = contract.get("tmpfs")
    options = set(tmpfs.get("options", [])) if isinstance(tmpfs, dict) else set()
    if (contract.get("read_only_root") is not True
            or contract.get("memory_bytes") != 512 * 1024 * 1024
            or contract.get("pids_limit") != 256 or contract.get("network") != "none"
            or not isinstance(tmpfs, dict) or tmpfs.get("path") != "/tmp"
            or not {"rw", "exec", "nosuid"}.issubset(options)
            or not ({"size=64m", "size=67108864"} & options)
            or contract.get("declared_volumes") != []
            or contract.get("application_persistent_mounts") != []
            or contract.get("secret_mount") != {
                "destination": "/run/secrets/j56-test", "type": "bind",
                "read_only": True, "synthetic_fixture_only": True}
            or contract.get("probe_mount") != {
                "destination": "/verify", "type": "bind", "read_only": True}
            or image.get("tls_handshake_verified") is not False
            or image.get("kubernetes_pvc_manifest") != "not-run"):
        raise ReportError("J56 runtime image violates its read-only, resource, or no-volume contract")
    return "passed"


def _verify_j56_package(repo: Path, task: dict[str, object], run: dict[str, object],
                        artifact_root: Path) -> None:
    if (task.get("package_contract") != J56_PACKAGE_CONTRACT
            or run.get("test_execution") != "not-run"
            or run.get("reports") != [] or "test_counts" in run):
        raise ReportError("J56 package-only report contract is missing or mislabeled")
    commands = run.get("commands")
    if not isinstance(commands, list) or any(not isinstance(entry, dict) for entry in commands):
        raise ReportError("J56 package run has no command ledger")
    expected_commands = (J56_PACKAGE_COMMANDS if run.get("status") == "passed"
                         else J56_PACKAGE_COMMANDS - {"report-verify"})
    names = [entry.get("name") for entry in commands]
    if set(names) != expected_commands or len(names) != len(expected_commands):
        raise ReportError("J56 package run command ledger is incomplete or duplicated")
    image_commands = [entry for entry in commands if entry.get("name") == "runtime-image"]
    if len(image_commands) != 1:
        raise ReportError("J56 runtime image command must be recorded exactly once")
    for entry in commands:
        if entry.get("name") == "runtime-image":
            if entry.get("exit_code") not in (0, 2):
                raise ReportError("J56 runtime image command failed")
        elif entry.get("exit_code") != 0:
            raise ReportError("J56 package prerequisite command failed: " + str(entry.get("name")))

    for directory in ("reproducible", "runtime", "packaged-runtime", "runtime-image"):
        _reject_artifact_symlinks(artifact_root / directory)
    build = _validate_j56_build(run, artifact_root)
    try:
        runtime = validate_j09_runtime(artifact_root, build)
    except (ValueError, OSError, KeyError, TypeError) as error:
        raise ReportError("J56 J09 runtime package evidence is invalid") from error
    image = _read_json(artifact_root / "runtime-image/summary.json")
    image_status = _validate_j56_image(repo, image, image_commands[0]["exit_code"])
    run["package_evidence"] = {
        "schema": "etcd-hbase-m5-j56-package-evidence/v1",
        "scope": "J56.1a-package-only",
        "status": image_status,
        "test_execution": "not-run",
        "build": {"phase": build["phase"], "checkout": build["checkout"],
                  "source_tree": build["source_tree"], "artifact_only": True,
                  "identical_jars": True, "jar_count": len(build["jars"])},
        "runtime": runtime,
        "image": image,
        "j56_complete": False,
        "unverified": [
            "J56.2 startup order, readiness and authentication reachability",
            "J56.3 drain, takeover and resource-release behavior",
            "TLS handshake with deployment credentials",
            "Kubernetes Secret/PVC manifests and cluster behavior",
            "target-environment acceptance",
        ],
        "verified_at": _utc_now(),
    }


def _j56_package_input_evidence(repo: Path, package_root: Path,
                                candidate_source: dict[str, object],
                                consumer_task: str = "J56.2") -> dict[str, object]:
    if consumer_task not in J56_RUNTIME_PACKAGE_TASKS:
        raise ReportError("J56 package input is only valid for J56.2 and J56.3")
    if package_root.is_symlink() or not package_root.is_dir():
        raise ReportError(f"{consumer_task} J56 package artifact root is missing or unsafe")
    for directory in ("reproducible", "runtime", "packaged-runtime", "runtime-image"):
        _reject_artifact_symlinks(package_root / directory)
    package_run_path = package_root / "run.json"
    package_run = _read_json(package_run_path)
    package_source = package_run.get("source")
    if (package_run.get("task") != "J56" or package_run.get("scope") != "public"
            or package_run.get("status") != "passed"
            or package_run.get("test_execution") != "not-run"
            or not isinstance(package_source, dict)
            or package_source.get("working_tree_clean") is not True
            or package_source.get("changed_files") != []):
        raise ReportError(f"{consumer_task} requires a successful package-only J56 report from a clean candidate")
    head = package_source.get("head")
    tree = package_source.get("tree")
    if (not isinstance(head, str) or not re.fullmatch(r"[0-9a-f]{40}", head)
            or not isinstance(tree, str) or not re.fullmatch(r"[0-9a-f]{40}", tree)
            or head != candidate_source.get("head") or tree != candidate_source.get("tree")
            or candidate_source.get("working_tree_clean") is not True
            or candidate_source.get("changed_files") != []):
        raise ReportError(f"J56.1 package commit and tree must match the {consumer_task} candidate")
    registry_path = repo / "testkit/cases/m5/J56.json"
    registry_sha256 = hashlib.sha256(registry_path.read_bytes()).hexdigest()
    if package_run.get("registry_sha256") != registry_sha256:
        raise ReportError(f"J56.1 package report does not use the current package-only registry for {consumer_task}")
    run_id = package_run.get("run_id")
    if not isinstance(run_id, str) or not run_id:
        raise ReportError(f"J56.1 package report has no run identity for {consumer_task}")

    recorded_evidence = package_run.get("package_evidence")
    verified_run = copy.deepcopy(package_run)
    _verify_j56_package(repo, _load_task("J56", repo / "testkit/cases/m5"),
                        verified_run, package_root)
    verified_evidence = verified_run.get("package_evidence")
    if not isinstance(recorded_evidence, dict) or not isinstance(verified_evidence, dict):
        raise ReportError(f"J56.1 package report has no validated package evidence for {consumer_task}")
    if (set(recorded_evidence) != set(verified_evidence)
            or any(recorded_evidence.get(key) != value for key, value in verified_evidence.items()
                   if key != "verified_at")):
        raise ReportError(f"J56.1 package report contradicts its downloaded artifacts for {consumer_task}")

    runtime_manifest_path = package_root / "runtime/runtime-dependencies.json"
    runtime_manifest = _read_json(runtime_manifest_path)
    if (runtime_manifest.get("source_checkout") != head
            or runtime_manifest.get("source_tree") != tree):
        raise ReportError(f"J56.1 runtime manifest does not match the {consumer_task} candidate")
    project_modules = runtime_manifest.get("project_modules")
    if (not isinstance(project_modules, list)
            or set(project_modules) != MODULES or len(project_modules) != len(MODULES)):
        raise ReportError(f"J56.1 runtime project module inventory is incomplete for {consumer_task}")

    return {
        "schema": (J56_2_PACKAGE_INPUT_SCHEMA if consumer_task == "J56.2"
                   else J56_3_PACKAGE_INPUT_SCHEMA),
        "task": "J56",
        "run_id": run_id,
        "source_head": head,
        "source_tree": tree,
        "registry_sha256": registry_sha256,
        "package_run_sha256": hashlib.sha256(package_run_path.read_bytes()).hexdigest(),
        "runtime_manifest_sha256": hashlib.sha256(runtime_manifest_path.read_bytes()).hexdigest(),
        "runtime_directory": "runtime",
        "project_modules": sorted(project_modules),
        "verified_at": _utc_now(),
    }


def bind_j56_package(repo: Path, task_id: str, artifact_root: Path,
                     package_root: Path) -> None:
    if task_id not in J56_RUNTIME_PACKAGE_TASKS:
        raise ReportError("J56 package source binding is only valid for J56.2 and J56.3")
    run_file = artifact_root / "run.json"
    run = _read_json(run_file)
    if (run.get("schema") != RUN_SCHEMA or run.get("task") != task_id
            or run.get("scope") != "public" or run.get("status") != "running"):
        raise ReportError(f"J56 package source cannot bind to a non-running {task_id} report")
    candidate_source = run.get("source")
    if not isinstance(candidate_source, dict):
        raise ReportError(f"{task_id} report has no source snapshot")
    run["package_input"] = _j56_package_input_evidence(
        repo, package_root, candidate_source, task_id)
    _write_json(run_file, run)


def _verify_j56_package_input(repo: Path, run: dict[str, object],
                              package_root: Path | None, consumer_task: str) -> None:
    if package_root is None:
        raise ReportError(f"{consumer_task} report verification requires the downloaded J56 package root")
    source = run.get("source")
    if not isinstance(source, dict):
        raise ReportError(f"{consumer_task} report has no source snapshot")
    expected = _j56_package_input_evidence(repo, package_root, source, consumer_task)
    recorded = run.get("package_input")
    if not isinstance(recorded, dict) or set(recorded) != set(expected):
        raise ReportError(f"{consumer_task} report is missing its J56 package source binding")
    if any(recorded.get(key) != value for key, value in expected.items() if key != "verified_at"):
        raise ReportError(f"{consumer_task} package source binding differs from the downloaded artifact")


def _verify_j56_2_package_input(repo: Path, run: dict[str, object],
                                package_root: Path | None) -> None:
    _verify_j56_package_input(repo, run, package_root, "J56.2")


def _verify_j57_measurements(repo: Path, run: dict[str, object],
                            artifact_root: Path) -> list[dict[str, object]]:
    source = run.get("source")
    if not isinstance(source, dict):
        raise ReportError("J57 candidate source binding is missing")
    current_source = _source_snapshot(repo)
    if current_source != source:
        raise ReportError("J57 source changed after the measured candidate started")
    if source.get("working_tree_clean") is not True and not source.get("changed_files"):
        raise ReportError("J57 source snapshot has an inconsistent dirty-tree binding")
    measurement_directory = artifact_root / "measurements"
    if measurement_directory.is_symlink() or not measurement_directory.is_dir():
        raise ReportError("J57 measured RPO/RTO directory is missing or unsafe")
    expected = {
        "separate_history_table.json": "SEPARATE_HISTORY_TABLE",
        "native_cell_versions.json": "NATIVE_CELL_VERSIONS",
    }
    entries = list(measurement_directory.iterdir())
    if {entry.name for entry in entries} != set(expected) or any(
            entry.is_symlink() or not entry.is_file() for entry in entries):
        raise ReportError("J57 must produce exactly one safe measurement for each history layout")
    duration_fields = (
        "cut_establishment_nanos", "snapshot_export_nanos",
        "connection_failure_injection_nanos", "same_operation_resume_to_verified_nanos",
        "read_only_verify_nanos", "connection_failure_to_owner_takeover_nanos",
        "lost_ack_to_owner_takeover_nanos",
    )
    records: list[dict[str, object]] = []
    for filename, layout in expected.items():
        path = measurement_directory / filename
        measurement = _read_json(path)
        required_keys = {
            "schema", "candidate_head", "candidate_tree", "history_layout",
            "backup_operation_id", "source_cut_sequence", "source_finalized_revision",
            "restored_finalized_revision", "rpo_lost_finalized_revisions",
            "wall_clock_rpo_measured", *duration_fields,
        }
        if set(measurement) != required_keys:
            raise ReportError(f"J57 measurement fields are incomplete or unknown: {filename}")
        if (measurement.get("schema") != "etcd-hbase-j57-measurement/v2"
                or measurement.get("candidate_head") != source.get("head")
                or measurement.get("candidate_tree") != source.get("tree")
                or measurement.get("history_layout") != layout
                or measurement.get("wall_clock_rpo_measured") is not False):
            raise ReportError(f"J57 measurement is not bound to this candidate and layout: {filename}")
        for key in ("source_cut_sequence", "source_finalized_revision",
                    "restored_finalized_revision", "rpo_lost_finalized_revisions", *duration_fields):
            if type(measurement.get(key)) is not int:
                raise ReportError(f"J57 measurement is not an integer: {key}")
        if (measurement["source_cut_sequence"] <= 0
                or measurement["source_finalized_revision"] <= 0
                or measurement["restored_finalized_revision"] != measurement["source_finalized_revision"]
                or measurement["rpo_lost_finalized_revisions"] != 0
                or any(measurement[key] <= 0 for key in duration_fields)):
            raise ReportError(f"J57 measured cut RPO or phase duration is invalid: {filename}")
        records.append({
            "history_layout": layout,
            "source_cut_sequence": measurement["source_cut_sequence"],
            "source_finalized_revision": measurement["source_finalized_revision"],
            "restored_finalized_revision": measurement["restored_finalized_revision"],
            "rpo_lost_finalized_revisions": measurement["rpo_lost_finalized_revisions"],
            "wall_clock_rpo_measured": False,
            **{key: measurement[key] for key in duration_fields},
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        })
    return records


def verify_reports(repo: Path, task_id: str, artifact_root: Path,
                   package_root: Path | None = None) -> None:
    task = _load_task(task_id, repo / "testkit/cases/m5")
    run_file = artifact_root / "run.json"
    run = _read_json(run_file)
    if (run.get("schema") != RUN_SCHEMA or run.get("task") != task_id
            or run.get("scope") != "public" or run.get("status") != "running"):
        raise ReportError("M5 evidence does not match a running task report")
    if task_id == "J56":
        _verify_j56_package(repo, task, run, artifact_root)
        _write_json(run_file, run)
        return
    if task_id in J56_RUNTIME_PACKAGE_TASKS:
        _verify_j56_package_input(repo, run, package_root, task_id)
    commands = run.get("commands")
    if not isinstance(commands, list):
        raise ReportError("M5 run has no verification command records")
    maven_command_name = "maven-verify"
    maven_commands = [entry for entry in commands if entry.get("name") == maven_command_name]
    if len(maven_commands) != 1 or maven_commands[0].get("exit_code") != 0:
        raise ReportError("M5 test reports cannot be accepted without a successful Maven command")
    if task_id == "J57":
        run["rpo_rto_measurements"] = _verify_j57_measurements(repo, run, artifact_root)
    shard = run.get("j52_shard", "full")
    task = j52_shard_task(task, shard)
    if task_id == "J52" and shard in {"full", "storage"}:
        _verify_j52_oracle(commands, artifact_root)
    reports_root = artifact_root / "reports"
    if reports_root.exists():
        raise ReportError("M5 reports directory already exists; refusing to reuse old report files")
    records = []
    for entry in task["tests"]:
        module = entry["module"]
        kind = entry["kind"]
        class_name = entry["class"]
        source = repo / module / "target" / f"{kind}-reports" / f"TEST-{class_name}.xml"
        tests, failures, errors, skipped, names = _test_report(source)
        required_methods = set(entry["methods"])
        if not required_methods.issubset(names):
            missing = sorted(required_methods - names)
            raise ReportError(f"registered Maven test methods did not run: {class_name}: {missing}")
        destination = reports_root / module / kind / source.name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        records.append({
            "module": module,
            "kind": kind,
            "class": class_name,
            "tests": tests,
            "failures": failures,
            "errors": errors,
            "skipped": skipped,
            "required_methods": sorted(required_methods),
            "sha256": hashlib.sha256(destination.read_bytes()).hexdigest(),
        })
    run["reports"] = records
    run["test_counts"] = {
        "suites": len(records),
        "tests": sum(record["tests"] for record in records),
        "failures": sum(record["failures"] for record in records),
        "errors": sum(record["errors"] for record in records),
        "skipped": sum(record["skipped"] for record in records),
    }
    run["reports_verified_at"] = _utc_now()
    _write_json(run_file, run)


def finalize_run(run_file: Path, exit_code: int) -> None:
    run = _read_json(run_file)
    commands = run.get("commands")
    if not isinstance(commands, list):
        raise ReportError("M5 run command ledger is invalid")
    task_id = _legal_task(run.get("task"))
    present = {entry.get("name") for entry in commands}
    failed = [entry.get("name") for entry in commands if entry.get("exit_code") != 0]
    if task_id == "J56":
        missing = sorted(J56_PACKAGE_COMMANDS - present)
        names = [entry.get("name") for entry in commands]
        duplicates = len(names) != len(set(names))
        evidence = run.get("package_evidence")
        evidence_status = evidence.get("status") if isinstance(evidence, dict) else None
        image = evidence.get("image") if isinstance(evidence, dict) else None
        image_unavailable = isinstance(image, dict) and image.get("status") == "unavailable"
        unavailable = ["runtime-image"] if (image_unavailable and "runtime-image" in failed) else []
        failed = [name for name in failed if name not in unavailable]
        succeeded = (
            exit_code == 0 and not failed and not missing and not duplicates
            and evidence_status == "passed" and run.get("test_execution") == "not-run"
            and not run.get("reports") and "test_counts" not in run
        )
        incomplete = (
            exit_code == 2 and not failed and not missing and not duplicates
            and unavailable == ["runtime-image"] and evidence_status == "incomplete"
            and run.get("test_execution") == "not-run" and not run.get("reports")
            and "test_counts" not in run
        )
        run["status"] = "passed" if succeeded else "incomplete" if incomplete else "failed"
        run["process_exit_code"] = exit_code
        run["missing_commands"] = missing
        run["failed_commands"] = failed
        run["unavailable_commands"] = unavailable
        run["finished_at"] = _utc_now()
        _write_json(run_file, run)
        if exit_code == 0 and not succeeded:
            raise ReportError("J56 package run cannot pass with missing or misleading evidence")
        return
    shard = run.get("j52_shard", "full")
    if shard != "full" and (task_id != "J52" or not isinstance(shard, str)
                            or shard not in {"storage", *J52_SHARD_SUITES}):
        raise ReportError("invalid J52 run shard")
    requires_native_oracle = task_id == "J52" and shard in {"full", "storage"}
    required_commands = (J57_COMMANDS if task_id == "J57" else
                         COMMANDS | ({"native-oracle"} if requires_native_oracle else set()))
    if run.get("task") == "J54":
        required_commands |= {"etcdctl-install", "etcdctl-version"}
    if task_id in J56_RUNTIME_PACKAGE_TASKS:
        required_commands |= J56_RUNTIME_PACKAGE_COMMANDS
    missing = sorted(required_commands - present)
    counts = run.get("test_counts")
    report_counts_valid = (
        isinstance(counts, dict)
        and all(type(counts.get(name)) is int
                for name in ("suites", "tests", "failures", "errors", "skipped"))
        and counts.get("suites", 0) > 0
        and counts.get("tests", 0) > 0
        and counts.get("failures", 0) == 0
        and counts.get("errors", 0) == 0
        and counts.get("skipped", 0) == 0
    )
    succeeded = (
        exit_code == 0 and not failed and not missing and bool(run.get("reports"))
        and report_counts_valid
        and (task_id not in J56_RUNTIME_PACKAGE_TASKS
             or isinstance(run.get("package_input"), dict))
    )
    success_status = "passed" if shard == "full" else "shard-passed"
    run["status"] = success_status if succeeded else "failed"
    run["process_exit_code"] = exit_code
    run["missing_commands"] = missing
    run["failed_commands"] = failed
    run["finished_at"] = _utc_now()
    _write_json(run_file, run)
    if exit_code == 0 and not succeeded:
        raise ReportError("M5 run cannot pass with a missing command or test report")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--validate-registry", action="store_true")
    group.add_argument("--validate-task")
    group.add_argument("--validate-all", action="store_true")
    group.add_argument("--maven-selectors")
    group.add_argument("--init-run", action="store_true")
    group.add_argument("--record-command", action="store_true")
    group.add_argument("--bind-j56-package", action="store_true")
    group.add_argument("--verify-reports", action="store_true")
    group.add_argument("--finalize-run", action="store_true")
    parser.add_argument("--task")
    parser.add_argument("--scope")
    parser.add_argument("--artifact-root", type=Path)
    parser.add_argument("--package-root", type=Path)
    parser.add_argument("--j52-shard", choices=("full", "storage", *J52_SHARD_SUITES), default="full")
    parser.add_argument("--run-file", type=Path)
    parser.add_argument("--name")
    parser.add_argument("--exit-code", type=int)
    parser.add_argument("--started-at")
    parser.add_argument("--finished-at")
    parser.add_argument("--stdout")
    parser.add_argument("--stderr")
    arguments = parser.parse_args()

    try:
        if arguments.validate_registry:
            registered = _validate_registry()
            print(f"M5 registry valid: {len(registered)} executable task(s)")
        elif arguments.validate_task:
            task_id = _legal_task(arguments.validate_task)
            _load_task(task_id, REGISTRY)
            print(f"M5 task profile valid: {task_id}")
        elif arguments.validate_all:
            registered = _validate_registry()
            _validate_all(registered)
            print("All M5 task profiles are registered")
        elif arguments.maven_selectors:
            task = _load_task(_legal_task(arguments.maven_selectors), REGISTRY)
            surefire, failsafe = _maven_selectors(j52_shard_task(task, arguments.j52_shard))
            print(f"{surefire}\t{failsafe}")
        elif arguments.init_run:
            if not arguments.task or not arguments.scope or not arguments.artifact_root:
                raise ReportError("--init-run needs --task, --scope, and --artifact-root")
            init_run(REPO, _legal_task(arguments.task), arguments.scope,
                     arguments.artifact_root.resolve(), arguments.j52_shard)
        elif arguments.record_command:
            required = (arguments.run_file, arguments.name, arguments.exit_code,
                        arguments.started_at, arguments.finished_at, arguments.stdout,
                        arguments.stderr)
            if any(value is None for value in required):
                raise ReportError("--record-command is missing required metadata")
            record_command(arguments.run_file, arguments.name, arguments.exit_code,
                           arguments.started_at, arguments.finished_at,
                           arguments.stdout, arguments.stderr)
        elif arguments.bind_j56_package:
            if not arguments.task or not arguments.artifact_root or not arguments.package_root:
                raise ReportError("--bind-j56-package needs --task, --artifact-root, and --package-root")
            bind_j56_package(REPO, _legal_task(arguments.task),
                             arguments.artifact_root, arguments.package_root)
        elif arguments.verify_reports:
            if not arguments.task or not arguments.artifact_root:
                raise ReportError("--verify-reports needs --task and --artifact-root")
            verify_reports(REPO, _legal_task(arguments.task), arguments.artifact_root.resolve(),
                           arguments.package_root)
        elif arguments.finalize_run:
            if arguments.run_file is None or arguments.exit_code is None:
                raise ReportError("--finalize-run needs --run-file and --exit-code")
            finalize_run(arguments.run_file, arguments.exit_code)
        return 0
    except ReportError as error:
        print(f"M5 evidence error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
