"""Require real J04 secure HBase scenarios, including both cluster-ID paths."""
from evidence import java_reports

SECURE_SUITE = "io.etcdhbase.hbase.probe.SecureHBaseAuthenticationIT"
REQUIRED_CASES = {
    "kerberosPasswordPerformsRealOperationsAndRejectsWrongCredentialsAndInsufficientPermissions",
    "adminPermissionChecksUseTheAuthenticatedUserAndObserveRevocation",
    "revokedPermissionDeniesLiveBackendReadsAndFreshAuthentication",
    "keytabAndTicketCacheIdentitiesPerformRealOperations",
    "serverIssuedDelegationTokenPerformsRealOperationsAndTamperingIsRejected",
    "discoveredClusterIdSupportsServerIssuedDelegationToken",
    "secureServerRejectsASimpleClientWithoutFallback",
    "customPasswordDigestExtensionPerformsRealOperationsAndRejectsBadCredentials",
    "discoveredClusterIdSupportsCustomPasswordDigestExtension",
    "accountPasswordDigestCannotImpersonateAStandardDelegationToken",
    "missingClusterIdZnodeFailsClosedBeforeBackendAuthentication",
}


def validate_secure_report(root):
    java_reports(root, {SECURE_SUITE}, modules=("hbase",),
                 required_cases={SECURE_SUITE: REQUIRED_CASES},
                 report_kinds=("failsafe-reports",))
