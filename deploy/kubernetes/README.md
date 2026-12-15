# etcd-hbase Kubernetes Chart

This chart renders a Deployment, separate auth and data ClusterIP Services, a PodDisruptionBudget, and a NetworkPolicy. It requires Kubernetes 1.21 or later for the `policy/v1` PodDisruptionBudget API. It intentionally has no `values.yaml`: the schema requires environment-specific inputs instead of shipping guessed ports, probes, identities, resource limits, or network peers.

## Inputs

All root values in `values.schema.json` are required.

**Table 1**

*Required Chart Values*

| Values | Required contract |
|---|---|
| `replicaCount` | Desired Deployment replicas; choose alongside the PDB and rollout budget. |
| `image.reference`, `image.pullPolicy` | The actual J56.1 runtime image and pull policy. |
| `runtime.command`, `runtime.args` | The command line supported by that image. |
| `runtime.configMapName`, `runtime.configMapKey`, `runtime.configMountPath` | An existing ConfigMap and the file path expected by the runtime. The chart does not create the ConfigMap. Changing its data in place does not trigger a rollout; restart the Deployment after changing it. |
| `runtimeValidation.listenerPort`, `runtimeValidation.internalTransferPort` | Must equal `listener.port` and `networkPolicy.internalTransferPort` respectively; Helm checks both equalities. |
| `runtimeValidation.shutdownTimeoutMs` | Must match the J56.3 runtime configuration (1,000–600,000 ms). Helm rejects an `applicationCloseBudgetSeconds` shorter than this shared runtime shutdown deadline; the chart cannot inspect the external ConfigMap. |
| `runtimeValidation.advertisedAddress`, `runtimeValidation.tlsServerName` | Values to compare with the runtime configuration and certificate SANs during deployment review. The chart cannot inspect the external ConfigMap or certificate contents. |
| `runtimeValidation.tlsSecretName`, `tlsCertificateKey`, `tlsPrivateKeyKey` | Must identify a key pair mounted by one entry in `secretVolumes`; Helm checks the name and key references. The Secret itself must already exist. |
| `listener.port` | The runtime gRPC listener port. The chart declares it as the `grpc` container port and requires it to differ from the internal transfer port. |
| `service.auth.port`, `service.data.port` | The Service-facing ports. Both Services target the same `grpc` container port; they provide separate routing names, not separate sockets or authorization. |
| `service.auth.publishNotReadyAddresses` | Explicitly controls whether the auth Service publishes Pod addresses before readiness. When `true`, the Service may route to Pods whose startup probe has not passed; it does not prove that authentication is available. When `false`, the Service follows overall Pod readiness, which may be held closed during data recovery. Choose only with the runtime's startup/data-readiness behavior and client retries understood. |
| `probes.startup`, `probes.readiness`, `probes.liveness` | Explicit Kubernetes probe handlers and thresholds. Startup and liveness `successThreshold` must be `1`. A named probe port must match a declared container port (`grpc` or `internal-mtls`); numeric ports are also accepted. Native gRPC probes require Kubernetes 1.27 or later; older clusters can use exec, HTTP, or TCP probes. |
| `resources.requests`, `resources.limits` | CPU, memory, and ephemeral-storage requests and limits. |
| `security.runAsUser`, `runAsGroup`, `fsGroup` | Non-root runtime IDs. The pod also disables service-account token mounting; the container drops capabilities and uses a read-only root filesystem. |
| `scratch.mountPath`, `sizeLimit`, `medium` | Bounded, disposable `emptyDir` storage for runtime scratch files. |
| `secretVolumes` | Existing Secrets mounted read-only. One entry must map the configured TLS certificate and private-key keys. |
| `termination.gracePeriodSeconds`, `loadBalancerRemovalWindowSeconds`, `applicationCloseBudgetSeconds`, `preStop` | Kubernetes runs `preStop` before sending SIGTERM; use a bounded action for the Service/load-balancer endpoint-removal window. The J56.3 runtime owns member withdrawal, request drain, and cleanup after SIGTERM. Helm checks that the application budget covers `runtimeValidation.shutdownTimeoutMs` and that the removal window plus application budget is strictly less than the grace period. It cannot inspect the external runtime config or prove the hook's duration. |
| `rollout.maxSurge`, `rollout.maxUnavailable` | Rolling-update values. They cannot both be zero. |
| `pdb.minAvailable` or `pdb.maxUnavailable` | Set exactly one disruption budget. The PDB governs voluntary disruptions; it does not replace Deployment rollout settings. |
| `networkPolicy.clientSources` | Peers allowed to reach the gRPC listener. |
| `networkPolicy.internalTransferPort`, `internalTransferSources` | Distinct, non-privileged internal-transfer port and peers allowed to reach it. The policy restricts reachability; the runtime must enforce mTLS. |
| `networkPolicy.egress` | Explicit destination peers and ports for every required egress path, including DNS if the runtime needs it. No broad egress rule is added by the chart. |

The NetworkPolicy only has an effect when the cluster network plugin enforces NetworkPolicy. Validate that the selected CNI implements the rules before relying on them as an isolation boundary.

## Runtime and Acceptance Boundary

The chart does not create Secrets or ConfigMaps, choose application-specific command arguments or probe semantics, establish TLS SANs, or implement readiness withdrawal and graceful close. On SIGTERM, the J56.3 `RuntimeServer` enters DRAINING, withdraws member advertisements, waits for a bounded propagation interval within its shared `shutdownTimeoutMs` deadline, then stops admission and drains resources. The deployment values must match that runtime contract. The auth Service's `publishNotReadyAddresses` behavior, including startup and termination routing, must be verified in J56.4b; the setting alone is not evidence that an endpoint can serve Authenticate.

This is the J56.4a template slice. It does not include an HPA: metric choice and long-lived gRPC stream distribution require J56.4b evidence. Pod deletion, full-cluster rebuild, rolling-update, scale-down, TLS/advertised-address, and Go client reconnect behavior remain unverified until the temporary Kubernetes validation runs with J56.1–J56.3 and the J54 member-directory contract.

## J21.3 Dynamic Owner Identity

Set `runtimeValidation.ownerIdentityMode: dynamic` and enable `ownerIdentity` only when an administrator-managed CSI identity provider is installed. The provider must supply a separate certificate, private key, CA file, and signed assertion for each Pod. It must verify the Pod UID and Pod IP from Kubernetes-controlled mount context before issuing the assertion. Keep the Ed25519 issuer private key outside the workload and CSI mount; mount only its public key through the separate issuer ConfigMap.

```yaml
runtimeValidation:
  ownerIdentityMode: dynamic
ownerIdentity:
  enabled: true
  mountPath: /var/run/owner-identity
  csi:
    driver: identity.example.net
    volumeAttributes:
      profile: etcd-hbase-owner
  issuer:
    configMapName: owner-identity-issuer
    publicKeyKey: issuer.pub
    mountPath: /var/run/owner-issuer
```

Configure the runtime ConfigMap to use `bind_host=0.0.0.0`, `certificate_file=/var/run/owner-identity/tls.crt`, `private_key_file=/var/run/owner-identity/tls.key`, `trusted_ca_file=/var/run/owner-identity/ca.crt`, `identity.assertion_directory=/var/run/owner-identity/assertions`, `identity.issuer_public_key_file=/var/run/owner-issuer/issuer.pub`, and the Pod environment names `POD_UID` and `POD_IP`. Set `owner_forwarding.port` to the port in the signed Pod endpoint and to `runtimeValidation.internalTransferPort`; the runtime rejects a mismatch. The dynamic listener accepts the wildcard bind while all advertised routes remain signed Pod IP literals. The chart injects `POD_UID` and `POD_IP` from the Downward API. `owner_forwarding.peers` must be empty and every `member_advertisements` item must set `identity_from_assertion: true` without a self-reported member ID, incarnation, or instance ID.

Each signed assertion binds the trust domain, table group, member ID, incarnation, instance digest, unique TLS SAN, Pod UID, Pod IP endpoint, certificate fingerprint, and validity interval. The endpoint is a Pod IP literal, never a Service address. The leaf certificate must have exactly one DNS SAN. The runtime validates the issuer signature, Pod UID/IP, certificate SAN/fingerprint and validity before publishing the binding; it caps binding renewals at assertion expiry and fails closed when the binding or directory fence expires. The provider must arrange replacement or Pod restart before expiry. Identity material is read at startup, so certificate/assertion rotation requires a controlled Pod restart. Do not substitute a shared TLS Secret, shared Service endpoint, or Pod-supplied claim for this contract.

The chart only wires the CSI volume and issuer public key. It does not install or assert availability of a CSI issuer, certify a target cluster, or establish real-environment acceptance. A missing driver, key, assertion, Pod UID, or Pod IP prevents runtime startup or owner resolution.

## Rendering

Supply a complete environment-specific values file and render with Helm 3:

```sh
helm lint deploy/kubernetes --values /path/to/environment-values.yaml
helm template etcd-hbase deploy/kubernetes --values /path/to/environment-values.yaml
```

For an offline chart contract check, run:

```sh
python3 scripts/verify/j56_kubernetes_chart.py
```

The runner uses the non-deployable fixture under `scripts/verify/fixtures/`, renders for Kubernetes 1.21, and checks the resource shape plus accepted and rejected chart values. It invokes Helm only and does not contact a Kubernetes API; its result covers the template slice and does not satisfy J56.4b's temporary-cluster acceptance.

The `J56 Kubernetes chart preflight` GitHub workflow runs this same offline check. It is not the J56.4b cluster-acceptance gate.

## Temporary-Cluster Lifecycle Check

`scripts/verify/j56_kubernetes_cluster.py` adds the J56.4b behavior check. By default it runs only the offline chart and values preflight. The cluster changes require `--apply`, an explicit kube context, and a pre-created namespace labeled `etcd-hbase.dev/j56-temporary=true`. It refuses an existing Helm release or matching chart resources. It does not create namespaces, ConfigMaps, or Secrets, and it leaves the installed release in place for inspection.

Run it from a clean checkout with network access to both Services and permission to manage resources only in the temporary namespace. Supply the already-provisioned ConfigMap, TLS Secret, and other referenced Secrets through the values file. The Go client checks Authenticate over the auth Service, confirms the data Service rejects an invalid token, then uses the issued token over TLS for Range, Watch, and MemberList. It refreshes the token before each disruptive lifecycle step. During full Pod rebuild, after old Pods have disappeared and auth endpoints refer to new Pods, a fresh TLS client must authenticate while the data Service has zero ready endpoints; the runner checks this routing window before and after authentication. The original Range→Watch client remains connected across single-Pod deletion, full Pod rebuild, rolling restart, scale-up, and scale-down. Its stability checks wait for terminating Pods to disappear. The client uses a random key prefix and removes its test rows on exit. Its password is read from the named environment variable and never passed on the command line.

```sh
ETCD_HBASE_J56_PASSWORD="$J56_TEST_PASSWORD" \
python3 scripts/verify/j56_kubernetes_cluster.py \
  --context "$J56_KUBE_CONTEXT" \
  --namespace "$J56_TEMP_NAMESPACE" \
  --release j56-lifecycle \
  --values "$J56_VALUES_FILE" \
  --auth-endpoint "$J56_AUTH_ENDPOINT" \
  --data-endpoint "$J56_DATA_ENDPOINT" \
  --tls-server-name "$J56_TLS_SERVER_NAME" \
  --expected-client-url "$J56_ADVERTISED_CLIENT_URL" \
  --ca "$J56_CA_FILE" \
  --username "$J56_TEST_USER" \
  --evidence-dir "$J56_EVIDENCE_DIR" \
  --apply
```

Add `--cert` and `--key` when the client route requires mTLS. The context and endpoints must be reachable from the runner process; use a network path that exercises the Kubernetes Services. A port-forward pinned to one Pod is not evidence of Service-level request distribution. The runner records Kubernetes/tool versions, image digests, endpoint readiness, PDB state and each reconnect result in a mode-0600 report under the new evidence directory. It does not create an HPA or claim per-instance request/stream distribution; those require the J71/J75 metrics evidence.

The cluster runner is intentionally not an automatic PR job. J56.4b must use the published J56.1–J56.3 runtime contracts and a temporary Kubernetes environment. The offline GitHub job proves chart rendering only.
