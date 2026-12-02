# etcd-hbase Kubernetes chart

This chart renders a Deployment, separate auth and data ClusterIP Services, a PodDisruptionBudget, and a NetworkPolicy. It requires Kubernetes 1.21 or later for the `policy/v1` PodDisruptionBudget API. It intentionally has no `values.yaml`: the schema requires environment-specific inputs instead of shipping guessed ports, probes, identities, resource limits, or network peers.

## Inputs

All root values in `values.schema.json` are required.

| Values | Required contract |
|---|---|
| `replicaCount` | Desired Deployment replicas; choose alongside the PDB and rollout budget. |
| `image.reference`, `image.pullPolicy` | The actual J56.1 runtime image and pull policy. |
| `runtime.command`, `runtime.args` | The command line supported by that image. |
| `runtime.configMapName`, `runtime.configMapKey`, `runtime.configMountPath` | An existing ConfigMap and the file path expected by the runtime. The chart does not create the ConfigMap. Changing its data in place does not trigger a rollout; restart the Deployment after changing it. |
| `runtimeValidation.listenerPort`, `runtimeValidation.internalTransferPort` | Must equal `listener.port` and `networkPolicy.internalTransferPort` respectively; Helm checks both equalities. |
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
| `termination.gracePeriodSeconds`, `loadBalancerRemovalWindowSeconds`, `applicationCloseBudgetSeconds`, `preStop` | The supplied `preStop` action must implement the runtime's drain/withdraw behavior. Helm checks that the configured removal window plus application-close budget is strictly less than the grace period; it cannot prove the handler's real duration or the runtime's drain contract. |
| `rollout.maxSurge`, `rollout.maxUnavailable` | Rolling-update values. They cannot both be zero. |
| `pdb.minAvailable` or `pdb.maxUnavailable` | Set exactly one disruption budget. The PDB governs voluntary disruptions; it does not replace Deployment rollout settings. |
| `networkPolicy.clientSources` | Peers allowed to reach the gRPC listener. |
| `networkPolicy.internalTransferPort`, `internalTransferSources` | Distinct, non-privileged internal-transfer port and peers allowed to reach it. The policy restricts reachability; the runtime must enforce mTLS. |
| `networkPolicy.egress` | Explicit destination peers and ports for every required egress path, including DNS if the runtime needs it. No broad egress rule is added by the chart. |

The NetworkPolicy only has an effect when the cluster network plugin enforces NetworkPolicy. Validate that the selected CNI implements the rules before relying on them as an isolation boundary.

## Runtime and acceptance boundary

The chart does not create Secrets or ConfigMaps, choose application-specific command arguments or probe semantics, establish TLS SANs, or implement readiness withdrawal and graceful close. Those values must match the J56.1 runtime image and the J56.2/J56.3 contracts. The auth Service's `publishNotReadyAddresses` behavior, including startup and termination routing, must be verified in J56.4b; the setting alone is not evidence that an endpoint can serve Authenticate.

This is the J56.4a template slice. It does not include an HPA: metric choice and long-lived gRPC stream distribution require J56.4b evidence. Pod deletion, full-cluster rebuild, rolling-update, scale-down, TLS/advertised-address, and Go client reconnect behavior remain unverified until the temporary Kubernetes validation runs with J56.1–J56.3 and the J54 member-directory contract.

## Rendering

Supply a complete environment-specific values file and render with Helm 3:

```sh
helm lint deploy/kubernetes --values /path/to/environment-values.yaml
helm template etcd-hbase deploy/kubernetes --values /path/to/environment-values.yaml
```
