# Milvus v3.0.1 Kafka and External etcd Smoke

This directory defines a minimal, isolated Milvus smoke setup. Milvus uses Kafka and an external `etcd-hbase` endpoint. The service has no Kafka client role; its egress is limited by [networkpolicy-no-kafka-egress.yaml](k8s/networkpolicy-no-kafka-egress.yaml).

## Prepare Values and Manifest

Copy `values-smoke-template.yaml` and replace the example endpoints and all-zero image digest placeholder with values from the isolated environment. Offline validation checks the placeholder's format; `--apply` rejects it. The files are JSON-formatted YAML so the offline verifier can parse them with the Python standard library and reject ambiguous YAML features. The schema in `values-external-etcd-kafka.schema.json` rejects unknown fields, embedded etcd, non-Kafka message queues, unpinned Milvus images, inline credentials, and component counts above one. `etcd.auth.secretName` names a Kubernetes Secret; it never contains credential material.

Copy `config/examples/m6/smoke-manifest.example.json` and bind it to the exact source commit and environment image digests. Use a new, empty J55 table group, an active `etcd-hbase` deployment in a temporary service namespace, and a separate empty temporary Milvus namespace. Label both namespaces `etcd-hbase.dev/m6-temporary=true`. The Milvus namespace must have no existing workloads, Services, NetworkPolicies or persistent volume claims; pre-provisioned Secret and ConfigMap references are allowed. The smoke runner checks the table group's cluster ID and performs a bounded existence query over the entire keyspace before deployment.

## Offline Validation

From the repository root, run:

```sh
python3 -B scripts/verify/m6/j60_smoke.py \
  --values deploy/milvus/values-smoke-template.yaml \
  --manifest config/examples/m6/smoke-manifest.example.json
```

Offline success means only that the values, manifest, policy and case declaration passed static checks. It is not an L3 result.

## Isolated Smoke Run

Only run against disposable namespaces and an independently provisioned empty table group. The required local inputs include the [Milvus 5.0.30 chart archive](https://github.com/zilliztech/milvus-helm/releases/tag/milvus-5.0.30), whose SHA-256 the runner verifies, J55 bootstrap status files, and (for secure auth) J51 registry status files. The smoke runner's Python environment needs `pymilvus` for the fixed Milvus version, and must reach the isolated cluster's Proxy Service. The runner derives the service DNS name and verifies release ownership before any collection operation. An explicit `--milvus-uri` must match that service's DNS name or ClusterIP and Milvus port. The runner maps the validated smoke profile to Helm values. Each Milvus role uses the pinned image digest. Etcd TLS uses a Secret with `tls.crt`, `tls.key` and `ca.crt`. Etcd authentication uses Secret references for `username` and `password`. Secure preflight requires `ETCDCTL_USER`, a password environment variable selected by `--password-env` and the etcdctl TLS paths. The manifest and the smoke profile must agree on TLS and authentication. Milvus reads configuration under `rootPath/config`.

```sh
python3 -B scripts/verify/m6/j60_smoke.py --apply \
  --values /path/to/milvus-values.yaml --manifest /path/to/environment-manifest.json \
  --chart /path/to/milvus-5.0.30.tgz --context temporary-context \
  --namespace temporary-milvus --etcd-hbase-namespace temporary-service \
  --etcd-hbase-deployment service-etcd-hbase-runtime \
  --evidence-dir /path/to/new-evidence-dir \
  --j55-config /path/to/initialization.json \
  --bootstrap-input /path/to/bootstrap-input.json \
  --bootstrap-operator-config /path/to/bootstrap-operator.json \
  --pin-registry 2:16:60000 \
  --auth-registry-config /path/to/auth-operator.json \
  --m3-config /path/to/activation.json \
  --timeout-seconds 900
```

The runner requires J55 status `ACTIVE`, no in-flight J51 `configuration_update` when auth is enabled, an empty etcd table group, a reachable Kafka broker and labeled temporary namespaces. It applies the egress policy beside etcd-hbase, checks all egress policies selecting the runtime Pods, installs the chart in the Milvus namespace, waits for MixCoord and Proxy, and runs `CreateCollection → Insert(100 rows) → Flush → CreateIndex → Load → Search → DropCollection`. On exit, the runner retries collection cleanup after an interrupted operation and removes the policy even if the apply result was uncertain. It assigns Milvus a unique Kafka channel prefix and verifies that the smoke creates topics under that prefix. After the release stops, it deletes only the observed topics in that prefix and confirms their removal. The Kafka account needs list and delete access for the smoke topics. Evidence is written mode `0600` to `evidence-J60.1.json`; cleanup failures fail the run.

The report binds the manifest digest and source commit. `not_covered` always lists multi-replica failover, HA leadership, CDC, TSO fault recovery, cache behavior and complete consumer coverage. A successful offline run or this early smoke does not establish full L3 compatibility, J60.2 acceptance, production readiness, or M6 completion.

## J60.2 正式接入预检

`values-formal-template.yaml` 定义三副本 etcd-hbase、TLS、认证和 J67 就绪探针的公开示例。预检校验配置和环境清单的绑定关系，示例摘要只供离线检查使用。

```sh
python3 -B scripts/verify/m6/j60_formal.py --values deploy/milvus/values-formal-template.yaml \
  --manifest config/examples/m6/formal-manifest.example.json
```

正式 profile 通过锁定的 Milvus 5.0.30 Chart 渲染为 MixCoord、Proxy、DataNode、QueryNode 和 StreamingNode，并为每个部署注入 J67 initContainer。MixCoord 承载协调逻辑，后续场景仍须验证真实组件注册。以下命令只渲染 Deployment 和配置。

```sh
python3 -B scripts/verify/m6/j60_formal.py --render-chart \
  --chart /path/to/milvus-5.0.30.tgz --milvus-namespace temporary-milvus
```

正式冷启动前，先在运行 etcd-hbase 的服务命名空间安装 J60.1 NetworkPolicy：

```sh
kubectl --context <temporary-context> --namespace <service-namespace> \
  apply -f deploy/milvus/k8s/networkpolicy-no-kafka-egress.yaml
kubectl --context <temporary-context> --namespace <service-namespace> \
  get networkpolicy etcd-hbase-no-kafka-egress -o yaml
```

NetworkPolicy 必须位于 etcd-hbase Pod 所在的服务命名空间。J60.2 `--apply` 会对策略做 server-side dry-run，并确认该命名空间中已安装的策略与 J60.1 文件匹配。校验使用每个实际运行的 etcd-hbase Pod 的完整标签，检查所有选中该 Pod 的 egress 策略。该步骤只校验已安装的策略。策略缺失或内容不匹配时，运行会在安装 Milvus release 前失败。准备好策略后，真实冷启动还需要独立隔离环境、可追溯的 J59 制品，以及配置好的 Kafka 管理 CLI。`--apply` 在冷启动前确认随机主题前缀为空，卸载本次 Helm release 后只清理已观察到的本次运行主题。J67 initContainer 在每次探测前检查实际 `etcdctl` 二进制版本必须为 v3.5.23。

离线预检和渲染只校验 `helper_provenance` 的结构及其与 values 中镜像引用的一致性，不表示镜像已获批准。正式 `--apply` 在部署前核对 `deploy/milvus/j67-helper-approved-images.json` 中的批准记录、清单文件摘要、仓库、tag、`sha256` 摘要和 HTTPS provenance 链接。空批准清单返回受阻（退出码 2），零摘要和未批准镜像均不允许部署。运行时仍校验各 Pod 实际 initContainer 的 imageID 与批准摘要一致。helper 能读取 Auth Secret 与 TLS 客户端私钥，因此只有镜像的发布来源和摘要获批后才能执行真实 L3。
