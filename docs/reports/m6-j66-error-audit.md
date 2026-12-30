# J66.1 Milvus TSO 与 ID 错误消费审计

## 1. 审计范围

固定源码为 [Milvus v3.0.1](https://github.com/milvus-io/milvus/tree/658cbd16899bb715a17d4d6f727531a376678ca6)。审计器核对 HEAD、tag 和 [J00 文件摘要](../baselines/j00-source-baseline.json)，只分类摘要匹配的文件。语法筛查结果用于定位，业务结论还要顺着实际调用方核对。

**表 1 待验证的错误消费路径**

| 入口 | 关注的行为 |
| --- | --- |
| `timestampOracle.loadTimestamp` 和 `InitTimestamp` | 区分成功缺键、损坏数据与后端读取失败，验证失败后没有发出高水位写入 |
| TSO 工具和全局 ID 分配器 | 分别核对时间转换错误和复用 TSO 的 ID 初始化调用。J00 尚未登记 `internal/allocator/` 的文件摘要 |
| Session ID 初始化与 CAS | 验证读取或 CAS 失败不会触发空状态初始化 |
| DataCoord `GcConfirm` | 区分成功空结果与后端读取失败 |
| `EtcdSource` | 验证首次读取和轮询错误传播，保留最近一次成功取得的配置 |

## 2. 执行与证据

在固定源码检出上运行以下命令。原始报告保存在校验环境的工件目录。

```sh
python3 -B scripts/verify/m6/j66_tso_audit.py \
  --milvus-source ./milvus-v3.0.1 \
  --json-output .artifacts/m6/j66-audit.json \
  --markdown-output .artifacts/m6/j66-audit.md
```

固定版本扫描已完成五个有摘要目标的语法筛查，全局 ID 目标因缺文件摘要保留 `unassessed`，组合扫描返回 `partial`。以下命令验证补丁草案能匹配固定源码，执行后保持检出未修改。

```sh
git -C milvus-v3.0.1 apply --check \
  ../patches/milvus-v3.0.1/0001-tso-do-not-swallow-load-errors.patch
```

## 3. R08 与 C26 验证

固定版本 Milvus 在高水位读取失败后仍可尝试保存新窗口。将 R08 修复交由 Milvus 上游处理是本 PR 提出的 DEC-M6-1，当前未获批准，也没有可核实的决定记录；历史补丁草案保持为待批准状态。J66.2 采用未打补丁的固定镜像，验证 HBase、etcd-hbase 和 Go client 的错误传播并记录原版消费者行为。这些观察不关闭 R08，也不替代已批准的调用侧修复或隔离验证门槛；J66.2 工具证据可先提交，但不等同于 J66/M6 验收通过。

### 3.1 采集故障前后的只读探针

在同一隔离候选的对应表组运行 Go 探针。先记录正常精确读，再从隔离环境注入相应故障，记录第二次读。探针只调用原生 etcd Go client 的精确 Get。它输出响应 Count 和 cluster ID，或客户端错误分类。探针限制为一次 RPC 尝试，保留首次远端错误。Milvus 的默认重试和最终行为由实际消费者记录。环境提供 `J66_RANGE_KEY` 和可选的 `J66_AUTH_TOKEN`。探针只通过 HTTPS 发送 token。

```sh
go -C testkit/go run ./cmd/j66probe --endpoint "$C26_ETCD_ENDPOINT" --cacert "$C26_CA_FILE"
```

将故障时的读结束期限设置长于服务侧故障窗口。仅有本地上下文超时的记录只能证明本次请求超时。HBase 异常、服务分类和 gRPC 描述由隔离环境的运行证据采集。一次无故障读取应与故障读取指向同一消费者的高水位 key。

### 3.2 核对观察记录

用 [C26 场景清单](../../testkit/cases/m6/J66.json) 收集 TSO 与全局 ID 两条路径。每个记录包含 `consumer`、`scenario_id` 和原样的 Go 探针 JSON `control_read`。

- `first-start` 提供 `consumer_observation`，记录 `last_allocated_before_restart`、`persisted_high_water_before_restart`、`first_allocated_after_restart` 和 `persisted_high_water_after_restart`。
- 每个故障场景提供 `fault_read` 和 `error_chain`。错误链包含故障操作、HBase 原因、服务分类、gRPC code 和描述、客户端错误标识、消费者名称和实际结果。字段名沿用 [M6 证据契约](../../scripts/verify/m6/schemas/evidence.schema.json) 的 `errorChain`。C26 的 `fault_injected` 填当前矩阵的 `scenario_id`，客户端错误标识取 `fault_read.error.semantic_kind`，必须与对应的远端 gRPC code 相符。本地 deadline 不算远端超时，权限拒绝仍要求 `etcd/PermissionDenied`。
- `read-failure-write-available` 同时记录 `consumer_observation`，包括 `write_path_available`、`high_water_write_attempts`、`persisted_high_water_before_fault` 和 `persisted_high_water_after_fault`。用隔离采集器确认写路径仍可用，并观察真实分配器是否尝试写入。

把上述记录放在 `c26-observations/v1` JSON 的 `records` 数组中。顶层填写 `schema`、环境清单原始文件的 `manifest_sha256`、实际运行的 `milvus_image_digest` 和 `records`。

```sh
python3 -B -m scripts.verify.m6.j66_tso_e2e \
  --manifest "$C26_MANIFEST" --observations "$C26_OBSERVATIONS"
```

退出码 0 表示观察记录齐备且通过一致性校验，1 表示记录有冲突或不合法，2 表示待采集。该命令只核对导入记录，故障注入、Milvus 进程观测和证据出处仍由隔离试验负责。它输出独立的观察审查报告，不能替代调用侧故障安全验收；R08 始终记录为开放风险，其关闭需有获批准的调用侧修复或隔离方案及端到端证据。
