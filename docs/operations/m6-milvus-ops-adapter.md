# M6 Milvus 运维适配

本页说明 etcd-hbase 的探测方式、Milvus HealthCheck 行为和 `etcdctl v3.5.23` 运维边界。它只描述当前接口能力；真实集群状态仍以目标环境探测为准。

## 1. 部署探测

Milvus 启动探针必须直接使用客户端 Service 的 endpoints。禁止把 `auth-bootstrap` Service 用作 Milvus 探针：bootstrap 入口用于初始化，不代表业务服务已就绪，也不能验证 MemberList 返回的真实成员地址。

```sh
scripts/ops/etcd-hbase-healthcheck.sh \
  --endpoints https://etcd-hbase-client:2379 \
  --cacert /path/to/ca.pem \
  --cert /path/to/client.pem \
  --key /path/to/client-key.pem \
  --user milvus \
  --timeout 5 \
  --mode ready
```

`--cacert` 启用 TLS 校验；`--cert` 和 `--key` 必须同时提供。`--user` 只接收用户名。认证密码只能通过 `ETCDCTL_PASSWORD` 环境变量提供，脚本不接受密码参数，也不会把密码放入 etcdctl 命令行或探测输出。需要在调用进程的环境中安全注入该变量。

`ready` 校验每个 `endpoint status` 响应的非零 `cluster_id`、`member_id` 和 `leader`、零值 `raftTerm`/`raftIndex`、`isLearner=false` 及 `Status.errors`，然后校验 `member list` 非空且所有 `ClientURLs` 均非空并与 TLS scheme 一致。`status` 执行状态检查但允许 `leader=0`，适合只读取运维状态，不代表写就绪。探测结果不伪造 Raft 指标。

`etcdctl v3.5.23 -w json` 使用 Go `encoding/json` 的 `omitempty` 标记；Status 的零值 `leader`、`raftTerm`/`raftIndex` 和 `isLearner=false` 可能不出现在 JSON 中。探测器按固定协议结构将缺省字段解释为其零值，但输出保留 Raft 字段的原始省略状态，不补写伪造的 Raft 指标。

状态允许且仅允许以下能力提示：`Raft metrics unavailable: this service does not use Raft`。以下真实错误和任何未识别的新文案都会失败关闭：`NOSPACE alarm active`、`CORRUPT alarm active`、`current commit owner unavailable`、`current commit owner member mapping unavailable`、`table-group size metrics unavailable`、`maintenance alarm catalog unavailable`、`application build version unavailable`。

## 2. Milvus HealthCheck

固定 Milvus v3.0.1 先读取成员列表，再并行探测各成员。列表调用和每成员探测各有 3 秒超时。

1. `MemberList`。J54 成功结果要求成员非空，目录缺失或失效时返回错误，Milvus 据此判为不健康。v3.0.1 收到成功的空列表时会返回健康，验收需验证 J54 的真实错误路径。
2. 逐成员用其 `ClientURLs` 创建客户端；使用配置的 TLS 和认证凭据。
3. `Get("health")`：key 不存在或存在都可通过；`PermissionDenied` 也视为通过，因为该检查只需确认服务能处理请求。`Unauthenticated` 和其他错误失败。
4. `AlarmList`。成功返回空告警列表时通过。存在 NOSPACE、CORRUPT 或读告警目录失败时判为不健康。

客户端地址以 `MemberList` 返回值为准，必须可达且 scheme 与 TLS 设置一致。不能用固定 bootstrap 地址代替成员发现。

## 3. `etcdctl v3.5.23` 命令矩阵

**表 1 etcdctl 运维命令与结果**

| 能力 | 命令 | 说明 |
| --- | --- | --- |
| 支持 | `endpoint health`、`endpoint status -w json`、`member list -w json`、`alarm list -w json` | 只读健康、状态、成员和告警查询 |
| 支持 | `put`、`get`、`del`、`watch` | 常用 KV 与监听入口；写操作遵循当前认证和权限 |
| 支持 | `lease grant`、`lease list`、`lease timetolive`、`lease revoke` | Lease 常用生命周期操作 |
| 支持 | `compact` | etcdctl 的 compact 命令执行 revision 压缩 |
| 必须拒绝并返回 `UNIMPLEMENTED` | `member add/remove/update/promote`、`alarm disarm`、`snapshot save`、`defrag`、`endpoint hashkv`、`move-leader` | 不支持的集群变更或原生 etcd 专属维护能力不得伪装成功 |

`endpoint status` 中的 Raft 数值为零是服务不使用 Raft 的投影；零值不表示 Raft 故障。`dbSize` 和 `dbSizeInUse` 是当前表组大小指标的近似投影，无法读取时由 Status 错误披露，不能将零解释为准确空库。

## 4. 备份、恢复与告警

etcd 原生 `snapshot save`、`defrag` 和 `endpoint hashkv` 不适用于该服务。备份与恢复应走 J57 管理命令：

```sh
scripts/dev/admin-command.sh io.etcdhbase.admin.backup.BackupPlanCommand \
  plan --manifest <manifest.json>

scripts/dev/admin-command.sh io.etcdhbase.admin.backup.BackupSnapshotExportCommand \
  snapshot-export --initialization <initialization.json> \
  --operator <operator.json> --manifest <manifest.json> \
  --output-dir <fresh-directory> --table-group <table-group> \
  --history-layout SEPARATE_HISTORY_TABLE

scripts/dev/admin-command.sh io.etcdhbase.admin.BackupRestoreImportCommand \
  restore --initialization <initialization.json> --operator <operator.json> \
  --table-group <table-group> --history-layout SEPARATE_HISTORY_TABLE \
  --target-salt-profile <target-salt-profile> \
  --backup-directory <backup-directory> \
  --restore-operation-id <new-restore-operation-id>
```

Plan 先检查计划；只有具备一致性切点和对应权限时才执行导出或恢复。遵循 J57 手册的清单、产物和隔离要求，不把仅本地清单状态当作备份完成或恢复就绪。

出现告警时先执行 `alarm list -w json` 并检查 Status.errors。NOSPACE 时检查表组容量和底层存储可用空间；CORRUPT 时停止写入风险操作并保留现场交由维护人员处理。确认底层原因并恢复服务后，重新运行 `ready` 探测。不要通过删除 Status 错误、清空告警响应或调用不支持的 `alarm disarm` 掩盖故障。
