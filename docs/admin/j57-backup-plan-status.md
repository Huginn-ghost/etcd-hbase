# J57.1 备份清单计划与状态

J57 源码包含 version 1 备份 `manifest`、严格的 `plan` 和只读 `status`，以及持久维护 fence、一致切点协调器、snapshot/export 和隔离 restore/verify 组件。源码与测试定义不能替代同候选门禁报告；当前可见的 J57 门禁记录为 failed，未测得 RPO/RTO，完整阶段收据仍缺失。

`BackupConsistentCutCoordinator` 先关闭控制行中的 writer admission，再等待登记 writer 和已选择 publication 排空、published/finalized sequence 与 revision 对齐，并核验物理闭包后记录 cut。`CUT_ESTABLISHED` 状态仍关闭新 writer admission；`BackupMaintenanceFence` 不允许从该状态 abort/thaw。当前 snapshot-export 命令读取并核验已持久化的 cut，但它自身不启动 cut coordinator；源码中的 coordinator 调用点在 J57 集成测试中。因此，不能将 plan/status 命令描述为完整备份操作入口，也不能把当前组件拼接视作可操作的完整备份工作流。

隔离恢复会将完整 artifact 导入全新物理表组，并通过 restore operation ID 推导非零 target cluster ID，确保它不同于来源 cluster ID。业务 revision/Lease 状态按恢复闭包处理；认证 session/token 和来源 owner 不继承，客户端需在新集群重新认证。目标仍须单独完成身份配置、Lease 到期校验、owner 接管及实际运行验证。源码集成测试对 target 与 source cluster ID 做不等断言，但当前文档记录的 J57 临时集群尝试未进入 snapshot/restore 场景，不能据此声称目标验收通过。

`manifest` 只保存非敏感的 `source`、`schema/profile`、边界、`coverage`、`table`、`artifact` 和引用闭包元数据。JSON 输入和输出最多 8 MiB；默认限制为 256 张表、1024 个 `artifact`、单个 `artifact` 1 TiB、全部 `artifact` 4 TiB。这些限制不是存储容量或恢复时间承诺。未知字段、重复 JSON 字段、不支持的版本、超限输入和非法 SHA-256 会被拒绝。

`coverage.event_from_revision_exclusive` 是事件覆盖的 exclusive 下界，`event_through_revision_inclusive` 是 inclusive 上界。为保留仍可 Watch 回放的压缩边界事件 C，连续覆盖的 exclusive 下界必须是 `max(0, C - 1)`；C=0 时覆盖所有正 revision，C=R 时区间只覆盖边界 revision C。COMPLETE 清单要求 R 为正数；INCOMPLETE plan 的边界仍按其独立规则校验，可以保留尚未建立的零值。

J57.3 snapshot proof 还绑定一致切点的原始 `owner_epoch` 和 `state_version`。逻辑 artifact 格式版本 3 将这两个值写入每个 artifact 头；旧格式不能提供 J53 `RestoreRoot.SourceCut` 所需的完整来源切点，不能作为 J57.4 导入输入。

## 1. Plan

输入必须是一个现存的普通 `manifest` 文件，最终路径不能是符号链接。`plan` 只接受当前格式版本和 `INCOMPLETE` 清单，并检查 `operation`、`table`、`format profile`、`salt` 参数、边界、`coverage`、`artifact` 引用及资源限制。它不会创建目录、`checkpoint`、锁或 `artifact`，也不会启动备份。

```sh
scripts/dev/admin-command.sh \
  io.etcdhbase.admin.backup.BackupPlanCommand \
  plan --manifest /path/to/manifest.json
```

退出码 0 表示计划通过；退出码 1 表示存储不可用；退出码 2 表示参数、文件或计划无效。输出中的 `plan_state` 为 `VALID`，`checkpoint_state` 为 `NOT_CREATED`，`consistent_cut`、`immutable_artifact_binding` 和 `recovery_readiness` 均为 `NOT_ESTABLISHED`。

## 2. Status

`status` 需要 `manifest` 路径和预期 `operation ID`。它仅读取本地 `manifest`；最终路径不能是符号链接。缺少文件返回 `NOT_FOUND`，不会创建 `checkpoint`。文件损坏、版本不支持或 `operation ID` 不匹配时返回失败。

```sh
scripts/dev/admin-command.sh \
  io.etcdhbase.admin.backup.BackupStatusCommand \
  status --manifest /path/to/manifest.json \
  --operation-id 544f881f-592d-430e-8cf4-436a4564a11f
```

退出码 0 表示 `manifest` 已读取或未找到；退出码 1 表示清单损坏、不匹配或存储不可用；退出码 2 表示参数或 `operation ID` 无效。`PRESENT` 只表示清单可解析并与请求的 `operation ID` 相符。`manifest_claimed_completion` 展示清单中的声明；即使值为 `COMPLETE`，也不代表 `artifact` 内容已校验。

`status` 固定输出 `checkpoint_state` 为 `NOT_READ`，`artifact_contents` 为 `NOT_VERIFIED`，`consistent_cut`、`immutable_artifact_binding` 和 `recovery_readiness` 均为 `NOT_ESTABLISHED`。它不会读取或创建 `checkpoint`，也不执行快照、导入或恢复。

两个命令通过 `scripts/dev/admin-command.sh` 运行。该开发包装脚本会先构建 admin reactor 的 `package`；构建命令可能执行模块测试，不能把它当成无副作用的单元测试命令。

## 3. Restore import

`restore` 只接受已验证的 COMPLETE J57.3 manifest 和完整 artifact 集。目标使用新的恢复 operation ID、物理表名、generation 和逻辑 cluster ID；target salt profile 必须与来源不同。导入先将 artifact 流写入恢复 operation 专属的 staging 表，再调用 J53 importer 重编码表绑定、系统记录、索引和 guard。只有 restore-root 与目标 selected 校验都持久成功后才报告 `TARGET_VERIFIED`。来源物理表只作为 artifact 和绑定校验的身份，不会被写入。缺少 `owner_epoch/state_version` 的旧 snapshot proof 可以被解析，但不能建立 J53 SourceCut，因此会在建表前拒绝导入。

目标代次不继承源 `CONTROL`、owner、`INVOCATION` 或 `RESULT` 行。备份系统记录闭包不包含 `CONTROL`/owner 状态；恢复仍完整流读并校验原始系统表 artifact，物化 staging 时跳过 `INVOCATION` 和 `RESULT`，所以 restore-root 导入源（staging）及目标中的上述记录计数均为零。已选择业务数据、事件和 Lease 状态仍按恢复闭包导入。auth-control/session 表、token、凭据封套和密钥不属于业务 artifact；部署方须从独立受控配置激活目标 auth-control 与后台身份。运行时 dataset digest 绑定目标表组指纹和新 cluster ID，因此源 token 及内部转发引用在目标解析时失效。客户端重新 `Authenticate` 后才能在新 endpoint 建立会话；目标 auth registry 尚未绑定新的运行配置时，认证保持不可用，不能回退接受源代次身份。

导入完成 J53 `TARGET_VERIFIED` 的强读回后，恢复器才以 HBase 条件写入创建目标 `CONTROL` 基线，并强读回确认它与恢复根的 `sequence S`、`revision R` 和 `compact C` 完全一致。目标以无 owner 状态开始；第一次目标运行时必须通过自己的 owner CAS 接管，不复用源 owner/token。源在 `CUT_ESTABLISHED` 后仍受持久维护 fence 约束；若该源被另行恢复到没有此 fence 的旧状态，操作者必须继续保持其离线，直到目标接管和切换完成。相同 restore operation 续跑会核对已有基线，发现它已改变就失败，不重置目标状态。

目标 schema/profile 必须与备份声明的版本匹配。目标程序只能在读写能力检查通过后启动；无法安全写入当前 descriptor 格式的旧程序会被拒绝，必须从一致备份隔离恢复，不能通过应用回退降级 schema。

发生 schema 回退不兼容时，先保持该目标不可用并保留源端 fence；用一份 COMPLETE 且已验证的备份、新的 restore operation ID、全新目标物理表组和兼容的 salt/profile 执行上述 `restore`。检查 `TARGET_VERIFIED`、恢复根、Lease 截止时间和目标身份后，再配置支持目标 descriptor 的程序及独立 auth-control，完成目标 owner 接管与运行时就绪检查后切换客户端 endpoint。不要用旧程序打开新 schema，也不要把旧程序的目标表重新指向源表。

```sh
scripts/dev/admin-command.sh \
  io.etcdhbase.admin.BackupRestoreImportCommand \
  restore --initialization /absolute/path/to/initialization.json \
  --operator /absolute/path/to/operator.json \
  --table-group dataset --history-layout SEPARATE_HISTORY_TABLE \
  --target-salt-profile salt-v2 \
  --backup-directory /absolute/path/to/operation-directory \
  --restore-operation-id 3d638ab8-35d2-4a11-bfae-09e11b536e78
```

如果进程退出或 ACK 未知，修正环境后使用同一个 restore operation ID 续跑；不要复用来源备份的 operation ID。已存在但不属于该 operation 的目标表会使导入失败，保留其 descriptor。成功输出包含目标 generation、cluster ID、selected layout、目标物理表名和 restore-root 摘要；据此准备指向目标表组的运行配置，再从独立受控来源配置 auth-control、密钥与后台身份。配置及 registry 激活完成前目标保持不可用。

## 4. Lease 激活

恢复保留每个 Lease 的绝对 `deadline`、`incarnation`、renewal generation 和到期候选，不按恢复时刻重新授予完整 TTL。目标运行时只有在健康时间源下确认 expiry checkpoint 已覆盖 `nowLowerEpochMillis`（包含该边界），或通过真实 HBase bucket 探测闭合了剩余时间窗后，才开放 data path。旧 checkpoint、缺失 checkpoint、逾期候选都会沿用 J53 有界 expiry step；已到期 Lease 通过同一原子 revoke publication 删除绑定 key，并选择对应的 DELETE 事件。

时间观察、checkpoint 读取或 revoke publication 失败时，启动不会开放目标 data path；修复原因后可用同一目标配置重试。重试仍依据恢复的原始 deadline 和 incarnation 计算剩余 TTL，不延长 Lease。目标恢复及启动期间只访问独立的目标表，不写入来源表。

## 5. Restore、verify 与回退

`restore` 使用新的 restore operation ID 创建 operation 专属 staging、目标表和持久进度；遇进程退出或写入 ACK 未知时，使用同一个 ID 重跑。只有完成 artifact/staging/target 强读回、恢复根持久化及 CONTROL 基线读回后才输出 `TARGET_VERIFIED`。该输出表示数据已验证，不表示目标已激活或已对客户端开放。

```sh
scripts/dev/admin-command.sh \
  io.etcdhbase.admin.BackupRestoreImportCommand \
  restore --initialization /absolute/path/to/initialization.json \
  --operator /absolute/path/to/operator.json \
  --table-group dataset --history-layout SEPARATE_HISTORY_TABLE \
  --target-salt-profile salt-v2 \
  --backup-directory /absolute/path/to/operation-directory \
  --restore-operation-id 3d638ab8-35d2-4a11-bfae-09e11b536e78
```

`verify` 对已到达 `TARGET_VERIFIED` 的同一 operation 做只读重验。它重新校验备份 artifact、operation 的 staging/target 表、descriptor/regions、持久 progress、恢复根和 CONTROL 基线；缺表、未完成进度、摘要或内容变化都会失败。它不会补齐中断的 restore，也不创建表、不写行、不推进进度。对未完成 operation 用相同 ID 重跑 `restore`，随后再执行 `verify`。

```sh
scripts/dev/admin-command.sh \
  io.etcdhbase.admin.BackupRestoreImportCommand \
  verify --initialization /absolute/path/to/initialization.json \
  --operator /absolute/path/to/operator.json \
  --table-group dataset --history-layout SEPARATE_HISTORY_TABLE \
  --target-salt-profile salt-v2 \
  --backup-directory /absolute/path/to/operation-directory \
  --restore-operation-id 3d638ab8-35d2-4a11-bfae-09e11b536e78
```

### 5.1 权限

**表 1　备份与恢复权限边界**

| 操作 | 本地文件权限 | HBase/HDFS 权限 |
|---|---|---|
| Snapshot/Export | 创建 operation 目录及 artifact；ExportSnapshot 临时和目标目录可读写 | 对源表及其 snapshot 所需的 table `ADMIN`/snapshot 权限；源 HBase root 和导出目标 HDFS 的读取/写入权限。缺少 table admin 的身份必须在 snapshot 前被拒绝。 |
| `restore` | 对已发布 backup 目录及所有 artifact 有读取权限；目标不写回 backup 目录 | 对目标 namespace 有建表权限；对新建的 operation progress、staging、system 和业务表有 `ADMIN`、强读及写入权限。restore 输入来自本地已校验 artifact；源物理表只用于身份/重叠校验，不读取或写入源表。 |
| `verify` | 对相同 backup 目录及 artifact 有读取权限 | 对 operation progress、staging 和目标表有强读权限；另需 HBase `Admin` API 检查 table 存在性、descriptor 和 region 布局的权限。命令路径不发出 HBase 写或 DDL。 |

生产配置仍由 operator `management` identity 打开 HBase 连接；不要把凭据写入命令行或 backup。将 `verify` 交给只读身份前，应先确认该身份具备 HBase descriptor/region 管理元数据读取权限。ACL 拒绝时命令失败，不会降级成无 ACL 检查的成功结果。

### 5.2 回退与故障处置

* 激活前失败：保持目标 endpoint 不可用，保留来源 fence、backup 和失败 operation 证据。修复依赖后用同一 restore operation ID 续跑；若目标 descriptor 或内容与该 operation 冲突，停止该 operation，使用新的 ID 和全新物理表名重新恢复，不能覆盖冲突表。
* schema 降级：旧程序不能打开不兼容的新 descriptor，也不能通过改 schema marker 或原地 DDL 回退。以完整且兼容的 backup、新 operation ID、新目标物理表组恢复；验证 schema、恢复根、Lease deadline、独立身份和 owner 接管后再切换 endpoint。
* 激活后回退：先停止目标 admission 并确认目标写入已停止。若目标已经接受 cut 之后的写入，不能把来源恢复到旧 cut 并直接重新开放；应从当前权威目标重新建立一致 backup，再恢复到另一个全新代次。`restore` 和 `verify` 都不会清除来源 fence。不要同时开放两个代次，也不要通过旧配置把新程序指回来源表。

### 5.3 J57 专属门禁与实测

对每个候选使用新的 artifact 目录执行真实门禁；M5 workflow 的 J57 job 会运行该门禁并上传完整报告。门禁会运行 MiniDFS/HBase snapshot 与 ACL 拒绝、两种 history layout 的隔离恢复、HBase 连接故障后同 operation 续跑、真实 `mutateRow` 写入后的丢失 ACK、schema/损坏/缺失拒绝，以及只读 `verify` 不写入断言。恢复场景在首次 staging 写入前关闭一个 HBase `Connection` 并抛出 I/O 错误，随后由同一测试 JVM 建立连接续跑；它没有终止恢复进程，真实进程退出和重启仍未验证。门禁要求所有登记测试实际出现在对应的 Surefire 或 Failsafe XML 中，且失败、error、skip 均为零。运行记录保存候选 HEAD/tree、候选变更文件 SHA-256、测试报告 SHA-256 和每布局测量，后续源码若与记录候选不一致则拒绝验证。

```sh
scripts/verify/m5.sh --scope public --task J57 \
  --artifact-root .artifacts/m5/j57-<fresh-run-id>
```

RPO 只按封闭 cut 的 finalized revision 衡量：`source_finalized_revision - restored_finalized_revision`。门禁要求差值为 0，并按 layout 记录实测值。门禁用 `System.nanoTime()` 记录 cut 建立、snapshot/export、连接故障注入、同 operation 恢复到已验证、只读 verify、连接故障到新 owner 接管和 lost-ACK 到新 owner 接管的实际耗时；`run.json` 中单位为纳秒，来自该次真实 MiniDFS/HBase 执行。该离线 cut 场景没有测量有持续写入时的墙钟 RPO；生产数据量、HDFS/HBase 吞吐和 endpoint 切换也未测，因此这些项不作为 SLA 或估算值。门禁完成后，应在下表填入同一候选 `run.json` 的实测值并保留 artifact 目录；不得手填估计值。

本候选门禁尝试 `j57-6b-20261209-final` 未产生 RPO/RTO 数值：3 个真实 MiniDFS/HBase 测试在临时集群启动阶段均因 runner 报 `java.net.SocketException: Operation not permitted` 而退出，未进入 snapshot、ACL 或 restore 场景，`run.json` 的状态为 `failed` 且 `measurements` 为 `null`。这是缺少实测证据，不代表 RPO 为 0，也不构成门禁通过。必须在允许临时 HBase 本机 socket 的 runner 上重跑 J57 门禁，成功执行两个 layout 后才能填入实测数据。

**表 2　J57 两种历史布局的恢复测量结果**

| History layout | RPO 丢失 finalized revisions（实测） | 连接故障→owner 接管（实测） | Lost ACK→owner 接管（实测） | 候选证据 |
|---|---:|---:|---:|---|
| `SEPARATE_HISTORY_TABLE` | 未实测：集群未启动 | 未实测：场景未运行 | 未实测：场景未运行 | `.artifacts/m5/j57-6b-20261209-final/run.json`（failed，无测量） |
| `NATIVE_CELL_VERSIONS` | 未实测：集群未启动 | 未实测：场景未运行 | 未实测：场景未运行 | `.artifacts/m5/j57-6b-20261209-final/run.json`（failed，无测量） |
