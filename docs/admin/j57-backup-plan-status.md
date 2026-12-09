# J57.1 备份清单计划与状态

J57.1 提供 version 1 的备份 `manifest` 格式、严格的 `plan` 命令和只读 `status` 命令。它建立可读取的清单边界，不建立一致切点，也不证明快照或恢复可用。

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
