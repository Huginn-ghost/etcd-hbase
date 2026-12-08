# J57.1 备份清单计划与状态

J57.1 提供 version 1 的备份 `manifest` 格式、严格的 `plan` 命令和只读 `status` 命令。它建立可读取的清单边界，不建立一致切点，也不证明快照或恢复可用。

`manifest` 只保存非敏感的 `source`、`schema/profile`、边界、`coverage`、`table`、`artifact` 和引用闭包元数据。JSON 输入和输出最多 8 MiB；默认限制为 256 张表、1024 个 `artifact`、单个 `artifact` 1 TiB、全部 `artifact` 4 TiB。这些限制不是存储容量或恢复时间承诺。未知字段、重复 JSON 字段、不支持的版本、超限输入和非法 SHA-256 会被拒绝。

`coverage.event_from_revision_exclusive` 是事件覆盖的 exclusive 下界，`event_through_revision_inclusive` 是 inclusive 上界。为保留仍可 Watch 回放的压缩边界事件 C，连续覆盖的 exclusive 下界必须是 `max(0, C - 1)`；C=0 时覆盖所有正 revision，C=R 时区间只覆盖边界 revision C。COMPLETE 清单要求 R 为正数；INCOMPLETE plan 的边界仍按其独立规则校验，可以保留尚未建立的零值。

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
