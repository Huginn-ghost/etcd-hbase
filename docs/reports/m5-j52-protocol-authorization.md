# J52 协议与跨副本授权验收说明

## 1. 用途与当前状态

本文供 J52 实现者和 reviewer 核对协议边界、真实授权以及验证证据。[PR #76](https://github.com/Reidddddd/etcd-hbase/pull/76)承接已合并的 #75，新增协议/授权验收，并修正验收揭露的 Compact 边界回放准入与 idle tailer 恢复问题；不改变生产权限、GC floor 推进、删除许可或物理完成条件。

当前已 rebase 到 #74、#75 合并后的上游 main，包含本任务的验收及针对 Watch 4/0 触发机制的修复，执行结果仍待新 head CI。与 main 重叠的 Compact capability 初始化及分页记录统计复用现有 helper，原有拒绝用例和本任务新增授权用例均保留。当前版本未在本地编译或运行测试，等待其实际 head/base 的 GitHub CI；不能将旧候选的部分通过记录视为本版本完成验收。

## 2. Go 协议边界

原生 etcd 固定版本与 Java fixture 共用 `m5_compact_test.go` 中相同的场景和断言。测试先核对空库中的零、负数和重复 Compact；随后写入 revision 2–5，执行 `physical=true` 的 Compact 4，再核对以下边界。

**表 1 Compact 4 之后的协议断言**

| API | 请求 revision | 预期 |
|---|---|---|
| Compact | 3、4、0、−1 | `ErrCompacted`，不返回成功响应 |
| Compact | 6 | `ErrFutureRev`，不返回成功响应 |
| Range | 3 | `ErrCompacted` |
| Range | 4、5 | 返回对应历史值，header revision 为 5 |
| Range | 0、−1 | 返回当前值，header revision 为 5 |
| Watch | 3、−1 | `Created` 后 `Canceled`，`compact_revision=4`，无事件 |
| Watch | 4、5 | `Created` 后返回对应 revision 的事件 |
| Watch | 0 | `Created` 后新写入 revision 6，并收到该事件 |

Watch 的两条响应必须绑定同一 watch ID。Compact 的错误同时比较 gRPC code 与原生错误消息；不以任意非成功结果替代协议身份。现有 Watch 等待仍为 5 秒，没有延长等待或改写失败预期。

Java fixture 对 HISTORY、NATIVE 分别创建独立表组，真实装配 KV、Lease、Watch 服务并运行固定 Go 客户端。`assertAll` 汇总两布局结果，HISTORY 失败后仍尝试 NATIVE；每个布局的原始 Go 输出保留在独立日志中。Java 互通入口单独放在 `m5_compact_java_test.go`，仅在显式指定 `m5compactintegration` build tag 时编入；普通 `go test ./...` 继续执行原生场景，不选择需要外部 Java fixture 的入口。J52 的 Java fixture 必须带该 tag 执行，缺少 endpoint 直接失败；同时要求进程成功、父场景及五项 Watch 子场景全部通过且无 skip。公开 Go 门禁继续拒绝 skip，没有增加跳过例外。

## 3. 双副本 ADMIN 授权

`M5AuthenticateGatewayProcessIT.forwardedCompactRequiresActualAdminAndRejectsRevocation` 使用真实 Kerberos MiniCluster、独立服务进程和 mTLS owner 通道。A 先成为 owner，客户端在 A Authenticate，随后用同一会话访问 B；每个关键步骤核对 owner 身份和 epoch 不变。

1. 用户具有业务数据权限但没有 ADMIN 时，B 的 Compact 必须返回 `PERMISSION_DENIED`；持久压缩边界、选中操作及 COMPACTION 记录数保持不变。
2. 真实 HBase ADMIN 授予全部表组表并观测到权限生效后，同一 B 请求可选中 Compact；响应 member 为入口 B，持久目标匹配且只增加一个 COMPACTION 记录。
3. 收回主数据表 ADMIN 后，保留 READ、WRITE、EXEC。通过原会话完成新的真实 Put，再要求该新 revision 的 Compact 被拒绝；失败不能改变压缩边界、选中操作或记录数。

授权、成功选择、撤权后的拒绝各有独立 helper。持久状态观察器复用已打开的 store，分页统计全部 system bucket 中的 COMPACTION 记录。连接、通道和服务进程仍由既有 fixture 关闭，不新增权限缓存或 fallback。

## 4. 门禁与未通过项

J52 清单、Maven profile、报告校验器及防遗漏检查均登记 Go/Java 双布局场景与 ADMIN 场景。完整 J52 必须执行这些方法；缺少类、方法或 profile include 应失败。

旧 head `e71e207cf6a4dca5c7288c8f70d794d5510a0e2a` 的 [CI run `46372984087`](https://github.com/Reidddddd/etcd-hbase/actions/runs/46372984087) 在 Maven 公共依赖准备阶段被 Maven Central HTTP 429 阻断，J52 组被跳过。该结果证明依赖下载失败，不能证明新增场景通过或失败。

旧候选的作者记录另外报告：Go/Java HISTORY 的 Watch 4、5、0 失败，NATIVE 当时未执行；跨副本物理等待和 owner 接管超时。这些历史失败仍未 clear，当前未将它们改成期望错误或 skip，也未把它们归为已解决。源码中，系统回收可推进 event sequence floor，而历史 Watch 以对应 revision 的旧 sequence 注册 pin，两者冲突时可出现 `RegistrationFloorExceeded`；这提供 Watch 4、5 的待核实机制，完整因果链及 Watch 0 仍需当前 CI 的实际证据。

当前已针对上述触发机制修正事件读取：按 revision 的事件 pin 不请求旧辅助 sequence 历史，实际事件 sequence 继续用于证明核验；tailer 从 Compact C 的索引恢复，只跳过已压缩前缀，保留 C，并核对现有订阅及创建屏障的并发切换。legacy backfill 的双维度准入、生产 floor、GC 完成条件和原生协议断言保持不变。新增回归覆盖 sequence floor 越过合法事件、idle 恢复保留 C、新 Watch 创建竞争及旧订阅不能静默丢事件，并登记为 J52 必选项。尚未执行本地测试或获得新 head 的 CI，不将源码修复直接记为上述失败已 clear。生产契约修正与验收通过分别记账；在缺陷及当前门禁 clear 前，不能批准本 PR 或宣称 J52 验收完成。目标环境权限、长期负载和 HFile 空间回收也不由这些短期验收覆盖。
