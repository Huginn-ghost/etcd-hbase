# 服务兼容矩阵与运行边界

本文把锁定的构建组合、源码中的运行能力和可用验收报告分开记录。锁定依赖或 handler 接线本身不构成目标 HBase 兼容、镜像发布或 M5 阶段验收。

## 1. 版本与兼容范围

| 层 | 本 checkout 中的版本/坐标 | 当前能证明的范围 | 未证明的范围 |
|---|---|---|---|
| Java runtime | Eclipse Temurin JDK `21.0.12.1+1`，见 `build/dependency-lock.json` | 构建锁定到 Java 21；J09 文档描述 M0 包和镜像检查入口 | 本轮没有同候选的镜像或目标运行报告，不能据此声称镜像发布或生产运行验收 |
| HBase client | `org.apache.hbase:hbase-shaded-client-byo-hadoop:2.6.6-hadoop3` | 锁文件标为 `compile-candidate-only` | 目标 HBase server 版本为空，B02 未关闭；没有当前候选的真实 HBase/client 组合报告 |
| Hadoop client | `org.apache.hadoop:hadoop-common:3.4.3` | 与当前 HBase client 一同锁定为公开依赖候选 | 没有目标 Hadoop 发行版/补丁组合及兼容性报告 |
| 上游 HBase/Hadoop 约束 | HBase 2.6 的 Java 21 起始版本为 `2.6.8+`；HBase 2.6.2+ 的 Hadoop 3.4 支持线为 `3.4.0+` | 说明项目选择目标时要遵循的上游版本边界 | 不表示锁定的 `2.6.6-hadoop3` client 已通过本项目的 Java/Hadoop/目标 server 组合验收 |
| etcd wire/client | etcd `v3.5.23`；Go module 锁含 `go.etcd.io/etcd/client/v3 v3.5.23` | 协议 descriptor 与调用基线固定在该版本 | 本候选没有真实 Go client 集成报告；锁定版本不等于端到端兼容通过 |
| Milvus consumer | `v3.0.1`，静态审计 commit `658cbd16899bb715a17d4d6f727531a376678ca6` | 记录该消费端的 API 调用与错误消费者基线 | 不代表后续 Milvus 版本或真实新集群接入已经验收 |

Apache HBase 当前 Java 支持矩阵列出的 Java 21 版本包括 HBase `2.6.8+`、`2.7`、`3.0.1+` 和 `3.1`；其 Hadoop 表列出 HBase 2.6.2+ 与 Hadoop `3.4.0+` 的兼容组合。本项目锁定的 `2.6.6-hadoop3` client 低于 HBase 2.6 的 Java 21 起始版本；上游兼容表不替本项目证明该 client/目标 server 组合受支持。[Apache HBase Java 与 Hadoop 版本要求](https://hbase.apache.org/docs/configuration/basic-prerequisites/)

因此，本文件只把 `2.6.6-hadoop3` / Hadoop `3.4.3` 记为当前构建的 client 候选。确定目标 HBase/Hadoop server 版本、在 JDK 21 上跑完整真实 client 测试并登记当前候选报告前，不把它写成支持矩阵中的已验收组合。锁文件、上游支持表和 Milvus 调用基线分别见 `build/dependency-lock.json`、上方 HBase 文档及 [Milvus 基线](../milvus-etcd-usage.md)。

## 2. RPC 与运行时差异

* **Range Count。** 普通 Range 的 `Count` 是响应页 `Kvs` 数量；`CountOnly` 仅支持点读，或 `Limit=1` 的范围存在性查询，返回真实 `0/1` 且不返回 KVs。范围命中首个可见 live key 后可停止；判断不存在仍要检查相关 buckets。CountOnly 不执行准确全范围计数，且存在性判断在 revision 元数据过滤前完成，所以不保证命中 key 满足 revision 过滤条件。其他范围 CountOnly 返回 `UNIMPLEMENTED`。具体规则见 [API 矩阵](../api-matrix.md#3-count-已接受差异)。
* **Auth bridge 与管理拒绝。** 装配 AuthSession 的 M3 runtime 将 `Authenticate`/`AuthStatus` 接入 `AuthSessionService`；AuthStatus 是只读配置查询。M0/J06 skeleton 没有业务 handler。当前 `AuthService` 对 `AuthEnable`、`AuthDisable` 和全部 User/Role 管理 RPC 返回 `UNIMPLEMENTED`，没有 etcd RBAC 管理能力。AuthSession 接线不能替代跨副本、多账号、重建恢复、轮换和目标 ACL 的同候选验收。
* **Maintenance.Status。** M3 handler 返回本服务状态投影而非 Raft 状态：`leader` 是当前 commit owner 对应的 member ID；Raft index、term、applied index 为 0，`errors` 明示本服务不使用 Raft。`dbSize` / `dbSizeInUse` 是所配置表组主 region 的压缩/未压缩 StoreFile 字节近似值，不是有效 KV、bbolt 使用量或磁盘占用；指标不可用时零值伴随错误，不能当作健康状态。
* **Compact `physical`。** 逻辑 compact 选择边界后，`physical=true` 会等待服务侧 KV 和系统记录完成回执。它不等待 HBase HFile 删除或 major compaction，也不代表底层文件已经回收。缺少物理等待器时，逻辑选择可已持久化，而请求返回 `UNAVAILABLE`；完整 J52 验收仍需跨副本与同候选证据。
* **Lease 与 Watch 装配。** M3 runtime 仅在 M4 Lease 激活配置和启动前置校验通过后装配 Lease handler；WatchGateway 同样依赖此路径提供的 event-history runtime。没有该激活条件时对应方法返回 `UNIMPLEMENTED`。代码接线不代表 J50/J51 或完整 M4/M5 客户端矩阵通过。
* **读缓存。** `read_cache_enabled` 默认 `false`，公开运行配置验证器拒绝 `true`。内部构造器接收缓存参数不等于公开运行时支持启用。只有 J36 身份失效联动与覆盖证明完成后，才可另行评估启用。

## 3. 备份与恢复边界

一致切点协调器会关闭持久 writer admission，等待已登记 writer 和 publication 排空，核对 published/finalized 位置并检查物理闭包，然后持久化 cut。`CUT_ESTABLISHED` 后 source 继续处于写冻结状态；该状态不提供 abort/thaw。当前 snapshot-export 命令读取并校验已持久化 cut，不启动 cut coordinator；目前源码中 coordinator 的调用来自集成测试。因此 plan/status 与 export 组件不等于完整可操作的生产备份入口。

隔离 restore 写入全新物理目标，并由 restore operation ID 推导非零且不同于来源的 `clusterId`。目标不继承源 owner 或 Auth session/token；客户端须对新 endpoint 重新认证。J57 的两个 history layout、真实 snapshot/export、故障恢复、ACL 和只读 verify 门禁尚无通过报告；已有文档记录的临时集群尝试为 failed，不能作为验收证据。操作细节和恢复边界见[备份计划与状态](../admin/j57-backup-plan-status.md)。

## 4. 发行边界

当前 `build/release-decisions.json` 中 I07 与 I08 均为 `waiting_input`。许可、正式 artifact 坐标、publication destination、授权规则都仍为空；这里不定义这些值，也不把本地构建或镜像检查解释为发行授权。状态和必需输入见[公开发行策略](open-source-policy.md)。
