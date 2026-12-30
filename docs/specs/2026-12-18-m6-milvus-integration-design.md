# M6 Milvus 新集群接入设计

**状态：待设计评审** · **日期：2026-12-18** · **需求与代码基线：** [上游 main / bdb262f](https://github.com/Reidddddd/etcd-hbase/tree/bdb262f37e1d0289545e5e0301b9a4c38cc1c478)

> 本文定义 J60–J67 的接入边界、消费者行为、错误传播、缓存对照、运维适配与验证契约，承接 [主计划](../../DEVELOPMENT_PLAN.md)、[Milvus 调用基线](../milvus-etcd-usage.md)、[API 矩阵](../api-matrix.md)、[分类验收目标初稿](../acceptance-targets.md)及 [M0](2026-10-10-m0-engineering-environment-protocol-design.md)、[M1](2026-10-30-m1-storage-scan-budget-design.md)、[M2](2026-11-03-m2-commit-mvcc-recovery-design.md)、[M3](2026-11-06-m3-kv-txn-compatibility-design.md)、[M4](2026-11-11-m4-lease-watch-design.md)、[M5](2026-11-20-m5-auth-gc-lifecycle-design.md) 设计。逐步实施命令、机器配置、agent 执行记录和原始产物报告留在本地。

**事实**来自上述固定代码基线、固定上游源码 commit 或仓库已合并文档；**已确认要求**来自主计划与已批准设计；下文新增接入约定、调用侧处置、验证夹具及验收矩阵均为**提议**，需经本轮设计评审和后续实现验证；**待输入**依赖目标环境与部署方确认，不由公开临时环境代填。本文不勾选 M0–M6 阶段验收，不把已合并的 M1–M5 代码视作 M5 或 M6 已经完成验收。

## 1. 目标、场景与现状边界

M1–M5 完成了存储与扫描、提交与一致读、KV/Txn、Lease/Watch、Auth/GC/运维/备份/扩展隔离等核心服务与协议层能力开发。M6 要回答的是：当**真实新部署的 Milvus 集群（外部 etcd endpoints + Kafka）**将元数据与协调路径完整指向 `etcd-hbase` 时，所有实际消费者在启动恢复、日常 CRUD、服务注册与主备接管、动态配置、Streaming/Kafka 业务恢复、CDC 与 Telemetry、TSO 故障传播，以及健康检查与日常运维入口上是否端到端成立。

典型场景：管理员通过 J55 初始化独立空表组并完成 J51 部署清单登记，使用 J56 运行包和 Kubernetes 模板启动多副本 `etcd-hbase`；新建 Milvus v3.0.1 集群把 `etcd.endpoints`、`etcd.auth` 与 TLS 配置指向服务入口，使用外部 Kafka 作为消息队列，首次冷启动即完成 RootCoord、DataCoord、QueryCoord、StreamingCoord、StreamingNode、Proxy 等全部组件的会话注册、目录恢复、配置轮询、业务建表写入查询、组件重启主备接管及 `etcdctl`/HealthCheck 运维探查。

**表 1 基线中已具备的能力与 M6 缺口**

| 基线事实及源码入口 | M6 需要补齐 |
|---|---|
| M3–M4 与 M5（J50–J58）核心服务代码已合入 `origin/main`；J59 公开默认发行包、双 Quickstart、M5 组合 runner 与阶段证据仍处于开放 PR 与收口阶段 | J60.1 可在对应能力可用时提前开展最小 smoke 并显式记录未覆盖项；J60.2 正式接入及 M6 阶段退出仍严格以 M3–M5 首版能力与 J59 收口通过为前提 |
| [Milvus 调用基线](../milvus-etcd-usage.md)与 [源码审计清单](../baselines/j00-source-baseline.json) 已固化 Milvus v3.0.1（`658cbd16899bb715a17d4d6f727531a376678ca6`）的 U01–U16 静态审计；`testkit` 目前只有 L1/L2 原生对照与独立 Go 场景 | 建立真实的 L3 Milvus 消费者端到端驱动、覆盖矩阵与故障证据，覆盖全部 U01–U16 及接口层间接调用，不能用 L2 合成 RPC 替代真实 Milvus 组件 |
| `deploy/kubernetes` 已提供 J56.4a Chart 模板（独立 auth/data Service、PDB、NetworkPolicy、动态/静态 owner identity），但未包含 Milvus 新集群外部 etcd 接入模板与参数校验 | 提供新集群外部 etcd + Kafka 接入模板、凭据/TLS/端口映射规范、启动顺序和部署检查清单，禁止内嵌 etcd 或旧数据迁移路径混入 |
| [API 矩阵](../api-matrix.md) 明确了轻量 Count 差异、非 Raft `Status` 投影、Auth 管理拒绝和全局 key 空间；`m3-runtime.schema.json` 当前将 `read_cache_enabled` 锁死为 `false` | 在真实 Milvus 路径复核 R10 Count 消费者与全部非 rootPath 全局 key；J63 先完成无缓存基线，J63.2 再在 J36/J51.3 启用门槛解除后对照验证优化路径 |
| [Milvus 调用基线 U14](../milvus-etcd-usage.md) 确认 v3.0.1 `internal/tso/tso.go` 的 `loadTimestamp` 会吞掉后端 Load 错误并返回零时间（R08 仍未关闭） | J66 审计全部高水位/ID/元数据吞错点，落实获批准的调用侧修复或经验证的故障隔离方案，并出具端到端故障阻断证据 |
| J54 已实现 `MemberList`、非 Raft `Status`（`M3MaintenanceStatusReader`）与 `Alarm GET`（`MaintenanceAlarmService`），并含 `testkit/etcdctl` 锁版本依赖 | J67 按 Milvus `HealthCheck`、部署探测脚本和运维常用 `etcdctl` 命令逐项核对 TLS、ClientURLs、`Status.errors` 分类及操作手册一致性 |

M6 保持项目既定边界：仅面向**新建 Milvus 集群**、**外部 etcd endpoints** 和 **Kafka** 消息队列；不覆盖旧集群数据迁移工具（`cmd/tools/migration`）、embedded etcd 模式、Woodpecker 内部路径或未声明的第三方扩展。`etcd-hbase` 自身不依赖 Kafka，也不解释 Milvus 的 protobuf value 或目录业务语义。大规模压测、长期稳态、HBase Region split/RS 故障和原生同负载性能对照继续归 M7（J70–J77）；生产灰度、监控门槛、运行手册移交与制品正式发布归 M8（J80–J86）。

**表 2 M6 任务与设计交付**

| 任务 | 本设计规定的交付 |
|---|---|
| J60.1 / J60.2 | 固定 Milvus 版本与 Kafka 新集群接入模板；提前 smoke 与正式空表组冷启动、全部全局 key 路径、TLS/Auth 接线及部署说明 |
| J61.1–J61.3 | Root / Data / Query 三类 catalog 独立覆盖表、冷启动恢复扫描、完整业务 CRUD 场景与 Count 实际消费复核 |
| J62.1–J62.4 | Session 注册/续租/失联删除、主备竞争接管、Streaming Resolver 断线/压缩/旧 token 重建、Proxy/节点 Watcher 跨 Pod 重连与无幽灵 session 证据 |
| J63.1 / J63.2 | 5 秒配置轮询（参数化周期）与线性化写后读无缓存基线；J36 解锁后的身份/视图失效与合并收益独立对照 |
| J64 | StreamingCoord/Node 子元数据与 salvage/consume checkpoint 顺序持久化及 Kafka 环境业务恢复验证 |
| J65 | CDC 复制任务 ModRevision 条件删除与迟到任务防护；Telemetry `/client-telemetry/configs/` 等全局前缀无白名单遗漏验证 |
| J66 | TSO/ID 初始化与后端读取失败端到端错误链审计、吞错风险（R08）处置方案与故障阻断证据 |
| J67 | Milvus HealthCheck、部署就绪/探活脚本、常用 `etcdctl` 入口与非 Raft `Status`/TLS/Member URLs 操作手册对齐 |

## 2. 总体集成架构与不变量〔提议〕

```mermaid
flowchart TD
    subgraph Milvus[新建 Milvus v3.0.1 集群（外部 Kafka）]
        Coord[MixCoord / RootCoord / DataCoord / QueryCoord]
        Stream[StreamingCoord / StreamingNode]
        Nodes[Proxy / DataNode / QueryNode / CDC]
        Config[EtcdSource 5s 配置轮询 / TSO / Telemetry]
        Health[HealthCheck / 部署探针 / etcdctl]
    end

    subgraph Kafka[外部 Kafka 集群]
        Topics[WAL / PChannel Topics]
    end

    subgraph Routing[Kubernetes Service 与 TLS 路由]
        AuthSvc[Auth Bootstrap Service（受控认证入口）]
        DataSvc[Data Service（仅路由数据就绪副本）]
    end

    subgraph Service[无本地业务持久化的 etcd-hbase 多副本]
        PodA[Pod A：gRPC / Auth / ReadView / Watch / Owner 转发]
        PodB[Pod B：当前表组 Commit Owner / Expiry / GC]
    end

    subgraph Backend[HBase 隔离后端]
        AuthTable[auth-control 逻辑表 + 部署 registry]
        TableGroup[独立业务表组：system / latest / history 或 native]
    end

    Coord & Stream & Nodes & Config & Health -->|etcd v3.5.23 gRPC + TLS + token| DataSvc
    Health & Coord -->|认证可达窗口 Authenticate| AuthSvc
    Stream <-->|仅 Milvus 侧使用| Topics
    AuthSvc --> PodA & PodB
    DataSvc --> PodA & PodB
    PodA <-->|mTLS 内部 owner 转发| PodB
    PodA & PodB --> AuthTable
    PodA & PodB --> TableGroup
```

**表 3 M6 参与方职责与边界**

| 边界层 | 职责与所有权 | 禁止事项 |
|---|---|---|
| `etcd-hbase` 服务端 | 严格执行固定 etcd v3.5.23 协议、原始字节排序、全局 key 空间、跨副本 Auth/Lease/Watch/MVCC 与受控错误投影 | 不得添加 Milvus rootPath 白名单、不得解析 Milvus proto、不得引入 Kafka 依赖、不得以空响应掩盖后端故障 |
| Milvus 部署模板与配置 | 固化镜像摘要、外部 etcd endpoints、TLS/SNI、HBase 凭据引用、Kafka 地址、metaRoot/kvRoot/configRoot 及健康探测参数 | 不得默认开启 embedded etcd、不得复用已存数据的旧表组、不得把真实凭据明文写入模板或仓库 |
| 调用侧安全补丁/隔离（J66） | 消除或隔离 TSO/ID 把读取失败误判为零值初始化的行为，明确故障停机或阻断边界 | 不得通过修改 `etcd-hbase` 将存储错误改成空 KV，也不得跳过端到端失败演练 |
| L3 集成验证夹具（`testkit` / 独立 runner） | 编排空表组 bootstrap、多副本服务、Kafka、Milvus 组件与可复现故障注入，采集协议/消费者覆盖表与结构化证据 | 不得把开发无认证 loopback smoke 冒充安全/多副本正式验收；不得在公开 CI 隐式依赖私有镜像或目标凭据 |

M6 必须始终保持以下不变量：

1. **服务端协议中立。** `etcd-hbase` 只把 Milvus 写入的所有 `metaRoot`、`kvRoot`、`configRoot`、`/client-telemetry/configs/` 和 `health` 视作原始字节；任何基于路径前缀的特殊分支、过滤或业务解释均视为架构违规。
2. **表组物理隔离。** 每个新 Milvus 集群独占一个监听端口绑定和一个经 J55 初始化的独立 HBase 表组；多个 Milvus 集群不能混用同一表组，也无需在 rowkey 中增加额外集群路由 ID（D02）。
3. **失败显式传播。** HBase 超时、权限撤销、auth-control 不可用、时钟不健康、压缩越界和预算超限必须按 [API 矩阵 §6](../api-matrix.md) 投影到 Go `rpctypes` sentinel，并在真实 Milvus 消费者层验证最终行为，禁止静默降级为空列表或零值初始化。
4. **多副本无粘性前提。** 任何 Milvus 组件在任意副本完成 `Authenticate`、写元数据、建 Watch 或续租后，删除单个或全部 `etcd-hbase` Pod 并重建时，组件须通过重连/token 刷新/列表重建恢复一致视图，不留幽灵 session 或悬挂主备。
5. **语义边界不静默放宽。** 轻量 Count（D03）、非 Raft `Status` 投影、`physical=true` 的精确删除口径、以及 J36 缓存默认关闭门槛在 M6 继续生效；若真实 Milvus 路径暴露与已接受边界冲突的消费者，必须立项评审并更新基线，不能临时在服务侧打补丁伪造数值。
6. **阶段门与证据分离。** 提前 smoke（J60.1）、公开隔离环境 L3 集成、目标 HBase/K8s/安全环境验证分别建账；任一较窄范围的通过不得升级表述为完整 M6 或生产验收通过。

## 3. J60：新集群接入拓扑、版本锁与部署契约〔提议〕

### 3.1 固定版本基线与变更核对

M6 沿用 J00 锁定的公开软件基线，并在接入前生成一份不可变的**部署环境清单**（记录所有实际摘要，不进入私有凭据）：

- **Milvus：** 最低支持且首版验收固定 `v3.0.1`（commit `658cbd16899bb715a17d4d6f727531a376678ca6`，对应公开容器镜像固定到具体 `@sha256:` digest）。若目标集群使用 `v3.0.2` 或更高版本，须先按 [调用基线「后续版本复核」](../milvus-etcd-usage.md) 重跑 `scripts/verify_j00_baseline.py` 与依赖/消费者审计，更新矩阵后方可执行 J60.2。
- **etcd client 与运维工具：** Milvus 根模块与 `pkg` 模块均使用 `go.etcd.io/etcd/client/v3 v3.5.23`，协议对照固定 `v3.5.23`（`1cf4bc40111fd95d1e14a90a09a146357b15eb13`）；`etcdctl` 同样固定 v3.5.23（见 `testkit/etcdctl/go.mod`）。
- **消息队列：** 外部 Kafka（公开 L3 验收固定具体公开镜像与版本摘要，支持 KRaft 或受控 ZooKeeper 模式）；不启用 Pulsar、RocksMQ 或 Woodpecker，防止混入非首版范围的元数据路径。
- **服务运行包与后端：** `etcd-hbase` 使用 J56.1/J59 锁定的 JDK 21 运行包与镜像；公开临时验收使用隔离安全 HBase/KDC 环境，目标集群实际 HBase/Hadoop/认证组合由 B02/B03/B06 冻结并另记目标证据。

### 3.2 外部 etcd endpoints、TLS 与认证接线

**表 4 Milvus 新集群关键配置映射**

| 配置域 | Milvus 配置项 | 与 `etcd-hbase` 的契约要求 |
|---|---|---|
| 外部模式 | `etcd.use.embed=false`、`etcd.use.ssl`、`etcd.endpoints` | 指向 `etcd-hbase` 的数据 Service 或多副本客户端可达地址；禁止启用内置 etcd；配置多 endpoint 时与 `MemberList` 返回的 `ClientURLs` scheme 和 TLS SAN 一致 |
| 认证凭据 | `etcd.auth.enabled=true`、`etcd.auth.userName`、`etcd.auth.password` | 通过 K8s Secret / 受控文件挂载注入，不写入明文 values；由 Go client `getToken` 自动调用 `Authenticate` 换取 opaque token 并随 metadata 传递；开发无认证 smoke 须显式配置独立 profile 并单独标注范围 |
| 传输安全 | `etcd.ssl.tlsCert`、`tlsKey`、`tlsCACert`、`tlsMinVersion` | 与 `etcd-hbase` 监听器证书、SNI（`runtimeValidation.tlsServerName`）和信任 CA 对齐；生产安全配置禁止明文传输凭据，证书覆盖全部广告地址 |
| 全局前缀 | `etcd.rootPath`、`etcd.metaSubPath`、`etcd.kvSubPath`、`etcd.configSubPath` 及 `/client-telemetry/configs/`、`health` | 验证任意合法字节前缀及无前缀全局路径均在同一表组工作；服务不校验或限制 `rootPath` |
| 消息队列 | `mq.type=kafka`、`kafka.address` 及相关 SASL/TLS 项 | 仅 Milvus 组件连接 Kafka；`etcd-hbase` NetworkPolicy 的 egress 明确不包含 Kafka 端口，验证服务零 Kafka 依赖 |
| 资源与超时 | `metastore.paginationSize`、`readConcurrency`、`maxEtcdTxnNum`、`session.ttl`、`etcd.requestTimeout` | 初始保留 v3.0.1 默认值作为观察基线（见[目标初稿](../acceptance-targets.md)）；任何调优参数必须记录配置覆盖和理由，避免用调大超时掩盖故障 |

### 3.3 空表组初始化与冷启动顺序（J60.1 与 J60.2 分界）

为避免 Milvus 启动阶段因表组未初始化或认证清单未登记而陷入无意义的连接重试，冷启动严格遵守以下顺序：

1. **后端准备：** 管理员按 [J55 bootstrap](../admin/j55-bootstrap.md) 预置 registry 与 auth-control，执行 `init plan → init apply → init status` 确认新表组达到 `ACTIVE`，记录 `cluster_id`、`table_group_id` 与格式能力。
2. **认证登记：** 按 [J51 部署清单](../admin/j51-authentication.md) 执行 `auth-registry plan → initialize/update → status`，绑定目标 `trust_domain`、`backend_identity_domain`、版本化客户端凭据和该表组运行配置。
3. **服务就绪：** 通过 `deploy/kubernetes` 启动多副本 `etcd-hbase`，确认认证可达入口与数据 Service 均有健康副本，且 `MemberList` 返回非空可达 `ClientURLs`、`Alarm GET` 无活跃告警、`Status` 可解释。
4. **Milvus 启动：** 确认 Kafka 主题与对象存储（如 MinIO/S3 公开临时依赖）可达后启动 Milvus 组件（支持 MixCoord + Proxy + DataNode + QueryNode + StreamingNode 分布式形态；smoke 阶段可先验证分布式最小拓扑，正式接入必须覆盖完整分布式多角色拓扑）。

- **J60.1 提前 smoke 边界：** 在 M3–M5 对应能力可用即可开展，固定公开 Milvus v3.0.1 + Kafka + 隔离安全/公开 HBase 最小拓扑，验证空表组冷启动、Authenticate、健康探测、核心组件注册与基础建表插入查询；未覆盖的故障场景、多副本切换、缓存优化及完整消费者目录必须在 smoke 报告中显式列为 `not-covered`，不得当作 J60.2 完成。
- **J60.2 正式接入边界：** 要求 M3–M5 首版能力（含 J59 默认发行包与兼容文档）就绪；在多副本 `etcd-hbase`、启用 TLS 与实际后端认证、空表组冷启动条件下，贯通全部全局 key 路径、全部 U01–U16 消费链路和可复用部署模板/排障说明。

## 4. J61：Root / Data / Query Catalog 恢复与业务 CRUD〔提议〕

Milvus 的三类 catalog 共享 `internal/kv/etcd/etcd_kv.go`（`MetaKv` / `TxnKV`），但在 key 形态、扫描深度、分页大小、事务组合和删除语义上差异显著。J61 要求按三个子任务分别建立**独立覆盖表**，记录实际触发的 etcd RPC、选项组合、响应消费和断言结果。

**表 5 三类 Catalog 的重点接入路径与边界**

| 子任务 | 真实 Milvus 消费路径与 key 形态 | 核心 etcd 操作与风险点 | 必须核对的边界 |
|---|---|---|---|
| **J61.1 Root catalog** | Database、Collection、Partition、Field/Schema、Alias、Index、Privilege/RBAC 元数据，以及 `legacy_tombstone_gc` / `legacy_snapshot_gc`（U11） | 点读/前缀读（U01）、`WalkWithPrefix`（U02，GC 批次 2000）、多 key `MultiSave`/`MultiRemove`（U04）、`VERSION=0` 防重复创建 | 空集群下 legacy GC 发起的空范围扫描必须返回成功空结果而非错误；业务 tombstone 只是不透明 value 字节，不得误判为服务逻辑删除；DDL 并发重名创建须经 Txn CAS 保持唯一性 |
| **J61.2 Data catalog** | Collection 并发恢复（默认并发 32 × segment / insert / delta / stats / BM25 五类扫描，U10）、Flush/Compaction/Index 任务、Channel Checkpoint、Import 任务、`GcConfirm` | 无 Limit 前缀读与大页 `WalkWithPrefix`（默认 `paginationSize=100000`）、`HasPrefix`（U03）、`GcConfirm` 全范围 `LoadWithPrefix`、原子多 key 状态更新 | 验证同一 collection 下多类元数据更新在崩溃重启后恢复一致；`GcConfirm` 消费空 keys/values 且后端失败返回 `false` 而非误判可回收（D08 不预支改成 `HasPrefix`）；复核大响应/单请求预算超限时失败不截断 |
| **J61.3 Query catalog** | Collection/Partition 加载目标（Target）、Replica、ResourceGroup、Channel/Segment 分布、Balance/Load 任务与恢复链路 | 精确点读、前缀列表、多 key `Txn` 更新 target/任务状态、组件重启后完整重建内存视图 | 在固定 v3.0.1 源码中逐项核对 QueryCoord v2 实际使用的全部 `MetaKv` 前缀与调用入口；覆盖 Load → Query/Search → Release → 重启恢复全周期，确认重启后 target/replica 不丢不漂移 |

### 4.1 业务 CRUD 与重启恢复闭环

J61 必须通过真实的 Milvus 客户端（如 PyMilvus / Go SDK）驱动完整业务生命周期，并在关键阶段触发坐标组件重启以迫使真实 catalog 恢复扫描执行：

1. **DDL 与对象管理：** CreateDatabase → CreateCollection（含动态字段/标量/向量/BM25 等字段组合）→ CreatePartition → CreateAlias / AlterAlias → CreateIndex → Describe/List 校验。
2. **数据面与元数据推进：** Insert → Flush（触发 segment/binlog/stats 元数据落盘与 DataCoord 状态迁移）→ BuildIndex → LoadCollection → Search / Query → Upsert / Delete → Compaction → 再次 Search/Query 校验结果准确。
3. **重启恢复核验：** 在业务数据已落盘并加载状态下，依次或同时重启 RootCoord / DataCoord / QueryCoord（或 MixCoord），核对恢复日志、扫描页数、零错误恢复后的 collection/partition/segment/index/target 状态与重启前严格一致，继续执行读写与 DropPartition / DropCollection 清理并验证回收后元数据收敛。

### 4.2 R10 Count 消费者运行时复核

J00 的静态审计确认新集群 Kafka 主路径不依赖分页 Count 作为全范围总数，但动态接口选项仍须在 M6 实证关闭 R10：

- 在 J61 与 J65 运行期间开启受控的服务端请求统计（仅记录方法与选项类别，不记 key/value）：核对所有发出的 `Range` 请求的 `limit`、`count_only` 和 revision 过滤组合。
- 若观测到任何真实 Milvus 路径发出**无正 Limit 的范围 `CountOnly`**（首版返回 `UNIMPLEMENTED`）或**带 revision 过滤并把 `Count` 当过滤前总数**的请求，立即记录调用栈与组件归属并阻断 M6 退出，提交设计评审决定，不私下放宽矩阵或伪造总数。
- 确认 `WalkWithPrefix` 在真实多页场景（如构造超过单页阈值或调小 `metastore.paginationSize` 的参数化测试）严格按 `More` 和 `lastKey + 0x00` 推进，未遗漏或重复任何 catalog 记录。

## 5. J62：Session、Streaming Resolver、主备与 Proxy Watcher〔提议〕

服务发现与租约协调是 Milvus 对 etcd 强一致性、原子性、Watch 顺序和重连语义最敏感的链路（U05–U08、C16–C22）。J62 将四个消费角色拆分验证，逐项出具事件覆盖记录与“无幽灵 session”证明。

### 5.1 J62.1 Session 注册、续租与失联删除

- **ID 分配与原子注册：** 核对 `M/session/id` 的 `VERSION=0` 初始化与 `VALUE` CAS 自增，及协调器单 `Txn` 同时注册主体 key、三个 legacy role key（绑定同一 Lease）与不带 Lease 的 version key（U05）。构造部分准备失败或并发注册冲突场景，验证不会出现只注册部分角色的可见状态。
- **KeepAlive 与失联退出：** 核对 15 秒默认 TTL（及参数化短 TTL 验证用例）下的 `LeaseKeepAlive` 双向流与 `TTL/3` 续租频率（U06、C17）；验证纯续租不产生 KV revision 增长或 PUT 事件。强制 `SIGKILL` 节点进程后，验证到期删除在可控时钟窗口内原子移除全部仍绑定该 Lease 的角色 key、保留独立 version key，并向订阅者交付携带准确 `PrevKv.Value` 的 `DELETE` 事件。
- **TTL 校验与优雅停机：** 验证 `TimeToLive` 在租约失效或被 `Revoke` 后返回客户端可识别的 `TTL<=0` 或 `ErrLeaseNotFound`（U06、C18），促使 Milvus `checkKeepaliveTTL` 正确触发 session 失效/退出；验证优雅停机路径调用 `Revoke` 即时下线，不留残留 key。

### 5.2 J62.2 主备竞争、接管与旧实例恢复

- **Active/Standby 竞争：** 启动同角色多实例（如 MixCoord / RootCoord / DataCoord / QueryCoord standby 配置），验证基于 Lease + `VERSION=0` Txn 的选主互斥性：仅一个实例成为 Active，Standby 在目标前缀或主节点 key 上按 `Get R → Watch R+1`（或调用方指定 `R`）阻塞等待。
- **接管与旧主恢复：** 强制终止或网络隔离当前 Active 实例，验证其租约到期/撤销触发 `DELETE` 事件后，Standby 及时接管并完成 catalog 恢复与对外服务；旧 Active 实例恢复网络连接或重新拉起时，因原 Lease 失效/key 版本变化必须退化为 Standby 或退出重启，不能以旧身份继续提交冲突元数据事务。

### 5.3 J62.3 Streaming Resolver 发现与重建

核对 `internal/util/streamingutil/service/discoverer/session_discoverer.go`（U08）的完整状态机：

- 初始列表采用 `Serializable` + `Prefix` 读取并记录水位 `R`，随后从 `R+1` 建立 Watch，收到的 `PUT` 更新节点、`DELETE` 按 `Kv.Key` 移除，并用响应 `Header.Revision` 推进本地水位。
- **历史压缩重建：** 在流断开期间由管理员执行 `Compact` 推进压缩水位超过客户端记录的 `R`，恢复连接后验证服务端返回 `Canceled + compact_revision`，触发 Milvus `IsRetriableWatchErr` 识别 `ErrCompacted`，退出本轮 `Discover` 并重新全量列表再建立新 Watch，最终节点集合与权威存储完全一致。
- **旧 token 刷新与重建：** 主动轮换/撤销客户端认证会话或令会话到期，验证 `Unauthenticated + ErrInvalidAuthToken` 触发 Go client token 刷新与 discoverer 重建，过程中不会因权限失败把节点集清空为“零节点”或长期卡死。

### 5.4 J62.4 Proxy / 节点 Watcher 与跨 Pod 重连

- **独立消费者核对：** 分别记录 `QueryCoord` 节点 watcher、`ProxyWatcher`（U07）、`DataCoord` 节点 watcher 及 `StreamingCoord` 发现器的事件覆盖清单：覆盖服务启动并发注册、节点上线/下线、列表 `R` 与 `Watch R+1` 交接期间并发写入（证明无间隙、无乱序）、`DELETE` 依赖 `PrevKV` 反序列化节点信息。
- **无幽灵 session 证明：** 组合执行以下扰动后，比对 `etcd-hbase` 当前存活 `M/session/` 键集合与 Milvus 各组件内存视图（通过组件诊断接口或业务路由行为验证）：
  1. 删除承载 Watch/KeepAlive 流的单个 `etcd-hbase` Pod，迫使 Go client 自动重连到其余副本并从安全 revision 回放；
  2. 滚动重启全部 `etcd-hbase` Pod（含 owner 切换与跨副本会话激活）；
  3. 在流中断窗口内下线一个 Milvus 节点并上线一个新节点。
- 断言所有 Milvus 组件最终视图与权威存储逐条一致：既无已下线节点残留（幽灵 session），也无在线节点漏失。记录重连耗时、是否触发 rewatch 以及客户端观测到的错误类型，不承诺 Pod 退出期间 TCP/gRPC 流“零中断”。

## 6. J63：配置 5 秒周期读与写后线性化读取〔提议〕

Milvus 通过 `pkg/config/etcd_source.go`（U09、C23）按默认 5 秒周期对 `root/config` 前缀发起 `Serializable` Range 读取（3 秒上下文超时），并在动态修改配置后通过 `BaseTable` 发起不带 `Serializable` 的线性化读取刷新，另在 `pkg/config/manager.go` 使用 `CreateRevision` 条件事务更新配置。

### 6.1 J63.1 无缓存正确性基线

J63.1 不依赖 J36，作为基础功能先行完成：

- **参数化周期轮询：** 支持在验证中保持默认 5 秒周期，并允许缩短轮询间隔以放大并发观测；多组件（MixCoord、Proxy、DataNode、QueryNode、StreamingNode）同时周期拉取 `root/config` 前缀。
- **写后线性化读取：** 通过 Milvus 配置更新入口（`AlterConfig` / 配置键写入与删除）写入新配置项并立即触发写后刷新；确认在多副本 `etcd-hbase` 场景下，即使写请求在副本 B 提交、读请求落到副本 A，不带 `Serializable` 的读取仍须命中包含本次提交的强一致 ReadView，不会读到旧值。
- **失败不清空配置：** 注入临时 HBase 不可用、deadline 超时或凭据失效，验证 `EtcdSource` 收到真实错误并保留既有内存配置，绝不因服务端误返空 `Kvs` 而将运行配置重置为空。
- **基线观测：** 记录各消费者实际发出的请求频率、选项、响应字节、HBase 逻辑/物理扫描次数与 p99，作为 J63.2 与 J71.2 的无缓存基线。

### 6.2 J63.2 优化路径（依赖 J36 与 J51.3 解锁）

当前主干 `config/schema/m3-runtime.schema.json` 将 `read_cache_enabled` 固定为 `false`，且 M3/M5 设计明确规定：只有在 J51.3 与 J36 完成跨副本身份/失效独立证据后才可开放运行时配置开关。J63.2 遵守这一门槛：

- **解锁前置：** J36 的 `RangeResultCache` 已绑定 `tableGroupId`、`profile`、`storageProfile`、`authorizationScopeDigest`、`sequence`、`targetRevision`、`compactRevision` 及完整查询选项；启用前须确认配置 schema 与运行时激活入口解除 `const: false` 限制，且满足 J51.3 的跨副本身份撤销/轮换失效契约。
- **正确性独立验证：** 开启缓存与请求合并后，在多副本 `etcd-hbase` + 多 Milvus 组件下验证：
  1. 写后立即读（含 `Serializable` 与默认一致读）在 `sequence` 推进后不返回陈旧配置；
  2. metadata-only 提交（如 Lease 续租推进 `sequence` 而 `revision` 不变）不会绕过屏障证明；
  3. 用户权限变更或凭据轮换后，旧授权代次的缓存项立即不可命中，且不向不同授权主体泄露缓存结果；
  4. 合并等待者之一取消请求不会中断共享 producer 或损坏其他等待者，且实际 HBase 扫描排空后才归还预算。
- **性能收益单独报告：** 在相同配置规模与进程数下，与 J63.1 无缓存基线并列报告缓存命中率、请求合并率、HBase 扫描次数下降幅度、内存占用及配置更新可见延迟；J63.2 未解锁或未通过时，保留为未完成，不阻碍 J63.1 基线验证，也不得在默认关闭状态下宣称 J63.2 完成。

## 7. J64：StreamingCoord/Node 元数据与 Kafka 环境业务恢复〔提议〕

Milvus v3.0.1 引入基于 StreamingCoord / StreamingNode 的 WAL 架构。在外部 Kafka 模式下，Streaming 组件将分片分配、消费进度与恢复检查点保存在 `etcd-hbase`（U12、C24），而真实消息日志位于外部 Kafka。

### 7.1 元数据与 Checkpoint 顺序契约

核对 `M/streamingcoord-meta/` 与 `M/streamingnode-meta/wal/<pchannel>/...` 路径上的真实持久化顺序：

1. **子元数据先于检查点：** 在持续写入（Insert/Delete/TimeTick/Segment 分配）过程中，StreamingNode 先通过批量 `Put`/`Txn` 持久化 vchannel/segment 等子元数据，全部成功后才推进 `salvage checkpoint` 与 `consume checkpoint`。这是消费者跨多个 etcd 请求建立的因果顺序；`etcd-hbase` 必须保证每个成功返回对后续请求立即可见、单次多 key `Txn` 原子可见且重启不丢失已确认提交。
2. **分步故障与恢复演练：**
   - **StreamingNode 进程强杀恢复：** 在持续向 Kafka 写入并产生未 Flush 数据期间强杀 StreamingNode，重启后验证其从 `etcd-hbase` 读回正确的子元数据与 checkpoint，从 Kafka 精确重放未确认消息，最终数据完整且无重复/丢数。
   - **StreamingCoord 切换与重分配：** 重启 StreamingCoord 或触发 pchannel 重新分配，验证 `streamingcoord-meta` 版本条件更新（防止旧分配覆盖新分配）与 StreamingNode 接管正常。
   - **`etcd-hbase` 故障窗口交叉：** 在 StreamingNode 推进子元数据后、写 checkpoint 前重启 `etcd-hbase` owner 副本或注入一次写超时，验证未确认提交按 M2 恢复契约一致落盘或明确失败，StreamingNode 重试/恢复后仍遵守“先子元数据后 checkpoint”的不变量，不会出现 checkpoint 超前于子元数据的损坏状态。

### 7.2 零 Kafka 依赖边界

M6 明确验证 `etcd-hbase` 的二进制依赖、运行配置和网络策略完全独立于 Kafka：

- `etcd-hbase` 进程与容器不引入 Kafka 客户端依赖，不配置 Kafka 地址，NetworkPolicy 不放行到 Kafka 的出站流量；
- 仅 Milvus 的 StreamingNode/StreamingCoord/DataCoord 等按需连接外部 Kafka，确保后续替换或升级 Kafka 版本不影响 `etcd-hbase` 存储契约。

## 8. J65：CDC ModRevision 条件删除与 Telemetry 全局前缀〔提议〕

### 8.1 CDC 复制任务条件删除（U13、C12、C25）

Milvus CDC 模块通过 `internal/cdc/meta/replicate_meta.go` 与 `internal/cdc/controller/controller.go` 管理复制任务：

- **列表与 Watch 衔接：** 以 `Prefix` + key 升序读取复制任务列表，记录 `Header.Revision`，随后以 `WithPrefix` + `WithPrevKV` + `WithRev` 订阅任务变更。
- **ModRevision 条件删除防护：** 删除任务时构造 `If(ModRevision(key) == observedModRev).Then(OpDelete(key))`。验证以下竞争场景：
  1. 正常删除：读取到 `modRev = r1`，条件删除返回 `Succeeded=true`，并向 CDC controller 的 Watch 交付带 `PrevKV` 的 `DELETE` 事件；
  2. 迟到删除防护：在读取 `r1` 后，该任务被重建或更新至 `modRev = r2 (r2 > r1)`；旧执行器携带 `ModRevision == r1` 发起删除时，必须返回 `Succeeded=false` 且保留新版本任务不被误删；
  3. 重复删除：任务已删除后再发起同条件删除，返回 `Succeeded=false`，不制造伪事件。
- 若公开临时环境不具备双 Milvus 集群真实跨集群复制条件，仍须通过真实 Milvus CDC 组件/服务路径或隔离集成进程驱动上述完整 `replicate_meta` + `controller` 链路，并明确记录“单集群驱动 CDC 元数据/控制器”与“双集群真实复制数据面”的覆盖边界。

### 8.2 Telemetry 全局前缀与无白名单约束（U15、C27）

Milvus Telemetry 使用硬编码全局前缀 `/client-telemetry/configs/`，位于用户配置的 `metaRoot`（`M`）和 `kvRoot`（`K`）之外：

- **全局读写删验证：** 验证启动时 `loadCache` 对 `/client-telemetry/configs/` 的前缀读取、运行时下发配置的点 `Put`、配置更新以及无 Lease 的旧配置删除均在同一个表组正常执行，且与 `M/...`、`K/...` 数据严格无串扰。
- **错误消费与清理记录：** 验证 `loadCache` 遭遇后端读取错误时仅收到真实错误并按 Milvus 既有逻辑记录日志而不使 RootCoord 伪造空数据覆盖远端；记录一次性命令 TTL 归客户端内存、不创建 etcd Lease 的实际行为，并验证任何自定义前缀（包括不含前导斜杠或含特殊字节的 key）均未被服务端白名单拦截。

## 9. J66：TSO / ID 初始化与后端读取失败端到端链路〔提议〕

J00 已确认固定基线 Milvus v3.0.1 中 `internal/tso/tso.go` 的 `loadTimestamp`（U14）对任何 `Load` 错误都会吞错并返回 `ZeroTime, nil`，可能导致在 HBase 认证失败、权限不足、网络中断或超时时把高水位错误初始化为零，造成时间戳回退与数据一致性破坏（风险 R08）。主计划明确规定：**`etcd-hbase` 不能用空结果掩盖故障；J66 必须审计全部吞错点并修复调用侧或验证可隔离该故障的接入方案，提供端到端故障证据后方可关闭 R08。**

### 9.1 端到端错误链审计范围

J66 首先对固定 Milvus v3.0.1 源码执行定向错误消费审计，覆盖所有可能把“读取失败”混淆为“key 不存在”的初始化/分配路径：

1. **TSO 高水位路径：** `internal/tso/tso.go`、`internal/util/tsoutil/tso.go` 及对应 `kv.Load` 包装链（`EtcdKV.Load` 在 `Count=0` 返回 `ErrKeyNotFound`，在 RPC 错误返回 `merr.WrapErrIoFailed`）。
2. **ID 分配器路径：** RootCoord / Global ID allocator（`idalloc`）对初始高水位 key 的读取、缺失判定与持久化更新，确认是否严格区分 `ErrKeyNotFound` 与 I/O/认证/超时错误。
3. **其他关键首启初始化路径：** Session ID 计数器（`M/session/id`）、Catalog 初始元数据加载、`GcConfirm` 与 `EtcdSource` 配置首读，逐项登记当前源码对 `ErrKeyNotFound` 与后端错误的处理矩阵。

### 9.2 吞错风险（R08）的两种可选处置路径〔评审点〕

M6 使用固定版本的 Milvus 公开镜像。J66.2 先交付 HBase、`etcd-hbase`、Go client 的错误传播探针和原版 Milvus 消费观察；这些结果可以独立记录，但不能单独关闭 R08 或满足 J66/M6 退出条件。R08 仍须按获批准方案完成调用侧修复，或以端到端证据证明隔离方案满足原有门槛。

**表 6 R08（TSO 吞错）处置方案比较**

| 方案 | 具体机制 | 适用范围与收益 | 代价与限制 |
|---|---|---|---|
| **方案 A（推荐）：调用侧最小修复补丁** | 仅在真实缺键时允许首次初始化；其他读取错误直接返回并阻断分配器；同步修复同类 ID/初始化吞错点 | 覆盖启动期及运行期重新加载，不改变 `etcd-hbase` 协议语义 | 需要维护修复后的 Milvus 镜像并固定补丁提交与镜像摘要 |
| **方案 B（受限备选）：接入侧阻断与隔离** | 独立启动前检查高水位读取及认证权限，配合故障时组件隔离或停机 | 短期可沿用未修补的镜像 | 单次预检无法消除通过后到首次读取之间或运行期重新加载时发生后端故障、权限撤销的竞态 |

选择方案 B 时须验证隔离在上述窗口仍能阻断不安全的实例，并明确残余风险。未覆盖的运行期重新加载场景仍是阻塞项；单次启动探针不构成关闭 R08 的证据。

将“R08 修复全部归 Milvus 上游、项目内只观察原版消费者”作为退出门槛变更，目前是无批准记录的待决提议。若采纳，须在维护者决定中分别写明 J66.2 工具验收、完整 C26/J66/M6 故障安全验收和残余风险接受边界；在该提议获批前，恢复原有门槛。

### 9.3 端到端故障注入矩阵（C26）

完整验收须沿真实 HBase → `etcd-hbase` → Go client → Milvus TSO 与全局 ID，分别验证以下场景：

1. **成功空读与正常重启（E02）。** 验证成功响应的 `Count=0` 允许首次初始化并持久化高水位；正常重启后继续单调分配。
2. **后端不可用或超时（E01）。** 在空表组及已有高水位两种状态下，确认失败传播为适用的 `UNAVAILABLE` 或 `DEADLINE_EXCEEDED`。消费者必须阻断初始化，不得误判首次空库或覆盖既有高水位。
3. **认证失败或权限不足（E05/E06）。** 确认 `UNAUTHENTICATED` 或 `PERMISSION_DENIED` 传播到 Go client，消费者同样必须阻断初始化，不得误判首次空库或覆盖既有高水位。
4. **已有高水位的初始化读失败，后续写入仍可用。** 单独证明写路径仍可用，并观察分配器没有尝试写入高水位、持久化高水位未改变。
5. **故障解除后重启或恢复。** 在上述故障场景解除后验证既有高水位被正确读回，首次分配值严格高于故障前最后一次分配值；无分配历史的空表组不得把故障期当作成功初始化。

原版 Milvus 的错误传播与实际消费单列为 J66.2 观察，即使如实记录了吞错或写入尝试也不算通过安全验收。未采集场景保留缺口，导入记录校验不能代替现场证据。

## 10. J67：健康检查、部署脚本与 `etcdctl` 运维入口适配〔提议〕

J67 对齐 Milvus 内置健康检查、Kubernetes 探测/部署脚本以及运维人员日常使用的 `etcdctl` 命令，确保与 J54 实际实现和操作手册完全一致（U16、O01–O03、C28、C32、C33）。

### 10.1 Milvus HealthCheck 全链路

核对 `pkg/util/etcd/etcd_util.go` 的 `HealthCheck` 顺序（列表 3 秒、每成员探测 3 秒）：

1. 调用 `MemberList` 取得成员列表，校验 `ClientURLs` 非空且与外部可路由地址、TLS scheme 及证书 SAN 匹配；
2. 逐个按 member 的 `ClientURLs` 建立 client，执行 `Get("health")`：
   - 存在或不存在该全局 key 均返回成功（服务不拦截 `health` 全局 key）；
   - 若该探测账号无数据读权限返回 `PermissionDenied`，按 Milvus 既有逻辑核对实际判定行为，同时验证不因未认证或存储不可用而伪造成功；
3. 调用 `AlarmList`（映射 `Maintenance/Alarm GET`）：无告警时健康检查通过；存在真实持久化 `NOSPACE` 或 `CORRUPT` 告警、空成员目录或后端不可达时，健康检查必须失败。

在 Kubernetes 部署中，需特别注意 `ClientURLs` 广告地址与 Pod/Service 网络可达性的匹配：若 `MemberList` 广告单 Pod IP 且客户端通过 ClusterIP Service 访问，须确保 Milvus Pod 所在网络与 NetworkPolicy 允许直连广告的 `ClientURLs`（或广告经证书 SAN 覆盖的可路由端点），并在 J67 实测多副本下 `HealthCheck` 逐个探测成功与摘除过期成员的收敛。

### 10.2 `etcdctl` 常用命令与非 Raft 投影核对

使用锁定版本的 `etcdctl v3.5.23`（`ETCDCTL_API=3`，带 TLS 与 `--user` 凭据），逐项核对以下运维入口并与操作手册对齐：

**表 7 `etcdctl` 运维命令适配矩阵**

| 命令 | 期望真实行为 | 与原生 etcd 的显式披露差异 |
|---|---|---|
| `endpoint health` | 对指定端点成功探测，返回健康或真实错误（未就绪/认证失败/告警） | 遵循 `etcd-hbase` 数据就绪与 auth-bootstrap 分离路由规则 |
| `endpoint status` | 返回真实 `Header.cluster_id`/`member_id`/`revision`、应用构建 `version`、`leader`（当前经验证的 Commit Owner `member_id`，无 owner 时为 `0`）、`dbSize`/`dbSizeInUse`（StoreFile 近似投影）和 `errors` | `raftIndex`/`raftTerm`/`raftAppliedIndex` 固定为 `0`、`isLearner=false`，且 `errors` 固定披露 `"Raft metrics unavailable: this service does not use Raft"`；运维脚本不得简单用 `errors != ""` 判定集群故障，而应按文档化类别区分能力披露项与真实故障/告警项 |
| `member list` | 返回当前经强一致目录验证的成员 ID、名称与可达 `ClientURLs`；`MemberAdd/Remove/Update/Promote` 返回 `UNIMPLEMENTED` | 描述的是无状态服务副本目录，而非 Raft 共识成员；扩缩容由 Kubernetes Deployment 控制 |
| `alarm list` | 返回持久告警记录（支持按 `NOSPACE`/`CORRUPT` 与成员过滤）；`alarm disarm` 默认 `UNIMPLEMENTED` | 告警由真实存储/完整性检测器管理，不能通过 `disarm` RPC 掩盖未修复故障 |
| `get` / `put` / `del` / `watch` / `lease list` / `lease timetolive` / `compaction` | 常规排障读写、监听、租约核查与手动逻辑/物理压缩均可经认证执行 | 受轻量 Count 差异、预算限制和 `physical=true` 精确删除口径约束 |
| `snapshot save` / `defrag` / `check hash` / `move-leader` | 明确返回 `UNIMPLEMENTED` | 备份与恢复使用 J57 的 `BackupPlanCommand`/`BackupSnapshotExportCommand`/`BackupRestoreImportCommand` 管理员入口，写入操作手册引导 |

### 10.3 部署脚本与探针契约

- 核对 `deploy/kubernetes` 的 startup/readiness/liveness 探针与 Milvus initContainer/等待脚本的衔接：
  - Milvus 启动前等待脚本应探测数据 Service 可用且满足最小健康要求，避免把 `auth-bootstrap` Service（`publishNotReadyAddresses=true`）当作业务数据就绪入口；
  - 明确列出健康检查脚本在解析 `endpoint status` 时须忽略的预期能力说明（`Raft metrics unavailable: this service does not use Raft`）与必须告警的真实错误（`NOSPACE alarm active`、`CORRUPT alarm active`、`current commit owner unavailable`、`current commit owner member mapping unavailable`、`table-group size metrics unavailable`、`maintenance alarm catalog unavailable`、`application build version unavailable`）。

## 11. 可复现测试夹具、故障注入与证据边界〔提议〕

M6 属于 L3 消费者验收，依赖真实 Milvus 组件、Kafka 与 HBase，资源开销与运行时间远高于单测和 L2 MiniCluster 套件。本设计提出分层的可复现执行与 CI 边界：

1. **离线静态与配置门禁（可随 PR 快速运行）：**
   - 新集群部署模板（Helm/Compose/YAML）schema 与参数校验、禁止明文凭据/embedded etcd/私有地址扫描；
   - 覆盖表与证据 schema 校验（验证 U01–U16、C01–C33 与 J60–J67 任务映射无遗漏）；
   - J66 源码审计清单与错误传播回归校验。
2. **公开临时 L3 集成运行器（按任务/阶段受控触发，独立产物目录）：**
   - 采用确定性编排（临时隔离 Kubernetes 集群或受控容器网络），启动：安全 HBase（或隔离 HBase 集群）+ Kafka + 多副本 `etcd-hbase`（使用实际打包镜像，非 `target/classes`）+ 固定摘要的 Milvus v3.0.1；
   - 按 J60→J67 分场景执行，支持单独运行任一子任务并输出机器可读 JSON 摘要与脱敏日志（原始产物保留在本地忽略目录，禁止上传含凭据或机器路径的原始日志到公开 PR）；
   - 每个场景记录：源码/镜像 digest、表组配置与盐/布局类型（确认已选定的最终历史布局；如布局尚未冻结则按当时基线明确标注）、客户端/服务端版本、实际调用计数、故障注入窗口、错误身份、消费者最终状态以及未覆盖项。
3. **错误追踪规范（遵循主计划 §9.2）：**
   - 涉及跨层错误传播（尤其是 J62、J63、J66、J67）的报告必须完整串起：HBase 异常来源 → `etcd-hbase` 内部失败类别 → gRPC status/description → Go client `rpctypes` sentinel / 重试判定 → Milvus 消费者最终状态；不接受仅证明服务端返回了某个 gRPC code。
4. **资源与安全约束：**
   - 所有测试凭据、TLS 证书与密钥均为单次运行临时生成并在退出后清理，仅通过受控环境变量或只读挂载注入，不写入命令行参数、模板文件或仓库；
   - 测试结束在有界宽限内清理容器、命名空间、表组与临时主题，退出码如实反映失败、超时或环境不可用，不将 skip 或环境缺失转换为通过。

## 12. 按 J60–J67 的验收设计与阶段退出条件

**表 8 M6 任务、前置依赖、真实入口与必需证据**

| 任务及直接前置 | 真实消费与竞争场景 | 故障注入与必需证据 |
|---|---|---|
| **J60.1**；M3/M4 对应路径与 J50/J56 最小可用能力 | 固定 Milvus v3.0.1 + Kafka + 隔离空表组最小启动，完成登录、健康探测与最小建表查询 | 记录具体镜像/源码版本、已覆盖最小链路与所有 `not-covered` 项；明确区别于 J60.2 |
| **J60.2**；M3–M5 完整首版能力（含 J59 收口） | 多副本 `etcd-hbase` + TLS + 实际后端认证 + J55 空表组 + J51 清单登记 + 完整分布式 Milvus 冷启动 | 全部全局 key 路径可用、零 Kafka 依赖（含 NetworkPolicy 验证）、可复现部署模板与说明 |
| **J61.1–J61.3**；J60 | Root / Data / Query 三类 catalog 分别独立建表覆盖；完整业务 DDL/Insert/Flush/Index/Load/Search/Upsert/Delete/Compaction/Drop 闭环 | 坐标组件重启恢复扫描、空集群 legacy GC、大页 `WalkWithPrefix` 翻页、`GcConfirm` 失败语义与 R10 Count 请求实测审计 |
| **J62.1–J62.4**；J60 | Session ID CAS、多角色 + version key 原子注册、15s KeepAlive、Active/Standby 选主、Streaming Resolver、Proxy/QueryCoord/DataCoord watcher | 强杀节点到期删除与 PrevKV、主备接管与旧主恢复、Compact 触发 `ErrCompacted` 重建、token 撤销刷新、删单/全 `etcd-hbase` Pod 重连与“无幽灵 session”比对 |
| **J63.1**；J60、J25/J34 | 多组件参数化周期（含默认 5s）`Serializable` 配置轮询；动态改配置后不带 `Serializable` 写后线性化读 | 跨副本写后立即可见、后端故障不清空既有配置、无缓存 RPC/扫描基线记录 |
| **J63.2**；J63.1、J36 与 J51.3 解锁 | 开启 J36 缓存/合并后的多组件配置轮询与动态修改 | 写后失效、metadata-only `sequence` 隔离、身份撤销/轮换失效、等待者取消清理；与 J63.1 并列报告正确性与合并收益 |
| **J64**；J60 | StreamingCoord/Node 在 Kafka 模式下写入 `streamingcoord-meta`、`streamingnode-meta`、salvage/consume checkpoint 与业务读写 | StreamingNode 强杀重放 Kafka 恢复、StreamingCoord 切换、子元数据→checkpoint 间注入 `etcd-hbase` 切换/超时不产生超前 checkpoint |
| **J65**；J60 | CDC `replicate_meta` 列表/Watch/`ModRevision` 条件删除；Telemetry `/client-telemetry/configs/` 读写删 | 迟到/重复删除返回 `Succeeded=false` 不误删新任务；全局前缀外 key 无白名单拦截与错误消费记录 |
| **J66**；J60 | TSO/ID 空表组冷启动初始化、重启单调递增、全部初始化/分配吞错点源码审计 | C26 验证 HBase 不可用、超时、认证失效和权限撤销时的错误传播，证明高水位读取失败不回退为零值初始化；记录 R08 处置结果和原版消费者观察 |
| **J67**；J54、J60 | Milvus `HealthCheck` 全路径、部署就绪脚本、锁定 `etcdctl v3.5.23` 常用命令矩阵 | 多副本 `ClientURLs`/TLS SAN 校验、真实 `NOSPACE`/`CORRUPT` 告警触发失败、非 Raft `Status.errors` 区分、不支持运维 RPC 返回 `UNIMPLEMENTED` 与手册一致 |

### 12.1 三类结论分别记录

- **开发与公开临时 L3 验收：** 使用公开仓库默认发行包、锁定 Milvus v3.0.1 镜像、公开 Kafka 与隔离安全 HBase/KDC 环境验证 J60–J67 全部功能、故障链与证据报告；缺失真实组件路径不得用单元测试或合成 client 替代。
- **M6 阶段验收记录：** 依主计划 §11.4 逐项核对 J60–J67 全部子交付、API 矩阵 C01–C33 中归属 M6 的全部消费者项（尤其是 C12、C16、C18、C20、C22–C28、C32）、R08 与 R10 的处理结论、维护者评审意见和跨阶段剩余项。若 J63.2 因 J36/J51.3 前置未解锁而保留未完成，必须如实记录为跨阶段未闭合项，不得勾选完整 J63 或静默降级退出条件。
- **目标环境与规模验收：** 生产 HBase/Hadoop/认证组合（B02/B03/B06）、大规模启动恢复并发与数据量（J70）、多副本扩展与重复读取压测（J71）、HBase Region move/split 与长稳收敛（J73–J76）以及同负载原生 etcd 对照（J77）继续归 M7 与目标环境验收，不由 M6 公开临时集群证据替代。

## 13. 方案取舍与本轮评审点

**表 9 需明确批准的关键选择**

| 提议 | 理由及代价 | 拒绝时需要补足的能力 |
|---|---|---|
| J66（R08）优先采用 Milvus 调用侧最小修复补丁（方案 A），不以服务侧伪装空值或仅靠单次启动探针关闭风险 | 彻底消除 TSO/ID 启动与重读窗口的零值回退，保持 `etcd-hbase` 诚实错误传播；代价是需维护固定补丁版本镜像并记录补丁来源 | 若拒绝修改 Milvus 镜像，须提供可验证的外部故障隔离与运行时阻断证明，并明示残余风险是否允许进入 M7/M8 |
| J66.2 探针与观察校验作为独立工具证据交付，不单独代表 J66/M6 验收通过；将 R08 修复全部归 Milvus 上游作为退出门槛例外，须由维护者另行决定 | 允许先提交可复现工具和未执行证据披露，同时不把原版消费者吞错误写成故障安全；代价是工具交付后 J66/M6 仍保持阻塞，直到调用侧修复或隔离证据通过 | 若批准例外，须明确 J66.2 工具验收、完整 C26/J66/M6 验收和残余风险接受的边界；未批准时维持原有调用侧修复或隔离门槛 |
| J60.1 提前 smoke 与 J60.2 正式接入严格分账，J63.1 无缓存基线与 J63.2 缓存优化严格分轨 | 允许在 M5 收口或 J36 门槛解除前推进无阻塞的消费者接入与缺陷暴露，同时避免以局部验证冒充完整验收 | 若合并验收，需等待 M5 阶段门与 J36/J51.3 全部关闭后再启动 M6 实施 |
| M6 保持 `etcd-hbase` 零 Milvus 业务语义与零 Kafka 依赖，仅在 L3 集成层编排 Milvus 与 Kafka | 维持开源核心通用性与模块边界清晰；代价是测试编排需独立管理多组件环境 | 任何引入 Milvus 专属路径优化或白名单的提议须另行论证协议与开源影响 |
| `endpoint status` 与运维脚本明确区分“非 Raft 能力披露”与“真实故障/告警” | 遵守不伪造 Raft 指标的既定原则（J54）；代价是已有通用 etcd 巡检脚本需按 J67 手册做最小适配 | 若要求零改造兼容断言 `errors` 为空的外部脚本，需先在协议兼容矩阵中重新评审 `Status.errors` 契约 |
| 公共仓库中仅保存部署模板、公开镜像/版本锁和验证运行器，不固化生产目标地址、私有镜像或真实凭据 | 符合开源与安全基线（R11）；目标集群接入通过参数化 values 与独立目标证据报告衔接 | 无；禁止在公开仓库中写入任何环境专用凭据或内网地址 |
| 真实 Milvus L3 套件作为受控集成任务执行，不并入纯文档/单测 PR 必跑路径，但纳入 M6 阶段候选门禁 | 控制普通 PR CI 耗时与外部镜像依赖波动，同时保证 M6 退出有完整真实消费者证据 | 若要求每次普通 PR 运行完整 Milvus + Kafka + HBase，需先解决专用 runner 容量、镜像缓存和运行超时预算 |

本轮设计评审请重点确认上述表 9 的七项取舍，以及：

1. M6 验收所固定的 Milvus v3.0.1 公开镜像摘要；
2. 公开临时 L3 验收所用的底层历史存储布局（如 J24/J52 选型仍处于双布局并存阶段，是否要求 J60.2 仅覆盖已选定布局或双布局各跑一次）；
3. J65 CDC 验收在公开环境中是否接受单集群驱动真实 CDC `replicate_meta`/`controller` 路径，并将双集群跨集群复制数据面归入目标集群补充验证。

## 14. 固定来源与代码核对入口

上游 Milvus 源码基线固定在 `v3.0.1` commit `658cbd16899bb715a17d4d6f727531a376678ca6`，上游 etcd 协议与 client 基线固定在 `v3.5.23` commit `1cf4bc40111fd95d1e14a90a09a146357b15eb13`；下列链接均指向对应固定版本。

- 项目规划与基线：[主计划 §3.5、§4、M6、§9–§11](../../DEVELOPMENT_PLAN.md)、[Milvus 调用基线](../milvus-etcd-usage.md)、[源码审计清单](../baselines/j00-source-baseline.json)、[API 矩阵](../api-matrix.md)、[分类验收目标初稿](../acceptance-targets.md)。
- 前置阶段设计：[M0](2026-10-10-m0-engineering-environment-protocol-design.md)、[M1](2026-10-30-m1-storage-scan-budget-design.md)、[M2](2026-11-03-m2-commit-mvcc-recovery-design.md)、[M3](2026-11-06-m3-kv-txn-compatibility-design.md)、[M4](2026-11-11-m4-lease-watch-design.md)、[M5](2026-11-20-m5-auth-gc-lifecycle-design.md)。
- 仓库现有运维与运行时契约：[J06 运行配置](../config/j06-runtime-configuration.md)、[J51 认证与部署清单](../admin/j51-authentication.md)、[J52 压缩与回收边界](../maintenance/j52-compaction-storage.md)、[J54 成员目录](../maintenance/j54-member-directory.md)、[Status owner 映射](../configuration/status-owner-member-mapping.md)、[J55 bootstrap](../admin/j55-bootstrap.md)、[J57 备份与恢复](../admin/j57-backup-plan-status.md)、[Kubernetes Chart](../../deploy/kubernetes/README.md)、[J58 扩展兼容](../spi/j58-extension-compatibility.md)。
- 仓库代码核对点：`config/schema/m3-runtime.schema.json`、`core/src/main/java/io/etcdhbase/core/kv/RangeResultCache.java`、`server/src/main/java/io/etcdhbase/server/commit/M3MaintenanceStatusReader.java`、`server/src/main/java/io/etcdhbase/server/commit/MemberListGateway.java`、`core/src/main/java/io/etcdhbase/core/membership/MaintenanceAlarmService.java`、`testkit/etcdctl/go.mod`。
- Milvus v3.0.1 关键消费者源码：[EtcdKV](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/internal/kv/etcd/etcd_kv.go)、[Session](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/internal/util/sessionutil/session_util.go)、[DataCoord Catalog](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/internal/metastore/kv/datacoord/kv_catalog.go)、[QueryCoord Server](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/internal/querycoordv2/server.go)、[ProxyWatcher](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/internal/util/proxyutil/proxy_watcher.go)、[Streaming Discoverer](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/internal/util/streamingutil/service/discoverer/session_discoverer.go)、[EtcdSource](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/pkg/config/etcd_source.go)、[Streaming Recovery](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/internal/streamingnode/server/wal/recovery/recovery_background_task.go)、[CDC Meta](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/internal/cdc/meta/replicate_meta.go)、[TSO](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/internal/tso/tso.go)、[Telemetry](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/internal/rootcoord/telemetry/command_store.go)、[HealthCheck](https://github.com/milvus-io/milvus/blob/658cbd16899bb715a17d4d6f727531a376678ca6/pkg/util/etcd/etcd_util.go)。
- etcd v3.5.23 协议与客户端行为：[rpc.proto](https://github.com/etcd-io/etcd/blob/1cf4bc40111fd95d1e14a90a09a146357b15eb13/api/etcdserverpb/rpc.proto)、[rpctypes/error.go](https://github.com/etcd-io/etcd/blob/1cf4bc40111fd95d1e14a90a09a146357b15eb13/api/v3rpc/rpctypes/error.go)、[client.go](https://github.com/etcd-io/etcd/blob/1cf4bc40111fd95d1e14a90a09a146357b15eb13/client/v3/client.go)、[watch.go](https://github.com/etcd-io/etcd/blob/1cf4bc40111fd95d1e14a90a09a146357b15eb13/client/v3/watch.go)、[lease.go](https://github.com/etcd-io/etcd/blob/1cf4bc40111fd95d1e14a90a09a146357b15eb13/client/v3/lease.go)。
