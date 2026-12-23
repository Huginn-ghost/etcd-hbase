# 1. J61 Catalog 覆盖表与证据约定

本文件定义 RootCoord、DataCoord、QueryCoord 三张互相独立的覆盖表。机器清单位于 `testkit/cases/m6/J61.json`；校验逻辑位于 `scripts/verify/m6/j61_catalog.py`。每张表单独使用 `m6-catalog-coverage/v1`，并绑定同一份 40 位 `source_commit`。不能把一张汇总表拆成三个 scenario 来替代独立表。

每条覆盖记录至少包含 `operation`、`case_id` 和 `status`，完整报告还应提供 `evidence_ref` 与 `notes`。只有 `passed` 可满足完成门槛；`failed`、`not-covered`、`skipped` 或缺项均阻断。覆盖表必须列出来源 commit，现场运行时再与环境清单校验一致。

## 1.1 J61.1 Root catalog

**表 1：J61.1 Root catalog 覆盖项**

| 操作 | 核验内容 | 使用基线 |
|---|---|---|
| `database-crud` | 创建、枚举、描述及删除数据库 | Root catalog 业务 API |
| `collection-schema-scalar-vector-dynamic-bm25` | 标量、向量、动态字段及 BM25 schema 的创建和读取 | Root catalog DDL / Index 元数据 |
| `collection-create-concurrent-version-zero-txn` | 两个并发同名创建仅一个 `VERSION=0` Txn 成功 | U04；Txn compare 与 `Succeeded` |
| `partition-crud` | 创建、枚举和删除 partition | Root catalog |
| `alias-create-switch` | 创建 alias、切换目标并核对目标 collection | Root catalog |
| `index-metadata` | 创建后读取索引定义与状态 | Root catalog / Index 元数据 |
| `privilege-rbac-when-enabled` | 启用 RBAC 时验证授权成功及未授权失败 | Root catalog；环境未启用时记录原因且不伪报通过 |
| `legacy-tombstone-gc-empty-prefix-walk` | 空集群旧 tombstone 前缀 Walk 成功返回空；value 不被服务端解释为逻辑删除 | U11 |
| `legacy-snapshot-gc-empty-prefix-walk` | 空集群旧 snapshot 前缀 Walk 成功返回空 | U11 |

## 1.2 J61.2 Data catalog

**表 2：J61.2 Data catalog 覆盖项**

| 操作 | 核验内容 | 使用基线 |
|---|---|---|
| `insert-flush-multiple-segments` | Insert / Flush 生成多 segment，并记录 segment ID 与行数 | U01、U10 |
| `insert-delta-stats-bm25-binlog-metadata` | insert、delta、stats、BM25 binlog 五类元数据扫描都有结果 | U10 |
| `concurrent-multi-collection-recovery-scan` | 多 collection 并发恢复结束且无缺失集合 | U10 |
| `record-read-concurrency-and-five-scan-results` | 记录实际 `readConcurrency` 和五类扫描结果 | U10 |
| `walk-with-prefix-paginated-no-loss-no-duplication` | 小页跨页验证 `More`、字节序、`lastKey + 0x00`，并对照完整预期 key 集合 | U02 |
| `compaction-task-metadata-advance` | Compaction task 元数据从待处理推进到终态 | U04、U10 |
| `has-prefix-presence` | 空前缀与存在前缀的真实存在性结果 | U03、U10 |
| `gc-confirm-complete-prefix-read` | GcConfirm 对 collection / partition 完整前缀读取后判断空值 | U10 |
| `gc-confirm-backend-error-returns-false` | 后端读取报错时 GcConfirm 返回 `false`，不得把错误当作空前缀 | U10 |

## 1.3 J61.3 Query catalog

**表 3：J61.3 Query catalog 覆盖项**

| 操作 | 核验内容 | 使用基线 |
|---|---|---|
| `load-multi-replica-resource-group` | 多 replica 与 resource group 配置后 Load 成功 | QueryCoord catalog |
| `target-channel-segment-distribution` | 记录 Target、channel、segment 的分布 | QueryCoord Target / MetaKv |
| `search-query` | Load 后 Search 与 Query 可读到已写入数据 | QueryCoord 与 Proxy 业务入口 |
| `upsert-delete-search-query` | Upsert、Delete 后重做 Search / Query，确认可见性 | QueryCoord 与 Proxy 业务入口 |
| `balance-release` | Balance 后释放 collection，Target 与分配状态收敛 | QueryCoord catalog |
| `querycoordv2-metakv-prefix-inventory` | 与固定 Milvus v3.0.1 `internal/querycoordv2` 的 MetaKv 前缀清单逐项比对 | J00 固定源码 commit |

## 2. 恢复快照与分页断言

协调器重启前后快照字段固定为 collection IDs、partition IDs、segment ID → row count、segment → index status、replica / target 分布。对集合型列表按稳定内容排序再比较；任一对象、segment、行数、索引状态或分布差异均失败。快照必须包含业务 collection、partition、已 Flush 的 segment 和已 Load 的 target，空快照不能作为恢复通过证据。

`WalkWithPrefix` 每页必须按原始 key bytes 升序；`More=true` 必须给出 `lastKey + 0x00`，且后续页首 key 严格大于前页末 key。完整扫描须与调用方预期 key 集合完全一致，以同时发现丢项和重项。成功的空扫描使用单个空终页（`More=false`）。

## 3. R10 与验证边界

R10 使用 M6.0 `audit_client.parse_r10_range_summary` 解析运行前后计数并计算差值。计数回退、非零 `range_count_only_other_rejected`、`unexpected_total_count_dependency_detected=true` 或 revision-filtered Range 消费异常均失败。`revision_filtered_range` 请求计数本身不代表异常，须由运行时错误记录关联具体场景判断。

定向离线命令由调度器执行：

```bash
python3 -B -m unittest scripts/verify/m6/test_j61_catalog -v
git diff --check
```

`python3 -B scripts/verify/m6/j61_catalog.py` 仅产生 `offline-unit` 预检证据，不执行 Milvus 操作，不是 L3。真实 L3 还必须在隔离的 Milvus + Kafka + etcd-hbase 环境执行 CRUD、协调器重启、完整分页与 R10 运行时采集，并附同一 source commit 的独立覆盖表和结构化 evidence。当前工作树没有固定 Milvus v3.0.1 源码 checkout 和 QueryCoord 内部前缀清单，也没有 L3 环境；对应运行证据仍待提供。离线替身不能填充上述 L3 覆盖表或标记为现场通过。
