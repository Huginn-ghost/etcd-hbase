# etcd-hbase

An etcd v3 gRPC service backed by Apache HBase, built with Java 21; compatibility is delivered and validated incrementally.

面向开源的独立服务。公开构建与扩展接口按开发计划逐步交付。

## 开发与评审

- [开发计划与进度记录](DEVELOPMENT_PLAN.md)：架构与扩展边界、9 个阶段、78 个主任务及子任务、4 个开发检查点、完成标准、风险与评审记录。
- [Milvus 调用基线](docs/milvus-etcd-usage.md)：以最低支持版本 v3.0.1 固定调用、client/proto 版本与错误消费者。
- [首版 API 与验证矩阵](docs/api-matrix.md)、[分类验收目标](docs/acceptance-targets.md)、[J00 审计报告](docs/reports/j00-baseline-audit.md)：调用范围、目标初稿与静态审计依据。
- [J03 gRPC 骨架与互通](docs/protocol/j03-grpc-skeleton.md)：启动参数、Header/Error 契约、Java/Go 验证与后端版本边界。
- [J04 后端身份与 HBase 探针](docs/hbase/j04-backend-access.md)：身份/连接生命周期、多种认证方式、凭据载体及临时环境验证范围。

- [运行配置与请求生命周期](docs/config/j06-runtime-configuration.md)、[Go 原生对照工具](docs/testing/j07-protocol-oracle.md)、[SPI 契约](docs/spi/m0-spi-contract.md)。
- [公开构建与运行包](docs/build/j09-public-delivery.md)：两次完整构建、真实运行包/镜像、证据索引与未决发行输入。
- [Java 测试执行归属](docs/build/java-test-execution.md)：普通 UT、真实恢复 IT、J04 安全场景和显式 Kerberos 专项入口。
- [服务兼容与镜像边界](docs/build/service-image-release.md)：锁定的 HBase client 与 JDK 版本、运行时功能装配条件及镜像验证边界。
- [J59/M5 阶段证据](docs/reports/m5-j59-stage-evidence.md)：按候选版本记录检查、报告摘要、覆盖与缺失收据。

协议骨架和显式装配的 M3 table-group runtime 是不同运行路径：前者对未装配的业务方法返回 `UNIMPLEMENTED`；后者接入已实现的 KV、认证、成员列表和 Maintenance handler，Lease 和 Watch 要求通过 M4 激活条件。handler 已接线不代表 M5 阶段或目标 HBase 验收完成。当前 Range 的 `Count` 是响应中 `Kvs` 数量；`CountOnly` 仅支持点读或范围 `Limit=1` 的存在性检查，不计算全范围总数。revision 条件过滤也会造成与原生 etcd 不同的 `Count`。详见[API 矩阵](docs/api-matrix.md#3-count-已接受差异)。

在 AuthSession 装配路径中，`Authenticate`/`AuthStatus` 接入会话服务；AuthEnable/AuthDisable 及 User/Role 管理 RPC 仍返回 `UNIMPLEMENTED`。这不代表已完成跨副本凭据轮换或目标后端 ACL 验收。

源码中的 handler 接线不能替代跨副本和客户端端到端报告。HBase 目标版本/身份、容量和阶段门也不能从源码或编译结果推定，状态见[兼容矩阵](docs/build/service-image-release.md)与[阶段证据](docs/reports/m5-j59-stage-evidence.md)。
