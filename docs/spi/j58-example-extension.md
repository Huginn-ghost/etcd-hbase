# J58.4 独立扩展示例

`examples/extensions/minimal-provider/` 是单独构建的 SPI 示例，不属于 root Maven reactor。生产 JAR 只编译依赖 `io.etcdhbase:spi` 和 JDK。`minimal-example` 通过 `ServiceLoader` 注册，在创建时从 `ProviderContext` 接收宿主提供的 `BackendIdentityProviderFactory`，并将认证和生命周期操作委托给宿主选定的 `hbase` provider。它展示扩展发现、身份句柄隔离和生命周期委托，不复制 HBase 实现或内部提交/fencing 模型。

服务文件为 `META-INF/services/io.etcdhbase.spi.identity.BackendIdentityProviderFactory`。运行宿主应将扩展 JAR 放入启动 classpath，并只在启动装配阶段发现 provider。创建 `minimal-example` 时，宿主须通过 typed startup service 提供被委托的 factory 及其启动服务；示例固定委托 ID 为 `hbase`。provider 不接受客户端传入的类名或 JAR 路径。

## 1. 独立构建与验证

执行：

```sh
python3 -B scripts/verify/j58-example.py
```

编排器准备锁定的 Maven 依赖，在全新的临时 Maven local repository 安装当前候选的 parent、SPI、testkit 及安全 fixture 工件；随后用示例自己的 POM 打包 JAR。consumer 使用另一个 POM，在 forked Java test JVM 中通过 `ServiceLoader` 装载该 JAR，并运行同一个 `IdentityProviderTck.verify(...)`。验证还启动真实 MiniKdc 和安全 HBase fixture，建立短暂表与 ACL，执行实际权限 RPC；测试结束后清理表、凭据、连接和 provider 资源。HBase test-jar 使用锁定摘要的旧版 protobuf sidecar，仅供隔离 HBase 测试服务器启动，不进入扩展生产 JAR。

`0.1.0-SNAPSHOT` 仅用于这一隔离本地仓库中的候选验证。它不是公共发行坐标、发行许可或版本承诺。脚本不部署或发布工件。详细输出保存在 `.artifacts/m5/j58-example/` 下的独立运行目录；成功时删除临时 Maven repository，失败时保留以便诊断和避免与未退出的子进程竞争。

该示例验证了当前 SPI/TCK 所覆盖的身份与 scope、多账号隔离、凭据所有权与清理、取消、迟到连接回收、容量预算、借用归还、逐身份 retire、provider close 和稳定错误分类，并通过真实安全 HBase 权限检查。它没有声称适配所有 HBase/Hadoop 版本、提供独立 Kerberos 认证实现、运行完整服务端启动链，或证明公开发行兼容性；这些能力仍由对应 provider、矩阵和阶段门禁分别验证。
