# J58.2 provider 发现与启动装配

J58.2 将 `BackendIdentityProvider` 实例契约与 ServiceLoader factory 分开。实例持有表组认证上下文和运行期资源；factory 是无参、可由进程 classpath 发现的构造入口。SPI 契约只引用 JDK 和 `spi` 类型，HBase 连接、认证器及可信用户上下文仍留在 HBase/server 实现边界。

## 发现和选择

服务端在启动配置校验之后、绑定任何 listener 之前，使用 `ServiceLoader<BackendIdentityProviderFactory>` 扫描进程 system classpath。部署包通过 `META-INF/services/io.etcdhbase.spi.identity.BackendIdentityProviderFactory` 注册 factory。选择只使用 `M3AuthenticationConfiguration` 已有的显式 `providerId`：auth-control、endpoint、background identity 分别解析到同一稳定 factory ID。开发无认证模式使用固定 ID `dev-no-auth`；内置认证 provider 使用 `hbase`。

factory ID 区分大小写，格式为 `[A-Za-z][A-Za-z0-9._-]{0,63}`。发现阶段拒绝无效/重复 ID、无能力声明的 factory、配置引用的缺失 ID，以及配置模式所需能力不全的 factory。创建出的 provider ID 必须与所选 ID 完全相同；不匹配时先关闭该实例，再以稳定错误拒绝启动。无效选择在绑定 listener 前失败；provider 创建期间的失败走既有 startup rollback 并释放已经创建的资源。

factory 不会从客户端输入解析 Java 类名、文件路径或 jar，也不会在启动后发现新 provider。provider 配置只能通过 `ProviderContext` 的 JDK-only 字符串项和宿主在启动阶段提供的类型化服务传递。客户端认证字段不参与 factory ID 解析。

## 能力和生命周期

能力声明描述 factory 创建的全部 provider。当前运行路径要求 `AUTHENTICATE`、`BORROW`、`RETIRE`、`CLOSE`、`DRAIN` 和 `CONNECTION_FACTORY`。配置了受信任 Kerberos 身份或成员广告时，还分别要求 `TRUSTED_AUTHENTICATION` 或 `CURRENT_ACCESS_VERIFICATION`。能力按实际所选身份和运行模式合并后，在开 listener 前验证。

runtime 拥有 factory 返回的 provider 实例。provider 仍负责异步认证任务、凭据复制和清理、身份借用、身份退役、连接所有权与关闭；factory 不接管运行期生命周期。session identity manager 在连接路由解除后执行 `retire`、关闭 provider 并等待 `DRAIN`，保留失败 provider 的容量占用以供既有有界重试处理。表组资源按 J50/J51/J56 顺序停止后台工作、排空请求，再关闭路由、身份 provider、auth-control provider 与凭据 key owner。

`CONNECTION_FACTORY` 与可信 Kerberos activation 属于 HBase 运行边界，不把 HBase `Configuration`、`AsyncConnection` 或 `HBaseUserContext` 引入公共 SPI。公共 `BackendIdentityProvider` 增加的 `verifyCurrentAccess` 和 `drained` 均使用 JDK 类型。

## 默认 factory

server classpath 注册两个内置 factory：`hbase` 创建现有 `HBaseBackendIdentityProvider`，`dev-no-auth` 创建开发无认证路径所用的同一生命周期实现。配置仍必须显式选择 provider；缺少扩展 factory 时不会回退到默认实现，也不会自动加载客户端指定的类。

## 定向证据边界

J58.2 定向检查覆盖 factory 上下文、ServiceLoader 默认 factory 实例化、缺失/重复/能力不足/实例 ID 不匹配负例，以及缺少 ID 时 listener 未绑定。它不构成 J58.3 TCK、J58.4 独立示例工程、J58.5 默认包隔离，也不证明目标 HBase 集群上的凭据授权；这些按各自切片验收。
