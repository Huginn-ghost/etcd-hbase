# J58 扩展兼容与生命周期

本文记录当前源码和构建规则能支持的扩展承诺。当前版本为 `0.1.0-SNAPSHOT`，I08 尚未批准正式发行坐标、弃用周期或不兼容策略；本文不把候选构建当作正式发行，也不推断未验证的兼容矩阵。

## 1. 公共边界与选择

- 通用扩展只依赖 JDK 和 `io.etcdhbase.spi`。通用 SPI 不暴露 HBase 连接、`Configuration`、认证器、内部提交状态或 fencing 信息。
- HBase 相关类型属于 `hbase.api`。需要访问 HBase 连接、凭据认证或用户上下文的扩展必须使用该边界；不能把这些类型加入通用 SPI。
- provider factory 由进程 classpath 上的 `ServiceLoader<BackendIdentityProviderFactory>` 发现。部署配置必须显式选择区分大小写的 `providerId`。客户端字段不能指定类名、JAR 路径或 provider ID；进程启动后不热发现扩展。
- 发现和能力检查在 listener 绑定前完成。缺失、重复、能力不兼容或实例 ID 不一致均拒绝启动，不回退到其他 provider。provider 实例的运行期所有权属于服务端。
- 默认发行包不依赖 `examples/extensions/minimal-provider`。该工程独立打包；部署者须显式将扩展 JAR 加入启动 classpath，并在受信任配置中选择它。

启动装配使用以下稳定错误文本：

**表 1 启动装配错误**

| 条件 | 错误 |
|---|---|
| 显式选择的 factory 不存在 | `backend identity provider factory is not available: <providerId>` |
| 两个 factory 声明相同 ID | `duplicate backend identity provider factory ID: <providerId>` |
| factory 未声明全部必需能力 | `backend identity provider factory lacks required capabilities: <providerId> [...]` |
| 创建出的 provider ID 与选择不符 | `backend identity provider instance ID does not match selection: <providerId>` |
| ServiceLoader 无法读取服务描述符 | `backend identity provider factory discovery failed` |

错误不应包含凭据或密钥。provider 身份认证中的业务失败继续使用 `BackendIdentityException.Reason` 分类；它与启动装配错误是不同边界。

## 2. 认证与安全边界

`BackendCredentials` 由调用方持有，secret 使用 `char[]`，不应转成日志或异常文本。异步 provider 必须在返回前复制仍需使用的秘密；宿主在认证 stage 完成后关闭凭据并清除其副本。认证成功必须代表 provider 验证过的实际身份和所请求 scope，不能仅凭配置、用户名或构造出的 DTO 授权。

factory 只能通过 `ProviderContext` 使用宿主在启动期间提供的受信任服务。客户端输入不参与扩展加载或认证器选择。未知认证机制、缺少信任材料或后端权限验证失败必须显式失败，不能降级为无认证或空权限。`minimal-example` 是将认证和生命周期工作委托给宿主 `hbase` provider 的示例，不是独立 Kerberos 实现。

## 3. Provider 生命周期

factory 负责创建 provider；成功返回后，runtime 拥有该实例并在运行结束或启动回滚时负责关闭。provider 自己负责认证任务、凭据副本、身份句柄、借用和连接的实际所有权。连接必须在其认证上下文释放前关闭。

运行期退役按 `retire`、`close`、`drained` 契约完成。服务端先撤销新路由，再退役身份、关闭 provider 并等待 drain 确认；失败或尚未排空时必须保留失败状态和资源所有权，不能报告成功或释放仍在使用的资源。factory 不是运行期资源管理器，扩展也不能绕过服务端的取消、预算和关闭路径。

## 4. 兼容矩阵

**表 2 兼容矩阵**

| 维度 | 当前基线 | 状态与限制 |
|---|---|---|
| SPI/API | `io.etcdhbase:spi:0.1.0-SNAPSHOT`；仅 JDK 类型及 SPI 自身类型 | 当前源码和候选 JAR 可作为签名基线；没有前一正式 artifact，历史二进制/源码兼容为 `not-applicable`，跨版本 provider 加载为 `pending`。 |
| Provider 装配 | 显式 ID、进程 classpath、启动期 ServiceLoader 和能力校验 | J58.2 定义发现/错误边界；J58.5 专属检查从默认运行包与外置扩展验证隔离和拒绝路径。它们不证明所有第三方 provider 已兼容。 |
| Java | compiler release 21，锁定 Temurin 21 构建及运行 | Java 21 是当前基线。其他 JDK 版本的源码、二进制及运行兼容均为 `pending`。 |
| HBase / Hadoop | 当前锁定依赖为 HBase `2.6.6-hadoop3`、Hadoop `3.4.3` | 这些是当前构建组合，不代表其他 client、Hadoop 或集群组合受支持。真实集群认证、权限和跨版本组合须按目标环境验证。 |
| Schema / salt / profile | 当前代码含 schema 版本、`crc32-bucket-v1` 与 profile 编码版本 | 真实表组绑定、读写、旧格式回退及备份恢复证据由 J55/J57 提供；缺失组合继续标为 `pending`，不因源码枚举或默认值推断兼容。 |
| 正式发行 | I08 尚未批准发行坐标与发布策略 | `0.1.0-SNAPSHOT` 仅作候选构建标识，不是正式发布坐标或兼容承诺。 |

未列出的 HBase、Hadoop、JDK、schema 或 profile 组合均为未验证，不自动落入支持范围。发布矩阵应绑定实际 artifact、依赖摘要和对应的编译、加载、运行证据。

## 5. 弃用与不兼容变更

当前公开 SPI 没有已声明的正式弃用周期；源码中没有已生效的公开 API 移除时间表。没有正式前版 artifact 时，不能声称历史兼容，也不能把 `@Deprecated` 当作已经承诺的移除窗口。

正式发行前如需弃用 API，应同时说明弃用原因、替代接口和影响面，并在 API 文档与变更记录中标记。具体保留时长、`forRemoval` 规则及不兼容变更版本策略须由 I08 确认后发布；在决策落定前，任何移除或破坏性变更都必须单独明确披露，不得暗示有固定版本窗口。
