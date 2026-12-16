# J58.1 公共 SPI/API 边界与版本矩阵

## 1. 目标与设计依据

本文依据 [M5 认证、GC、运维与生命周期设计 §12.1、§14](../specs/2026-11-20-m5-auth-gc-lifecycle-design.md)，记录 J58.1a/J58.1b 的源码、二进制与版本矩阵基线。它只证明当前公开边界和构建产物一致性，不声明历史发行版兼容、provider 装配或持久格式升级已经通过。

## 2. 当前前置与增量边界

PR #103 已于 2026-12-15 合入 <code>main</code>，合并提交为 <code>9669a00288f3f752e9c36c952fb988cffdd2e461</code>。当前 PR #105 以该提交为 base；PR Files 中的 J58.1 独立增量只有本文、<code>scripts/verify/j58-api-boundary.py</code> 和 <code>scripts/verify/test_j58_api_boundary.py</code>。继承的 J57.6 历史不计为 J58.1 功能，也不作为 J55/J57 格式兼容结论。

## 3. 公共边界

**表 1 当前公开边界与检查结果**

| 边界 | 位置 | 约束与当前检查结果 |
|---|---|---|
| 通用 SPI | 独立 Maven 模块 <code>spi</code>，包前缀 <code>io.etcdhbase.spi</code> | POM 无生产依赖；源码、公开签名和打包字节码只引用 JDK 和本 SPI。Java 21 工具链的 <code>jdeps</code> 输出为 <code>java.base</code>，未解析依赖检查为空。 |
| HBase API | <code>hbase</code> 模块中的 <code>io.etcdhbase.hbase.api</code> 包 | 包内四个公开类型只使用 <code>java.*</code>、<code>spi</code>、HBase client/security 类型及 <code>org.apache.hadoop.conf.Configuration</code>；未批准的 <code>javax.*</code> 引用也会被拒绝。没有把 HBase 类型放进通用 SPI。 |
| HBase artifact | <code>io.etcdhbase:hbase</code> | 这是包含实现代码的模块，不是只含 API 的独立 artifact；直接生产依赖为 <code>core</code>、<code>spi</code>、<code>protobuf-java</code>、Hadoop common 和 HBase shaded client。包边界通过不代表整个 artifact 与实现模块隔离。 |

Maven POM 的项目内依赖方向（箭头从消费者指向依赖）为 <code>core → spi</code>、<code>hbase → core + spi</code>、<code>server → admin + core + grpc + hbase</code>；<code>spi</code> 不依赖其他项目模块。第三方若只需通用 provider 契约可仅引用 SPI；当前 HBase API 仍随整个 <code>hbase</code> artifact 一起打包。

当前 SPI 有 10 个公开二进制类型，来自 9 个 Java 源文件：

- <code>io.etcdhbase.spi.identity.AuthenticationScope</code>
- <code>io.etcdhbase.spi.identity.AuthorizedBackendIdentity</code>
- <code>io.etcdhbase.spi.identity.BackendCredentials</code>
- <code>io.etcdhbase.spi.identity.BackendIdentityBorrow</code>
- <code>io.etcdhbase.spi.identity.BackendIdentityException</code>
- <code>io.etcdhbase.spi.identity.BackendIdentityException$Reason</code>
- <code>io.etcdhbase.spi.identity.BackendIdentityProvider</code>
- <code>io.etcdhbase.spi.salt.HashSaltStrategy</code>
- <code>io.etcdhbase.spi.salt.SaltProfile</code>
- <code>io.etcdhbase.spi.salt.SaltStrategy</code>

<code>hbase.api</code> 有 4 个公开类型：

- <code>HBaseAccessVerifier</code>
- <code>HBaseConnectionFactory</code>
- <code>HBaseCredentialAuthenticator</code>
- <code>HBaseUserContext</code>

## 4. 当前签名基线

先从源码执行干净 Maven 编译，再由检查器使用传入的 Java 21 工具链中的 <code>javap -public -s</code> 检查实际 JAR，保存每个公开类型的声明和 JVM descriptor；同时核对源码与二进制类型清单，并要求 API 包内 JAR class 字节与本次 Maven 编译输出逐项一致。SPI artifact 的全部 class 文件也必须与该输出一致，且不能带入 SPI 包之外的 class。检查器读取 JDK 自带的 <code>release</code> 元数据并拒绝主版本不是 21，也用 <code>jdeps --missing-deps</code> 拒绝未解析的 SPI 依赖。

检查器单独运行时只验证 Java 主版本为 21 和 implementor 元数据存在，不验证厂商或补丁版本。按本节使用 <code>scripts/dev/mvn21.sh</code> 构建时，包装器会调用 <code>configure-toolchain.py</code> 并校验锁定的 Temurin 21.0.12.1+1；精确发行版证据来自该包装器和构建记录，直接运行检查器本身不提供此保证。

下表是便于阅读的主要成员摘要，不是完整签名清单。它未逐项列出 record 自动生成的 <code>equals</code>、<code>hashCode</code>、<code>toString</code>，或 enum 自动生成的 <code>values</code>、<code>valueOf</code>。完整公开声明和 JVM descriptor 以检查器 JSON 输出的 <code>public_signatures_javap_public_s</code> 字段为准。

本轮检查的 JAR 坐标为 <code>io.etcdhbase:spi:0.1.0-SNAPSHOT</code> 与 <code>io.etcdhbase:hbase:0.1.0-SNAPSHOT</code>；检查器核对嵌入坐标、POM 依赖元数据与源码 POM 一致。SPI 没有非测试依赖；HBase 直接生产依赖的解析版本为 <code>core:0.1.0-SNAPSHOT</code>、<code>spi:0.1.0-SNAPSHOT</code>、<code>protobuf-java:4.36.2</code>、<code>hadoop-common:3.4.3</code> 和 <code>hbase-shaded-client-byo-hadoop:2.6.6-hadoop3</code>。

签名基线使用 Java 21 compiler release。当前候选签名清单包含以下公开成员：

**表 2 当前公开成员摘要**

| 类型 | 当前公开成员摘要 |
|---|---|
| <code>AuthenticationScope</code> | record 构造器 <code>(String, String)</code>；<code>tableGroupId()</code>、<code>connectionProfileId()</code> |
| <code>AuthorizedBackendIdentity</code> | 构造器 <code>(String, String, String, AuthenticationScope, Set&lt;String&gt;, long)</code>；<code>withUnknownCredentialGeneration(...)</code>；provider、subject、context、scope、允许表组和凭据代次访问器；<code>hasKnownCredentialGeneration()</code> |
| <code>BackendCredentials</code> | 构造器 <code>(String, char[])</code>；<code>principal()</code>、<code>copySecret()</code>、<code>copySecret(int)</code>、<code>isClosed()</code>、<code>close()</code> |
| <code>BackendIdentityBorrow</code> | <code>identity()</code>；<code>release(): CompletionStage&lt;Void&gt;</code> |
| <code>BackendIdentityException</code> | 构造器 <code>(Reason)</code>；<code>reason()</code> |
| <code>BackendIdentityException$Reason</code> | <code>INVALID_CREDENTIALS</code>、<code>INSUFFICIENT_PERMISSION</code>、<code>RESOURCE_LIMIT</code>、<code>TIMEOUT</code>、<code>CANCELLED</code>、<code>BACKEND_UNAVAILABLE</code> |
| <code>BackendIdentityProvider</code> | <code>DEVELOPMENT_NO_AUTH_PROVIDER_ID</code>；<code>providerId()</code>、<code>authenticate(...)</code>、<code>borrow(...)</code>（throws <code>BackendIdentityException</code>）、<code>retire(...)</code>、<code>close()</code> |
| <code>HashSaltStrategy</code> | <code>STRATEGY_ID</code>、<code>MAX_BUCKET_COUNT</code>、<code>PUBLIC_PROFILE</code>；无参及 <code>SaltProfile</code> 构造器；<code>id()</code>、<code>profile()</code>、<code>salt(byte[])</code>、<code>splitKeys()</code> |
| <code>SaltProfile</code> | record 构造器 <code>(String, int, int, int)</code>；<code>encodeBucket(int)</code> 和四个 record accessor |
| <code>SaltStrategy</code> | <code>id()</code>、<code>profile()</code>、<code>salt(byte[])</code>、<code>splitKeys()</code> |
| <code>HBaseAccessVerifier</code> | <code>verify(AsyncConnection, AuthenticationScope): CompletionStage&lt;Void&gt;</code> |
| <code>HBaseConnectionFactory</code> | <code>connectionFor(AuthorizedBackendIdentity): CompletionStage&lt;AsyncConnection&gt;</code>；<code>close()</code> |
| <code>HBaseCredentialAuthenticator</code> | <code>SIMPLE_FALLBACK</code>；<code>authenticate(BackendCredentials, AuthenticationScope)</code>（throws <code>Exception</code>）；<code>validateConfiguration(Configuration)</code> |
| <code>HBaseUserContext</code> | <code>user()</code>、<code>credentialGeneration(): OptionalLong</code>、<code>close(): void throws IOException</code> |

没有可用于对比的前一正式公共 artifact，因此“前版 source/binary 比较”记为 <code>not-applicable</code>；这不是兼容通过。当前两个 JAR 和完整 <code>javap</code> 输出构成本轮可重建的签名基线。尚无正式发行决定，版本仍为 <code>0.1.0-SNAPSHOT</code>。

## 5. 版本与持久格式矩阵

J08 的公开 SPI 契约已通过 PR #12 合并。当前主计划仍将 J19 标为未开始；本轮检查现存 SPI 与 HBase API，但不声称 J19 的 provider 装配/示例 artifact 已存在。J55/J57 实际格式证据未提供给本候选，对应矩阵行保持 <code>pending</code>；这不会把未知格式推断为兼容。

**表 3 应用、API 与持久格式版本矩阵**

| 维度 | 当前基线 | 本轮证据与状态依据 | 兼容状态 |
|---|---|---|---|
| App | 根工程版本 <code>0.1.0-SNAPSHOT</code>；应用模块为 <code>server</code> | 本轮构建目标是 <code>spi</code>、<code>core</code>、<code>hbase</code>，没有构建 <code>server</code> artifact | <code>pending</code>：当前组合及跨版本读取/写入/降级行为均未验证 |
| SPI | <code>0.1.0-SNAPSHOT</code> | 实际 JAR、公开签名、JDK-only 依赖和源码/二进制一致性已检查 | 当前签名基线 <code>verified</code>；前一正式 artifact 比较 <code>not-applicable</code>（未提供前版工件）；SPI/provider 跨版本加载 <code>pending</code>。持久键编码另见 Salt/profile 行 |
| Provider | <code>HBaseBackendIdentityProvider</code> 位于 <code>hbase</code> 模块，不是单独 provider artifact | 当前 <code>M3RuntimeGroups</code> 直接创建该实现；JAR 无 <code>META-INF/services</code> provider 描述符，J19 仍未开始 | 外部 provider 发现、装配、跨版本加载与持久格式读写/降级均为 <code>pending</code>；发现与启动验证属于后续任务 |
| HBase client | <code>2.6.6-hadoop3</code>，当前直接依赖为 <code>hbase-shaded-client-byo-hadoop</code> | <code>hbase</code> 模块在本版本组合下编译并打包；本任务未执行 HBase 读写 | <code>pending</code>：当前版本读写及其他版本的读/写/降级兼容未验证 |
| Hadoop | <code>3.4.3</code>，当前直接依赖含 <code>hadoop-common</code> | <code>Configuration</code> 只经 <code>hbase.api</code> 暴露；本任务未执行 Hadoop/HBase 读写 | <code>pending</code>：当前版本读写及其他版本的读写/降级兼容未验证 |
| JDK | Eclipse Temurin <code>21.0.12.1+1-LTS</code>，compiler release <code>21</code> | 该 JDK 完成 Maven 构建、<code>javap</code> 和 <code>jdeps</code> 检查 | 当前工具链 <code>verified</code>；跨 JDK 运行/二进制兼容 <code>pending</code>；数据格式读写不适用 |
| HBase 持久 schema | <code>docs/storage-format.md</code> 中的 M1 HISTORY/NATIVE 仍标为原型 | 当前没有可独立核验且绑定到本候选的 J55.3 组收据；未以 J57.6 累计 CI 代替格式读写证据 | <code>pending</code>：schema 标识、实际 KV 读写、旧读写者与降级/回退行为均未验证 |
| 外部备份清单格式 | J57.1 候选方案描述 versioned canonical JSON manifest v1 | 当前没有可独立核验且绑定到本候选的 J57.1 收据；PR #103 已合入 main，但合并和累计 CI 不替代 J57.1 实际备份收据 | <code>pending</code>：实际 manifest、旧版兼容/降级、snapshot/export、artifact digest、restore/import 与一致切点均未验证 |
| Salt/profile | 源码候选 <code>crc32-bucket-v1</code>，encoding version <code>1</code>、16 桶、2 字节大端前缀 | <code>HashSaltStrategy.PUBLIC_PROFILE</code> 的 8 个 CRC32 向量和 15 个 split key fixture 通过；目标 B01 与真实表组绑定未确认 | <code>pending</code>：fixture 不证明持久读写、表组绑定或降级兼容 |

未知 schema 或 profile 不因此获得兼容结论。本任务没有增加格式识别、回退或在线迁移行为。PR #103 的合并状态、累计 CI、计划文本和候选摘要都不能替代同一候选上的 J55/J57 实际格式与读写收据。缺少精确版本、组收据或实际读写/降级/备份恢复演练的矩阵格继续标为 <code>pending</code>。

HBase 持久格式结论仍需 J55.3 descriptor/准入证据绑定到精确 HEAD 的组收据、salt/profile 与目标表组的绑定，以及对应格式的读取、写入和降级/回退验证。J57.1 尚无可核验收据；snapshot/export、artifact digest、restore/import 和真实备份一致切点须由实际备份与恢复结果另行证明。仅有枚举、源码默认值或计划文档不构成持久格式兼容证据。软件版本维度则需提供所声明版本组合对应的实际 artifact 与编译/加载/运行结果。

## 6. 验证命令与限制

在 shell 中将 <code>ETCD_HBASE_JDK21_HOME</code> 指向 Temurin JDK 21，然后运行：

    python3 -B scripts/verify/test_j58_api_boundary.py
    python3 -B scripts/verify/salt-profile.py
    PYTHONDONTWRITEBYTECODE=1 scripts/dev/mvn21.sh -B -pl spi,hbase -am -Dmaven.test.skip=true clean package
    python3 -B scripts/verify/j58-api-boundary.py \
      --spi-jar spi/target/spi-0.1.0-SNAPSHOT.jar \
      --hbase-jar hbase/target/hbase-0.1.0-SNAPSHOT.jar \
      --java-home "$ETCD_HBASE_JDK21_HOME"

本轮 J58.1 边界夹具 20/20 通过；独立 salt fixture 的 8 个向量和 15 个 split key 通过。Temurin 21 clean package 成功，Maven wrapper 的 20 个 lock 测试、8 个本地仓库参数用例、59 个已缓存依赖摘要核对也通过；<code>maven.test.skip=true</code> 表示未编译或运行 Java 单测/集成测试。检查器基于本次新构建的两个 JAR，确认 SPI 的源码/二进制类型清单一致、JAR class 与 Maven 输出逐字节一致、SPI 无生产依赖且模块依赖只有 <code>java.base</code>；与重构前检查器对同一产物生成的 JSON 完全一致。J58.1 直接检查通过；J58 总体验收门禁未运行，当前共享 <code>m5.sh</code> 尚未登记 J58 任务，且不属于本 PR 的允许文件窗口。

独立公开盐 profile fixture 通过 8 个向量和 15 个 split key 检查；它只验证已记录的 CRC32 与大端编码向量，不证明目标 B01/表组绑定或持久读写、降级兼容。

这份结果只覆盖 J58.1 的当前 API 边界和候选版本矩阵。实际 HBase 认证、独立 provider 装载、schema/salt 读写与回退演练、跨版本加载、维护者 review 和目标环境验收仍未覆盖；它们不能由本地 JAR 检查推导为已通过。
