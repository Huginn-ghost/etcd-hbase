# J58.1 公共 SPI/API 边界与版本矩阵

本文记录 J58.1a/J58.1b 的当前源码与构建基线。它只证明当前候选的公开边界和构建产物一致性，不声明历史发行版兼容、provider 装配或持久格式升级已经通过。

## 1. 公共边界

| 边界 | 位置 | 约束与当前检查结果 |
|---|---|---|
| 通用 SPI | 独立 Maven 模块 <code>spi</code>，包前缀 <code>io.etcdhbase.spi</code> | 生产依赖为空；源码与打包字节码只引用 JDK 和本 SPI。锁定 JDK 的 <code>jdeps</code> 输出为 <code>java.base</code>。 |
| HBase API | <code>hbase</code> 模块中的 <code>io.etcdhbase.hbase.api</code> 包 | 包内四个公开类型只使用 <code>java.*</code>、<code>spi</code>、HBase client/security 类型及 <code>org.apache.hadoop.conf.Configuration</code>；未批准的 <code>javax.*</code> 引用也会被拒绝。没有把 HBase 类型放进通用 SPI。 |
| HBase artifact | <code>io.etcdhbase:hbase</code> | 这是包含实现代码的模块，不是只含 API 的独立 artifact；其直接生产依赖包括 <code>core</code>、<code>spi</code>、<code>protobuf-java</code>、Hadoop common 和 HBase shaded client。包边界通过不代表整个 artifact 与实现模块隔离。 |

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

## 2. 当前签名基线

检查器对实际 JAR 运行锁定 JDK 的 <code>javap -public -s</code>，保存每个公开类型的声明和 JVM descriptor；同时核对源码与二进制类型清单，并要求 API 包内 JAR class 字节与本次 Maven 编译输出逐项一致。SPI artifact 的全部 class 文件也必须与该输出一致，且不能带入 SPI 包之外的 class。

下表是便于阅读的主要成员摘要，不是完整签名清单。它未逐项列出 record 自动生成的 <code>equals</code>、<code>hashCode</code>、<code>toString</code>，或 enum 自动生成的 <code>values</code>、<code>valueOf</code>。完整公开声明和 JVM descriptor 以检查器 JSON 输出的 <code>public_signatures_javap_public_s</code> 字段为准。

本轮检查的 JAR 坐标为 <code>io.etcdhbase:spi:0.1.0-SNAPSHOT</code> 与 <code>io.etcdhbase:hbase:0.1.0-SNAPSHOT</code>；检查器核对嵌入坐标、POM 依赖元数据与源码 POM 一致。

签名基线使用 Java 21 compiler release。当前候选签名清单包含以下公开成员：

| 类型 | 当前公开成员摘要 |
|---|---|
| <code>AuthenticationScope</code> | record 构造器 <code>(String, String)</code>；<code>tableGroupId()</code>、<code>connectionProfileId()</code> |
| <code>AuthorizedBackendIdentity</code> | 构造器 <code>(String, String, String, AuthenticationScope, Set&lt;String&gt;, long)</code>；<code>withUnknownCredentialGeneration(...)</code>；provider、subject、context、scope、允许表组和凭据代次访问器；<code>hasKnownCredentialGeneration()</code> |
| <code>BackendCredentials</code> | 构造器 <code>(String, char[])</code>；<code>principal()</code>、<code>copySecret()</code>、<code>copySecret(int)</code>、<code>isClosed()</code>、<code>close()</code> |
| <code>BackendIdentityBorrow</code> | <code>identity()</code>；<code>release(): CompletionStage&lt;Void&gt;</code> |
| <code>BackendIdentityException</code> | 构造器 <code>(Reason)</code>；<code>reason()</code> |
| <code>BackendIdentityException$Reason</code> | <code>INVALID_CREDENTIALS</code>、<code>INSUFFICIENT_PERMISSION</code>、<code>RESOURCE_LIMIT</code>、<code>TIMEOUT</code>、<code>CANCELLED</code>、<code>BACKEND_UNAVAILABLE</code> |
| <code>BackendIdentityProvider</code> | <code>DEVELOPMENT_NO_AUTH_PROVIDER_ID</code>；<code>providerId()</code>、<code>authenticate(...)</code>、<code>borrow(...)</code>、<code>retire(...)</code>、<code>close()</code> |
| <code>HashSaltStrategy</code> | <code>STRATEGY_ID</code>、<code>MAX_BUCKET_COUNT</code>、<code>PUBLIC_PROFILE</code>；无参及 <code>SaltProfile</code> 构造器；<code>id()</code>、<code>profile()</code>、<code>salt(byte[])</code>、<code>splitKeys()</code> |
| <code>SaltProfile</code> | record 构造器 <code>(String, int, int, int)</code>；<code>encodeBucket(int)</code> 和四个 record accessor |
| <code>SaltStrategy</code> | <code>id()</code>、<code>profile()</code>、<code>salt(byte[])</code>、<code>splitKeys()</code> |
| <code>HBaseAccessVerifier</code> | <code>verify(AsyncConnection, AuthenticationScope): CompletionStage&lt;Void&gt;</code> |
| <code>HBaseConnectionFactory</code> | <code>connectionFor(AuthorizedBackendIdentity): CompletionStage&lt;AsyncConnection&gt;</code>；<code>close()</code> |
| <code>HBaseCredentialAuthenticator</code> | <code>SIMPLE_FALLBACK</code>；<code>authenticate(BackendCredentials, AuthenticationScope)</code>；<code>validateConfiguration(Configuration)</code> |
| <code>HBaseUserContext</code> | <code>user()</code>、<code>credentialGeneration(): OptionalLong</code>、<code>close(): void throws IOException</code> |

没有收到可用于对比的前一正式公共 artifact，因此“前版 source/binary 比较”记为**不适用**；这不是兼容通过。当前两个 JAR 和完整 <code>javap</code> 输出构成本轮可重建的签名基线。尚无正式发行决定，版本仍为 <code>0.1.0-SNAPSHOT</code>。

## 3. 版本与持久格式矩阵

M5 v7 §14.1 将 J08/J19 公共工件列为 J58.1 PR 前置，并要求用 J55/J57 格式证据完成最终矩阵。当前主计划中 J19、J57 均未开始：J19 阻塞正式 PR 交付，J55/J57 的格式兼容格仍待证；本 worktree 仅记录本地候选。

| 维度 | 当前基线 | 本轮证据与状态依据 | 兼容状态 |
|---|---|---|---|
| App | 根工程版本 <code>0.1.0-SNAPSHOT</code>；应用模块为 <code>server</code> | 本轮构建目标是 <code>spi</code>、<code>core</code>、<code>hbase</code>，没有构建 <code>server</code> artifact | <code>pending</code>：当前组合及跨版本读取/写入/降级行为均未验证 |
| SPI | <code>0.1.0-SNAPSHOT</code> | 实际 JAR、公开签名、JDK-only 依赖和源码/二进制一致性已检查 | 当前签名基线 <code>verified</code>；前一正式 artifact 比较 <code>not-applicable</code>（未提供前版工件）；SPI/provider 跨版本加载 <code>pending</code>。持久键编码另见 Salt/profile 行 |
| Provider | <code>HBaseBackendIdentityProvider</code> 位于 <code>hbase</code> 模块，不是单独 provider artifact | 源码由 <code>M3RuntimeGroups</code> 直接装配；本次 JAR 中没有 ServiceLoader 服务描述符 | 外部 provider 加载及跨版本读取/写入/降级 <code>pending</code>；发现与启动验证属于 J58.2 及后续任务 |
| HBase client | <code>2.6.6-hadoop3</code>，当前直接依赖为 <code>hbase-shaded-client-byo-hadoop</code> | <code>hbase</code> 模块在本版本组合下编译并打包；本任务未执行 HBase 读写 | <code>pending</code>：当前版本读写及其他版本的读写/降级兼容未验证 |
| Hadoop | <code>3.4.3</code>，当前直接依赖含 <code>hadoop-common</code> | <code>Configuration</code> 只经 <code>hbase.api</code> 暴露；本任务未执行 Hadoop/HBase 读写 | <code>pending</code>：当前版本读写及其他版本的读写/降级兼容未验证 |
| JDK | Eclipse Temurin <code>21.0.12.1+1-LTS</code>，compiler release <code>21</code> | 该 JDK 完成 Maven 构建、<code>javap</code> 和 <code>jdeps</code> 检查 | 当前工具链 <code>verified</code>；跨 JDK 运行/二进制兼容 <code>pending</code>；数据格式读写不适用 |
| HBase 持久 schema | <code>docs/storage-format.md</code> 中的 M1 HISTORY/NATIVE 仍是原型 | 本地 <code>upstream/main</code> 快照 <code>14b8e14136fe3f7a38deef87f628c7da180443f8</code> 合入了 [PR #86](https://github.com/Reidddddd/etcd-hbase/pull/86)：建表推进到 <code>TABLES_CREATED</code>，并通过只读评估器核验 schema/control 证据与声明的读写能力。它证明建表与格式准入路径，不是实际 KV 格式的端到端读写或降级演练；当前 checkout 没有可独立核验的 J55.3 组收据 | <code>pending</code>：精确 HEAD 的 J55.3 组证据、实际 KV 格式读写、旧读写者/降级行为均未验证 |
| 外部备份清单格式 | J57.1 计划候选：versioned canonical JSON manifest v1 | 当前主计划将 J57 标为未开始；当前 checkout 没有可独立核验的 J57.1 收据。此前提供的候选测试数量摘要不绑定当前 J58 候选，不作为本轮证据 | <code>pending</code>：旧版清单兼容/降级、snapshot/export、完整 artifact digest verification、restore/import 与一致切点均未验证 |
| Salt/profile | 源码候选 <code>crc32-bucket-v1</code>，encoding version <code>1</code>、16 桶、2 字节大端前缀 | <code>HashSaltStrategy.PUBLIC_PROFILE</code> 是代码级候选；[M0 SPI 契约](m0-spi-contract.md)记录目标 B01 尚未确认，实际表组绑定未确认 | <code>pending</code>：持久读取、写入、降级兼容未验证 |

未知 schema 或 profile 不因此获得兼容结论。本任务没有增加格式识别、回退或在线迁移行为。PR #86 的只读准入检查不证明 KV 数据格式已由实际 reader/writer 读写；计划或候选摘要也不能替代精确 HEAD 的 J55/J57 收据。缺少精确版本、组收据或实际读写/降级/备份恢复演练的矩阵格继续标为 <code>pending</code>。

HBase 持久格式结论仍需 J55.3 descriptor/准入证据在精确 HEAD 的组收据中闭环、salt/profile 与目标表组的绑定，以及对应格式的读取、写入和降级/回退验证。PR #86 的只读准入不是 KV 格式的端到端读写测试。J57.1 尚无可核验收据；snapshot/export、完整 artifact digest verification、restore/import 和真实备份一致切点须由实际备份与恢复结果另行证明。仅有枚举、源码默认值或计划文档不构成持久格式兼容证据。软件版本维度则需提供所声明版本组合对应的实际 artifact 与编译/加载/运行结果。

## 4. 验证命令与限制

在 shell 中将 <code>ETCD_HBASE_JDK21_HOME</code> 指向已锁定的 Temurin JDK 21，然后运行：

    python3 -B scripts/verify/test_j58_api_boundary.py
    python3 -B scripts/verify/salt-profile.py
    PYTHONDONTWRITEBYTECODE=1 scripts/dev/mvn21.sh -B -pl spi,hbase -am -Dmaven.test.skip=true clean package
    python3 -B scripts/verify/j58-api-boundary.py \
      --spi-jar spi/target/spi-0.1.0-SNAPSHOT.jar \
      --hbase-jar hbase/target/hbase-0.1.0-SNAPSHOT.jar \
      --java-home "$ETCD_HBASE_JDK21_HOME"

本轮 15 个边界夹具用例通过。签名基线的 Maven package 已成功；该构建使用 <code>maven.test.skip=true</code>，所以没有运行 Java 单测或集成测试。本次复核复用既有两个 JAR，没有重跑 Maven；检查器通过这两个实际 JAR，并确认 SPI 的模块依赖只有 <code>java.base</code>。<code>scripts/verify/m5.sh</code> 当前仅支持 J50/J51/J52；J58 专属汇总门禁未运行。

独立公开盐 profile fixture 通过 8 个向量和 15 个 split key 检查；它只验证已记录的 CRC32 与大端编码向量，不证明目标 B01/表组绑定或持久读写、降级兼容。

这份结果只覆盖 J58.1 的当前 API 边界和候选版本矩阵。实际 HBase 认证、独立 provider 装载、schema/salt 读写与回退演练、旧正式 artifact 对比、维护者 review 和目标环境验收仍未覆盖；它们不能由本地 JAR 检查推导为已通过。
