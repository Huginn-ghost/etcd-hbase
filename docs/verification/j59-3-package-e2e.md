# J59.3a 已发布发行包端到端验证

J59.3a 使用已经发布的 J59.1a artifact 执行安全端到端验收。验证不从当前 checkout 构建或启动被测 Java 服务；只把 artifact 中 `runtime/` 的 launcher、依赖清单和 JAR 作为服务输入。临时 Java fixture 负责准备真实 HBase 与 Kerberos 环境，服务端仍由发布包启动。

## 动态来源绑定与 CI

`.github/workflows/j59-3-e2e.yml` 是单独的只读 workflow，触发于 PR、`main`、`merge_group` 和手动调度。它没有配置伪造的 `after_ci` 队列条件。每次执行都通过 GitHub 公开 API 元数据解析当前 J59.1/J59.2 PR 和成功检查，并用 `actions: read` 查询 run、job 与 artifact；不会把某次 run 或 artifact ID 固化为永久输入：

- J59.1 PR #93 的当前 head/base 必须与精确的公开构建 workflow、成功的 GitHub Actions job 和 `pull_request` run 相符；run 中记录的 PR base 必须仍是当前 base。
- Artifact 名由已验证的 run ID 与 attempt 构成。下载前校验来源 run/head、未过期状态和 GitHub archive digest，下载后再核对 archive 字节的 SHA-256。
- J59.2 PR #107 必须以 `main` 为 base，并基于当前 J59.1 head。验证器将 GitHub 返回的完整文件/blob 清单与当前候选 commit tree 比较；候选 checkout SHA 还必须等于本次 workflow 的 `GITHUB_SHA`。
- 生成报告和最终校验报告时都会解析实时来源；最终步骤重新核验 PR、成功 run/job、attempt、artifact 摘要及发行包清单，避免只信任先前生成的 provenance JSON。

最初交付验证使用的 run `48540973738`、artifact `j59-1-public-build-48540973738-1` 及 archive digest `522618a19010e2990d539ef753714e92f076430bc7e48ba923df765898b2fda0` 是历史证据，不是后续 workflow 的固定输入。新成功 run/attempt 可按相同来源、摘要和候选树约束继续验证。

验证器拒绝过期、重命名、来源 run/head 不符或摘要不符的 artifact；拒绝危险 ZIP 路径、符号链接、超限压缩包、JAR 清单与实际文件摘要不符、源码/测试 classpath 和非预期镜像证据。报告必须与本次 workflow checkout SHA 和已核验 provenance 一致。

## 真实服务 fixture

CI 使用项目锁定的 Temurin JDK 21、HBase Testing Utility、Hadoop MiniKdc 和官方 Go etcd client `v3.5.23`。MiniKdc 每次生成随机 Kerberos 凭据与 keytab；HBase Testing Cluster 启动一个启用 Kerberos、HBase ACL 和 AccessController 的真实本地集群。HBase fixture 进程依赖锁定的 protobuf 2.5.0 ABI；fixture POM 显式选用该版本，避免继承应用的 protobuf 4.x。表初始化客户端仍将发布包 classpath 放在 fixture classpath 前，应用继续使用发布包中的 protobuf。fixture 在发布 ready 文件前，通过认证的 HBase Admin 等待 HMaster 报告配置数量的 live RegionServer；等待有独立上限，不改变后续表操作的超时。fixture 用发布包中的表组与 auth-control 初始化实现创建表，并按安全配置给不同服务主体授予最小表权限。

fixture 依赖解析失败时，Maven 命令的 stdout/stderr 合并写入自动删除的临时文件，仅读取末尾 64 KiB 并映射为固定 `failure_command_category`；artifact 与 CI 摘要不包含原始输出、依赖坐标、仓库地址、路径或凭据。分类覆盖限流、传输、依赖/插件解析、锁校验、校验和与 POM 模型错误；无法识别时记为 `unknown`，报告仍保持失败并由 fail-closed 校验器验证。

发行包的 auth-registry 初始化命令只输出固定的冲突、写入结果不确定或输入/后端不可用提示。fixture 将该命令输出保留在自动删除的临时文件中；对输入/后端不可用提示，还会运行发行包的只读 `plan` 命令。`plan` 失败只记为 `auth-registry-plan-failed`，不推断具体异常；`plan` 成功则表明输入检查完成，再检查本次新增的 HBase fixture 日志并只报告白名单故障类别。`plan` 的 JSON 输出同样只保留在临时文件中。其他输出记为 `unknown`，不公开原始异常、路径或配置值，失败仍保持 fail-closed。

J59.2 的 secure 配置模板作为配置结构来源，测试在 runner 私有临时目录中替换实际 namespace、HBase ZooKeeper 端口、cluster ID、loopback TLS、主体和 `secret://` 引用。服务口令、用户口令、keytab、TLS 私钥和 credential-encryption key 都由运行时随机生成，文件按 owner-only 权限保存。服务进程和容器的标准输出只进 runner 私有日志，不上传。初始化 helper 编译和运行时将已发布包的 classpath 排在 fixture 依赖之前，让被测工件中的共享依赖优先；fixture classpath 只补充测试集群所需类。

Java fixture 源码只创建隔离的 HBase/KDC，并在 J59.1 实际 artifact classpath 上调用初始化器。被测服务由 artifact 内的 `runtime/etcd-hbase` launcher 或由该 artifact `runtime/` 重建的容器镜像启动；不会从 `target/classes`、源码 classpath、本地未发布 JAR、模拟服务或假后端启动服务。

## 覆盖场景

Go client 每次只连一个 TLS loopback endpoint，并对 package 与 image 的两个实例分别执行：

- Authenticate 成功和错误口令拒绝
- KV 往返与 Txn 条件提交
- Lease grant、键注册、KeepAlive、expiry 与 revoke
- Watch 创建通知、事件投递、请求超时与取消后的流清理
- Compact 后拒绝读取已压缩 revision
- 客户端优雅关闭

生命周期验收同时启动双实例；停止并重建 package 服务及 image 容器后重新运行客户端场景；验证进程的 SIGTERM 关闭和 `docker stop` 在限定时间内完成；核实 Go client 已移除临时凭据文件。镜像使用 J59.1 runtime 包作为 build context，并继承仓库锁定的运行时 Dockerfile、非 root 用户、只读根文件系统、只读 secret mount、禁用 capabilities 与资源限制。镜像只在 runner 本地构建，不推送。

## 报告和后续阶段

CI 只上传 `report.json` 与 `provenance.json`。成功报告绑定候选 SHA、J59.1 artifact 身份、runtime 文件/JAR 摘要、runner 本次构建的 image ID、Go client 版本、两个 loopback endpoint、每个 target/endpoint 的场景结果和生命周期结果。失败报告只记录固定步骤名与白名单失败分类，并保持 `status: failed`；表初始化另标记 readiness、artifact classpath、命令组装、命令执行、完成标记或 inventory 子阶段，以区分 Python 文件 I/O 与服务命令失败。I/O 分类只使用固定 errno 类别，不记录错误文本或路径。表初始化 Java fixture 异常时只写入临时白名单诊断标记，内容仅含固定分类和可选调用点标识；编排器只接受固定类别，缺失或无效标记回退为 `command-exit`。对于 `NoSuchFieldError`，报告可额外记录受限的 `failure_detail`，格式为允许的依赖族、调用类、调用方法和字段标识符；对于超时，报告记录受限的 fixture 等待阶段标识及 `failure_cause_category`。原因类别仅从 secure HBase fixture 就绪后至表初始化失败期间新增的私有 HBase 日志中提取，白名单包括 master、RegionServer 不可用或已 abort、RPC timeout、权限、表状态、ZooKeeper、JVM 资源与 I/O 类别；无法识别时明确记录 `unknown`。其中 RegionServer abort 类别仅由 HBase 日志中的固定 abort 标记触发；若标记后 8 行内存在受限 Java/Hadoop/HBase/ZooKeeper 包下的异常类，报告仅记录 `failure_java_exception` 类名，不保留 abort reason、异常消息或堆栈。若该异常为 `NoClassDefFoundError` 或 `ClassNotFoundException`，且其消息恰为白名单依赖包下的类名，报告还可记录规范化后的 `failure_missing_java_class`；消息、abort reason 和堆栈均不会被复制，无法安全分类时省略该字段。对于 `tableGroupCreateTable` 超时，fixture 还会通过现有认证连接，在有界探测内读取 HMaster 状态、live RegionServer 数量档位、dead-server 列表是否为空及已托管 region 状态，并映射为固定 `failure_hbase_state` 枚举；探测异常或超时记为 `unknown`。报告不含地址、表名、region 名、异常文本或凭据。私有日志不上传。

字段名即使来自较短的 JVM 错误消息，也必须是单个 Java 标识符。只有依赖族在固定集合内且所有标识符符合受限语法时才接受。诊断字段不转发异常消息、完整堆栈、路径、参数或凭据，且失败报告仍被拒绝。链接错误细分为类缺失、方法/字段缺失、不兼容类变更、验证或格式错误、版本不兼容、初始化、bootstrap 和 native link 错误；其他链接错误使用 `java-linkage`，原始 stderr 仍被丢弃。镜像密钥目录供容器读取时会转为服务 UID 所有；服务停止后，编排器先恢复临时目录的 runner 所有权和目录写权限，再由 `TemporaryDirectory` 删除，避免清理异常覆盖原始运行错误。凭据、原始异常、stderr、命令参数、配置中的私有路径、HBase/KDC 原始日志和完整 runtime 包不进入证据 artifact。缺字段、未批准诊断值、重复场景、失败/跳过场景或身份不一致都会使报告验证失败。

workflow 的 J59.3 检查只证明本切片针对本次实时解析并核验的 J59.1 发布工件的安全服务路径。它不替代计划中的完整 M5 同候选验收，也不修改共享 M5 workflow 或 J59.4 runner。

作者与调度器的验证入口：

```bash
python3 -B scripts/verify/test_j59_3_e2e.py
```

完整 HBase/KDC、package/image 双实例验证由独立 GitHub workflow 执行；本地不以源码构建的服务冒充发布工件验收。
