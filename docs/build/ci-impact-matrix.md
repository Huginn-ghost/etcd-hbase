# CI 影响范围矩阵

CI 使用 Git 三点差异选择 PR 和 main push 的验证范围。普通 Java 测试走定向计划。Java 实现变更沿用路径规则，静态依赖索引提供对照。未知路径、不完整差异及共享构建变更走全量验证。

merge queue 的 `checks_requested` 事件、`workflow_dispatch` 阶段候选和通过身份校验的阶段候选 PR 运行所有已登记验证组。普通 PR 继续按完整 base/head 差异选择任务；没有阶段候选记录的 PR 不会被升级成全量候选。普通 main push 不再无条件全量；缺少有效 push 基线时回退全量。CI 不使用 workflow 级 `paths` 过滤，也不在 `codex/**` 分支 push 上重复触发。

## 1. 路径与任务映射

**表 1 代码路径与验证组/任务的影响映射**

| 改动路径 | 运行的验证 |
| --- | --- |
| 仅 `*.md` | 文档差异空白校验（`git diff --check`） |
| `core/src/**/io/etcdhbase/core/lease/**` | 完整 M4 J40–J47；J47 混合 Lease/Watch 集成直接消费 Lease 状态与时间规则 |
| `testkit/go/internal/scenario/m4_lease*.go` | M4 J40–J43 |
| 普通 PR 仅修改现有 `WatchResponseFragmenter.java` | 跳过 J10、J11、J24、M1 的 HBase reactor。继续要求 J09 完整单测和其余原有验证组，包括所有 M3、M4、M5 专项。 |
| Watch Java/Go 实现 | M4 J44–J47；路径影响只选择 M4 回归，不构成阶段签收 |
| `testkit/go/internal/scenario/m3_put.go` | M3 J30–J35；共享 `m3Put` 被事务、嵌套事务、删除、Range 和排序场景调用 |
| `testkit/go/internal/scenario/m3_txn.go` | M3 J31–J35；共享 `m3Txn`、`m3Range`、`m3PutOp` 被这些任务的场景调用 |
| `testkit/go/internal/scenario/m3_nested.go` | M3 J32、J33；共享 `m3Nested` 也由删除场景调用 |
| `testkit/go/internal/scenario/m3_delete.go` | M3 J33、J34；`m3Delete` 由 Range 场景调用 |
| `testkit/go/internal/scenario/m3_range.go` | M3 J34、J35；`m3Range` 由排序场景调用 |
| `testkit/go/internal/scenario/m3_sort.go` | M3 J35 |
| `testkit/cases/m5/Jxx.json` | 对应 M5 任务；J56.2/J56.3 自动带上 J56 包制品，J56.3 还带上 J56.2 |
| `M3SortComparisonIT`、`M3RangeRpcIT` | 分别执行 J35、J34 与 J35。要求报告登记和 Maven profile 均与预期一致，且无其他 Java 测试引用该类。共享引用、配置变更与不完整差异继续使用原回退规则。 |
| `M3NestedRpcIT` | J32 |
| `M3HistoryRpcIT`、`M3HistoryFailoverIT` | J28.2 |
| `M3PutRpcIT` | J30 |
| `M3RangeComparisonIT` | J34、J35 |
| `M3DeleteRpcIT` | J33、J34、J35 |
| `M3TxnCommitIT` | J28.2、J31–J35 |
| `M3WorksetIT` | J32–J35 |
| `M4LeaseBindingRpcIT` | J41 |
| `M4LeaseKeepAliveRpcIT` | J42、J43 |
| `M4LeaseRevokeRpcIT` | J43 |
| `J47WatchReplayGcIT` | J47 整类，保留真实 HBase 回放和回收检查 |
| `M3CacheOversizeIT`、`M3CacheProcessIT`、`M3CacheProofIT`、`M3CacheRuntimeIT` | J36 原有验证链，执行完整测试类并核对报告 |
| `M4WatchRpcIT` | 同时选择 J46、J47 的普通 PR 由 J47 执行四个登记方法，J46 执行其余方法。单独运行 J46 时仍执行整类。普通 PR 仅修改此测试文件时，J46/J47 承担各自登记的 UT，不另起全模块共享 UT。 |
| 表 2 中精确登记的 M5 集成测试路径 | 仅对应 M5 任务；多消费者测试取任务并集，仍执行共享单测与必选报告验收 |
| `core/src/**/io/etcdhbase/core/commit/**` | 全量回退；J57.2 的直接回归由 M5/J52 注册表强制选择，不代表 J57 备份集成验收 |
| J57.1 status 命令与登记的普通单测 | 独立 `j57-backup` 任务组与 Admin 单测 |
| J57.1 清单模型及 plan 实现 | J57.1 打包 CLI、完整共享单测、J57.3 服务端导出 IT 和 J57.6 双布局恢复；其它 backup 路径全量回退 |
| `scripts/dev/admin-command.sh` | J09、M3 与独立 J57.1 任务组；不以缺少 J57 的 M5/J50–J56 任务清单代替 backup 检查 |
| 已登记的 M5 runner、报告脚本和报告测试；M0 报告索引 | M5 全任务或 J09；跨任务使用的构建策略和证据读取脚本全量回退 |
| `deploy/kubernetes/**`、J56 chart 检查脚本/任务专用 workflow | J56 Kubernetes chart、runner guard 与 Go 客户端检查 |
| J57.1 命令 smoke | 使用打包后的真实 admin CLI 检查 plan/status；不宣称完成一致切点、snapshot、导入或隔离恢复 |
| Go 执行器和共享证据读取器 | 全量回退；多个已登记任务和未登记 runner 共用这些脚本 |
| `protocol/src/**`、`grpc/src/**` 协议或服务源码（内部 proto 规则除外） | J03、J04、J06、J07、J23、J24、M3、M4、M5 |
| Java SPI/盐策略契约测试源码（`testkit/src/**`） | J08 |
| Go 客户端、RPC 类型或 wire 源码（`testkit/go/internal/{client,rpctypes,wire}/**`） | J03、J06、J07、M3、M4、M5 |
| `spi/**`、未列入表 2 的 `hbase/**`、核心 bytes/KV/storage 路径、内部 proto、Maven/Go 锁、构建脚本、通用 Actions 配置 | 全部 19 个验证组 |
| 仅修改现有 `config/schema/server.schema.json` | J06 的配置读取器、server schema 契约与真实 HBase 验证。独立 J59.1 workflow 仍核对同一 schema 上的 Quickstart。 |
| 未列出的路径 | 全部验证组 |

完整组共 19 个：J03、J04、J05、J06、J07、J08、J09、J10、J11、J23、J24、J36-proof、M1、M3、M4、M5、J53-1、J56 Kubernetes、J57.1 backup。组内任务由同一选择器输出给 reusable workflow；已选任务必须成功，未选任务必须跳过。J57.1 独立验证受限于清单 plan/status；M5 的 J50–J56 注册表不代表 J57 完整备份验收。不能通过改少断言或跳过真实后端来缩小覆盖。

Watch 分片的单文件规则同时校验 PR 差异和实际 checkout。排除的四个组经由 `-pl hbase -am` 构建 SPI、Core、HBase，无法加载 server 模块。守卫核对已审核的构建、workflow、测试与报告脚本输入，以及 CI 中这四个 job 定义的内容摘要。相关输入变化、混合差异、添加删除、无法计算摘要、合并队列或阶段验收时，使用原有范围。

### 1.1. 专用 M5 集成测试

以下路径由 `ci_impact.py` 的 `M5_TEST_TASKS` 精确登记，不能按类名前缀扩大匹配。选择器回归核对文件存在性、M5 登记表中的全部消费者、Maven profile 的实际 include，以及直接使用类名的其他验证脚本；新增消费者时须同步更新映射。表 2 的完整表格由同一映射生成期望值并作一致性检查，修改映射时须同步更新表格。

**表 2 专用集成测试与任务**

| Java 测试路径 | M5 任务 |
| --- | --- |
| `server/src/test/java/io/etcdhbase/server/DynamicOwnerForwardingIT.java` | J54 |
| `server/src/test/java/io/etcdhbase/server/M5AuthProcessIT.java` | J50 |
| `server/src/test/java/io/etcdhbase/server/membership/DeploymentBindingLifecycleIT.java` | J50、J54 |
| `hbase/src/test/java/io/etcdhbase/hbase/storage/J52HistoryCollectionIT.java` | J52 |
| `server/src/test/java/io/etcdhbase/server/J52PhysicalCompactIT.java` | J52 |
| `hbase/src/test/java/io/etcdhbase/hbase/storage/J54MemberDirectoryStoreIT.java` | J54 |
| `server/src/test/java/io/etcdhbase/server/commit/J54MemberListAuthorizationIT.java` | J54 |
| `server/src/test/java/io/etcdhbase/server/J54MemberDirectorySyncIT.java` | J54 |
| `server/src/test/java/io/etcdhbase/server/membership/J54MemberDirectoryRevocationIT.java` | J54 |
| `server/src/test/java/io/etcdhbase/server/M5MaintenanceAlarmGetIT.java` | J54 |
| `server/src/test/java/io/etcdhbase/server/commit/M3MaintenanceNoOwnerStatusIT.java` | J54 |

例如，仅修改目录同步测试时选择 J54；同时修改 J52 物理压缩测试时选择 J52、J54；再修改共享 M5 runner 时恢复 M5 全任务。若差异包含生产存储实现、共享 fixture 或未知路径，继续使用原有的更广回归规则。M5 的共享单测模块集合不变，本次选择优化不等于跳过单测或缩小已选任务内部的方法集合。

`M5AuthenticateGatewayProcessIT` 等可被其他测试调用的 fixture，以及 `J52PhysicalRuntimeProcess` 等子进程装配继续全量回退。`M5MaintenanceAlarmSourceIT` 和 `HBaseMaintenanceAlarmStoreIT` 也被 J03 使用，`EventBackfillPublicationIT` 也被 M4 使用，均未缩成单个 M5 任务。

删除或移动已登记测试时，须同步修正任务清单与路径映射；Git 差异保留删除前和移动后的路径，未知新路径仍全量回退。PR 使用累计差异，因此包含生产代码或选择器自身修改的 PR 仍按完整范围验证，不因最后一次提交只改测试而复用旧版本的通过结论。CI 实际耗时在合入后观察，不预估节省比例。

### 1.2. 定向 Maven 测试

**表 3 定向 Maven 测试选择依据**

| 变更 | 选择依据 |
| --- | --- |
| 新增、修改或同模块改名的普通 Java 单测 | 根据 Git 差异、Maven 模块、包名及测试类命名点名执行。无需为每个类加 Tag 或登记到 POM。 |
| 修改集成测试 | 保留原有验证组并检查完整类。需要 J56 运行包的测试复用 J56.3 任务已下载并验证的包，再执行完整类。 |
| 修改已有 Java 实现 | 用已核对的路径规则选择验证组。J57 清单与 plan 实现关联真实导出和恢复集成测试。观察索引只提供候选及缺失证据。 |
| 已有专用 runner 中的集成测试 | 从 M3、M4、M5 和 J36 的报告要求确定对应任务，沿用这些任务的环境、profile 和证据校验。 |
| 仅修改已核对的共享 UT 夹具 | 从基线和实际 checkout 追踪测试源码引用，按类运行所有可确认的 UT 消费者。存在 IT、未知辅助类、非测试源码引用或专用 profile 时使用原范围。 |
| 测试删除或共享接口与存储变更 | 原路径规则继续决定验证范围。 |

主干 workflow `java-test-index.yml` 用 Maven `test-compile` 和锁定 JDK 的 `jdeps` 生成 Java 依赖索引。主干现有 J54 任务在共享服务进程夹具中采集 JaCoCo 覆盖，并把实际执行的类归到启动进程的 JUnit 测试。只有测试 XML 显示成功的运行才会生成覆盖记录。

含单测的 Java 测试类如果被其他测试引用，仍按原路径保留回归范围，避免遗漏共享夹具消费方；检查依据源码类名，动态间接引用仍依赖测试约定覆盖。已由 J09 或共享单测模块覆盖的普通单测不会重复进入定向计划。

两份索引按实际 Git 提交缓存，用于分析测试关联。当前 PR 计划不依据索引加跑或跳过验证组。观察索引也包含测试源码和夹具的传递消费者，并把 Maven 模块内 `META-INF/services` 登记的服务消费者关联到实际 provider，实现类的静态引用为空时仍可列出可能受影响的服务消费者。反射、脚本和跨进程消费者仍需核实。定向 Maven 清理旧结果后执行，当前 checkout 上的报告缺失、跳过或失败都会使门禁失败。

在实际测试 checkout 上可并列查看当前选择和静态依赖候选。两个索引参数可选，分别用 Git merge base 和实际 checkout 编译生成。输出会列出各文件的路径规则，以及缺失、为空或无法解析的依赖。动态加载、跨进程和配置消费者仍需独立核实。观察结果列出每个候选 IT 的已登记任务，空列表表示尚无登记证据。普通 CI 的摘要列出最多 200 个文件各自命中的规则、独立触发的任务和回退原因。选择器的 `--print-selection` 输出完整清单，整轮选择仍取累计变更。

```sh
python3 scripts/verify/ci_impact_observation.py --base "$BASE_SHA" --head "$HEAD_SHA" \
  --base-index "$BASE_INDEX" --checkout-index "$CHECKOUT_INDEX"
```

## 2. 单测执行归属与汇总门禁

选择器输出 `unit_test_provider`，在执行摘要和阶段候选证据中记录当前运行由谁提供完整 Java 单测验证：

- 选择了 `j09`：完整模块单测提供者为 `j09`。J09 对全部 Maven 模块执行完整 Java 测试，并校验真实测试报告、源码版本及两次干净构建的 JAR 一致性；额外的全模块 `shared-unit-tests` 步骤跳过。已由 J09 覆盖的单测不会再放入定向任务。需要额外定向执行的集成测试仍按原环境运行并核对报告。最终是否通过仍须等 J09 和所有已选任务成功。
- 未选择 `j09` 且需要 Maven 的任务超出 J57.1 时：提供者为 `shared-unit-tests`。该 job 继续使用锁定 JDK 21 对所选模块运行 `-DskipITs test`，成功后才启动集成任务。如果共享单测是提供者，跳过、失败或取消该任务都不能通过汇总。
- 仅 J57.1 需要 Maven 时，由 `j57-backup` 执行所需 UT，汇总要求实际打包及两次 CLI 校验成功。普通 PR 若只修改现有的 `BackupStatusCommand.java`，且 PR 差异与实际检出相对目标基线的差异一致、唯一的 Java 测试消费者仍为 BackupStatusCommandTest，打包时执行该完整类并核对报告。上游模块仍编译和打包。其他测试出现引用时恢复完整验证。`BackupPlanCommand.java` 还被服务端导出集成测试调用。新增、删除、混合差异、手动运行与阶段验收继续走原范围，除非同轮已安排等价的完整单测。清单模型和 plan 实现经由服务端导出 IT 及 Admin 的实际导出与恢复路径消费，额外选择 J57.3 与 J57.6。普通 PR 同时选中完整单测提供者且 Surefire 配置等价时，J57.1 复用同一轮已要求的单测，仍独立编译打包并运行两条真实 CLI。
- 没有 Java 验证组或定向 suite：提供者为 `none`，不启动 Java 单测。仅有定向 suite 时，Maven 依赖准备和共享 job 只运行这些 suite。

完整单测提供者记录模块范围的全量单测由谁执行。定向 suite 不替代全量单测。它们在同一候选 checkout 中独立运行，报告缺失、跳过或失败都会阻止汇总。没有定向 suite 且完整单测由 J09 提供时，共享 job 的 `skipped` 只按 provider 记录，汇总仍要求 J09 成功。

已选任务保留各自登记的 `clean verify`、专用 profile、打包 CLI 命令及断言，不共享不同 profile 的 `target` 目录，也不把实际未执行的测试报告复制成新证据。部分重复工作可以在保留完整门禁的前提下合并。J10 在汇总要求 J09 或共享任务提供完整 UT 时只执行四个必选 UT 类，仍运行并校验 HBase 探针。J05 在同轮完整提供者的 Surefire 配置等价时只重复运行 6 个报告必选 UT 类，同时保留真实初始化、盐分布、HBase 探针与打包 CLI 的完整证据。手动运行 J05 和 J10 默认执行完整原命令。普通 PR 已安排完整 UT 提供者且 Surefire 配置等价时，J03 由同轮提供者执行全部 UT，J04、J06、J08、J23、J24 各自仅执行报告要求的 6、7、7、4、4 个 UT 类，保留原来的 Failsafe、真实 HBase、Go 互通及 SPI 边界检查。阶段验收、合并队列和手动默认入口继续跑原范围。J11 和 M1 同时被选中时共用一次相同 profile 的干净 Maven 执行，各自校验其报告。M1 的独立门禁要求共用任务成功，并且报告对应当前 checkout。任一任务单独选中时仍可独立执行。J57.1 一次打包后启动两个独立的真实 CLI 进程，分别核对 plan、status 和文件副作用。

M3 J28.2、J31–J35 和 M4 J40–J45 在有完整 UT 提供者时，从现有报告登记中选择专项需要的 Java 单测类，保留原 Go 测试、Failsafe 选择、必选方法和报告检查。J45 继续在自己的运行目录执行 Watch Go 互通并核对 trace。J40–J44 不额外重复执行该类，完整 UT 提供者仍运行常规测试。J30 的报告只要求 Failsafe。在 J09 或共享任务提供完整 UT，且三个 J30 profile 均通过等价检查时，J30 保留测试编译、完整 Failsafe 和原生对照，由完整提供者执行 UT。J46 和 J47 保留各自的单测和 Go oracle。同一普通 PR 同时选中两者时，由 J47 执行四个生命周期方法，J46 保留分片、续读及其余整类方法。两项都必须成功。阶段验收、合并队列和手动默认入口保留原范围。没有完整提供者、profile 缺失或 profile 会影响 Surefire 时，沿用原验证。手动 runner 默认仍执行原范围。

同一 CI 选中多个 M3 专项时，锁定 Go 执行的完整测试报告通过当前运行的制品共享。每个专项核对报告所属 checkout，并继续验证分别登记的 Go 用例和各自的 Java、原生 etcd 与故障恢复证据。单个专项和手动运行仍独立执行 Go 测试。

普通 PR 的 J28.2 将进程接管套件和其余验证放入独立 runner。基线分片仅从正常 Maven reactor 排除接管套件，保留 Admin 等模块的默认集成测试。两个分片分别验证其 Java 报告和历史文件，整组要求全部成功。阶段验收、合并队列和手动完整运行使用原入口。

J28.2 在运行前构建一次锁定版本的 Go 历史客户端，每个场景独立启动该客户端并生成历史。报告门禁在核对全部 fixture 及来源后单独构建一次校验工具，逐份重查全部 20 份历史。客户端和校验工具均只用于当前运行，失败会阻断任务。

普通 PR 的 J43 将 KeepAlive 与 mixed-load 套件放入独立 runner。Revoke 分片保留原生及双布局对照、Go 测试、单测要求和 Maven reactor 的其余集成测试。两份报告各自核验所归属的套件和证据，阶段验收、合并队列和手动完整运行仍走原入口。

普通 PR 如果选中 J52，且没有额外整类测试计划，会将既有 J52 套件分别放在 storage、physical 和 recovery 三个 runner。三份报告各自校验实际运行的方法，任一分片失败、取消或缺失都阻止 J52 通过。阶段验收、合并队列和附带额外测试计划仍使用完整 J52 runner。

整轮耗时取决于 J09、慢任务和 runner 排队，收益以 CI 实测为准。

相应代价是：选择 J09 的候选不再有独立共享单测提供的早期失败信号，单测失败的反馈时点取决于 J09 进入 Java 构建的时间；集成任务可能在该失败暴露前已经开始。未选择 J09 的局部验证仍保留共享单测的前置失败检查。

单元模块选择仍由相同依赖映射生成。开发者可打印本次选择，或显式运行共享单测入口；显式 CLI 入口继续按既有 Maven 模块选择执行，自动去重由 workflow 控制：

```sh
python3 scripts/verify/ci_impact.py --event pull_request --base "$BASE_SHA" --head "$HEAD_SHA" --print-selection
python3 scripts/verify/ci_impact.py --event pull_request --base "$BASE_SHA" --head "$HEAD_SHA" --run-shared-unit-tests
```

`CI · 所有验证组汇总` 校验 selector 成功、`full` 标志与所有组一致、模块/任务集合合法、Maven 准备成功、单测提供者对应的执行结果有效，以及每个选中组成功且未选组跳过。任何缺项、取消、失败、伪造额外成功或无效阶段声明都会使汇总失败。选择器回归同时保护 J09 的全模块、不筛选或跳过测试的构建命令与 `m0-public` 的默认 Surefire 执行边界。J09 保留原有独立公开发行检查。

## 3. 阶段候选与当前限制

`docs/testing/stage-candidates/manifest.json` 声明 M0–M8 的最终任务、必需任务、历史来源 PR、组合 runner 和目标生产环境专属例外。`stage_acceptance.py reconcile --stage all` 使用一次上游 `main` 与清单快照，独立处理每个阶段；`--stage Mx` 保留单阶段入口。任务来源 PR 必须已合并到该快照且 merge commit 是其祖先。已核对的主干重放须在清单固定原 merge SHA 与实际进入主干的 SHA，候选同时记录两者。候选分支与路径由阶段 ID 派生，每个 PR 只允许更新对应的生成 JSON。远端候选分支还须是单父提交、只包含该生成路径，并与父基线、提交摘要和生成记录匹配；完全相同的基线和内容复用原 SHA，不再提交或推送。基线或证据内容变化时使用当前完整远端 SHA 的 `--force-with-lease`；非生成分支改动会阻止该阶段覆盖。

阶段候选 PR 事件必须目标为上游 `main`、来自登记 fork 和派生分支，head SHA 必须与事件一致，base 必须仍是当前 main；除一个匹配阶段 ID 的生成记录外不得改动其他路径。事件门禁按 base manifest 校验生成文件、manifest 摘要、来源合并提交和阶段 runner。通过门禁的候选运行全部 19 个验证组，最终汇总同时要求阶段 runner 中每个任务对应的组通过，并保存候选 SHA、阶段任务、组状态、生产专属项和 run URL 的 JSON artifact。workflow_dispatch 的 stage/final_task 由同一清单校验，可输入任一已登记阶段。候选选择、共享单测和阶段证据都从同一 gate 输出读取 stage、final task 与 candidate SHA，避免 PR 事件漏掉候选身份。

上游 `main` push 会启动独立的候选发布工作流。它使用 `--create-only`，已有候选在主干推进时保留原 head，需要更新时可手动调度 `refresh`。凭据配置与只读检查入口见[开发计划 §7.4](../../DEVELOPMENT_PLAN.md#74-独立阶段验收候选-pr)。

M0 与 M4 已登记 runner 和来源映射，其他阶段的阻塞依据以主干清单为准。M5 已登记 #104、#112 和 #138 等合入来源，J51.2 已登记 #63 的管理 RPC 线协议覆盖，J51.3 登记 #163 的双 JVM 缓存命中与凭据代次轮换检查。#112 的原合并 SHA 和重放 SHA 已固定。M5 候选 CI 启动 J50–J58 profile 矩阵，最终从同一 workflow attempt 获取九份任务收据和 J59.3 的真实工件报告，校验同一 Git commit/tree 和所有阶段条件。J56.4 尚缺隔离 Kubernetes 生命周期收据，M5 runner 保持待登记。M2 的 J28.2、J29.4 分别保留 M3、M4 归属。M7 的 J71.1 请求分布和 J75 生产指标仍要求目标生产证据，其余登记的可复现场景继续执行。

`CI · 所有验证组汇总` 可由仓库管理员设置为必需检查；workflow 代码不能替管理员修改分支保护/ruleset，也不能证明该设置已启用。特别是，当前仓库权限未提供可核实的分支保护配置，因此本变更不声称强制了阶段签收。阶段候选 artifact 只证明其 JSON 中列出的具体候选 SHA 和检查结果；它不代表维护者阶段评审、目标环境验收或发布授权。

影响逻辑由 `scripts/verify/ci_impact.py` 实现并由 `scripts/verify/test_ci_impact.py` 覆盖；J52 的 M5 测试集合在 `testkit/cases/m5/J52.json` 注册，并由 `m5-report.py` 强制核对。专项 runner 的环境和证据要求由原任务维护。普通 Java 测试新增、改名无需增加逐文件 CI 清单。
