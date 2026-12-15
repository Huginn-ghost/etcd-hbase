# CI 影响范围矩阵

CI 对 PR 的完整 base/head 差异运行影响选择器；main push 使用 `before…head` 差异。未知路径、空或不完整差异、工具链/构建/通用 workflow/选择器自身改动，以及高风险提交、协议、持久格式和 SPI 路径均全量回退。已核对消费者的专用集成测试、任务专用 runner、脚本和资源目录映射到其直接检查；差异内路径的检查集合取并集；Markdown 与代码同时变化时，另运行文档差异校验。

merge queue 的 `checks_requested` 事件和 `workflow_dispatch` 阶段候选运行所有已登记验证组。普通 main push 不再无条件全量；缺少有效 push 基线时回退全量。CI 不使用 workflow 级 `paths` 过滤，也不在 `codex/**` 分支 push 上重复触发。

## 1. 路径与任务映射

### 1.1 原验证组映射

**表 1 代码路径与验证组/任务的影响映射**

| 改动路径 | 运行的验证 |
| --- | --- |
| 仅 `*.md` | 文档差异空白校验（`git diff --check`） |
| `core/src/**/io/etcdhbase/core/lease/**` | 完整 M4 J40–J47；J47 混合 Lease/Watch 集成直接消费 Lease 状态与时间规则 |
| `testkit/go/internal/scenario/m4_lease*.go` | M4 J40–J43 |
| Watch Java/Go 实现 | M4 J44–J47；路径影响只选择 M4 回归，不构成阶段签收 |
| `testkit/go/internal/scenario/m3_put.go` | M3 J30–J35；共享 `m3Put` 被事务、嵌套事务、删除、Range 和排序场景调用 |
| `testkit/go/internal/scenario/m3_txn.go` | M3 J31–J35；共享 `m3Txn`、`m3Range`、`m3PutOp` 被这些任务的场景调用 |
| `testkit/go/internal/scenario/m3_nested.go` | M3 J32、J33；共享 `m3Nested` 也由删除场景调用 |
| `testkit/go/internal/scenario/m3_delete.go` | M3 J33、J34；`m3Delete` 由 Range 场景调用 |
| `testkit/go/internal/scenario/m3_range.go` | M3 J34、J35；`m3Range` 由排序场景调用 |
| `testkit/go/internal/scenario/m3_sort.go` | M3 J35 |
| `testkit/cases/m5/Jxx.json` | 对应 M5 任务；J56.2/J56.3 自动带上 J56 包制品，J56.3 还带上 J56.2 |
| 表 2 中精确登记的 M5 集成测试路径 | 仅对应 M5 任务；多消费者测试取任务并集，仍执行共享单测与必选报告验收 |
| Owner 转发组件文件（core 请求契约、server 转发实现及 owner RPC proto） | 执行原验证范围，另按下方规则选择相关定向测试 |
| 其余 `core/src/**/io/etcdhbase/core/commit/**` | 全量回退；J57.2 的直接回归由 M5/J52 注册表强制选择，不代表 J57 备份集成验收 |
| J57.1 清单模型、plan/status 命令及对应测试 | 独立 `j57-backup` 任务组与 `admin` 共享单测；其它 backup 路径全量回退 |
| `scripts/dev/admin-command.sh` | J09、M3 与独立 J57.1 任务组；不以缺少 J57 的 M5/J50–J56 任务清单代替 backup 检查 |
| 已登记的 M5 runner、报告脚本和报告测试；M0 报告索引 | M5 全任务或 J09；跨任务使用的构建策略和证据读取脚本全量回退 |
| `deploy/kubernetes/**`、J56 chart 检查脚本/任务专用 workflow | J56 Kubernetes chart、runner guard 与 Go 客户端检查 |
| J57.1 命令 smoke | 使用打包后的真实 admin CLI 检查 plan/status；不宣称完成一致切点、snapshot、导入或隔离恢复 |
| Go 执行器和共享证据读取器 | 全量回退；多个已登记任务和未登记 runner 共用这些脚本 |
| `protocol/src/**`、`grpc/src/**` 协议或服务源码（内部 proto 规则除外） | J03、J04、J06、J07、J23、J24、M3、M4、M5 |
| Java SPI/盐策略契约测试源码（`testkit/src/**`） | J08 |
| Go 客户端、RPC 类型或 wire 源码（`testkit/go/internal/{client,rpctypes,wire}/**`） | J03、J06、J07、M3、M4、M5 |
| `spi/**`、未列入表 2 的 `hbase/**`、核心 bytes/KV/storage 路径、内部 proto、Maven/Go 锁、构建脚本、通用 Actions 配置 | 全部 19 个验证组 |
| 未列出的路径 | 全部验证组 |

完整组共 19 个：J03、J04、J05、J06、J07、J08、J09、J10、J11、J23、J24、J36-proof、M1、M3、M4、M5、J53-1、J56 Kubernetes、J57.1 backup。组内任务由同一选择器输出给 reusable workflow；已选任务必须成功，未选任务必须跳过。J57.1 独立验证受限于清单 plan/status；M5 的 J50–J56 注册表不代表 J57 完整备份验收。不能通过改少断言或跳过真实后端来缩小覆盖。

### 1.2 专用 M5 集成测试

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

### 1.3 定向 Maven 测试

**表 3 定向 Maven 测试的选择依据**

| 变更 | 选择依据 |
| --- | --- |
| 新增、修改或同模块改名的普通 Java 测试 | 根据 Maven reactor 模块、src/test/java 下的包和类名识别，按 Surefire 或 Failsafe 命名约定点名执行。新增测试不需要登记到 POM include 或 CI 文件清单。 |
| Owner 转发实现 | 扫描 core 与 server 内标记为 owner-forwarding 的测试，包括真实 Kerberos HBase 和跨进程 mTLS 契约测试。 |
| Owner 转发接口、请求模型或 RPC proto | 同时扫描 owner-forwarding-consumer 标记的直接调用方场景。组件契约整文件发生变化时执行，以覆盖向后兼容行为。 |

组件边界由 scripts/verify/ci_focused_tests.py 声明，测试归属使用 JUnit @Tag。生产代码变更继续执行原验证范围，完整单测覆盖未标记的消费者。CI 计划输出模块、测试类、执行器、选择理由和 checkout SHA。runner 清理旧的 target 后执行，并按当前 checkout 的 Surefire/Failsafe XML 核验每个计划用例。缺少测试报告、测试被跳过或失败时，汇总门禁失败。

没有稳定组件边界、组件缺少单测或契约集成测试、公开契约变更却没有消费方测试、或者删除测试却没有同模块改名的情况，继续沿用保守验证映射。已登记专用 profile 的场景继续由原任务 runner 执行。

## 2. 单测执行归属与汇总门禁

选择器输出 `unit_test_provider`，在执行摘要和阶段候选证据中记录当前运行由谁提供完整 Java 单测验证：

- 选择了 `j09`：完整模块单测提供者为 `j09`。J09 对全部 Maven 模块执行完整 Java 测试，并校验真实测试报告、源码版本及两次干净构建的 JAR 一致性；额外的全模块 `shared-unit-tests` 步骤跳过。计划列出的定向 suite 仍在共享 job 内单独执行并核对报告，然后其他已选集成任务可启动。最终是否通过仍须等 J09 和所有已选任务成功。
- 未选择 `j09`、但选择了需要 Maven 的验证组：提供者为 `shared-unit-tests`。该 job 继续使用锁定 JDK 21 对所选模块运行 `-DskipITs test`，成功后才启动集成任务。没有 J09 时，跳过、失败或取消共享单测都不能通过汇总。
- 没有 Java 验证组或定向 suite：提供者为 `none`，不启动 Java 单测。仅有定向 suite 时，Maven 依赖准备和共享 job 只运行这些 suite。

完整单测提供者记录模块范围的全量单测由谁执行。定向 suite 不替代全量单测。它们在同一候选 checkout 中独立运行，报告缺失、跳过或失败都会阻止汇总。没有定向 suite 且完整单测由 J09 提供时，共享 job 的 `skipped` 只按 provider 记录，汇总仍要求 J09 成功。

已选任务保留各自登记的 `clean verify`、专用 profile、打包 CLI 命令及断言，不共享不同 profile 的 `target` 目录，也不把实际未执行的测试报告复制成新证据。此次只去掉与 J09 完整验证重复的一轮前置工作，不消除所有任务间的重复测试。集成任务可能更早启动，但整轮耗时仍取决于 J09、慢任务和 runner 排队，收益以 CI 实测为准。

相应代价是：选择 J09 的候选不再有独立共享单测提供的早期失败信号，单测失败的反馈时点取决于 J09 进入 Java 构建的时间；集成任务可能在该失败暴露前已经开始。未选择 J09 的局部验证仍保留共享单测的前置失败检查。

单元模块选择仍由相同依赖映射生成。开发者可打印本次选择，或显式运行共享单测入口；显式 CLI 入口继续按既有 Maven 模块选择执行，自动去重由 workflow 控制：

```sh
python3 scripts/verify/ci_impact.py --event pull_request --base "$BASE_SHA" --head "$HEAD_SHA" --print-selection
python3 scripts/verify/ci_impact.py --event pull_request --base "$BASE_SHA" --head "$HEAD_SHA" --run-shared-unit-tests
```

`CI · 所有验证组汇总` 校验 selector 成功、`full` 标志与所有组一致、模块/任务集合合法、Maven 准备成功、单测提供者对应的执行结果有效，以及每个选中组成功且未选组跳过。任何缺项、取消、失败、伪造额外成功或无效阶段声明都会使汇总失败。选择器回归同时保护 J09 的全模块、不筛选或跳过测试的构建命令与 `m0-public` 的默认 Surefire 执行边界。J09 保留原有独立公开发行检查。

## 3. 阶段候选与当前限制

手动 `workflow_dispatch` 覆盖 M0–M5，必须声明对应最终任务和完整候选 SHA；SHA 必须等于本次 workflow checkout。所有候选运行全部 19 个组，并保存候选 SHA、阶段必需任务、任务映射、job 结果和 run URL 的 JSON artifact。当前 J09、J36、J47 已有对应检查；M1/J19、M2/J29、M5/J57 完整集成、J59.4/J59.5 尚无对应登记，仍运行全量检查，但汇总必须 fail-closed 并保存 `blocked` 证据。M6–M8 不在候选入口中，直接声明也会失败关闭。普通 J35/J47 代码变更只选择受影响任务，不等同阶段签收。

`CI · 所有验证组汇总` 可由仓库管理员设置为必需检查；workflow 代码不能替管理员修改分支保护/ruleset，也不能证明该设置已启用。特别是，当前仓库权限未提供可核实的分支保护配置，因此本变更不声称强制了阶段签收。阶段候选 artifact 只证明其 JSON 中列出的具体候选 SHA 和检查结果；它不代表维护者阶段评审、目标环境验收或发布授权。

影响逻辑由 `scripts/verify/ci_impact.py` 实现并由 `scripts/verify/test_ci_impact.py` 覆盖；J52 的 M5 测试集合在 `testkit/cases/m5/J52.json` 注册，并由 `m5-report.py` 强制核对。新增专用 runner 或改变组件职责时更新边界说明和回归用例。普通 Java 测试新增、改名无需增加逐文件 CI 清单。
