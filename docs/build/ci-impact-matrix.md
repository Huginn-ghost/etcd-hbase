# CI 影响范围矩阵

CI 对 PR 的完整 base/head 差异运行影响选择器；main push 使用 `before…head` 差异。未知路径、空或不完整差异、工具链/构建/通用 workflow/选择器自身改动，以及高风险提交、协议、持久格式和 SPI 路径均全量回退。已登记的任务专用 runner、脚本和资源目录映射到其直接检查；差异内路径的检查集合取并集；Markdown 与代码同时变化时，另运行文档差异校验。

merge queue 的 `checks_requested` 事件和 `workflow_dispatch` 阶段候选运行所有已登记验证组。普通 main push 不再无条件全量；缺少有效 push 基线时回退全量。CI 不使用 workflow 级 `paths` 过滤，也不在 `codex/**` 分支 push 上重复触发。

## 1. 路径与任务映射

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
| `core/src/**/io/etcdhbase/core/commit/**` | 全量回退；J57.2 的直接回归由 M5/J52 注册表强制选择，不代表 J57 备份集成验收 |
| J57.1 清单模型、plan/status 命令及对应测试 | 独立 `j57-backup` 任务组与 `admin` 共享单测；其它 backup 路径全量回退 |
| `scripts/dev/admin-command.sh` | J09、M3 与独立 J57.1 任务组；不以缺少 J57 的 M5/J50–J56 任务清单代替 backup 检查 |
| 已登记的 M5 runner、报告脚本和报告测试；M0 报告索引 | M5 全任务或 J09；跨任务使用的构建策略和证据读取脚本全量回退 |
| `deploy/kubernetes/**`、J56 chart 检查脚本/任务专用 workflow | J56 Kubernetes chart、runner guard 与 Go 客户端检查 |
| J57.1 命令 smoke | 使用打包后的真实 admin CLI 检查 plan/status；不宣称完成一致切点、snapshot、导入或隔离恢复 |
| Go 执行器和共享证据读取器 | 全量回退；多个已登记任务和未登记 runner 共用这些脚本 |
| `protocol/src/**`、`grpc/src/**` 协议或服务源码（内部 proto 规则除外） | J03、J04、J06、J07、J23、J24、M3、M4、M5 |
| Java SPI/盐策略契约测试源码（`testkit/src/**`） | J08 |
| Go 客户端、RPC 类型或 wire 源码（`testkit/go/internal/{client,rpctypes,wire}/**`） | J03、J06、J07、M3、M4、M5 |
| `spi/**`、`hbase/**`、核心 bytes/KV/storage 路径、内部 proto、Maven/Go 锁、构建脚本、通用 Actions 配置 | 全部 19 个验证组 |
| 未列出的路径 | 全部验证组 |

完整组共 19 个：J03、J04、J05、J06、J07、J08、J09、J10、J11、J23、J24、J36-proof、M1、M3、M4、M5、J53-1、J56 Kubernetes、J57.1 backup。组内任务由同一选择器输出给 reusable workflow；已选任务必须成功，未选任务必须跳过。J57.1 独立验证受限于清单 plan/status；M5 的 J50–J56 注册表不代表 J57 完整备份验收。不能通过改少断言或跳过真实后端来缩小覆盖。

## 2. 单元测试和汇总门禁

Maven 依赖准备成功后，`shared-unit-tests` 使用锁定 JDK 21 对所选模块运行 `-DskipITs test`，随后才启动选中的任务/集成 workflow。它是提前暴露共享单测失败的前置检查，不会向下游传递编译产物或测试结果。已选任务保留各自登记的 `clean verify` 或打包 CLI 命令及专用断言，所以部分单测会在后续任务中再次运行；该前置检查不承诺减少重复测试或总耗时。单元模块选择由相同依赖映射生成。开发者可在本地打印本次选择，或运行同一共享单测入口：

```sh
python3 scripts/verify/ci_impact.py --event pull_request --base "$BASE_SHA" --head "$HEAD_SHA" --print-selection
python3 scripts/verify/ci_impact.py --event pull_request --base "$BASE_SHA" --head "$HEAD_SHA" --run-shared-unit-tests
```

`CI · 所有验证组汇总` 校验 selector 成功、`full` 标志与所有组一致、模块/任务集合合法、共享单测和 Maven 准备成功、每个选中组成功且未选组跳过。任何缺项、取消、失败、伪造额外成功或无效阶段声明都会使汇总失败。J09 保留原有独立公开发行检查。

## 3. 阶段候选与当前限制

手动 `workflow_dispatch` 覆盖 M0–M5，必须声明对应最终任务和完整候选 SHA；SHA 必须等于本次 workflow checkout。所有候选运行全部 19 个组，并保存候选 SHA、阶段必需任务、任务映射、job 结果和 run URL 的 JSON artifact。当前 J09、J36、J47 已有对应检查；M1/J19、M2/J29、M5/J57 完整集成、J59.4/J59.5 尚无对应登记，仍运行全量检查，但汇总必须 fail-closed 并保存 `blocked` 证据。M6–M8 不在候选入口中，直接声明也会失败关闭。普通 J35/J47 代码变更只选择受影响任务，不等同阶段签收。

`CI · 所有验证组汇总` 可由仓库管理员设置为必需检查；workflow 代码不能替管理员修改分支保护/ruleset，也不能证明该设置已启用。特别是，当前仓库权限未提供可核实的分支保护配置，因此本变更不声称强制了阶段签收。阶段候选 artifact 只证明其 JSON 中列出的具体候选 SHA 和检查结果；它不代表维护者阶段评审、目标环境验收或发布授权。

影响逻辑由 `scripts/verify/ci_impact.py` 实现并由 `scripts/verify/test_ci_impact.py` 覆盖；J52 的 M5 测试集合在 `testkit/cases/m5/J52.json` 注册，并由 `m5-report.py` 强制核对。新增或移动代码时同步更新映射、注册表和回归用例；实际 runner 时间在合并后统计，本矩阵不预估节省比例。
