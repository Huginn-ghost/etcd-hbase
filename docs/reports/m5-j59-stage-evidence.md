# J59 / M5 阶段证据

[J59.5 文档候选（PR #138）](https://github.com/Reidddddd/etcd-hbase/pull/138/files)基于 `main` 的 `7c81a26ab915d73a019ec9f8272aa8c20925303c`，包含[发行包端到端验证 #112](https://github.com/Reidddddd/etcd-hbase/pull/112)和[组合 runner #104](https://github.com/Reidddddd/etcd-hbase/pull/104)的合入结果。PR 的提交列表记录本次评审的实际 head。M5 阶段验收仍待同候选证据。

## 1. 兼容与发行边界

- [API 矩阵](../api-matrix.md)记录 CountOnly、认证桥接、非 Raft 状态和 Compact 的行为差异。
- [服务兼容矩阵](../build/service-image-release.md)记录锁定依赖、目标 HBase 组合的验收边界以及备份恢复限制。
- [公开发行策略](../build/open-source-policy.md)列出许可与发布所需的决策。I07/I08 仍为 `waiting_input`。

## 2. 可核对的基线证据

**表 1 J59 基线检查及验证范围**

| 检查 | 实际候选 | 验证范围 |
| --- | --- | --- |
| [J59.3 基线端到端](https://github.com/Reidddddd/etcd-hbase/actions/runs/50952020428) | `7c81a26ab915d73a019ec9f8272aa8c20925303c` | 报告通过。实际启动的发行工件来自 `86407d9e885f1ac9ba80bcba2fe61f88c5a9a05e`。候选和工件的身份分别由 `report.json` 和 `provenance.json` 记录。 |
| [#104 合入前的组合 CI](https://github.com/Reidddddd/etcd-hbase/actions/runs/50847955102/attempts/2) | 合成提交 `e2171bcd9485ec6e4592c6c67a4fb616afb8a7b6` | J59.4 专项检查和 CI 汇总通过。J59 阶段门禁仍要求与最终候选匹配的提交、树和收据。 |

## 3. 验收入口

用以下命令检查文档断言、相对链接及发行决策边界。

```bash
python3 -B scripts/verify/test_m5_j59_docs.py
```

在同一个干净候选上运行某个组合 profile，生成对应任务收据。J51 profile 分别执行公共授权门禁和双 JVM 缓存轮换检查。

```bash
scripts/verify/m5.sh --scope public --profile-task J51 \
  --artifact-root .artifacts/m5/j51-profile-<run-id>
```

J50–J58 的任务收据可以并行生成。同一个候选及 workflow attempt 的九份收据和 J59.3 工件对均齐备后，组合门禁校验提交、树、必需场景和证据摘要。需要重试已下载工件的门禁时重跑完整 workflow，以便所有工件来自同一 attempt。

在待验收提交的干净检出中，将同候选的 J59.3 `report.json` 和 `provenance.json` 放入独立输入目录。另一个目录提供从 `required-summary-J50.json` 到 `required-summary-J58.json` 的九份收据。将环境变量指向各自的输入目录，再执行以下命令。

```bash
scripts/verify/m5.sh --scope public --task J59 \
  --predecessor-summary-root "${M5_PREDECESSOR_ROOT}" \
  --j59-evidence-root "${J59_EVIDENCE_ROOT}" \
  --artifact-root .artifacts/m5/j59-verification
```

使用新的工件目录。runner 核对 `source_commit`、`source_tree`、报告摘要、run ID 和非零测试数，并在输出中保存 `predecessor-summary-manifest.json`。实际发行镜像和端到端重建镜像的验证范围见[发行工件端到端验证](../verification/j59-3-package-e2e.md)。完整 M5 验收使用同一候选的 `scripts/verify/m5.sh --scope public --all`，以组合报告中的必需任务、profile 和阶段条件为准。

## 4. 阶段状态

#138 提供文档与定向检查。基线检查和文档定向检查各自只覆盖对应范围。临时 Kubernetes 生命周期检查需独立可达的临时集群、待验收镜像和完整 Helm 配置。J56 本地运行包和进程生命周期收据保留其实际范围。缺少 J56.4 同候选收据时，组合报告门禁继续拒绝 M5 验收。
