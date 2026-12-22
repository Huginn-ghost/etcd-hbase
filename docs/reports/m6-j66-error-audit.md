# J66.1 Milvus TSO 与 ID 错误消费审计

## 1. 审计范围

固定源码为 [Milvus v3.0.1](https://github.com/milvus-io/milvus/tree/658cbd16899bb715a17d4d6f727531a376678ca6)。审计器核对 HEAD、tag 和 [J00 文件摘要](../baselines/j00-source-baseline.json)，只分类摘要匹配的文件。语法筛查结果用于定位，业务结论还要顺着实际调用方核对。

**表 1 待验证的错误消费路径**

| 入口 | 关注的行为 |
| --- | --- |
| `timestampOracle.loadTimestamp` 和 `InitTimestamp` | 区分成功缺键、损坏数据与后端读取失败，验证失败后没有发出高水位写入 |
| TSO 工具和全局 ID 分配器 | 分别核对时间转换错误和复用 TSO 的 ID 初始化调用。J00 尚未登记 `internal/allocator/` 的文件摘要 |
| Session ID 初始化与 CAS | 验证读取或 CAS 失败不会触发空状态初始化 |
| DataCoord `GcConfirm` | 区分成功空结果与后端读取失败 |
| `EtcdSource` | 验证首次读取和轮询错误传播，保留最近一次成功取得的配置 |

## 2. 执行与证据

在固定源码检出上运行以下命令。原始报告保存在校验环境的工件目录。

```sh
python3 -B scripts/verify/m6/j66_tso_audit.py \
  --milvus-source ./milvus-v3.0.1 \
  --json-output .artifacts/m6/j66-audit.json \
  --markdown-output .artifacts/m6/j66-audit.md
```

固定版本扫描已完成五个有摘要目标的语法筛查，全局 ID 目标因缺文件摘要保留 `unassessed`，组合扫描返回 `partial`。以下命令验证补丁草案能匹配固定源码，执行后保持检出未修改。

```sh
git -C milvus-v3.0.1 apply --check \
  ../patches/milvus-v3.0.1/0001-tso-do-not-swallow-load-errors.patch
```

## 3. R08 关闭条件

旧版在高水位读取失败后仍可尝试保存新窗口。定向 Go 用例保留写入能力，验证旧版会写入，而按候选契约处理时写入次数为零。J66.2 需要在真实 TSO 和全局 ID 路径复核该断言，并验证故障恢复后的分配值严格高于故障前已分配值。DEC-M6-1 和真实 C26 验收仍待完成。
