#!/usr/bin/env python3
"""Check J59.5 public documentation against the pinned source contracts."""

from __future__ import annotations

import json
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def verify_text(path: str, required: tuple[str, ...], forbidden: tuple[str, ...] = ()) -> list[str]:
    content = (ROOT / path).read_text(encoding="utf-8")
    failures = [f"{path}: missing required text {value!r}" for value in required
                if value not in content]
    failures.extend(f"{path}: obsolete text remains {value!r}" for value in forbidden
                    if value in content)
    return failures


def verify_release_decisions() -> list[str]:
    path = ROOT / "build/release-decisions.json"
    decisions = json.loads(path.read_text(encoding="utf-8"))
    expected = {
        "I07": {
            "state": "waiting_input",
            "license_spdx": None,
            "third_party_notice_reviewed": False,
            "approval_reference": None,
        },
        "I08": {
            "state": "waiting_input",
            "coordinates": None,
            "publication_destination": None,
            "authorization_rules": None,
            "approval_reference": None,
        },
    }
    failures = []
    for decision_id, fields in expected.items():
        actual = decisions.get(decision_id, {})
        mismatches = [field for field, value in fields.items() if actual.get(field) != value]
        if mismatches:
            failures.append(f"build/release-decisions.json: {decision_id} changed fields {mismatches}")
    return failures


def main() -> int:
    checks = {
        "README.md": (
            "docs/build/service-image-release.md",
            "docs/reports/m5-j59-stage-evidence.md",
            "CountOnly",
            "AuthSession",
        ),
        "docs/api-matrix.md": (
            "在 revision 元数据过滤之前",
            "AuthService 对认证启停及用户/角色管理均返回 UNIMPLEMENTED",
            "Raft 指标不可用",
            "physical=true",
            "M0/J06",
        ),
        "docs/config/j06-runtime-configuration.md": (
            "read_cache_enabled` 默认 `false`",
            "公开配置校验拒绝 `true`",
            "m4_lease_api_enabled",
        ),
        "docs/admin/j57-backup-plan-status.md": (
            "CUT_ESTABLISHED",
            "不启动 cut coordinator",
            "不同于来源 cluster ID",
            "源在 `CUT_ESTABLISHED` 后仍受持久维护 fence 约束",
        ),
        "docs/build/j09-public-delivery.md": (
            "M0/J06 协议骨架",
            "不调用 M3 table-group handler",
        ),
        "docs/build/open-source-policy.md": (
            "I07.state=waiting_input",
            "I08.state=waiting_input",
            "authorization_rules",
        ),
        "docs/build/service-image-release.md": (
            "21.0.12.1+1",
            "2.6.6-hadoop3",
            "3.4.3",
            "2.6.8+",
            "不使用 Raft",
            "不等待 HBase HFile 删除",
            "`read_cache_enabled` 默认 `false`",
        ),
        "DEVELOPMENT_PLAN.md": (
            "J59.5 文档检查通过",
            "J50–J58 收据与 J59 gate 保持 pending/missing",
            "上级于 2026-12-11 现场刷新确认 PR #104 OPEN",
            "PR #112 上级于 2026-12-11 现场刷新确认 OPEN、base `main` at `2bbf28606566278aed59e8a84f6b5fdfa7b00706`、head `4d4daa0a6aa3c0d18f48b2ceae21e8a8d33b8e3d`",
            "文档定向检查通过后由托管执行器创建开放 PR",
            "J59.3/J59.4 同一候选报告、J50–J58 收据/manifest 和 J59 gate 可在同一 PR 后续补充并保持 pending/missing",
            "文档定向检查通过后由托管执行器创建开放 PR，PR 编号与最终 head 待登记",
            "check `J59.3 实际发行工件端到端链路` run `48758787894` / job `149893019066`=`FAILURE`",
            "report candidate_sha 与 run log `GITHUB_SHA` 均为 `a3d7e350f5e3b532bb57e0fc5d65e9775205852a`",
            "failure_stage=`table-initialization-command-execution`",
            "failure_detail=`j59-3-fixture:InitializeFixture#await.timeout.tableGroupCreateTable`",
            "artifact `16506619351` 名 `j59-3-e2e-48758787894-1`",
            "GitHub diagnostic ZIP digest 为 `sha256:542ad991a2b645e3809b947090a1da875ccac62e98d95c085d97e3efd3c47d24`",
            "report.json SHA-256 为 `f7ca06891faa2eb0a9b2c335a9da7843bf5ae5d54d176dc8c710ccea6ccc01e0`",
            "provenance.json SHA-256 为 `241241b2fa16507cc0e9ac4ebd7d2f80663c8ddf7142998381ea31feb8bc9b6f`",
            "provenance 内 `artifact_digest=sha256:522618a19010e2990d539ef753714e92f076430bc7e48ba923df765898b2fda0` 指被测 J59.1 输入包，不是诊断 ZIP digest",
            "failure_cause_category=`unknown`",
            "较早查询记录 J09、J59.1a 和多个未具名 M3/M4/M5 checks 为 `IN_PROGRESS`",
            "前序 J59.3 runs `48739626301`、`48743657947`、`48744799699`、`48749380054`、`48751982698` 均为历史失败",
            "未标记 J59 完成或正式 M5 验收",
        ),
        "docs/reports/m5-j59-stage-evidence.md": (
            "90b19c4cb01eaec823935fb24b44bab454e0b172",
            "0950173cd4257ba54b62fef8568281cc2b8cbc3b",
            "df9bcbd17b85fecd5cb6022415367522f77af063",
            "2bbf28606566278aed59e8a84f6b5fdfa7b00706",
            "7ee6bac52d55d62e1d5eb683c6302260790dd68d",
            "01fa3de4f063f058abd3f670f9348686d3373d9d",
            "317da2cdc4ff427b3b8d1f737c9ae10de2eed873",
            "cf4612802046d6c1fad44a7f41dba93a20cb244d",
            "49fec9f22d9d03a7f4c2b203aaa7aace4350343d",
            "4d4daa0a6aa3c0d18f48b2ceae21e8a8d33b8e3d",
            "PR #112 上级本轮现场刷新为 OPEN；base `main` at `2bbf28606566278aed59e8a84f6b5fdfa7b00706`",
            "上级本轮现场刷新确认 `J59.3 实际发行工件端到端链路` 为 `FAILURE`",
            "71b77567220dc652f0656f719f387d72af248153",
            "1787449a7c4b69a4e209082049e433f3863a997a",
            "48743657947",
            "149841818959",
            "f02f084264e12f56eaaa1d4a1b42913698bb154d",
            "16500470582",
            "sha256:cc05fa742bdc446eab386291689718026dd5085aab2a717452b397ef4adbcac7",
            "5e5e0af5a724abe05bdc29198161386d90a8e7326e0d9993d02f1c999fc89e4e",
            "48744799699",
            "149845624114",
            "319fe0395cb296fc585f10b1925ff88bcb19d075",
            "java-timeout",
            "failure_detail=`null`",
            "16500432305",
            "j59-3-e2e-48744799699-1",
            "sha256:f51c64370f0440bfb4512eb5bd49ced623749d18ecdc009360eb0b2bb04cb76d",
            "e3410a7dda667c006782d046dd23b946c9267737ed61f4e8fca58d59fd423807",
            "上级通过 run logs 与下载报告核验 `failed`",
            "J59.3 实际发行工件端到端链路",
            "48751982698",
            "149869751975",
            "GITHUB_SHA=a3d7e350f5e3b532bb57e0fc5d65e9775205852a",
            "artifact ID、名称、GitHub digest、report.json/provenance.json SHA-256 均为 `missing`",
            "48751982698",
            "149869751975",
            "48758787894",
            "149893019066",
            "FAILURE",
            "4d4daa0a6aa3c0d18f48b2ceae21e8a8d33b8e3d",
            "a3d7e350f5e3b532bb57e0fc5d65e9775205852a",
            "InitializeFixture#await.timeout.tableGroupCreateTable",
            "failure_class=`java-timeout`",
            "failure_cause_category=`unknown`",
            "16506619351",
            "j59-3-e2e-48758787894-1",
            "sha256:542ad991a2b645e3809b947090a1da875ccac62e98d95c085d97e3efd3c47d24",
            "f7ca06891faa2eb0a9b2c335a9da7843bf5ae5d54d176dc8c710ccea6ccc01e0",
            "`report.json` SHA-256 `f7ca06891faa2eb0a9b2c335a9da7843bf5ae5d54d176dc8c710ccea6ccc01e0`",
            "`provenance.json` SHA-256 `241241b2fa16507cc0e9ac4ebd7d2f80663c8ddf7142998381ea31feb8bc9b6f`",
            "sha256:522618a19010e2990d539ef753714e92f076430bc7e48ba923df765898b2fda0",
            "PR #112 同 head 的部分 checks 快照（较早查询）",
            "J09=`IN_PROGRESS`、J59.1a=`IN_PROGRESS`",
            "上级本轮报告的失败状态不能作为通过收据",
            "48744799818",
            "queued",
            "PR #112 上一轮 checks 快照（head `cf461…`）",
            "这是旧 head `cf461…` 的状态快照；不能外推为后续 PR head `4d4daa…` 的 check 状态",
            "required-summary-J50.json",
            "required-summary-J58.json",
            "48734691518",
            "149812562574",
            "149819122025",
            "149819808184",
            "48737919942",
            "149822787423",
            "48739626301",
            "149828389693",
            "上级最近一次核验确认该 run 为历史失败",
            "java-no-such-field",
            "candidate_sha=350d6910edb6f387203d9494a3690484bf93d0a9",
            "sha256:6f802b5cabef6171a9e25872211a9d760600d5fb247513979bf6722e553c76c0",
            "2a4b42ee54e4dded5653f0fbe6da40e4dc7ff02adb9aaf789701332e5d09ddb0",
            "241241b2fa16507cc0e9ac4ebd7d2f80663c8ddf7142998381ea31feb8bc9b6f",
            "J50/J52/J54/J55=`failure`",
            "J51/J53.2/J53.4/J56/J56.2/J56.3/J59.4=`success`",
            "J57/J58 未列于上级这次提供的门禁输入状态",
            "PR #104 head `7ee6bac52d55d62e1d5eb683c6302260790dd68d`；check `CI 文档差异校验`",
            "上级此前核验状态为 `passed`",
            "未提供 run/job ID 或报告/制品摘要",
            "check `J09` job `149845845288`=`pending`",
            "`J59.1a` run `48744799712` / job `149845764312`=`pending`",
            "CI 文档 job `149845844765`=`passed`",
            "16498111474",
            "后续核验 runs `48739626301`、`48743657947`、`48744799699`、`48749380054`、`48751982698` 和最近一次已核验 run `48758787894` 均失败",
            "sha256:4872448c307855b1966d34d414040e6d1894fcdc9e45c7223b19bd10d9389a0f",
            "missing/invalid",
            "上级本轮刷新确认 PR head `4d4daa0a6aa3c0d18f48b2ceae21e8a8d33b8e3d`",
            "| J59.5 文档定向检查 |",
            "`passed`：本次验证时的候选基线为 `8a49702db484763a8823630e0d78bf22add152da`，并包含尚未提交的文档修正",
            "文档定向检查通过后由托管执行器创建开放 PR",
            "J59.3/J59.4 同一集成候选报告、J50–J58 必需收据与 manifest、J59 gate 可在同一 PR 后续补充",
            "文档定向检查通过后由托管执行器创建开放 PR",
            "PR 编号与 refs 待托管发布后登记",
            "最终 PR head 待托管执行器回填",
            "上级本轮现场刷新",
            "M5 正式验收未执行、未批准",
            "build/release-decisions.json` — `e2a0b6ed6666b8d3f990bf4eb577595b74e4cbeb2c53d36faa923f13f4688d40",
        ),
    }

    failures = []
    for path, required in checks.items():
        failures.extend(verify_text(path, required))

    failures.extend(verify_text(
        "docs/api-matrix.md",
        ("Maintenance/Defragment", "v3lockpb.Lock/Lock", "明确不支持"),
        ("当前 M0：UNIMPLEMENTED；后续按协议交付真实结果与错误。",),
    ))
    failures.extend(verify_text(
        "docs/reports/m5-j59-stage-evidence.md",
        (
            "`missing`",
            "`not run`",
            "未提供 report/artifact digest",
            "更新日期：2026-12-12",
            "PR/check/artifact 状态采用上级于 2026-12-11 现场刷新快照",
            "文档定向检查通过后由托管执行器创建开放 PR",
            "PR 编号与 refs 待托管发布后登记",
        ),
        (
            "执行前待更新",
            "SHA-256 = `待补`",
            "run `48749380054` / job `149861002792`=`in_progress`",
            "尚无最终 report、artifact digest 或报告文件",
            "当前运行中，不记为通过、失败或阶段收据",
        ),
    ))
    failures.extend(verify_text(
        "DEVELOPMENT_PLAN.md",
        ("文档定向检查通过后由托管执行器创建开放 PR", "J59.3/J59.4 同一候选报告、J50–J58 收据/manifest 和 J59 gate 可在同一 PR 后续补充并保持 pending/missing"),
    ))
    failures.extend(verify_release_decisions())

    if failures:
        print("J59.5 documentation checks failed:", file=sys.stderr)
        for failure in failures:
            print(f"- {failure}", file=sys.stderr)
        return 1

    print("J59.5 documentation checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
