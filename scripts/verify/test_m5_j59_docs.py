#!/usr/bin/env python3
"""Check J59.5 public documentation against the pinned source contracts."""

from __future__ import annotations

import json
import re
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
            "[J59/M5 阶段证据矩阵](docs/reports/m5-j59-stage-evidence.md)",
            "M5 阶段验收仍待执行",
        ),
        "docs/reports/m5-j59-stage-evidence.md": (
            "实际候选",
            "兼容与发行边界",
            "I07/I08 仍为 `waiting_input`",
            "python3 -B scripts/verify/test_m5_j59_docs.py",
            "scripts/verify/m5.sh --scope public --task J59",
            "--predecessor-summary-root",
            "--j59-evidence-root",
            "--artifact-root",
            "`report.json` 和 `provenance.json`",
            "required-summary-J50.json",
            "required-summary-J58.json",
            "predecessor-summary-manifest.json",
            "source_commit",
            "source_tree",
            "非零测试数",
            "M5 阶段验收仍待执行",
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
    evidence_path = "docs/reports/m5-j59-stage-evidence.md"
    evidence_doc = ROOT / evidence_path
    for path in (evidence_path, "DEVELOPMENT_PLAN.md"):
        failures.extend(verify_text(path, (), ("上级本轮", "托管执行器", "待执行器回填")))
    for target in re.findall(r"\]\((\.\.?/[^)#]+)(?:#[^)]*)?\)", evidence_doc.read_text(encoding="utf-8")):
        if not (evidence_doc.parent / target).is_file():
            failures.append(f"{evidence_path}: broken relative link {target!r}")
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
