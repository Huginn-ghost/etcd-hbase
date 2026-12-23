#!/usr/bin/env python3
"""Audit Milvus TSO and first-start backend error handling."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any


EXPECTED_COMMIT = "658cbd16899bb715a17d4d6f727531a376678ca6"
EXPECTED_TAG = "v3.0.1"
REPORT_SCHEMA = "m6-j66-tso-error-audit/v1"
DEFAULT_BASELINE = Path(__file__).resolve().parents[3] / "docs" / "baselines" / "j00-source-baseline.json"
BASELINE_TARGETS = (
    "internal/tso/tso.go",
    "internal/util/tsoutil/tso.go",
    "internal/util/sessionutil/session_util.go",
    "internal/metastore/kv/datacoord/kv_catalog.go",
    "pkg/config/etcd_source.go",
)


@dataclass(frozen=True)
class AuditTarget:
    target_id: str
    label: str
    paths: tuple[str, ...]
    function_pattern: str
    disposition: str


TARGETS = (
    AuditTarget(
        "tso_timestamp",
        "TSO loadTimestamp / InitTimestamp",
        ("internal/tso/tso.go",),
        r"^(?:loadTimestamp|InitTimestamp)$",
        "Propagate every persisted-window load error except merr.ErrIoKeyNotFound.",
    ),
    AuditTarget(
        "tsoutil",
        "TSO timestamp utility",
        ("internal/util/tsoutil/tso.go",),
        r"(?:Timestamp|TSO|Time)",
        "Keep utility conversion errors explicit; investigate any backend error suppression.",
    ),
    AuditTarget(
        "global_id_allocator",
        "Global ID allocator initial Load / Save",
        ("internal/allocator/",),
        r"(?:Init|Load|Save|Alloc|ID|Id)",
        "Propagate backend Load / Save errors; only explicit key-not-found may initialize empty state.",
    ),
    AuditTarget(
        "session_registration",
        "M/session/id initialization and CAS",
        ("internal/util/sessionutil/session_util.go",),
        r"(?:Init|Register|Session|ID|Id|CAS)",
        "Propagate session read and CAS errors; do not treat backend failures as absent state.",
    ),
    AuditTarget(
        "datacoord_gc_confirm",
        "DataCoord catalog GcConfirm first-read / empty-state handling",
        ("internal/metastore/kv/datacoord/kv_catalog.go",),
        r"(?:GcConfirm|GC|Gc|Load)",
        "Distinguish a missing GcConfirm record from backend read failures.",
    ),
    AuditTarget(
        "etcd_config_source",
        "etcd config source initial read and polling failures",
        ("pkg/config/etcd_source.go",),
        r"(?:Load|Watch|Start|Loop|Update|Reload|Get)",
        "Surface initial-read and polling failures; never replace failed reads with empty config.",
    ),
)


class AuditError(ValueError):
    """Raised when source identity or required audit input cannot be verified."""


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source_file:
        for chunk in iter(lambda: source_file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_baseline(path: Path) -> dict[str, Any]:
    try:
        baseline = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise AuditError(f"unable to read J00 baseline: {error}") from error

    source = baseline.get("sources", {}).get("milvus", {})
    if source.get("commit") != EXPECTED_COMMIT or source.get("tag") != EXPECTED_TAG:
        raise AuditError("J00 baseline does not describe the fixed Milvus tag and commit")
    if not isinstance(source.get("files"), dict):
        raise AuditError("J00 baseline Milvus file digest map is missing")
    return baseline


def _git_commit(source: Path, revision: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(source), "rev-parse", "--verify", f"{revision}^{{commit}}"],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        return ""
    return result.stdout.strip()


def _source_paths(source: Path, target: AuditTarget) -> list[str]:
    if target.paths == ("internal/allocator/",):
        directory = source / "internal" / "allocator"
        if not directory.is_dir():
            return []
        return sorted(path.relative_to(source).as_posix() for path in directory.rglob("*.go") if path.is_file())
    return list(target.paths)


def _mask_go_non_code(source_text: str) -> str:
    characters = list(source_text)
    mode = "code"
    index = 0
    while index < len(source_text):
        character = source_text[index]
        next_character = source_text[index + 1] if index + 1 < len(source_text) else ""
        if mode == "line_comment":
            if character == "\n":
                mode = "code"
            else:
                characters[index] = " "
        elif mode == "block_comment":
            if character != "\n":
                characters[index] = " "
            if character == "*" and next_character == "/":
                characters[index + 1] = " "
                index += 1
                mode = "code"
        elif mode == "raw_string":
            if character == "`":
                characters[index] = " "
                mode = "code"
            elif character != "\n":
                characters[index] = " "
        elif mode in {"string", "rune"}:
            characters[index] = " "
            if character == "\\":
                index += 1
                if index < len(source_text) and source_text[index] != "\n":
                    characters[index] = " "
            elif (mode == "string" and character == '"') or (mode == "rune" and character == "'"):
                mode = "code"
        elif character == "/" and next_character == "/":
            characters[index] = characters[index + 1] = " "
            index += 1
            mode = "line_comment"
        elif character == "/" and next_character == "*":
            characters[index] = characters[index + 1] = " "
            index += 1
            mode = "block_comment"
        elif character == '"':
            characters[index] = " "
            mode = "string"
        elif character == "'":
            characters[index] = " "
            mode = "rune"
        elif character == "`":
            characters[index] = " "
            mode = "raw_string"
        index += 1
    return "".join(characters)


def _function_blocks(source_text: str) -> list[tuple[str, str]]:
    declaration = re.compile(r"^\s*func\s+(?:\([^\n)]*\)\s*)?([A-Za-z_][A-Za-z_0-9]*)\s*\(", re.MULTILINE)
    code_text = _mask_go_non_code(source_text)
    functions: list[tuple[str, str]] = []
    for match in declaration.finditer(code_text):
        opening = code_text.find("{", match.end())
        if opening < 0:
            continue
        closing = _matching_brace(code_text, opening)
        if closing < 0:
            continue
        functions.append((match.group(1), source_text[match.start() : closing + 1]))
    return functions


def _matching_brace(source_text: str, opening: int) -> int:
    depth = 0
    for index in range(opening, len(source_text)):
        character = source_text[index]
        if character == "{":
            depth += 1
        elif character == "}":
            depth -= 1
            if depth == 0:
                return index
    return -1


def _error_blocks(function_text: str) -> list[tuple[str, str]]:
    condition = re.compile(r"\bif\s+([A-Za-z_][A-Za-z_0-9]*)\s*!=\s*nil\s*\{")
    code_text = _mask_go_non_code(function_text)
    blocks = []
    for match in condition.finditer(code_text):
        opening = code_text.find("{", match.start())
        closing = _matching_brace(code_text, opening)
        if closing >= 0:
            blocks.append((match.group(1), code_text[opening + 1 : closing]))
    return blocks


def analyze_error_handling(function_text: str) -> dict[str, bool]:
    """Classify explicit not-found handling and swallowed errors in Go error branches."""
    error_blocks = _error_blocks(function_text)
    distinguishes_missing = any(
        re.search(r"errors\.Is\s*\(\s*\w+\s*,\s*(?:merr\.)?ErrIoKeyNotFound\s*\)", block)
        and re.search(r"\breturn\b[^\n;]*\b(?:err|error)\b", block)
        for _, block in error_blocks
    )
    swallows_backend_error = any(
        not (
            re.search(r"errors\.Is\s*\(\s*\w+\s*,\s*(?:merr\.)?ErrIoKeyNotFound\s*\)", block)
            and re.search(r"\breturn\b[^\n;]*\b(?:err|error)\b", block)
        )
        and bool(
            re.search(r"\breturn\s+nil\b", block)
            or re.search(r"\breturn\b[^\n;]*,\s*nil\s*(?:\n|$)", block)
            or re.search(r"\bcontinue\b", block)
            or re.search(r"\bbreak\b", block)
            or re.search(rf"\b{re.escape(error_name)}\s*=\s*nil\b", block)
            or (re.search(r"\b(?:Warn|Error|Info|Debug)\s*\(", block) and not re.search(r"\breturn\b", block))
        )
        for error_name, block in error_blocks
    )
    return {
        "distinguishes_key_not_found_from_io_error": distinguishes_missing,
        "swallows_backend_error": swallows_backend_error,
    }


def _unassessed_findings() -> list[dict[str, Any]]:
    return [
        {
            "target_id": target.target_id,
            "source_point": target.label,
            "source_files": list(target.paths),
            "code_points_found": [],
            "assessment": "not_run",
            "distinguishes_key_not_found_from_io_error": False,
            "swallows_backend_error": False,
            "risk_level": "unassessed",
            "proposed_disposition": f"Unassessed until source scan. Planned disposition: {target.disposition}",
        }
        for target in TARGETS
    ]


def _verified_sources(
    source: Path, paths: list[str], file_digests: dict[str, str],
) -> tuple[dict[str, str], list[str]]:
    verified = {}
    digest_gaps = []
    for relative_path in paths:
        expected_digest = file_digests.get(relative_path)
        if expected_digest is None:
            digest_gaps.append(relative_path)
            continue
        source_file = source / relative_path
        if source_file.is_symlink() or not source_file.is_file():
            raise AuditError(f"required audit source is missing or invalid: {relative_path}")
        try:
            contents = source_file.read_bytes()
            if hashlib.sha256(contents).hexdigest() != expected_digest:
                raise AuditError(f"source digest mismatch: {relative_path}")
            verified[relative_path] = contents.decode("utf-8")
        except (OSError, UnicodeError) as error:
            raise AuditError(f"unable to read audit source: {relative_path}") from error
    return verified, digest_gaps


def _classify_functions(
    sources: dict[str, str], pattern: str,
) -> list[tuple[str, dict[str, bool]]]:
    selector = re.compile(pattern, re.IGNORECASE)
    return [
        (function_name, analyze_error_handling(function_text))
        for source_text in sources.values()
        for function_name, function_text in _function_blocks(source_text)
        if selector.search(function_name)
    ]


def _summarize_classification(
    target: AuditTarget, classifications: list[tuple[str, dict[str, bool]]], digest_gaps: list[str],
) -> dict[str, Any]:
    distinguishes = any(item["distinguishes_key_not_found_from_io_error"] for _, item in classifications)
    swallows = any(item["swallows_backend_error"] for _, item in classifications)
    if digest_gaps:
        assessment = "partial_unbaselined_sources"
        risk_level = "unassessed"
        disposition = "Add approved J00 digests to assess the remaining source files."
    elif not classifications:
        assessment = "no_matching_code_point"
        risk_level = "unassessed"
        disposition = "Review the source selectors against this fixed checkout; no requested function matched."
    else:
        assessment = "audited"
        risk_level = "high" if swallows else "low" if distinguishes else "medium"
        disposition = target.disposition
    return {
        "code_points_found": [name for name, _ in classifications],
        "assessment": assessment,
        "distinguishes_key_not_found_from_io_error": distinguishes,
        "swallows_backend_error": swallows,
        "risk_level": risk_level,
        "proposed_disposition": disposition,
    }


def _audit_target(source: Path, target: AuditTarget, file_digests: dict[str, str]) -> dict[str, Any]:
    paths = _source_paths(source, target)
    verified, digest_gaps = _verified_sources(source, paths, file_digests)
    classifications = _classify_functions(verified, target.function_pattern)
    return {
        "target_id": target.target_id,
        "source_point": target.label,
        "source_files": paths,
        "digest_unavailable_for": digest_gaps,
        **_summarize_classification(target, classifications, digest_gaps),
    }


def audit_source(source_path: Path, baseline_path: Path) -> dict[str, Any]:
    baseline = load_baseline(baseline_path)
    source = source_path.resolve()
    if not source.is_dir():
        raise AuditError("Milvus source path is not a directory")

    head = _git_commit(source, "HEAD")
    tag_commit = _git_commit(source, f"refs/tags/{EXPECTED_TAG}")
    if head != EXPECTED_COMMIT:
        raise AuditError(f"Milvus HEAD mismatch: expected {EXPECTED_COMMIT}, got {head or 'unavailable'}")
    if tag_commit != EXPECTED_COMMIT:
        raise AuditError(f"Milvus tag {EXPECTED_TAG} mismatch: expected {EXPECTED_COMMIT}, got {tag_commit or 'unavailable'}")

    file_digests = baseline["sources"]["milvus"]["files"]
    for relative_path in BASELINE_TARGETS:
        if relative_path not in file_digests:
            raise AuditError(f"J00 baseline digest missing for required source: {relative_path}")

    findings = [_audit_target(source, target, file_digests) for target in TARGETS]
    partial = any(item["assessment"] != "audited" for item in findings)
    return {
        "schema": REPORT_SCHEMA,
        "task": "J66.1",
        "milvus": {"repository": "milvus-io/milvus", "tag": EXPECTED_TAG, "commit": EXPECTED_COMMIT},
        "baseline": {
            "path": "docs/baselines/j00-source-baseline.json",
            "sha256": sha256_file(baseline_path),
        },
        "source_audit": {
            "status": "partial" if partial else "complete",
            "head_commit": head,
            "tag_commit": tag_commit,
            "files_checked": sorted({path for item in findings for path in item["source_files"] if path in file_digests}),
        },
        "findings": findings,
        "r08_disposition": {"decision": "DEC-M6-1", "approved": False, "r08_closed": False},
    }


def build_report(source_path: Path | None, baseline_path: Path) -> dict[str, Any]:
    baseline = load_baseline(baseline_path)
    if source_path is not None:
        try:
            return audit_source(source_path, baseline_path)
        except AuditError as error:
            return {
                "schema": REPORT_SCHEMA,
                "task": "J66.1",
                "milvus": {"repository": "milvus-io/milvus", "tag": EXPECTED_TAG, "commit": EXPECTED_COMMIT},
                "baseline": {
                    "path": "docs/baselines/j00-source-baseline.json",
                    "sha256": sha256_file(baseline_path),
                },
                "source_audit": {
                    "status": "blocked",
                    "reason": str(error),
                    "head_commit": None,
                    "tag_commit": None,
                    "files_checked": [],
                },
                "findings": _unassessed_findings(),
                "r08_disposition": {"decision": "DEC-M6-1", "approved": False, "r08_closed": False},
            }
    return {
        "schema": REPORT_SCHEMA,
        "task": "J66.1",
        "milvus": {"repository": "milvus-io/milvus", "tag": EXPECTED_TAG, "commit": EXPECTED_COMMIT},
        "baseline": {
            "path": "docs/baselines/j00-source-baseline.json",
            "sha256": sha256_file(baseline_path),
        },
        "source_audit": {
            "status": "not_run",
            "reason": "Fixed Milvus source checkout was not available in the current worktree or checked local cache paths.",
            "head_commit": None,
            "tag_commit": None,
            "files_checked": [],
            "baseline_digest_gaps": ["internal/allocator/ has no file digests in the J00 baseline."],
        },
        "findings": _unassessed_findings(),
        "r08_disposition": {"decision": "DEC-M6-1", "approved": False, "r08_closed": False},
    }


def render_markdown(report: dict[str, Any]) -> str:
    status = report["source_audit"]["status"]
    rows = [
        "| 审计点 | 源文件 | 扫描状态 | distinguishes_key_not_found_from_io_error | swallows_backend_error | risk_level | proposed_disposition |",
        "|---|---|---|---:|---:|---|---|",
    ]
    for finding in report["findings"]:
        rows.append(
            "| {source_point} | `{source_files}` | {assessment} | {distinguishes} | {swallows} | {risk} | {disposition} |".format(
                source_point=finding["source_point"],
                source_files="`, `".join(finding["source_files"]),
                assessment=finding["assessment"],
                distinguishes=str(finding["distinguishes_key_not_found_from_io_error"]).lower(),
                swallows=str(finding["swallows_backend_error"]).lower(),
                risk=finding["risk_level"],
                disposition=finding["proposed_disposition"].replace("|", "\\|"),
            )
        )
    return "\n".join(
        [
            "# J66.1 Milvus TSO / ID 错误消费审计",
            "",
            f"- 固定源码：`milvus-io/milvus` `{EXPECTED_TAG}` / `{EXPECTED_COMMIT}`。",
            f"- 审计状态：`{status}`。",
            f"- J00 基线摘要：`{report['baseline']['sha256']}`。",
            "- `internal/allocator/` 在 J00 文件摘要表中没有条目；审计器会显示摘要覆盖缺口，不将该扫描当作已认证结果。",
            "- DEC-M6-1 尚未批准；本报告不宣称 R08 已关闭。",
            "",
            "**表 1 固定源码的审计结果**",
            "",
            *rows,
            "",
            "源码 checkout 不存在或无法通过固定版本与摘要校验时，结果必须保持 `not_run` / `partial`，不得推断源码结论。",
            "",
        ]
    )


def _write_output(path: Path | None, content: str) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--milvus-source", type=Path, help="fixed Milvus v3.0.1 source checkout")
    parser.add_argument("--baseline", type=Path, default=DEFAULT_BASELINE)
    parser.add_argument("--json-output", type=Path, help="write structured JSON report")
    parser.add_argument("--markdown-output", type=Path, help="write Markdown audit matrix")
    arguments = parser.parse_args(argv)
    try:
        report = build_report(arguments.milvus_source, arguments.baseline)
    except AuditError as error:
        parser.error(str(error))

    json_text = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    markdown_text = render_markdown(report)
    _write_output(arguments.json_output, json_text)
    _write_output(arguments.markdown_output, markdown_text)
    if arguments.json_output is None and arguments.markdown_output is None:
        sys.stdout.write(json_text)
    if report["source_audit"]["status"] != "complete":
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
