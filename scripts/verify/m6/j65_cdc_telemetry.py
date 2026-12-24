"""Verify the J65 CDC metadata and Telemetry etcd request contracts."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.verify.m6.audit_client import empty_range_audit
from scripts.verify.m6.common import (
    M6VerificationError,
    parse_json_safely,
    read_bytes_safely,
    read_json_safely,
    require_non_sensitive,
    sha256_bytes,
    write_json_atomic,
)
from scripts.verify.m6.orchestrator import SubprocessCommandRunner
from scripts.verify.m6.schema import validate_environment_manifest, validate_evidence

DEFAULT_CASE = ROOT / "testkit/cases/m6/J65.json"
DEFAULT_MANIFEST = ROOT / "config/examples/m6/smoke-manifest.example.json"
DRIVER_DIRECTORY = ROOT / "testkit/m6/j65"
CDC_SCOPE_BY_MODE = {
    "offline-unit": "offline-preflight",
    "live-protocol": "single-cluster-etcd-protocol-driver",
}
_ENVIRONMENT_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}$")
_DRIVER_SCENARIOS = frozenset({"J65-cdc-conditional-delete", "J65-telemetry-global-prefix"})
_EVIDENCE_NOT_COVERED = (
    "dual-cluster CDC data replication",
    "HBase backend read fault injection",
    "Milvus replicate_meta CDC consumer execution",
    "Milvus CDC controller execution",
    "Milvus Telemetry manager loadCache consumer logging and retained-cache behavior",
    "target-environment acceptance",
)


def _validate_case(case: Any) -> dict[str, Any]:
    required_fields = {
        "schema", "task", "scenario_ids", "cdc_protocol", "telemetry_checks", "not_covered",
    }
    if not isinstance(case, dict) or set(case) != required_fields:
        raise M6VerificationError("J65 case manifest has an invalid shape")
    if case["schema"] != "m6-testkit-case/v1" or case["task"] != "J65":
        raise M6VerificationError("J65 case manifest identity is invalid")
    if case["scenario_ids"] != sorted(_DRIVER_SCENARIOS):
        raise M6VerificationError("J65 required scenarios are incomplete or reordered")
    if case["cdc_protocol"] != [
        "prefix-list-key-ascending", "watch-from-list-revision-plus-one-with-prefix-and-prevkv",
        "modrevision-conditional-delete", "stale-delete-preserves-newer-task",
        "duplicate-delete-has-no-delete-event",
    ]:
        raise M6VerificationError("J65 CDC protocol sequence is incomplete")
    if case["telemetry_checks"] != [
        "global-prefix-read-put-overwrite-delete", "root-path-isolation",
        "unprefixed-global-key", "special-bytes-00-ff", "no-lease-on-telemetry-fixture-keys",
        "server-read-error-propagation",
    ]:
        raise M6VerificationError("J65 Telemetry protocol checks are incomplete")
    not_covered = case["not_covered"]
    if not isinstance(not_covered, list) or not all(
        isinstance(item, str) and item.strip() for item in not_covered
    ):
        raise M6VerificationError("J65 not_covered must name explicit boundaries")
    if set(_EVIDENCE_NOT_COVERED) - set(not_covered):
        raise M6VerificationError("J65 not_covered omits a required coverage boundary")
    return case


def validate_j65_evidence(
    evidence: Any,
    *,
    manifest: dict[str, Any] | None = None,
    manifest_sha256: str | None = None,
    required_scenarios: tuple[str, ...] = tuple(sorted(_DRIVER_SCENARIOS)),
) -> dict[str, Any]:
    if not isinstance(evidence, dict):
        raise M6VerificationError("J65 evidence must declare its CDC execution scope")
    expected_scope = CDC_SCOPE_BY_MODE.get(evidence.get("execution_mode"))
    if expected_scope is None or evidence.get("cdc_execution_scope") != expected_scope:
        raise M6VerificationError("J65 CDC execution scope does not match its execution mode")
    not_covered = evidence.get("not_covered")
    if not isinstance(not_covered, list) or not all(
        isinstance(item, str) and item.strip() for item in not_covered
    ) or set(_EVIDENCE_NOT_COVERED) - set(not_covered):
        raise M6VerificationError("J65 evidence omits a required coverage boundary")
    base_evidence = dict(evidence)
    del base_evidence["cdc_execution_scope"]
    checked = validate_evidence(
        base_evidence, manifest=manifest, manifest_sha256=manifest_sha256, required_scenarios=required_scenarios,
    )
    scenario_statuses = {item["status"] for item in checked["scenarios"]}
    if not scenario_statuses <= {"passed", "failed"}:
        raise M6VerificationError("J65 evidence may not hide a required scenario as uncovered")
    expected_status = "failed" if "failed" in scenario_statuses else "passed"
    if checked["cleanup"]["containers_removed"] is False:
        expected_status = "failed"
    if checked["status"] != expected_status:
        raise M6VerificationError("J65 evidence status does not match scenarios and cleanup")
    result = dict(checked)
    result["cdc_execution_scope"] = expected_scope
    return result


def _git_identity(runner: SubprocessCommandRunner) -> tuple[str, bool]:
    commit_result = runner.run(["git", "-C", str(ROOT), "rev-parse", "HEAD"], timeout=10)
    status_result = runner.run(["git", "-C", str(ROOT), "status", "--porcelain"], timeout=10)
    if commit_result.returncode != 0 or status_result.returncode != 0:
        raise M6VerificationError("repository identity could not be read")
    try:
        commit = commit_result.stdout.decode("ascii").strip()
        status = status_result.stdout.decode("utf-8").strip()
    except UnicodeDecodeError as error:
        raise M6VerificationError("repository identity output is invalid") from error
    if re.fullmatch(r"[0-9a-f]{40}", commit) is None:
        raise M6VerificationError("repository commit is not a full SHA")
    return commit, not status


def _load_inputs(arguments: argparse.Namespace) -> tuple[dict[str, Any], bytes, dict[str, Any]]:
    case = _validate_case(read_json_safely(arguments.case_file))
    manifest_path = arguments.manifest or DEFAULT_MANIFEST
    manifest_bytes = read_bytes_safely(manifest_path)
    manifest = parse_json_safely(manifest_bytes)
    validate_environment_manifest(manifest)
    if arguments.apply and manifest.get("scope") != "public-temporary-l3":
        raise M6VerificationError("J65 public L3 requires a public-temporary-l3 manifest")
    if arguments.apply and manifest.get("worktree_clean") is not True:
        raise M6VerificationError("J65 live evidence requires a clean source worktree")
    return case, manifest_bytes, manifest


def _valid_environment_name(name: str | None, label: str, *, required: bool = False) -> str | None:
    if name is None and not required:
        return None
    if not isinstance(name, str) or _ENVIRONMENT_NAME.fullmatch(name) is None:
        raise M6VerificationError(f"{label} must name an environment variable")
    if required and not os.environ.get(name):
        raise M6VerificationError(f"{label} environment variable is missing")
    return name


def _validate_live_arguments(arguments: argparse.Namespace, manifest: dict[str, Any]) -> list[str]:
    if not arguments.evidence_dir:
        raise M6VerificationError("J65 live mode requires --evidence-dir")
    if not 60 <= arguments.timeout_seconds <= 3600:
        raise M6VerificationError("timeout-seconds must be within 60..3600")
    endpoint_env = _valid_environment_name(arguments.endpoint_env, "--endpoint-env", required=True)
    username_env = _valid_environment_name(arguments.username_env, "--username-env")
    password_env = _valid_environment_name(arguments.password_env, "--password-env")
    ca_env = _valid_environment_name(arguments.ca_env, "--ca-env")
    cert_env = _valid_environment_name(arguments.cert_env, "--cert-env")
    key_env = _valid_environment_name(arguments.key_env, "--key-env")
    if bool(username_env) != bool(password_env):
        raise M6VerificationError("username and password environment variables must be paired")
    if bool(cert_env) != bool(key_env):
        raise M6VerificationError("client certificate and key environment variables must be paired")
    if manifest["etcd_hbase"]["tls_enabled"] and not ca_env:
        raise M6VerificationError("TLS manifests require --ca-env")
    if not arguments.cdc_prefix or arguments.cdc_prefix.startswith("-"):
        raise M6VerificationError("--cdc-prefix must be an explicit metadata prefix")
    environment_names = [endpoint_env]
    environment_names.extend(name for name in (username_env, password_env, ca_env, cert_env, key_env) if name)
    for name in environment_names:
        if not os.environ.get(name):
            raise M6VerificationError(f"required environment variable for {name} is missing")
    return [
        "go", "-C", str(DRIVER_DIRECTORY), "run", ".",
        "--endpoint-env", endpoint_env,
        "--cluster-id", manifest["etcd_hbase"]["cluster_id"],
        "--root-path", arguments.root_path,
        "--cdc-prefix", arguments.cdc_prefix,
        "--timeout-seconds", str(arguments.timeout_seconds),
        *( ["--username-env", username_env] if username_env else [] ),
        *( ["--password-env", password_env] if password_env else [] ),
        *( ["--ca-env", ca_env] if ca_env else [] ),
        *( ["--cert-env", cert_env] if cert_env else [] ),
        *( ["--key-env", key_env] if key_env else [] ),
    ]


def _parse_driver_result(result: Any, case: dict[str, Any]) -> dict[str, Any]:
    fields = {"status", "scenarios", "r10_range_audit", "cleanup"}
    if not isinstance(result, dict) or set(result) != fields:
        raise M6VerificationError("J65 Go driver returned an invalid result")
    scenarios = result["scenarios"]
    if not isinstance(scenarios, list):
        raise M6VerificationError("J65 Go driver scenarios are invalid")
    for scenario in scenarios:
        if not isinstance(scenario, dict):
            raise M6VerificationError("J65 Go driver scenario is invalid")
        if set(scenario) != {"id", "status", "duration_ms", "notes"}:
            raise M6VerificationError("J65 Go driver scenario has an invalid shape")
        if scenario["status"] not in {"passed", "failed"} or type(scenario["duration_ms"]) is not int:
            raise M6VerificationError("J65 Go driver scenario status is invalid")
    if result["status"] not in {"passed", "failed"}:
        raise M6VerificationError("J65 Go driver status is invalid")
    if not isinstance(result["r10_range_audit"], dict):
        raise M6VerificationError("J65 Go driver omitted its Range audit")
    if not isinstance(result["cleanup"], dict) or set(result["cleanup"]) != {"temporary_keys_removed"} or type(
        result["cleanup"]["temporary_keys_removed"]
    ) is not bool:
        raise M6VerificationError("J65 Go driver cleanup result is invalid")
    scenario_ids = {item["id"] for item in scenarios}
    if len(scenario_ids) != len(scenarios):
        raise M6VerificationError("J65 Go driver repeated a scenario")
    if scenario_ids - set(case["scenario_ids"]) - {"J65-cleanup"}:
        raise M6VerificationError("J65 Go driver returned an unknown scenario")
    if not set(case["scenario_ids"]) <= scenario_ids:
        raise M6VerificationError("J65 Go driver omitted a required scenario")
    expected_status = "passed" if all(item["status"] == "passed" for item in scenarios) else "failed"
    if not result["cleanup"]["temporary_keys_removed"]:
        expected_status = "failed"
    if result["status"] != expected_status:
        raise M6VerificationError("J65 Go driver status does not match its scenarios and cleanup")
    require_non_sensitive(result)
    return result


def _scenario_evidence(
    case: dict[str, Any], execution_mode: str, driver_result: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    scenarios = []
    for scenario_id in case["scenario_ids"]:
        driver_scenario = next(
            (item for item in driver_result["scenarios"] if item["id"] == scenario_id), None,
        ) if driver_result else None
        passed = execution_mode == "offline-unit" or (
            driver_scenario is not None and driver_scenario["status"] == "passed"
        )
        notes = (
            "offline preflight only; the manifest is a static fixture, and no etcd service or Milvus consumer was exercised"
            if execution_mode == "offline-unit" else driver_scenario["notes"]
        )
        scenarios.append({
            "id": scenario_id,
            "usage_ids": ["U13"] if "cdc" in scenario_id else ["U15"],
            "case_id": scenario_id,
            "status": "passed" if passed else "failed",
            "duration_ms": 0 if execution_mode == "offline-unit" else driver_scenario["duration_ms"],
            "metrics": {},
            "error_chains": [],
            "notes": notes,
        })
    return scenarios


def _evidence(
    case: dict[str, Any], manifest_bytes: bytes, source_commit: str, execution_mode: str,
    driver_result: dict[str, Any] | None, manifest: dict[str, Any],
) -> dict[str, Any]:
    scenarios = _scenario_evidence(case, execution_mode, driver_result)
    status = "passed" if all(item["status"] == "passed" for item in scenarios) else "failed"
    if driver_result is not None and not driver_result["cleanup"]["temporary_keys_removed"]:
        status = "failed"
        scenarios.append({
            "id": "J65-cleanup", "usage_ids": [], "case_id": "J65-cleanup",
            "status": "failed", "duration_ms": 0, "metrics": {}, "error_chains": [],
            "notes": "temporary test keys could not be confirmed removed",
        })
    evidence = {
        "schema": "m6-evidence/v1",
        "task": "J65",
        "execution_mode": execution_mode,
        "manifest_sha256": sha256_bytes(manifest_bytes),
        "source_commit": source_commit,
        "status": status,
        "scenarios": scenarios,
        "r10_range_audit": (
            empty_range_audit() if driver_result is None else driver_result["r10_range_audit"]
        ),
        "not_covered": case["not_covered"],
        "cleanup": {
            "containers_removed": driver_result is None or driver_result["cleanup"]["temporary_keys_removed"],
            "temp_secrets_removed": True,
            "table_group_isolated": False,
        },
        "cdc_execution_scope": CDC_SCOPE_BY_MODE.get(execution_mode),
    }
    return validate_j65_evidence(
        evidence, manifest=manifest if execution_mode == "live-l3" else None,
        required_scenarios=tuple(case["scenario_ids"]),
    )


def _prepare_evidence_directory(directory: str | Path) -> Path:
    target = Path(directory).absolute()
    current = Path(target.anchor)
    for component in target.parts[1:]:
        current /= component
        if current.is_symlink():
            raise M6VerificationError("evidence directory may not contain symbolic links")
    try:
        if target.exists():
            if not target.is_dir() or any(target.iterdir()):
                raise M6VerificationError("evidence directory must be new or empty")
        else:
            target.mkdir(mode=0o700, parents=True)
        os.chmod(target, 0o700)
    except OSError as error:
        raise M6VerificationError("evidence directory could not be prepared safely") from error
    return target


def run(
    arguments: argparse.Namespace,
    *,
    runner: SubprocessCommandRunner | None = None,
) -> dict[str, Any]:
    if not 60 <= arguments.timeout_seconds <= 3600:
        raise M6VerificationError("timeout-seconds must be within 60..3600")
    case, manifest_bytes, manifest = _load_inputs(arguments)
    command_runner = runner or SubprocessCommandRunner()
    source_commit, worktree_clean = _git_identity(command_runner)
    if arguments.apply and not worktree_clean:
        raise M6VerificationError("J65 live evidence requires a clean worktree")
    if arguments.apply and source_commit != manifest["source_commit"]:
        raise M6VerificationError("manifest source commit does not match this checkout")
    if not arguments.apply:
        return _evidence(case, manifest_bytes, source_commit, "offline-unit", None, manifest)
    command = _validate_live_arguments(arguments, manifest)
    evidence_directory = _prepare_evidence_directory(arguments.evidence_dir)
    command_result = command_runner.run(command, timeout=arguments.timeout_seconds)
    try:
        driver_output = json.loads(command_result.stdout.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise M6VerificationError("J65 Go driver did not return valid JSON") from error
    driver_result = _parse_driver_result(driver_output, case)
    protocol_report = {
        "schema": "m6-j65-protocol-result/v1",
        "source_commit": source_commit,
        "manifest_sha256": sha256_bytes(manifest_bytes),
        "execution_mode": "live-protocol",
        "scope": CDC_SCOPE_BY_MODE["live-protocol"],
        "result": driver_result,
        "not_covered": case["not_covered"],
    }
    write_json_atomic(evidence_directory / "protocol-J65.json", protocol_report)
    if command_result.returncode != 0 or driver_result["status"] != "passed":
        raise M6VerificationError("J65 live protocol verification failed")
    return protocol_report


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="run the Go protocol driver against a live cluster")
    parser.add_argument("--manifest")
    parser.add_argument("--case-file", default=str(DEFAULT_CASE))
    parser.add_argument("--evidence-dir")
    parser.add_argument("--timeout-seconds", type=int, default=900)
    parser.add_argument("--endpoint-env", default="J65_ETCD_ENDPOINTS")
    parser.add_argument("--username-env")
    parser.add_argument("--password-env")
    parser.add_argument("--ca-env")
    parser.add_argument("--cert-env")
    parser.add_argument("--key-env")
    parser.add_argument("--root-path", default="milvus-m6")
    parser.add_argument("--cdc-prefix", help="rootPath-scoped CDC metadata prefix from the pinned Milvus source")
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        evidence = run(arguments)
        print(json.dumps(evidence, ensure_ascii=False, sort_keys=True))
        return 0
    except M6VerificationError as error:
        print(f"j65_cdc_telemetry: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
