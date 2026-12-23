#!/usr/bin/env python3
"""Reconcile stage acceptance candidates from the committed stage manifest."""

from __future__ import annotations

import argparse
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import tempfile
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = "docs/testing/stage-candidates/manifest.json"
CANDIDATE_DIRECTORY = "docs/testing/stage-candidates"
UPSTREAM_REPOSITORY = "Reidddddd/etcd-hbase"
FORK_REPOSITORY = "Huginn-ghost/etcd-hbase"
PUBLISHER = "Huginn-ghost"
MANIFEST_SCHEMA = "etcd-hbase-stage-manifest/v1"
CANDIDATE_SCHEMA = "etcd-hbase-stage-candidate/v1"
PRODUCTION_ONLY_REASON = "production-target-environment"
STAGE_PATTERN = re.compile(r"M\d+\Z")
OBJECT_ID_PATTERN = re.compile(r"[0-9a-f]{40,64}\Z")
CANDIDATE_PATH_PATTERN = re.compile(r"docs/testing/stage-candidates/(M\d+)\.json\Z")


class StageAcceptanceError(Exception):
    """A safe, user-facing validation or reconciliation failure."""


def _run_bytes(command: list[str], cwd: Path | None = None, timeout: int = 120) -> bytes:
    try:
        result = subprocess.run(
            command, cwd=cwd, check=False, capture_output=True, timeout=timeout
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise StageAcceptanceError(
            f"command unavailable or timed out: {Path(command[0]).name}"
        ) from error
    if result.returncode != 0:
        raise StageAcceptanceError(f"command failed: {Path(command[0]).name}")
    return result.stdout


def _run(command: list[str], cwd: Path | None = None, timeout: int = 120) -> str:
    try:
        return _run_bytes(command, cwd, timeout).decode("utf-8").strip()
    except UnicodeDecodeError as error:
        raise StageAcceptanceError("command returned invalid UTF-8") from error


def _load_json(value: str | bytes, label: str) -> dict[str, Any]:
    try:
        result = json.loads(value)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise StageAcceptanceError(f"invalid {label}") from error
    if not isinstance(result, dict):
        raise StageAcceptanceError(f"invalid {label}")
    return result


def stage_order(stage: str) -> tuple[int, str]:
    match = re.fullmatch(r"M(\d+)", stage)
    if not match:
        raise StageAcceptanceError(f"invalid stage identifier: {stage}")
    return int(match.group(1)), stage


def registered_stages(manifest: dict[str, Any]) -> list[str]:
    if manifest.get("schema") != MANIFEST_SCHEMA:
        raise StageAcceptanceError("unsupported stage manifest schema")
    stages = manifest.get("stages")
    if not isinstance(stages, dict) or not stages:
        raise StageAcceptanceError("stage manifest has no registered stages")
    for stage in stages:
        if not STAGE_PATTERN.fullmatch(stage):
            raise StageAcceptanceError(f"unsupported registered stage: {stage}")
    return sorted(stages, key=stage_order)


def _task_graph(tasks_by_id: dict[str, dict[str, Any]]) -> None:
    states: dict[str, int] = {}
    for task_id in tasks_by_id:
        pending = [(task_id, False)]
        while pending:
            current, leaving = pending.pop()
            if leaving:
                states[current] = 2
                continue
            if states.get(current) == 1:
                raise StageAcceptanceError("stage manifest contains a task aggregation cycle")
            if states.get(current) == 2:
                continue
            states[current] = 1
            pending.append((current, True))
            pending.extend(
                (subtask, False)
                for subtask in tasks_by_id[current].get("subtasks", [])
            )


def _validate_runner(
    runner: Any,
    final_task: str,
    task_ids: set[str],
) -> list[str]:
    if not isinstance(runner, dict):
        raise StageAcceptanceError("stage runner registration is invalid")
    runner_status = runner.get("status")
    if not isinstance(runner_status, str) or runner_status not in {"registered", "unregistered"}:
        raise StageAcceptanceError("stage runner registration is invalid")
    checks, entries, runner_tasks = _validate_runner_identity(
        runner, final_task, task_ids
    )
    covered_tasks = _validate_runner_checks(
        checks, entries, runner_tasks, runner_status
    )
    if runner_status == "registered" and covered_tasks != set(runner_tasks):
        raise StageAcceptanceError("registered stage runner does not cover its declared tasks")
    return _runner_blockers(runner, runner_status)


def _validate_runner_identity(
    runner: dict[str, Any], final_task: str, task_ids: set[str]
) -> tuple[list[Any], list[str], list[str]]:
    checks = runner.get("checks")
    entries = runner.get("entries")
    runner_tasks = runner.get("required_tasks")
    if not isinstance(checks, list) or not isinstance(entries, list):
        raise StageAcceptanceError("stage runner checks or entries are missing")
    if any(not isinstance(entry, str) or not entry for entry in entries):
        raise StageAcceptanceError("stage runner entry path is invalid")
    if len(entries) != len(set(entries)) or any(
        entry.startswith("/") or "\\" in entry
        or any(part in {"", ".", ".."} for part in entry.split("/"))
        for entry in entries
    ):
        raise StageAcceptanceError("stage runner entry path is invalid")
    if (not isinstance(runner_tasks, list)
            or any(not isinstance(task, str) for task in runner_tasks)):
        raise StageAcceptanceError("stage runner task list is invalid")
    if (not runner_tasks or len(runner_tasks) != len(set(runner_tasks))
            or any(task not in task_ids for task in runner_tasks)):
        raise StageAcceptanceError("stage runner references a task outside the stage")
    if final_task not in runner_tasks:
        raise StageAcceptanceError("stage runner does not declare its final task")
    return checks, entries, runner_tasks


def _validate_runner_checks(
    checks: list[Any],
    entries: list[str],
    runner_tasks: list[str],
    runner_status: str,
) -> set[str]:
    check_groups: set[str] = set()
    covered_tasks: set[str] = set()
    for check in checks:
        if (not isinstance(check, dict) or not isinstance(check.get("group"), str)
                or not isinstance(check.get("tasks"), list)
                or any(not isinstance(task, str) for task in check["tasks"])):
            raise StageAcceptanceError("stage runner check registration is invalid")
        if (not check["group"] or check["group"] in check_groups or not check["tasks"]
                or len(check["tasks"]) != len(set(check["tasks"]))
                or any(task not in runner_tasks for task in check["tasks"])):
            raise StageAcceptanceError("stage runner check coverage is invalid")
        check_groups.add(check["group"])
        covered_tasks.update(check["tasks"])
    if runner_status == "registered" and (not checks or not entries or not runner_tasks):
        raise StageAcceptanceError("registered stage runner is incomplete")
    return covered_tasks


def _runner_blockers(runner: dict[str, Any], runner_status: str) -> list[str]:
    reason = runner.get("reason")
    if runner_status == "unregistered" and (not isinstance(reason, str) or not reason):
        raise StageAcceptanceError("unregistered stage runner needs a stable reason")
    return [] if runner_status == "registered" else [f"runner: {reason}"]


def _production_exceptions(declaration: dict[str, Any]) -> list[dict[str, str]]:
    exceptions = declaration.get("production_only")
    if not isinstance(exceptions, list):
        raise StageAcceptanceError("production-only exception registration is missing")
    checked: list[dict[str, str]] = []
    for exception in exceptions:
        if not isinstance(exception, dict):
            raise StageAcceptanceError("invalid production-only exception")
        fields = ("id", "owner", "reason_code", "reason")
        if (any(not isinstance(exception.get(key), str) or not exception[key] for key in fields)
                or exception["reason_code"] != PRODUCTION_ONLY_REASON):
            raise StageAcceptanceError("production-only exception is not explicitly justified")
        checked.append({key: exception[key] for key in fields})
    if len({item["id"] for item in checked}) != len(checked):
        raise StageAcceptanceError("duplicate production-only exception")
    if len({item["owner"] for item in checked}) != len(checked):
        raise StageAcceptanceError("duplicate production-only task owner")
    return checked


def _validate_stage_header(
    manifest: dict[str, Any], stage: str
) -> tuple[dict[str, Any], list[str], str]:
    stage_order(stage)
    if stage not in registered_stages(manifest):
        raise StageAcceptanceError(f"stage {stage} is not registered")
    declaration = manifest["stages"][stage]
    if not isinstance(declaration, dict):
        raise StageAcceptanceError(f"stage {stage} declaration is invalid")
    if declaration.get("stage") != stage:
        raise StageAcceptanceError(f"stage {stage} declaration is inconsistent")
    if declaration.get("acceptance_status") != "not_signed":
        raise StageAcceptanceError(
            f"stage {stage} acceptance status must remain not_signed"
        )
    final_task = declaration.get("final_task")
    if not isinstance(final_task, str) or not final_task:
        raise StageAcceptanceError(f"stage {stage} final task is missing")
    task_records = declaration.get("tasks")
    required_tasks = declaration.get("required_tasks")
    if not isinstance(task_records, list) or not isinstance(required_tasks, list):
        raise StageAcceptanceError(f"stage {stage} task registration is incomplete")
    if (
        not required_tasks
        or any(not isinstance(task_id, str) for task_id in required_tasks)
        or len(required_tasks) != len(set(required_tasks))
    ):
        raise StageAcceptanceError(f"stage {stage} required task list is invalid")
    return declaration, required_tasks, final_task


def _validate_task_registration(
    task: dict[str, Any], stage: str
) -> tuple[str, dict[str, Any]]:
    if not isinstance(task.get("id"), str):
        raise StageAcceptanceError(f"stage {stage} contains an invalid task record")
    task_id = task["id"]
    status = task.get("status")
    if (
        not isinstance(status, str)
        or status not in {"registered", "aggregate", "unregistered", "production_only"}
    ):
        raise StageAcceptanceError(f"task {task_id} has an invalid registration state")
    pull_requests = task.get("pull_requests")
    if (
        not isinstance(pull_requests, list)
        or any(type(number) is not int or number <= 0 for number in pull_requests)
        or len(pull_requests) != len(set(pull_requests))
    ):
        raise StageAcceptanceError(
            f"task {task_id} has invalid pull request registrations"
        )
    subtasks = task.get("subtasks", [])
    if not isinstance(subtasks, list) or any(
        not isinstance(item, str) for item in subtasks
    ):
        raise StageAcceptanceError(f"task {task_id} has invalid subtasks")
    if status == "registered" and not pull_requests:
        raise StageAcceptanceError(f"registered task {task_id} has no pull request")
    if status in {"unregistered", "production_only"} and pull_requests:
        raise StageAcceptanceError(f"unregistered task {task_id} has pull requests")
    if status == "aggregate" and not subtasks:
        raise StageAcceptanceError(f"aggregate task {task_id} has no subtasks")
    if status == "production_only" and subtasks:
        raise StageAcceptanceError(
            f"production-only task {task_id} cannot have subtasks"
        )
    return task_id, task


def _validate_task_graph(
    declaration: dict[str, Any],
    required_tasks: list[str],
    final_task: str,
    stage: str,
) -> tuple[list[dict[str, str]], list[str], set[str], dict[str, dict[str, Any]]]:
    tasks_by_id: dict[str, dict[str, Any]] = {}
    for task in declaration["tasks"]:
        if not isinstance(task, dict):
            raise StageAcceptanceError(f"stage {stage} contains an invalid task record")
        task_id, checked_task = _validate_task_registration(task, stage)
        if task_id in tasks_by_id:
            raise StageAcceptanceError(f"stage {stage} contains duplicate task {task_id}")
        tasks_by_id[task_id] = checked_task

    if any(task_id not in tasks_by_id for task_id in required_tasks):
        raise StageAcceptanceError(
            f"stage {stage} required task is missing from the registry"
        )
    for task in tasks_by_id.values():
        if any(subtask not in tasks_by_id for subtask in task.get("subtasks", [])):
            raise StageAcceptanceError(
                f"task {task['id']} references an unregistered subtask"
            )
    _task_graph(tasks_by_id)
    production_only = _production_exceptions(declaration)
    production_owners = {item["owner"] for item in production_only}
    production_tasks = {
        task_id for task_id, task in tasks_by_id.items()
        if task["status"] == "production_only"
    }
    if not production_tasks <= production_owners:
        raise StageAcceptanceError(
            "production-only tasks must have matching exception owners"
        )
    reachable = _reachable_tasks(tasks_by_id, required_tasks)
    if final_task not in reachable:
        raise StageAcceptanceError("stage final task is outside the required task graph")
    if not production_owners <= reachable:
        raise StageAcceptanceError(
            "production-only exception owner is outside the required stage graph"
        )
    if any(tasks_by_id[owner]["status"] == "unregistered" for owner in production_owners):
        raise StageAcceptanceError(
            "production-only exception cannot replace unregistered task evidence"
        )
    return production_only, reachable, set(tasks_by_id), tasks_by_id


def _validate_runner_scope(
    declaration: dict[str, Any],
    final_task: str,
    reachable: set[str],
    task_ids: set[str],
) -> list[str]:
    runner = declaration.get("runner")
    runner_blockers = _validate_runner(runner, final_task, task_ids)
    runner_tasks = runner.get("required_tasks", []) if isinstance(runner, dict) else []
    if any(task not in reachable for task in runner_tasks):
        raise StageAcceptanceError("stage runner task is outside the required task graph")
    return runner_blockers


def _source_replays(declaration: dict[str, Any]) -> dict[int, dict[str, Any]]:
    replays = declaration.get("source_replays", [])
    if not isinstance(replays, list):
        raise StageAcceptanceError("stage source replays must be a list")
    known_sources = _task_pull_requests(declaration)
    by_number = {}
    for replay in replays:
        if not isinstance(replay, dict) or set(replay) != {"number", "merge_commit", "main_commit", "reason"}:
            raise StageAcceptanceError("stage source replay fields are invalid")
        number = replay["number"]
        commits = (replay["merge_commit"], replay["main_commit"])
        if (type(number) is not int or number not in known_sources or number in by_number
                or any(not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{40}", sha)
                       for sha in commits)
                or commits[0] == commits[1]
                or not isinstance(replay["reason"], str) or not replay["reason"].strip()):
            raise StageAcceptanceError("stage source replay must pin one registered PR and two distinct SHAs")
        by_number[number] = replay
    return by_number


def validate_manifest(
    manifest: dict[str, Any], stage: str
) -> tuple[dict[str, Any], list[str]]:
    declaration, required_tasks, final_task = _validate_stage_header(manifest, stage)
    _, reachable, task_ids, tasks_by_id = _validate_task_graph(
        declaration, required_tasks, final_task, stage
    )
    runner_blockers = _validate_runner_scope(
        declaration, final_task, reachable, task_ids
    )
    _source_replays(declaration)
    blockers = _task_blockers(tasks_by_id, required_tasks) + runner_blockers
    return declaration, sorted(blockers)


def _task_blockers(
    tasks_by_id: dict[str, dict[str, Any]], required_tasks: list[str]
) -> list[str]:
    blockers: list[str] = []
    visited: set[str] = set()
    pending = list(required_tasks)
    while pending:
        task_id = pending.pop()
        if task_id in visited:
            continue
        visited.add(task_id)
        task = tasks_by_id[task_id]
        if task["status"] == "unregistered":
            blockers.append(f"{task_id}: task/PR mapping not registered")
            continue
        pending.extend(task.get("subtasks", []))
    return blockers


def _reachable_tasks(
    tasks_by_id: dict[str, dict[str, Any]], required_tasks: list[str]
) -> set[str]:
    visited: set[str] = set()
    pending = list(required_tasks)
    while pending:
        task_id = pending.pop()
        if task_id in visited:
            continue
        visited.add(task_id)
        pending.extend(tasks_by_id[task_id].get("subtasks", []))
    return visited


def _runner_tree_blockers(
    declaration: dict[str, Any], base_sha: str, root: Path
) -> list[str]:
    runner = declaration["runner"]
    if runner["status"] != "registered":
        return [f"runner: {runner['reason']}"]
    blockers = []
    for entry in runner["entries"]:
        result = subprocess.run(
            ["git", "cat-file", "-e", f"{base_sha}:{entry}"],
            cwd=root, check=False, capture_output=True, text=True,
        )
        if result.returncode != 0:
            blockers.append(f"runner entry missing at base: {entry}")
    return blockers


def _task_pull_requests(declaration: dict[str, Any]) -> dict[int, list[str]]:
    result: dict[int, list[str]] = {}
    for task in declaration["tasks"]:
        if task["status"] == "unregistered":
            continue
        for number in task["pull_requests"]:
            result.setdefault(number, []).append(task["id"])
    return {number: sorted(task_ids) for number, task_ids in sorted(result.items())}


def _check_pr(
    number: int,
    task_ids: list[str],
    details: dict[str, Any],
    base_sha: str,
    git_directory: Path,
    replay: dict[str, Any] | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    if details.get("number") != number:
        return None, f"PR #{number}: response identity mismatch"
    if details.get("state") != "MERGED" or not details.get("mergedAt"):
        return None, f"PR #{number}: not merged"
    if details.get("baseRefName") != "main":
        return None, f"PR #{number}: base is not main"
    merge_commit = details.get("mergeCommit")
    merge_sha = merge_commit.get("oid") if isinstance(merge_commit, dict) else None
    if not isinstance(merge_sha, str) or not OBJECT_ID_PATTERN.fullmatch(merge_sha):
        return None, f"PR #{number}: merge commit is missing"
    if replay and replay["merge_commit"] != merge_sha:
        return None, f"PR #{number}: original merge SHA does not match the registered replay"
    main_sha = replay["main_commit"] if replay else merge_sha
    if not _is_ancestor(main_sha, base_sha, git_directory):
        kind = "replay" if replay else "merge"
        return None, f"PR #{number}: {kind} commit is not an ancestor of the selected main"
    head_sha = details.get("headRefOid")
    if not isinstance(head_sha, str) or not OBJECT_ID_PATTERN.fullmatch(head_sha):
        return None, f"PR #{number}: head SHA is missing"
    return {
        "number": number,
        "merge_commit": merge_sha,
        **({"main_commit": main_sha} if replay else {}),
        "head_sha": head_sha,
        "tasks": task_ids,
        "url": details.get("url", ""),
    }, None


def candidate_branch(stage: str) -> str:
    stage_order(stage)
    return f"codex/stage-acceptance-{stage.lower()}"


def candidate_path(stage: str) -> str:
    stage_order(stage)
    return f"{CANDIDATE_DIRECTORY}/{stage}.json"


def build_candidate(
    stage: str,
    declaration: dict[str, Any],
    manifest_sha: str,
    base_sha: str,
    merged_prs: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "schema": CANDIDATE_SCHEMA,
        "stage": stage,
        "final_task": declaration["final_task"],
        "base_sha": base_sha,
        "manifest_sha256": manifest_sha,
        "required_tasks": declaration["required_tasks"],
        "task_registrations": [
            {
                "id": task["id"],
                "status": task["status"],
                "pull_requests": task["pull_requests"],
                "subtasks": task.get("subtasks", []),
                **({"attribution": task["attribution"]} if "attribution" in task else {}),
            }
            for task in declaration["tasks"]
        ],
        "runner": declaration["runner"],
        "merged_pull_requests": merged_prs,
        "production_only": _production_exceptions(declaration),
    }


def validate_candidate(
    manifest: dict[str, Any],
    candidate: dict[str, Any],
    manifest_bytes: bytes,
    stage: str,
    base_sha: str,
    merged_ancestor,
) -> list[str]:
    declaration, blockers = validate_manifest(manifest, stage)
    if blockers:
        return blockers
    errors = _validate_candidate_metadata(
        declaration, candidate, manifest_bytes, stage, base_sha
    )
    recorded_prs, pr_errors = _validate_candidate_pull_request_index(
        candidate.get("merged_pull_requests")
    )
    if recorded_prs is None:
        return errors + pr_errors
    errors.extend(pr_errors)
    errors.extend(_validate_candidate_sources(
        declaration, recorded_prs, base_sha, merged_ancestor
    ))
    if candidate.get("production_only") != _production_exceptions(declaration):
        errors.append("candidate production-only exceptions do not match the manifest")
    return errors


def _validate_candidate_metadata(
    declaration: dict[str, Any],
    candidate: dict[str, Any],
    manifest_bytes: bytes,
    stage: str,
    base_sha: str,
) -> list[str]:
    errors: list[str] = []
    expected_keys = {
        "schema", "stage", "final_task", "base_sha", "manifest_sha256",
        "required_tasks", "task_registrations", "runner", "merged_pull_requests",
        "production_only",
    }
    if set(candidate) != expected_keys:
        errors.append("candidate fields do not match the registered schema")
    if candidate.get("schema") != CANDIDATE_SCHEMA or candidate.get("stage") != stage:
        errors.append("candidate schema or stage does not match")
    if candidate.get("final_task") != declaration["final_task"]:
        errors.append("candidate final task does not match the manifest")
    if candidate.get("base_sha") != base_sha:
        errors.append("candidate base SHA is stale")
    if candidate.get("manifest_sha256") != hashlib.sha256(manifest_bytes).hexdigest():
        errors.append("candidate manifest digest is stale")
    if candidate.get("required_tasks") != declaration["required_tasks"]:
        errors.append("candidate required task list does not match the manifest")
    expected_tasks = [
        {
            "id": task["id"],
            "status": task["status"],
            "pull_requests": task["pull_requests"],
            "subtasks": task.get("subtasks", []),
            **({"attribution": task["attribution"]} if "attribution" in task else {}),
        }
        for task in declaration["tasks"]
    ]
    if candidate.get("task_registrations") != expected_tasks:
        errors.append("candidate task registrations do not match the manifest")
    if candidate.get("runner") != declaration["runner"]:
        errors.append("candidate runner registration does not match the manifest")
    return errors


def _validate_candidate_pull_request_index(
    recorded_prs: Any,
) -> tuple[dict[int, dict[str, Any]] | None, list[str]]:
    if not isinstance(recorded_prs, list):
        return None, ["candidate merged pull requests are invalid"]
    errors: list[str] = []
    recorded_map: dict[int, dict[str, Any]] = {}
    for item in recorded_prs:
        if not isinstance(item, dict) or type(item.get("number")) is not int:
            errors.append("candidate pull request data is malformed")
            continue
        fields = {"number", "merge_commit", "head_sha", "tasks", "url"}
        if set(item) not in (fields, fields | {"main_commit"}):
            errors.append("candidate pull request fields do not match the registered schema")
        if item["number"] in recorded_map:
            errors.append("candidate contains duplicate pull request records")
            continue
        recorded_map[item["number"]] = item
    return recorded_map, errors


def _validate_candidate_sources(
    declaration: dict[str, Any],
    recorded_map: dict[int, dict[str, Any]],
    base_sha: str,
    merged_ancestor,
) -> list[str]:
    errors: list[str] = []
    expected_pr_tasks = _task_pull_requests(declaration)
    replays = _source_replays(declaration)
    if set(recorded_map) != set(expected_pr_tasks):
        errors.append("candidate pull request list does not match registered tasks")
    for number, task_ids in expected_pr_tasks.items():
        item = recorded_map.get(number)
        if not item or item.get("tasks") != task_ids:
            errors.append(f"candidate task mapping for PR #{number} does not match")
            continue
        merge_sha = item.get("merge_commit")
        head_sha = item.get("head_sha")
        if not isinstance(merge_sha, str) or not OBJECT_ID_PATTERN.fullmatch(merge_sha):
            errors.append(f"candidate PR #{number} has no full merge SHA")
        else:
            replay = replays.get(number)
            main_sha = item.get("main_commit", merge_sha)
            if replay and (merge_sha != replay["merge_commit"] or main_sha != replay["main_commit"]):
                errors.append(f"candidate PR #{number} does not match its registered replay")
            elif not replay and "main_commit" in item:
                errors.append(f"candidate PR #{number} declares an unregistered replay")
            elif not merged_ancestor(main_sha, base_sha):
                errors.append(f"candidate PR #{number} is not merged into the current base")
        if not isinstance(head_sha, str) or not OBJECT_ID_PATTERN.fullmatch(head_sha):
            errors.append(f"candidate PR #{number} has no full head SHA")
    return errors


def _is_ancestor(merge_sha: str, base_sha: str, root: Path) -> bool:
    try:
        result = subprocess.run(
            ["git", "merge-base", "--is-ancestor", merge_sha, base_sha],
            cwd=root, check=False, capture_output=True, text=True,
        )
    except OSError as error:
        raise StageAcceptanceError("cannot verify candidate source ancestry") from error
    return result.returncode == 0


def _changed_paths(base_sha: str, head_sha: str, root: Path) -> list[str]:
    output = _run_bytes([
        "git", "diff", "--name-only", "--no-renames", "-z", f"{base_sha}...{head_sha}"
    ], cwd=root).decode("utf-8")
    return [path for path in output.split("\0") if path]


def validate_pull_request(
    event: dict[str, Any], repository: str, base_sha: str, head_sha: str, root: Path
) -> dict[str, Any]:
    pull_request = event.get("pull_request")
    if not isinstance(pull_request, dict):
        raise StageAcceptanceError("pull request event payload is missing")
    if not OBJECT_ID_PATTERN.fullmatch(base_sha) or not OBJECT_ID_PATTERN.fullmatch(head_sha):
        raise StageAcceptanceError("pull request base or head SHA is incomplete")
    changed = _changed_paths(base_sha, head_sha, root)
    candidate_paths = [path for path in changed if CANDIDATE_PATH_PATTERN.fullmatch(path)]
    if not candidate_paths:
        return {"candidate": False, "stage": "", "final_task": "", "candidate_sha": ""}
    if len(candidate_paths) != 1 or changed != candidate_paths:
        raise StageAcceptanceError("stage acceptance PR must change only one generated candidate record")
    matched_path = CANDIDATE_PATH_PATTERN.fullmatch(candidate_paths[0])
    stage = matched_path.group(1)

    base = pull_request.get("base")
    head = pull_request.get("head")
    base_repo = base.get("repo") if isinstance(base, dict) else None
    head_repo = head.get("repo") if isinstance(head, dict) else None
    if repository != UPSTREAM_REPOSITORY:
        raise StageAcceptanceError("stage candidate targets an unexpected repository")
    if (not isinstance(base, dict) or not isinstance(base_repo, dict) or base.get("ref") != "main"
            or base_repo.get("full_name") != UPSTREAM_REPOSITORY or base.get("sha") != base_sha):
        raise StageAcceptanceError("stage candidate base does not match current upstream main")
    if (not isinstance(head, dict) or not isinstance(head_repo, dict)
            or head_repo.get("full_name") != FORK_REPOSITORY
            or head.get("ref") != candidate_branch(stage) or head.get("sha") != head_sha):
        raise StageAcceptanceError("stage candidate fork, branch, or head SHA is invalid")
    event_repository = event.get("repository")
    if not isinstance(event_repository, dict) or event_repository.get("full_name") != repository:
        raise StageAcceptanceError("pull request event repository does not match the workflow repository")

    main_ref = _run(["git", "rev-parse", "refs/remotes/origin/main"], cwd=root)
    if main_ref != base_sha:
        raise StageAcceptanceError("upstream main moved after this candidate event was created")
    manifest_bytes = _run_bytes(["git", "show", f"{base_sha}:{MANIFEST_PATH}"], cwd=root)
    candidate_bytes = _run_bytes(["git", "show", f"{head_sha}:{candidate_paths[0]}"], cwd=root)
    manifest = _load_json(manifest_bytes, "stage manifest")
    candidate = _load_json(candidate_bytes, "stage candidate")
    errors = validate_candidate(
        manifest, candidate, manifest_bytes, stage, base_sha,
        lambda merge_sha, expected_base: _is_ancestor(merge_sha, expected_base, root),
    )
    if errors:
        raise StageAcceptanceError("; ".join(errors))
    declaration = manifest["stages"][stage]
    return {
        "candidate": True,
        "stage": stage,
        "final_task": declaration["final_task"],
        "candidate_sha": head_sha,
        "production_only": _production_exceptions(declaration),
    }


def _write_github_output(path: Path, values: dict[str, str]) -> None:
    with path.open("a", encoding="utf-8") as output:
        for key, value in values.items():
            output.write(f"{key}={value}\n")


def validate_pr_command(arguments: argparse.Namespace) -> int:
    try:
        event = _load_json(arguments.event.read_bytes(), "pull request event")
    except OSError as error:
        raise StageAcceptanceError("pull request event file is unavailable") from error
    result = validate_pull_request(
        event, arguments.repository, arguments.base, arguments.head, arguments.root
    )
    _write_github_output(arguments.output, {
        "stage": result["stage"],
        "final_task": result["final_task"],
        "candidate_sha": result["candidate_sha"],
        "production_only": json.dumps(result.get("production_only", []), separators=(",", ":")),
    })
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


def _json_command(command: list[str], label: str) -> dict[str, Any]:
    try:
        result = json.loads(_run(command))
    except json.JSONDecodeError as error:
        raise StageAcceptanceError(f"invalid JSON returned by {label}") from error
    if not isinstance(result, dict):
        raise StageAcceptanceError(f"invalid response returned by {label}")
    return result


def _load_main_manifest(upstream: str) -> tuple[Path, str, bytes, dict[str, Any]]:
    temporary = Path(tempfile.mkdtemp(prefix="stage-acceptance-main-"))
    try:
        _run(["git", "init", "--quiet", str(temporary)])
        _run(["git", "-C", str(temporary), "remote", "add", "upstream",
              f"https://github.com/{upstream}.git"])
        _run(["git", "-C", str(temporary), "fetch", "--no-tags", "upstream", "refs/heads/main"])
        base_sha = _run(["git", "-C", str(temporary), "rev-parse", "FETCH_HEAD"])
        manifest_bytes = _run_bytes([
            "git", "-C", str(temporary), "show", f"{base_sha}:{MANIFEST_PATH}"
        ])
        return temporary, base_sha, manifest_bytes, _load_json(manifest_bytes, "stage manifest")
    except StageAcceptanceError:
        shutil.rmtree(temporary, ignore_errors=True)
        raise


def _preflight_identity(gh: str, repo: str, fork: str, apply: bool) -> None:
    if apply and _run([gh, "api", "user", "--jq", ".login"]) != PUBLISHER:
        raise StageAcceptanceError("gh login does not match the registered publisher")
    upstream_name = _run([gh, "api", f"repos/{repo}", "--jq", ".full_name"])
    fork_name = _run([gh, "api", f"repos/{fork}", "--jq", ".full_name"])
    if upstream_name != UPSTREAM_REPOSITORY or fork_name != FORK_REPOSITORY:
        raise StageAcceptanceError("repository identity does not match the registered upstream and fork")


def _pull_pages(gh: str, repo: str, *filters: str) -> list[dict[str, Any]]:
    command = [
        gh, "api", "--method", "GET", "--paginate", "--slurp", f"repos/{repo}/pulls",
        "-f", "state=all", "-f", "base=main", "-f", "per_page=100",
    ]
    for field in filters:
        command.extend(["-f", field])
    try:
        pages = json.loads(_run(command))
    except json.JSONDecodeError as error:
        raise StageAcceptanceError("invalid GitHub pull request list") from error
    if not isinstance(pages, list) or any(not isinstance(page, list) for page in pages):
        raise StageAcceptanceError("invalid GitHub pull request list")
    return [pr for page in pages for pr in page]


def _find_stage_pull_request(
    gh: str, repo: str, fork: str, stage: str
) -> dict[str, Any] | None:
    owner = fork.split("/")[0]
    branch = candidate_branch(stage)
    found = _pull_pages(gh, repo, f"head={owner}:{branch}")
    if len(found) > 1:
        raise StageAcceptanceError(f"multiple {stage} stage acceptance pull requests exist")
    if not found:
        return None
    pr = found[0]
    return {
        "number": pr["number"],
        "state": "MERGED" if pr["merged_at"] else pr["state"].upper(),
        "url": pr["html_url"],
        "headRefOid": pr["head"]["sha"],
    }


def _source_pr_index(gh: str, repo: str) -> dict[int, dict[str, Any]]:
    return {
        pr["number"]: {
            "number": pr["number"],
            "state": "MERGED" if pr["merged_at"] else pr["state"].upper(),
            "baseRefName": pr["base"]["ref"],
            "mergedAt": pr["merged_at"],
            "mergeCommit": {"oid": pr["merge_commit_sha"]},
            "headRefOid": pr["head"]["sha"],
            "url": pr["html_url"],
        }
        for pr in _pull_pages(gh, repo, "sort=created", "direction=asc")
    }


def _pull_request_action(
    state: str | None, remote_sha: str = "", desired_sha: str = ""
) -> str:
    if state == "MERGED":
        return "already_merged"
    if state == "CLOSED":
        return "closed"
    if state == "OPEN":
        return "unchanged" if remote_sha == desired_sha else "updated"
    if state is None:
        return "create"
    raise StageAcceptanceError("stage acceptance pull request has an unknown state")


def _commit_candidate(
    fork: str,
    stage: str,
    base_sha: str,
    candidate: dict[str, Any],
    git_directory: Path,
    fork_remote: str | None = None,
    gh: str | None = None,
) -> tuple[str, str]:
    branch = candidate_branch(stage)
    remotes = _run(["git", "remote"], cwd=git_directory).splitlines()
    if "fork" not in remotes:
        url = fork_remote or f"https://github.com/{fork}.git"
        _run(["git", "remote", "add", "fork", url], cwd=git_directory)
    _run(["git", "config", "user.name", PUBLISHER], cwd=git_directory)
    _run(["git", "config", "user.email", f"{PUBLISHER}@users.noreply.github.com"], cwd=git_directory)
    if gh:
        helper = f"!{shlex.quote(gh)} auth git-credential"
        _run(["git", "config", "credential.helper", helper], cwd=git_directory)
    remote_sha = _remote_branch_sha(branch, git_directory)
    candidate_bytes = _candidate_bytes(candidate)
    if remote_sha:
        previous_bytes = _validate_remote_candidate(
            remote_sha, stage, base_sha, git_directory
        )
        if previous_bytes == candidate_bytes:
            parent_sha = _commit_parent(remote_sha, git_directory)
            if parent_sha == base_sha:
                return remote_sha, remote_sha

    _run(["git", "checkout", "--quiet", "--detach", base_sha], cwd=git_directory)
    _run(["git", "checkout", "--quiet", "-B", branch], cwd=git_directory)
    record = git_directory / candidate_path(stage)
    record.parent.mkdir(parents=True, exist_ok=True)
    record.write_bytes(candidate_bytes)
    _run(["git", "add", "--", candidate_path(stage)], cwd=git_directory)
    staged = subprocess.run(
        ["git", "diff", "--cached", "--quiet"], cwd=git_directory,
        check=False, capture_output=True, text=True,
    )
    if staged.returncode == 1:
        _run([
            "git", "commit", "--quiet", "-m",
            _candidate_commit_message(stage, base_sha, candidate_bytes),
        ], cwd=git_directory)
    elif staged.returncode != 0:
        raise StageAcceptanceError("cannot inspect the stage candidate diff")
    desired_sha = _run(["git", "rev-parse", "HEAD"], cwd=git_directory)
    if desired_sha != remote_sha:
        lease = f"--force-with-lease=refs/heads/{branch}:{remote_sha}"
        _run([
            "git", "push", lease, "fork", f"{branch}:refs/heads/{branch}"
        ], cwd=git_directory)
    return desired_sha, remote_sha


def _candidate_bytes(candidate: dict[str, Any]) -> bytes:
    value = json.dumps(candidate, ensure_ascii=False, indent=2) + "\n"
    return value.encode("utf-8")


def _candidate_commit_message(stage: str, base_sha: str, candidate_bytes: bytes) -> str:
    return (
        f"docs: 记录 {stage} 阶段验收候选\n\n"
        f"candidate-sha256: {hashlib.sha256(candidate_bytes).hexdigest()}\n"
        f"base-sha: {base_sha}"
    )


def _remote_branch_sha(branch: str, git_directory: Path) -> str:
    refs = _run([
        "git", "ls-remote", "--heads", "fork", f"refs/heads/{branch}"
    ], cwd=git_directory)
    if not refs:
        return ""
    fields = refs.split()
    expected_ref = f"refs/heads/{branch}"
    if len(fields) != 2 or fields[1] != expected_ref:
        raise StageAcceptanceError("fork stage branch reference is malformed")
    remote_sha = fields[0]
    if not OBJECT_ID_PATTERN.fullmatch(remote_sha):
        raise StageAcceptanceError("fork stage branch has an invalid full commit SHA")
    _run([
        "git", "fetch", "--no-tags", "fork",
        f"+{expected_ref}:refs/remotes/fork/{branch}",
    ], cwd=git_directory)
    fetched_sha = _run([
        "git", "rev-parse", f"refs/remotes/fork/{branch}"
    ], cwd=git_directory)
    if fetched_sha != remote_sha:
        raise StageAcceptanceError("fork stage branch changed while it was being inspected")
    return remote_sha


def _commit_parent(commit_sha: str, git_directory: Path) -> str:
    parents = _run([
        "git", "rev-list", "--parents", "-n", "1", commit_sha
    ], cwd=git_directory).split()
    if len(parents) != 2 or not OBJECT_ID_PATTERN.fullmatch(parents[1]):
        raise StageAcceptanceError("fork stage branch contains an unexpected commit shape")
    return parents[1]


def _validate_remote_candidate(
    remote_sha: str,
    stage: str,
    current_base_sha: str,
    git_directory: Path,
) -> bytes:
    parent_sha = _commit_parent(remote_sha, git_directory)
    if not _is_ancestor(parent_sha, current_base_sha, git_directory):
        raise StageAcceptanceError("fork stage branch is not based on an ancestor of upstream main")
    changed_paths = _run([
        "git", "diff-tree", "--no-commit-id", "--name-only", "-r",
        parent_sha, remote_sha,
    ], cwd=git_directory).splitlines()
    expected_path = candidate_path(stage)
    if changed_paths != [expected_path]:
        raise StageAcceptanceError("fork stage branch contains unexpected file changes")
    candidate_bytes = _run_bytes([
        "git", "show", f"{remote_sha}:{expected_path}"
    ], cwd=git_directory)
    commit_message = _run([
        "git", "show", "-s", "--format=%B", remote_sha
    ], cwd=git_directory)
    if commit_message != _candidate_commit_message(stage, parent_sha, candidate_bytes):
        raise StageAcceptanceError("fork stage branch commit does not match its generated record")
    candidate = _load_json(candidate_bytes, "fork stage candidate")
    if candidate.get("base_sha") != parent_sha:
        raise StageAcceptanceError("fork stage candidate base does not match its commit parent")
    manifest_bytes = _run_bytes([
        "git", "show", f"{parent_sha}:{MANIFEST_PATH}"
    ], cwd=git_directory)
    manifest = _load_json(manifest_bytes, "fork candidate parent manifest")
    errors = validate_candidate(
        manifest,
        candidate,
        manifest_bytes,
        stage,
        parent_sha,
        lambda merge_sha, expected_base: _is_ancestor(
            merge_sha, expected_base, git_directory
        ),
    )
    if errors:
        raise StageAcceptanceError("fork stage branch contains an unrecognized candidate record")
    return candidate_bytes


def _pr_body(stage: str, base_sha: str, declaration: dict[str, Any]) -> str:
    lines = [
        f"本 PR 记录 {stage} 阶段候选及其来源合并提交。",
        "",
        f"- 基线：`{base_sha}`",
        "- 阶段候选事件强制运行全量 CI selector，并由最终汇总校验所有登记 runner。",
        f"- 阶段 runner 检查组：{', '.join(item['group'] for item in declaration['runner']['checks'])}。",
    ]
    exceptions = declaration["production_only"]
    if exceptions:
        lines.append("- 以下生产专属项目保留为未验收项：")
        lines.extend(f"  - `{item['owner']}`：{item['reason']}" for item in exceptions)
    else:
        lines.append("- 未登记生产专属豁免；所有必需检查均须执行并成功。")
    lines.append("- 本 PR 不代表维护者阶段评审、目标环境验收或发布批准。")
    return "\n".join(lines)


def _publish_candidate(
    gh: str,
    repo: str,
    fork: str,
    stage: str,
    base_sha: str,
    declaration: dict[str, Any],
    candidate: dict[str, Any],
    pull_request: dict[str, Any] | None,
    main_root: Path,
) -> dict[str, Any]:
    if pull_request and pull_request.get("state") in {"CLOSED", "MERGED"}:
        return {
            "status": _pull_request_action(pull_request.get("state")),
            "pull_request": pull_request.get("number"),
        }
    desired_sha, remote_sha = _commit_candidate(
        fork, stage, base_sha, candidate, main_root, gh=gh
    )
    if pull_request:
        return {
            "status": _pull_request_action("OPEN", remote_sha, desired_sha),
            "pull_request": pull_request.get("number"),
            "head": desired_sha,
        }

    appeared = _find_stage_pull_request(gh, repo, fork, stage)
    if appeared:
        return {"status": "open", "pull_request": appeared.get("number"), "head": desired_sha}
    try:
        created = _json_command([
            gh, "api", "--method", "POST", f"repos/{repo}/pulls",
            "-f", "base=main", "-f", f"head={fork.split('/')[0]}:{candidate_branch(stage)}",
            "-f", f"title={stage} 阶段验收候选", "-f", f"body={_pr_body(stage, base_sha, declaration)}",
            "--jq", "{number, url: .html_url}",
        ], "GitHub")
        return {
            "status": "created", "pull_request": created["number"],
            "url": created["url"], "head": desired_sha,
        }
    except StageAcceptanceError:
        recovered = _find_stage_pull_request(gh, repo, fork, stage)
        if recovered:
            return {
                "status": "created", "pull_request": recovered.get("number"),
                "url": recovered.get("url", ""), "head": desired_sha,
            }
        raise


def _reconcile_stage(
    gh: str,
    repo: str,
    fork: str,
    stage: str,
    base_sha: str,
    manifest_bytes: bytes,
    manifest: dict[str, Any],
    main_root: Path,
    apply: bool,
    create_only: bool,
    source_prs: dict[int, dict[str, Any]],
) -> dict[str, Any]:
    declaration, blockers = validate_manifest(manifest, stage)
    pull_request = _find_stage_pull_request(gh, repo, fork, stage)
    result: dict[str, Any] = {
        "stage": stage,
        "final_task": declaration["final_task"],
        "base_sha": base_sha,
        "known_pr": pull_request,
        "known_source_prs": sorted(_task_pull_requests(declaration)),
        "production_only": _production_exceptions(declaration),
        "reason": blockers,
    }
    if pull_request and pull_request.get("state") in {"MERGED", "CLOSED"}:
        result["status"] = _pull_request_action(pull_request.get("state"))
        return result
    if pull_request and create_only:
        result["status"] = "open"
        return result

    runner_errors = _runner_tree_blockers(declaration, base_sha, main_root)
    if runner_errors:
        result["reason"] = sorted(set(result["reason"] + runner_errors))
    pull_request_errors: list[str] = []
    merged: list[dict[str, Any]] = []
    replays = _source_replays(declaration)
    for number, task_ids in _task_pull_requests(declaration).items():
        details = source_prs.get(number)
        if details is None:
            pull_request_errors.append(f"PR #{number}: source PR unavailable on upstream main")
            continue
        record, error = _check_pr(number, task_ids, details, base_sha, main_root, replays.get(number))
        if error:
            pull_request_errors.append(error)
        elif record:
            merged.append(record)
    if pull_request_errors:
        result["status"] = "waiting_prerequisites"
        result["reason"] = sorted(set(result["reason"] + pull_request_errors))
        return result
    task_blockers = [reason for reason in result["reason"] if not reason.startswith("runner:")]
    if task_blockers:
        result["status"] = "waiting_prerequisites"
        return result
    if runner_errors or result["reason"]:
        result["status"] = "waiting_runner"
        return result

    candidate = build_candidate(
        stage, declaration, hashlib.sha256(manifest_bytes).hexdigest(), base_sha, merged
    )
    if not apply:
        result["status"] = "ready"
        result["head"] = pull_request.get("headRefOid") if pull_request else None
        result["reason"] = ["read-only; --apply required to publish"]
        return result
    publication = _publish_candidate(
        gh, repo, fork, stage, base_sha, declaration, candidate, pull_request, main_root
    )
    result.update(publication)
    result["reason"] = []
    return result


def reconcile_stages(stages: list[str], reconcile_one) -> tuple[list[dict[str, Any]], bool]:
    results: list[dict[str, Any]] = []
    has_operational_error = False
    for stage in stages:
        try:
            results.append(reconcile_one(stage))
        except Exception as error:
            has_operational_error = True
            reason = str(error) if isinstance(error, StageAcceptanceError) else type(error).__name__
            results.append({
                "stage": stage,
                "status": "error",
                "known_pr": None,
                "head": None,
                "reason": [reason],
            })
    return results, has_operational_error


def reconcile(arguments: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    if arguments.repo != UPSTREAM_REPOSITORY or arguments.fork != FORK_REPOSITORY:
        raise StageAcceptanceError("reconcile repository or fork does not match the approved scope")
    gh = str(arguments.gh)
    if not arguments.gh.is_absolute() or not arguments.gh.is_file() or not os.access(gh, os.X_OK):
        raise StageAcceptanceError("--gh must name an executable absolute path")
    _preflight_identity(gh, arguments.repo, arguments.fork, arguments.apply)
    temporary, base_sha, manifest_bytes, manifest = _load_main_manifest(arguments.repo)
    try:
        registered = registered_stages(manifest)
        selected = registered if arguments.stage == "all" else [arguments.stage]
        if any(stage not in registered for stage in selected):
            raise StageAcceptanceError("requested stage is not registered in the selected main manifest")
        reconcile_one = partial(
            _reconcile_stage,
            gh,
            arguments.repo,
            arguments.fork,
            base_sha=base_sha,
            manifest_bytes=manifest_bytes,
            manifest=manifest,
            main_root=temporary,
            apply=arguments.apply,
            create_only=arguments.create_only,
            source_prs=_source_pr_index(gh, arguments.repo),
        )
        results, operational_errors = reconcile_stages(selected, reconcile_one)
        waiting = any(result["status"].startswith("waiting_") for result in results)
        errored = any(result["status"] == "error" for result in results)
        status = "partial" if waiting or errored else "reconciled"
        return (1 if operational_errors else 0), {
            "status": status,
            "base_sha": base_sha,
            "apply": arguments.apply,
            "stages": results,
        }
    finally:
        shutil.rmtree(temporary, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    reconcile_parser = commands.add_parser("reconcile", help="reconcile one or all stage candidates")
    reconcile_parser.add_argument("--repo", required=True)
    reconcile_parser.add_argument("--fork", required=True)
    reconcile_parser.add_argument("--stage", required=True)
    reconcile_parser.add_argument("--gh", required=True, type=Path)
    reconcile_parser.add_argument("--apply", action="store_true")
    reconcile_parser.add_argument(
        "--create-only", action="store_true", help="leave existing candidate PRs untouched"
    )
    validate_parser = commands.add_parser("validate-pr", help="validate a stage candidate PR event")
    validate_parser.add_argument("--event", required=True, type=Path)
    validate_parser.add_argument("--repository", required=True)
    validate_parser.add_argument("--base", required=True)
    validate_parser.add_argument("--head", required=True)
    validate_parser.add_argument("--root", type=Path, default=ROOT)
    validate_parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    try:
        if arguments.command == "validate-pr":
            return validate_pr_command(arguments)
        exit_code, result = reconcile(arguments)
    except StageAcceptanceError as error:
        exit_code = 2
        result = {
            "status": "error",
            "stage": getattr(arguments, "stage", ""),
            "base_sha": None,
            "stages": [],
            "reason": str(error),
        }
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
