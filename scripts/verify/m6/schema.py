"""Pure-Python, fail-closed validation for the public M6 artifact schemas."""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from .common import (
    M6VerificationError,
    parse_json_safely,
    read_bytes_safely,
    read_json_safely,
    require_non_sensitive,
    sha256_bytes,
)

SCHEMA_DIRECTORY = Path(__file__).with_name("schemas")
_FAULT_CHAIN_TASKS = {"J62", "J63.1", "J66.2", "J67"}
_SCHEMA_FILES = {
    "environment": "environment-manifest.schema.json",
    "evidence": "evidence.schema.json",
    "catalog": "catalog-coverage.schema.json",
}
_LATEST_TAG = re.compile(r"(?:^|[:@])latest$", re.IGNORECASE)
_SUPPORTED_KEYWORDS = {
    "$schema", "$id", "$defs", "$ref", "title", "type", "additionalProperties",
    "required", "properties", "const", "enum", "pattern", "minLength", "maxLength",
    "minimum", "maximum", "items", "minItems", "maxItems", "allOf", "if", "then",
    "not", "anyOf",
}
_TYPE_CHECKS = {
    "object": lambda item: isinstance(item, dict),
    "array": lambda item: isinstance(item, list),
    "string": lambda item: isinstance(item, str),
    "boolean": lambda item: type(item) is bool,
    "integer": lambda item: type(item) is int,
    "number": lambda item: type(item) in (int, float),
    "null": lambda item: item is None,
}


def _schema(kind: str) -> Mapping[str, Any]:
    filename = _SCHEMA_FILES.get(kind)
    if filename is None:
        raise M6VerificationError("unknown M6 schema")
    value = read_json_safely(SCHEMA_DIRECTORY / filename)
    if not isinstance(value, dict):
        raise M6VerificationError("M6 schema definition is invalid")
    return value


def _resolve_reference(schema: Mapping[str, Any], reference: str) -> Mapping[str, Any]:
    if not isinstance(reference, str) or not reference.startswith("#/"):
        raise M6VerificationError("external schema references are not allowed")
    current: Any = schema
    for part in reference[2:].split("/"):
        key = part.replace("~1", "/").replace("~0", "~")
        if not isinstance(current, dict) or key not in current:
            raise M6VerificationError("M6 schema reference is invalid")
        current = current[key]
    if not isinstance(current, dict):
        raise M6VerificationError("M6 schema reference is invalid")
    return current


def _require_supported_rules(schema: Mapping[str, Any]) -> None:
    # Check every branch before treating a validation error as a non-match.
    pending: list[Any] = [schema]
    checked: set[int] = set()
    while pending:
        rule = pending.pop()
        if not isinstance(rule, dict):
            raise M6VerificationError("M6 schema rule must be an object")
        if id(rule) in checked:
            continue
        checked.add(id(rule))
        if set(rule) - _SUPPORTED_KEYWORDS:
            raise M6VerificationError("M6 schema contains an unsupported validation keyword")
        if "type" in rule:
            expected = rule["type"]
            types = expected if isinstance(expected, list) else [expected]
            if not types or any(not isinstance(name, str) or name not in _TYPE_CHECKS for name in types):
                raise M6VerificationError("M6 schema contains an unsupported type")
        for keyword in ("$defs", "properties"):
            rules = rule.get(keyword, {})
            if not isinstance(rules, dict):
                raise M6VerificationError(f"M6 schema {keyword} must be an object")
            pending.extend(rules.values())
        for keyword in ("allOf", "anyOf"):
            rules = rule.get(keyword, [])
            if not isinstance(rules, list):
                raise M6VerificationError(f"M6 schema {keyword} must be an array")
            pending.extend(rules)
        pending.extend(rule[keyword] for keyword in ("items", "not", "if", "then") if keyword in rule)
        if "$ref" in rule:
            pending.append(_resolve_reference(schema, rule["$ref"]))


def _validate_scalar(value: Any, rule: Mapping[str, Any], location: str) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise M6VerificationError(f"{location} is not a finite number")
    expected = rule.get("type")
    if expected is not None:
        types = expected if isinstance(expected, list) else [expected]
        if not any(_TYPE_CHECKS[type_name](value) for type_name in types):
            raise M6VerificationError(f"{location} has an invalid type")

    if "const" in rule and value != rule["const"]:
        raise M6VerificationError(f"{location} has an invalid value")
    if "enum" in rule and value not in rule["enum"]:
        raise M6VerificationError(f"{location} has an invalid value")
    if "pattern" in rule and (not isinstance(value, str) or re.fullmatch(rule["pattern"], value) is None):
        raise M6VerificationError(f"{location} has an invalid format")
    if isinstance(value, str):
        if len(value) < rule.get("minLength", 0) or len(value) > rule.get("maxLength", float("inf")):
            raise M6VerificationError(f"{location} has an invalid length")
        if _LATEST_TAG.search(value):
            raise M6VerificationError(f"{location} may not use a latest tag")
    if type(value) in (int, float):
        if value < rule.get("minimum", float("-inf")) or value > rule.get("maximum", float("inf")):
            raise M6VerificationError(f"{location} is outside its allowed range")


def _validate_object_members(
    value: dict[str, Any], rule: Mapping[str, Any], root: Mapping[str, Any], location: str
) -> None:
    required = rule.get("required", [])
    missing = [key for key in required if key not in value]
    if missing:
        raise M6VerificationError(f"{location} is missing required fields")
    properties = rule.get("properties", {})
    if rule.get("additionalProperties") is False and set(value) - set(properties):
        raise M6VerificationError(f"{location} contains unknown fields")
    for key, member in value.items():
        child_rule = properties.get(key)
        if child_rule is not None:
            _validate_value(member, child_rule, root, f"{location}.{key}")


def _validate_array_items(
    value: list[Any], rule: Mapping[str, Any], root: Mapping[str, Any], location: str
) -> None:
    if len(value) < rule.get("minItems", 0) or len(value) > rule.get("maxItems", float("inf")):
        raise M6VerificationError(f"{location} has an invalid number of items")
    item_rule = rule.get("items")
    if isinstance(item_rule, dict):
        for index, item in enumerate(value):
            _validate_value(item, item_rule, root, f"{location}[{index}]")


def _validate_composition(
    value: Any, rule: Mapping[str, Any], root: Mapping[str, Any], location: str
) -> None:
    if "not" in rule:
        try:
            _validate_value(value, rule["not"], root, location)
        except M6VerificationError:
            pass
        else:
            raise M6VerificationError(f"{location} has a forbidden value")

    for alternative in rule.get("anyOf", []):
        try:
            _validate_value(value, alternative, root, location)
        except M6VerificationError:
            continue
        break
    else:
        if rule.get("anyOf"):
            raise M6VerificationError(f"{location} does not match any allowed shape")

    for nested_rule in rule.get("allOf", []):
        _validate_value(value, nested_rule, root, location)

    if "if" in rule and "then" in rule:
        try:
            _validate_value(value, rule["if"], root, location)
        except M6VerificationError:
            pass
        else:
            _validate_value(value, rule["then"], root, location)


def _validate_value(
    value: Any, rule: Mapping[str, Any], root: Mapping[str, Any], location: str
) -> None:
    """Validate one value while dispatching scalar, collection and composition rules."""
    reference = rule.get("$ref")
    if reference is not None:
        _validate_value(value, _resolve_reference(root, reference), root, location)

    _validate_scalar(value, rule, location)
    if isinstance(value, dict):
        _validate_object_members(value, rule, root, location)
    if isinstance(value, list):
        _validate_array_items(value, rule, root, location)
    _validate_composition(value, rule, root, location)


def validate_schema_document(document: Any, schema: Any, *, label: str) -> dict[str, Any]:
    """Validate an object with the M6 schema subset and its local references."""
    if not isinstance(document, dict) or not isinstance(schema, dict):
        raise M6VerificationError(f"{label} document and schema must be JSON objects")
    require_non_sensitive(document)
    _require_supported_rules(schema)
    _validate_value(document, schema, schema, label)
    return document


def _validate(kind: str, document: Any) -> dict[str, Any]:
    return validate_schema_document(document, _schema(kind), label=kind)


def validate_environment_manifest(manifest: Any) -> dict[str, Any]:
    checked = _validate("environment", manifest)
    if int(checked["etcd_hbase"]["cluster_id"]) > (1 << 64) - 1:
        raise M6VerificationError("cluster_id is outside the uint64 range")
    if checked["milvus"]["version"] != "v3.0.1" and not checked.get("j00_reaudit_report_sha256"):
        raise M6VerificationError("a J00 re-audit digest is required for this Milvus version")
    patch_applied = checked["milvus"]["tso_patch_applied"]
    patch_id = checked["milvus"]["tso_patch_id"]
    if patch_applied != (patch_id != "none"):
        raise M6VerificationError("TSO patch state and digest do not match")
    return checked


def load_environment_manifest(path: str | Path) -> tuple[dict[str, Any], str]:
    """Validate and hash the same manifest bytes read from disk."""
    raw = read_bytes_safely(path)
    return validate_environment_manifest(parse_json_safely(raw)), sha256_bytes(raw)


def validate_evidence(
    evidence: Any,
    *,
    manifest: Mapping[str, Any] | None = None,
    manifest_sha256: str | None = None,
    required_scenarios: Iterable[str] = (),
) -> dict[str, Any]:
    """Match a manifest digest obtained from the trusted manifest input."""
    checked = _validate("evidence", evidence)
    if checked["execution_mode"] == "live-l3" and manifest is None:
        raise M6VerificationError("live L3 evidence requires its environment manifest")
    if (manifest is None) != (manifest_sha256 is None):
        raise M6VerificationError("evidence validation requires both the manifest and its digest")
    scenario_ids: set[str] = set()
    for scenario in checked["scenarios"]:
        if scenario["id"] in scenario_ids:
            raise M6VerificationError("scenario ids must be unique")
        scenario_ids.add(scenario["id"])
        if scenario["status"] == "skipped":
            raise M6VerificationError("skipped scenarios are not acceptable evidence")
        fault_task = checked["task"] in _FAULT_CHAIN_TASKS or checked["task"].startswith("J62.")
        if fault_task and not scenario["error_chains"]:
            raise M6VerificationError("fault scenarios require a complete error chain")
    if set(required_scenarios) - scenario_ids:
        raise M6VerificationError("required scenario coverage is incomplete")
    if manifest is not None:
        checked_manifest = validate_environment_manifest(manifest)
        if checked["source_commit"] != checked_manifest["source_commit"]:
            raise M6VerificationError("evidence and manifest source commits do not match")
        if checked["manifest_sha256"] != manifest_sha256:
            raise M6VerificationError("evidence and manifest digests do not match")
    return checked


def validate_catalog_coverage(
    coverage: Any,
    *,
    manifest: Mapping[str, Any] | None = None,
    required_operations: Iterable[str] = (),
) -> dict[str, Any]:
    checked = _validate("catalog", coverage)
    if any(entry["status"] == "skipped" for entry in checked["coverage"]):
        raise M6VerificationError("skipped catalog operations are not acceptable evidence")
    operations = {entry["operation"] for entry in checked["coverage"]}
    if set(required_operations) - operations:
        raise M6VerificationError("required catalog operation coverage is incomplete")
    if manifest is not None:
        checked_manifest = validate_environment_manifest(manifest)
        if checked["source_commit"] != checked_manifest["source_commit"]:
            raise M6VerificationError("catalog coverage and manifest source commits do not match")
    return checked
