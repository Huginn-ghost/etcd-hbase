#!/usr/bin/env python3
"""Focused structural and safety checks for the J59 Quickstart samples."""

from __future__ import annotations

import json
import re
import unittest
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
CONFIGS = ROOT / "config" / "examples" / "j59"
DOCS = ROOT / "docs" / "quickstart" / "j59"
SERVER_SCHEMA = json.loads((ROOT / "config/schema/server.schema.json").read_text())
ACTIVATION_SCHEMA = json.loads((ROOT / "config/schema/m3-runtime.schema.json").read_text())


class SchemaMismatch(AssertionError):
    pass


def parse_json(path: Path) -> Any:
    def reject_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"duplicate JSON key {key!r} in {path}")
            result[key] = value
        return result

    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=reject_duplicates)


SCHEMA_TYPES = {"object": dict, "array": list, "string": str, "integer": int, "boolean": bool}
MAX_UNSIGNED_LONG = (1 << 64) - 1


def is_nonzero_unsigned_long_decimal(value: Any) -> bool:
    if not isinstance(value, str) or re.fullmatch(r"\+?[0-9]+", value) is None:
        return False
    try:
        parsed = int(value, 10)
    except ValueError:
        return False
    return 0 < parsed <= MAX_UNSIGNED_LONG


def _json_identity(value: Any) -> Any:
    if value is None or isinstance(value, (bool, str)):
        return (type(value).__name__, value)
    if isinstance(value, (int, float)):
        return ("number", value)
    if isinstance(value, list):
        return ("array", tuple(_json_identity(item) for item in value))
    if isinstance(value, dict):
        return ("object", tuple(
            (key, _json_identity(item)) for key, item in sorted(value.items())
        ))
    raise TypeError(f"unsupported JSON value: {type(value).__name__}")


def _validate_scalar_constraints(value: Any, schema: dict[str, Any], path: str) -> None:
    kind = schema.get("type")
    expected = SCHEMA_TYPES.get(kind)
    if expected is not None and (not isinstance(value, expected)
                                 or (kind == "integer" and isinstance(value, bool))):
        raise SchemaMismatch(f"{path} must be {kind}")
    if "const" in schema and value != schema["const"]:
        raise SchemaMismatch(f"{path} must equal {schema['const']!r}")
    if "enum" in schema and value not in schema["enum"]:
        raise SchemaMismatch(f"{path} is outside its declared enum")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if "minimum" in schema and value < schema["minimum"]:
            raise SchemaMismatch(f"{path} is below its minimum")
        if "maximum" in schema and value > schema["maximum"]:
            raise SchemaMismatch(f"{path} exceeds its maximum")
    if isinstance(value, str):
        if "minLength" in schema and len(value) < schema["minLength"]:
            raise SchemaMismatch(f"{path} is shorter than its minimum length")
        if "maxLength" in schema and len(value) > schema["maxLength"]:
            raise SchemaMismatch(f"{path} exceeds its maximum length")
        if "pattern" in schema and re.search(schema["pattern"], value) is None:
            raise SchemaMismatch(f"{path} does not match its declared pattern")
    if isinstance(value, list):
        if "minItems" in schema and len(value) < schema["minItems"]:
            raise SchemaMismatch(f"{path} has too few items")
        if "maxItems" in schema and len(value) > schema["maxItems"]:
            raise SchemaMismatch(f"{path} has too many items")
        if (
            schema.get("uniqueItems")
            and len({_json_identity(item) for item in value}) != len(value)
        ):
            raise SchemaMismatch(f"{path} has duplicate items")



def _validate_collection_constraints(
    value: Any, schema: dict[str, Any], root_schema: dict[str, Any], path: str
) -> None:
    kind = schema.get("type")
    if isinstance(value, dict) and any(
        key in schema for key in ("properties", "required", "additionalProperties")
    ):
        properties = schema.get("properties", {})
        missing = set(schema.get("required", ())) - value.keys()
        if missing:
            raise SchemaMismatch(f"{path} is missing {sorted(missing)}")
        if schema.get("additionalProperties") is False:
            extra = value.keys() - properties.keys()
            if extra:
                raise SchemaMismatch(f"{path} has unknown fields {sorted(extra)}")
        for key, item in value.items():
            if key in properties:
                validate_shape(item, properties[key], root_schema, f"{path}.{key}")
    if isinstance(value, list) and (kind == "array" or "items" in schema):
        item_schema = schema.get("items")
        if item_schema:
            for index, item in enumerate(value):
                validate_shape(item, item_schema, root_schema, f"{path}[{index}]")



def _validate_combinations(
    value: Any, schema: dict[str, Any], root_schema: dict[str, Any], path: str
) -> None:
    for child in schema.get("allOf", ()):
        validate_shape(value, child, root_schema, path)
    if "anyOf" in schema:
        matches = any(
            _matches(value, child, root_schema, path) for child in schema["anyOf"]
        )
        if not matches:
            raise SchemaMismatch(f"{path} must match at least one anyOf branch")
    if "oneOf" in schema:
        matches = sum(
            _matches(value, child, root_schema, path) for child in schema["oneOf"]
        )
        if matches != 1:
            raise SchemaMismatch(f"{path} must match exactly one oneOf branch; found {matches}")
    negative = schema.get("not")
    if negative is not None and _matches(value, negative, root_schema, path):
        raise SchemaMismatch(f"{path} matches a forbidden schema")
    condition = schema.get("if")
    if condition is not None:
        try:
            validate_shape(value, condition, root_schema, path)
        except SchemaMismatch:
            pass
        else:
            if "then" in schema:
                validate_shape(value, schema["then"], root_schema, path)



def validate_shape(value: Any, schema: dict[str, Any], root_schema: dict[str, Any], path: str) -> None:
    if "$ref" in schema:
        prefix, name = schema["$ref"].rsplit("/", 1)
        if prefix != "#/$defs":
            raise SchemaMismatch(f"unsupported schema reference at {path}: {schema['$ref']}")
        validate_shape(value, root_schema["$defs"][name], root_schema, path)
        return
    _validate_scalar_constraints(value, schema, path)
    _validate_collection_constraints(value, schema, root_schema, path)
    _validate_combinations(value, schema, root_schema, path)

def _matches(value: Any, schema: dict[str, Any], root_schema: dict[str, Any], path: str) -> bool:
    try:
        validate_shape(value, schema, root_schema, path)
        return True
    except SchemaMismatch:
        return False


def validate_initialization(value: dict[str, Any]) -> None:
    if set(value) != {"schema_version", "hbase_profiles", "salt_profiles", "table_groups"}:
        raise SchemaMismatch("development initialization has unexpected top-level fields")
    if value["schema_version"] != 1:
        raise SchemaMismatch("development initialization schema_version must be 1")
    for profile in value["hbase_profiles"]:
        validate_shape(profile, SERVER_SCHEMA["$defs"]["HBaseProfile"], SERVER_SCHEMA, "hbase_profile")
    for profile in value["salt_profiles"]:
        validate_shape(profile, SERVER_SCHEMA["$defs"]["SaltProfile"], SERVER_SCHEMA, "salt_profile")
    for group in value["table_groups"]:
        validate_shape(group, SERVER_SCHEMA["$defs"]["TableGroup"], SERVER_SCHEMA, "table_group")


class J59QuickstartTest(unittest.TestCase):
    def test_schema_constraints_remain_fail_closed(self) -> None:
        root = {"$defs": {"count": {"type": "integer", "minimum": 1}}}
        schema = {
            "type": "object", "properties": {"count": {"$ref": "#/$defs/count"}},
            "required": ["count"], "additionalProperties": False,
            "allOf": [{"properties": {"count": {"maximum": 3}}}],
            "oneOf": [{"properties": {"count": {"const": 1}}},
                      {"properties": {"count": {"const": 2}}}],
        }
        validate_shape({"count": 1}, schema, root, "sample")
        for value in ({}, {"count": True}, {"count": 0}, {"count": 3},
                      {"count": 1, "extra": 1}):
            with self.subTest(value=value), self.assertRaises(SchemaMismatch):
                validate_shape(value, schema, root, "sample")
        alternatives = {"anyOf": [{"const": "ready"}, {"const": "active"}]}
        validate_shape("ready", alternatives, root, "state")
        with self.assertRaises(SchemaMismatch):
            validate_shape("unknown", alternatives, root, "state")
        forbidden = {"not": {"anyOf": [{"const": "blocked"}, {"const": "retired"}]}}
        validate_shape("active", forbidden, root, "state")
        for value in ("blocked", "retired"):
            with self.subTest(value=value), self.assertRaises(SchemaMismatch):
                validate_shape(value, forbidden, root, "state")
        unique_items = {"type": "array", "uniqueItems": True}
        validate_shape([1, True], unique_items, root, "items")
        for value in (["same", "same"], [1, 1.0]):
            with self.subTest(value=value), self.assertRaises(SchemaMismatch):
                validate_shape(value, unique_items, root, "items")

    def test_samples_match_repository_schemas(self) -> None:
        for name in ("development-server.json", "secure-server.json"):
            with self.subTest(config=name):
                validate_shape(parse_json(CONFIGS / name), SERVER_SCHEMA, SERVER_SCHEMA, name)
        for name in ("development-activation.json", "secure-activation.json"):
            with self.subTest(config=name):
                validate_shape(parse_json(CONFIGS / name), ACTIVATION_SCHEMA, ACTIVATION_SCHEMA, name)
        validate_initialization(parse_json(CONFIGS / "development-initialize.json"))

    def test_development_profile_is_explicitly_unauthenticated_and_local(self) -> None:
        initialize = parse_json(CONFIGS / "development-initialize.json")
        server = parse_json(CONFIGS / "development-server.json")
        self.assertEqual("DEV_NO_AUTH", initialize["hbase_profiles"][0]["authentication_mode"])
        self.assertNotIn("authentication", server)
        self.assertTrue(all(item["bind_host"] == "127.0.0.1" for item in server["listeners"]))
        self.assertTrue(all(item["quorum"] == "127.0.0.1" for item in server["hbase_profiles"]))
        self.assertTrue(all("tls" not in item for item in server["listeners"]))

    def test_secure_profile_uses_existing_auth_and_tls_fields(self) -> None:
        server = parse_json(CONFIGS / "secure-server.json")
        self.assertEqual("CREDENTIAL_REFERENCE", server["hbase_profiles"][0]["authentication_mode"])
        self.assertTrue(all(item["bind_host"] == "127.0.0.1" for item in server["listeners"]))
        self.assertTrue(all("tls" in item for item in server["listeners"]))
        auth = server["authentication"]
        self.assertEqual("KERBEROS_KEYTAB", auth["auth_control"]["identity"]["source"])
        endpoint = auth["client_profiles"][0]
        self.assertEqual("kerberos-password", endpoint["authenticator_id"])
        self.assertTrue(endpoint["credential_versions"])
        self.assertEqual("local", auth["endpoint_bindings"][0]["table_group_id"])

    def test_secure_profile_binds_only_builtin_provider_factories(self) -> None:
        server = parse_json(CONFIGS / "secure-server.json")
        auth = server["authentication"]
        selected = {
            server["table_groups"][0]["identity_provider_id"],
            auth["auth_control"]["provider_id"],
            *(binding["provider_id"] for binding in auth["endpoint_bindings"]),
            *(identity["provider_id"] for identity in auth["background_identities"]),
        }
        self.assertEqual({"hbase"}, selected)

    def test_secure_inventory_uses_durable_table_group_identity(self) -> None:
        server = parse_json(CONFIGS / "secure-server.json")
        endpoint_cluster_id = server["authentication"]["client_profiles"][0]["cluster_id"]
        inventory = parse_json(CONFIGS / "secure-inventory.json")
        self.assertEqual({"groups"}, set(inventory))
        self.assertEqual(1, len(inventory["groups"]))
        group = inventory["groups"][0]
        self.assertEqual({"configuration_file", "table_group_id", "cluster_id", "enabled"}, set(group))
        self.assertTrue(group["configuration_file"].startswith("/"))
        self.assertEqual("local", group["table_group_id"])
        self.assertEqual("replace-with-actual-hbase-cluster-id", endpoint_cluster_id)
        self.assertEqual(
            "replace-with-actual-nonzero-uint64-decimal-table-group-id", group["cluster_id"]
        )
        self.assertNotEqual(endpoint_cluster_id, group["cluster_id"])
        self.assertFalse(is_nonzero_unsigned_long_decimal(group["cluster_id"]))
        backend_cluster_id_example = "hbase-cluster-uuid"
        table_group_cluster_id_example = str(MAX_UNSIGNED_LONG)
        self.assertNotEqual(backend_cluster_id_example, table_group_cluster_id_example)
        self.assertFalse(is_nonzero_unsigned_long_decimal(backend_cluster_id_example))
        self.assertTrue(is_nonzero_unsigned_long_decimal(table_group_cluster_id_example))
        self.assertTrue(is_nonzero_unsigned_long_decimal("+1"))
        for invalid in (
            "0",
            "+0",
            "-1",
            str(MAX_UNSIGNED_LONG + 1),
            backend_cluster_id_example,
            "replace-with-actual-hbase-cluster-id",
        ):
            with self.subTest(cluster_id=invalid):
                self.assertFalse(is_nonzero_unsigned_long_decimal(invalid))
        self.assertIs(group["enabled"], True)

    def test_docs_state_scope_credentials_and_shutdown(self) -> None:
        development = (DOCS / "development.md").read_text(encoding="utf-8")
        secure = (DOCS / "secure.md").read_text(encoding="utf-8")
        self.assertRegex(development, r"(?i)无认证")
        self.assertIn("127.0.0.1", development)
        self.assertIn("Ctrl-C", development)
        self.assertIn("替换单引号内的整个占位符（包括 `sha256:` 前缀）", development)
        self.assertIn("--confirm-plan 'sha256:<64位小写十六进制摘要>'", development)
        self.assertIn("UNIMPLEMENTED", development)
        self.assertIn("kerberos-password", secure)
        self.assertIn("secret://", secure)
        self.assertIn(
            "`KERBEROS_KEYTAB` 引用指向原始 keytab 文件，不采用此文本格式", secure
        )
        self.assertIn("恰好 32 个随机字节的原始 key", secure)
        self.assertIn("业务表组的持久身份", secure)
        self.assertIn("HBase 后端集群 ID", secure)
        self.assertIn("不要把 HBase 后端 ID 复制到清单", secure)
        self.assertIn("ClusterMetrics.Option.CLUSTER_ID", secure)
        self.assertIn("已完成的受控 bootstrap 输出", secure)
        self.assertIn("Long.parseUnsignedLong", secure)
        self.assertIn("UNIMPLEMENTED", secure)
        self.assertIn("不宣称真实 KDC/HBase 验收", secure)
        for command in ("m3-admin.sh", "runtime-server.sh"):
            self.assertTrue((ROOT / "scripts/dev" / command).is_file())
        for document in (DOCS / "development.md", DOCS / "secure.md"):
            for target in re.findall(r"\]\(([^)]+)\)", document.read_text(encoding="utf-8")):
                if target.startswith(("https://", "http://", "#")):
                    continue
                local_target = target.split("#", 1)[0]
                self.assertTrue((document.parent / local_target).resolve().is_file(), target)

    def test_examples_contain_no_embedded_secret_or_private_machine_path(self) -> None:
        files = [*CONFIGS.glob("*.json"), *DOCS.glob("*.md")]
        for path in files:
            content = path.read_text(encoding="utf-8")
            with self.subTest(path=path.relative_to(ROOT)):
                self.assertNotRegex(content, r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")
                self.assertNotRegex(content, r"(?i)(?:^|[\s\"'])/(?:Users/[^/]+/|home/[^/]+/|private/var/)")
        secure = parse_json(CONFIGS / "secure-server.json")
        self.assertTrue(all("password" not in key.lower() for key in secure["authentication"]))
        self.assertTrue(all("secret://" in value for value in (
            secure["authentication"]["auth_control"]["identity"]["credential_reference"],
            secure["authentication"]["credential_key_ring"]["keys"][0]["secret_reference"],
        )))


if __name__ == "__main__":
    unittest.main(verbosity=2)
