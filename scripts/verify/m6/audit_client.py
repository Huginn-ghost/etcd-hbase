"""Bounded R10 Range option classification and error-chain validation."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from enum import StrEnum
from typing import Any

from .common import M6VerificationError, require_non_sensitive


class RangeOptionClass(StrEnum):
    EXACT_GET = "exact_get"
    UNLIMITED_RANGE = "unlimited_range"
    LIMITED_RANGE = "limited_range"
    EXACT_COUNT_ONLY = "exact_count_only"
    RANGE_COUNT_ONLY_LIMIT_1 = "range_count_only_limit_1"
    RANGE_COUNT_ONLY_OTHER_REJECTED = "range_count_only_other_rejected"
    REVISION_FILTERED_RANGE = "revision_filtered_range"


RANGE_AUDIT_FIELDS = tuple(member.value for member in RangeOptionClass)
ERROR_CHAIN_FIELDS = (
    "fault_injected", "hbase_cause", "service_category", "grpc_code",
    "grpc_description", "client_sentinel", "consumer_component", "consumer_outcome",
)
_RANGE_FIELDS = {
    "key", "range_end", "limit", "revision", "sort_order", "sort_target", "serializable",
    "keys_only", "count_only", "min_mod_revision", "max_mod_revision",
    "min_create_revision", "max_create_revision",
}
MAX_RANGE_BOUNDARY_BYTES = 8 << 20


def _integer_option(options: Mapping[str, Any], name: str) -> int:
    value = options.get(name, 0)
    if type(value) is not int or not -(1 << 63) <= value < (1 << 63):
        raise M6VerificationError("Range option has an invalid numeric value")
    return value


def _bytes_option(options: Mapping[str, Any], name: str) -> bytes:
    value = options.get(name, b"")
    if isinstance(value, bytes):
        if len(value) > MAX_RANGE_BOUNDARY_BYTES:
            raise M6VerificationError("Range key boundary exceeds the safe limit")
        return value
    if isinstance(value, str):
        if len(value) > MAX_RANGE_BOUNDARY_BYTES:
            raise M6VerificationError("Range key boundary exceeds the safe limit")
        try:
            return value.encode("utf-8")
        except UnicodeEncodeError as error:
            raise M6VerificationError("Range key boundary is not valid Unicode") from error
    raise M6VerificationError("Range option has an invalid key boundary")


def classify_range_options(options: Mapping[str, Any]) -> RangeOptionClass:
    """Classify one Range request without retaining or returning key material."""
    if not isinstance(options, Mapping):
        raise M6VerificationError("Range options must be a mapping")
    if set(options) - _RANGE_FIELDS:
        raise M6VerificationError("Range options contain unsupported fields")
    count_only = options.get("count_only", False)
    if type(count_only) is not bool:
        raise M6VerificationError("count_only must be boolean")
    key = _bytes_option(options, "key")
    range_end = _bytes_option(options, "range_end")
    limit = _integer_option(options, "limit")
    for field in ("serializable", "keys_only"):
        if field in options and type(options[field]) is not bool:
            raise M6VerificationError("Range boolean option has an invalid value")
    sort_order = options.get("sort_order", 0)
    sort_target = options.get("sort_target", 0)
    if not ((type(sort_order) is int and sort_order == 0) or sort_order == "NONE"):
        raise M6VerificationError("sorted Range requests are outside the R10 audit shape")
    if not ((type(sort_target) is int and sort_target == 0) or sort_target == "KEY"):
        raise M6VerificationError("sorted Range requests are outside the R10 audit shape")
    if not key and not range_end:
        raise M6VerificationError("Range request start key must not be empty")
    revision_names = (
        "revision", "min_mod_revision", "max_mod_revision",
        "min_create_revision", "max_create_revision",
    )
    has_revision_filter = _integer_option(options, "revision") > 0 or any(
        _integer_option(options, name) != 0 for name in revision_names[1:])
    if has_revision_filter:
        return RangeOptionClass.REVISION_FILTERED_RANGE
    if count_only:
        if not range_end:
            return RangeOptionClass.EXACT_COUNT_ONLY
        if limit == 1:
            return RangeOptionClass.RANGE_COUNT_ONLY_LIMIT_1
        return RangeOptionClass.RANGE_COUNT_ONLY_OTHER_REJECTED
    if not range_end:
        return RangeOptionClass.EXACT_GET
    if range_end == b"\x00":
        return RangeOptionClass.UNLIMITED_RANGE
    if not key:
        raise M6VerificationError("range start key must not be empty")
    return RangeOptionClass.LIMITED_RANGE


def empty_range_audit() -> dict[str, int | bool]:
    return {**{name: 0 for name in RANGE_AUDIT_FIELDS},
            "unexpected_total_count_dependency_detected": False}


def audit_range_options(
    requests: Iterable[Mapping[str, Any]],
    *,
    unexpected_total_count_dependency_detected: bool = False,
) -> dict[str, int | bool]:
    if type(unexpected_total_count_dependency_detected) is not bool:
        raise M6VerificationError("total-count dependency flag must be boolean")
    counts: Counter[str] = Counter()
    seen = 0
    for options in requests:
        seen += 1
        if seen > 1_000_000:
            raise M6VerificationError("Range capture exceeds the request limit")
        counts[classify_range_options(options).value] += 1
    return {**{name: counts[name] for name in RANGE_AUDIT_FIELDS},
            "unexpected_total_count_dependency_detected": unexpected_total_count_dependency_detected}


def parse_r10_range_summary(summary: Mapping[str, Any]) -> dict[str, int | bool]:
    """Accept either fixed-dimension counters or a bounded list of request options."""
    if not isinstance(summary, Mapping):
        raise M6VerificationError("R10 summary must be a mapping")
    if "requests" in summary:
        if set(summary) - {"requests", "unexpected_total_count_dependency_detected"}:
            raise M6VerificationError("R10 request summary contains unknown fields")
        requests = summary["requests"]
        if not isinstance(requests, list):
            raise M6VerificationError("R10 requests must be an array")
        return audit_range_options(
            requests,
            unexpected_total_count_dependency_detected=summary.get(
                "unexpected_total_count_dependency_detected", False),
        )

    expected = {*RANGE_AUDIT_FIELDS, "unexpected_total_count_dependency_detected"}
    if set(summary) != expected:
        raise M6VerificationError("R10 counter summary has an invalid field set")
    result: dict[str, int | bool] = {}
    for name in RANGE_AUDIT_FIELDS:
        value = summary[name]
        if type(value) is not int or value < 0:
            raise M6VerificationError("R10 counters must be non-negative integers")
        result[name] = value
    dependency = summary["unexpected_total_count_dependency_detected"]
    if type(dependency) is not bool:
        raise M6VerificationError("total-count dependency flag must be boolean")
    result["unexpected_total_count_dependency_detected"] = dependency
    return result


def validate_error_chain(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping) or set(value) != set(ERROR_CHAIN_FIELDS):
        raise M6VerificationError("error chain must contain all five-layer fields")
    normalized: dict[str, str] = {}
    for field in ERROR_CHAIN_FIELDS:
        item = value[field]
        if not isinstance(item, str) or not item.strip():
            raise M6VerificationError("error chain fields must be non-empty strings")
        normalized[field] = item
    require_non_sensitive(normalized)
    return normalized
