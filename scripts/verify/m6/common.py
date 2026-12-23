"""Fail-closed file and sensitive-data helpers shared by M6 verifiers."""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import stat
import sys
from pathlib import Path
from typing import Any

MAX_INPUT_BYTES = 8 << 20
MAX_OUTPUT_BYTES = 8 << 20


class M6VerificationError(ValueError):
    """An input or artifact violated an M6 verification contract."""


_SENSITIVE_PATTERNS = (
    re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----", re.IGNORECASE),
    re.compile(r"\bbearer\s+(?!\[REDACTED\])\S+", re.IGNORECASE),
    re.compile(r"\bpassword\b[\"']?\s*(?:=|:)", re.IGNORECASE),
    re.compile(r"/Users/", re.IGNORECASE),
    re.compile(r"\b(?:[a-z0-9-]+\.)+(?:local|internal|corp|lan|home|private|intranet|cluster)\b",
               re.IGNORECASE),
)


def sensitive_findings(value: Any) -> tuple[str, ...]:
    """Return names of matched sensitive patterns without returning their contents."""
    if isinstance(value, (dict, list, tuple)):
        text = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
    elif isinstance(value, bytes):
        text = value.decode("utf-8", errors="replace")
    else:
        text = str(value)
    names = ("private_key", "bearer_token", "password", "personal_path", "private_domain")
    return tuple(name for name, pattern in zip(names, _SENSITIVE_PATTERNS, strict=True)
                 if pattern.search(text))


def require_non_sensitive(value: Any) -> None:
    findings = sensitive_findings(value)
    if findings:
        raise M6VerificationError("sensitive content is not allowed")


def path_without_symlinks(path: str | os.PathLike[str]) -> Path:
    """Check the caller's path components before resolving platform aliases."""
    try:
        candidate = Path(path)
    except (TypeError, ValueError, OSError) as error:
        raise M6VerificationError("file path is invalid") from error
    absolute = candidate if candidate.is_absolute() else Path.cwd() / candidate
    current = Path(absolute.anchor)
    components = absolute.parts[1:]
    try:
        for index, component in enumerate(components):
            current /= component
            if not current.is_symlink():
                continue
            platform_root_alias = (
                index < len(components) - 1
                and current == Path("/var")
                and current.resolve() == Path("/private/var")
            )
            if not platform_root_alias:
                raise M6VerificationError("file path must not contain symbolic links")
        return Path(os.path.realpath(absolute, strict=False))
    except M6VerificationError:
        raise
    except (OSError, ValueError) as error:
        raise M6VerificationError("file path could not be resolved safely") from error


def _open_parent_directory(path: Path, *, reject_symlinks: bool = True) -> int:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    descriptor: int | None = None
    try:
        descriptor = os.open(path.anchor, flags)
        for component in path.parent.parts[1:]:
            metadata = os.stat(component, dir_fd=descriptor, follow_symlinks=False)
            if reject_symlinks and stat.S_ISLNK(metadata.st_mode):
                raise M6VerificationError("file path must not contain symbolic links")
            next_descriptor = os.open(component, flags, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = next_descriptor
        return descriptor
    except M6VerificationError:
        if descriptor is not None:
            os.close(descriptor)
        raise
    except OSError as error:
        if descriptor is not None:
            os.close(descriptor)
        raise M6VerificationError("file path could not be opened without following symlinks") from error


def _reject_final_symlink(path: Path, parent_descriptor: int) -> None:
    try:
        metadata = os.stat(path.name, dir_fd=parent_descriptor, follow_symlinks=False)
    except FileNotFoundError:
        return
    except OSError as error:
        raise M6VerificationError("file target could not be checked safely") from error
    if stat.S_ISLNK(metadata.st_mode):
        raise M6VerificationError("file target must not be a symbolic link")


def read_bytes_safely(path: str | os.PathLike[str], *, max_bytes: int = MAX_INPUT_BYTES) -> bytes:
    """Read a regular file without following symlinks or exceeding the byte limit."""
    if type(max_bytes) is not int or max_bytes < 0:
        raise M6VerificationError("invalid file size limit")
    candidate = path_without_symlinks(path)
    parent_descriptor = _open_parent_directory(candidate)
    flags = os.O_RDONLY | os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0)
    try:
        _reject_final_symlink(candidate, parent_descriptor)
        descriptor = os.open(candidate.name, flags, dir_fd=parent_descriptor)
    except M6VerificationError:
        os.close(parent_descriptor)
        raise
    except (OSError, ValueError) as error:
        os.close(parent_descriptor)
        raise M6VerificationError("file could not be opened safely") from error
    try:
        metadata = os.fstat(descriptor)
        if not stat.S_ISREG(metadata.st_mode):
            raise M6VerificationError("input must be a regular file")
        if metadata.st_size > max_bytes:
            raise M6VerificationError("input exceeds the size limit")
        chunks: list[bytes] = []
        total = 0
        while total <= max_bytes:
            chunk = os.read(descriptor, min(65536, max_bytes + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        if total > max_bytes:
            raise M6VerificationError("input exceeds the size limit")
        return b"".join(chunks)
    except OSError as error:
        raise M6VerificationError("file could not be read safely") from error
    finally:
        os.close(descriptor)
        os.close(parent_descriptor)


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise M6VerificationError("JSON contains duplicate object keys")
        result[key] = value
    return result


def _reject_nonstandard_number(value: str) -> None:
    raise M6VerificationError("JSON contains a non-finite number")


def read_json_safely(path: str | os.PathLike[str], *, max_bytes: int = MAX_INPUT_BYTES) -> Any:
    return parse_json_safely(read_bytes_safely(path, max_bytes=max_bytes))


def parse_json_safely(raw: bytes) -> Any:
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys,
                           parse_constant=_reject_nonstandard_number)
    except (UnicodeDecodeError, ValueError, RecursionError) as error:
        raise M6VerificationError("input is not valid UTF-8 JSON") from error
    require_non_sensitive(value)
    return value


def sha256_bytes(content: bytes) -> str:
    if not isinstance(content, bytes):
        raise M6VerificationError("SHA-256 input must be bytes")
    return hashlib.sha256(content).hexdigest()


def sha256_file(path: str | os.PathLike[str], *, max_bytes: int = MAX_INPUT_BYTES) -> str:
    return sha256_bytes(read_bytes_safely(path, max_bytes=max_bytes))


def _remove_temporary_file(parent_descriptor: int, temporary_name: str,
                           active_error: BaseException | None) -> None:
    try:
        os.unlink(temporary_name, dir_fd=parent_descriptor)
    except FileNotFoundError:
        return
    except OSError as error:
        if active_error is None:
            raise M6VerificationError("temporary JSON artifact could not be removed") from error
        active_error.add_note("Temporary JSON artifact cleanup failed.")


def write_json_atomic(path: str | os.PathLike[str], value: Any) -> None:
    """Atomically write UTF-8 JSON as mode 0600, refusing unsafe path components."""
    require_non_sensitive(value)
    try:
        encoded = (json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True,
                              allow_nan=False) + "\n").encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError, RecursionError) as error:
        raise M6VerificationError("JSON value cannot be serialized safely") from error
    if len(encoded) > MAX_OUTPUT_BYTES:
        raise M6VerificationError("JSON output exceeds the size limit")
    destination = path_without_symlinks(path)
    parent_descriptor = _open_parent_directory(destination, reject_symlinks=False)
    temporary_name = f".{destination.name}.{secrets.token_hex(8)}.tmp"
    descriptor: int | None = None
    temporary_created = False
    try:
        try:
            target = os.stat(destination.name, dir_fd=parent_descriptor, follow_symlinks=False)
        except FileNotFoundError:
            target = None
        if target is not None and not stat.S_ISREG(target.st_mode):
            raise M6VerificationError("output target must be a regular file")
        descriptor = os.open(temporary_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL |
                             getattr(os, "O_NOFOLLOW", 0), 0o600, dir_fd=parent_descriptor)
        temporary_created = True
        with os.fdopen(descriptor, "wb", closefd=True) as stream:
            descriptor = None
            stream.write(encoded)
            stream.flush()
            os.fchmod(stream.fileno(), 0o600)
            os.fsync(stream.fileno())
        os.replace(temporary_name, destination.name, src_dir_fd=parent_descriptor,
                   dst_dir_fd=parent_descriptor)
        temporary_created = False
        os.chmod(destination.name, 0o600, dir_fd=parent_descriptor, follow_symlinks=False)
        os.fsync(parent_descriptor)
    except M6VerificationError:
        raise
    except OSError as error:
        raise M6VerificationError("JSON artifact could not be written safely") from error
    finally:
        try:
            if descriptor is not None:
                os.close(descriptor)
            if temporary_created:
                _remove_temporary_file(parent_descriptor, temporary_name, sys.exc_info()[1])
        finally:
            os.close(parent_descriptor)
