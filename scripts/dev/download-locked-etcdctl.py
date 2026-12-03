#!/usr/bin/env python3
"""Download the pinned etcdctl v3.5.23 binary for the current host."""

from __future__ import annotations

import argparse
import hashlib
import os
import platform
import sys
import tarfile
import tempfile
import urllib.request
import zipfile
from pathlib import Path


VERSION = "3.5.23"
BASE_URL = f"https://storage.googleapis.com/etcd/v{VERSION}"

# SHA-256 values are pinned from the etcd v3.5.23 release SHA256SUMS file.
ARCHIVES = {
    ("darwin", "amd64"): (
        f"etcd-v{VERSION}-darwin-amd64.zip",
        "5094fdf5fc2799810afeed700047ef2cc11390fe55e3b27ff58aa47f1f5bbc12",
        "zip",
    ),
    ("darwin", "arm64"): (
        f"etcd-v{VERSION}-darwin-arm64.zip",
        "ab135fa17e7d4d39eb761556a9dc980abdd2ae8a9c153dfff8170d3a4078506f",
        "zip",
    ),
    ("linux", "amd64"): (
        f"etcd-v{VERSION}-linux-amd64.tar.gz",
        "8b50d62d38cb2de005b42227dd14b33f6e01758970f248f9257789ecfaf634c9",
        "tar.gz",
    ),
    ("linux", "arm64"): (
        f"etcd-v{VERSION}-linux-arm64.tar.gz",
        "d95118595a9556a29775f99c1ef2ee16f6be113df76b7178643a2bfd6a6f37c3",
        "tar.gz",
    ),
}


def current_archive() -> tuple[str, str, str]:
    operating_system = platform.system().lower()
    machine = platform.machine().lower()
    architecture = {
        "x86_64": "amd64",
        "aarch64": "arm64",
        "arm64": "arm64",
        "amd64": "amd64",
    }.get(machine)
    try:
        return ARCHIVES[(operating_system, architecture or "")]
    except KeyError as error:
        raise ValueError(
            f"etcdctl v{VERSION} is not pinned for {operating_system}/{machine}"
        ) from error


def copy_member(archive: Path, archive_format: str, member_name: str, output: Path) -> None:
    if archive_format == "zip":
        with zipfile.ZipFile(archive) as source:
            member = source.getinfo(member_name)
            if member.is_dir():
                raise ValueError("pinned etcdctl archive member is not a file")
            with source.open(member) as input_stream, output.open("wb") as output_stream:
                while chunk := input_stream.read(1024 * 1024):
                    output_stream.write(chunk)
            return

    with tarfile.open(archive, mode="r:gz") as source:
        member = source.getmember(member_name)
        if not member.isfile():
            raise ValueError("pinned etcdctl archive member is not a regular file")
        input_stream = source.extractfile(member)
        if input_stream is None:
            raise ValueError("pinned etcdctl archive member could not be read")
        with input_stream, output.open("wb") as output_stream:
            while chunk := input_stream.read(1024 * 1024):
                output_stream.write(chunk)


def download_binary(destination: Path, filename: str, expected_sha256: str,
                    archive_format: str) -> str:
    destination.parent.mkdir(parents=True, exist_ok=True)
    archive_path: Path | None = None
    binary_path: Path | None = None
    digest = hashlib.sha256()
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb", dir=destination.parent, prefix=f"{destination.name}.archive.",
            delete=False,
        ) as temporary_archive:
            archive_path = Path(temporary_archive.name)
            request = urllib.request.Request(
                f"{BASE_URL}/{filename}", headers={"User-Agent": "etcd-hbase-ci"}
            )
            with urllib.request.urlopen(request, timeout=60) as response:
                while chunk := response.read(1024 * 1024):
                    temporary_archive.write(chunk)
                    digest.update(chunk)

        actual_sha256 = digest.hexdigest()
        if actual_sha256 != expected_sha256:
            raise ValueError(
                f"etcdctl archive SHA-256 mismatch: expected {expected_sha256}, "
                f"received {actual_sha256}"
            )

        member_name = f"etcd-v{VERSION}-{platform.system().lower()}-"
        member_name += "amd64" if "amd64" in filename else "arm64"
        member_name += "/etcdctl"
        with tempfile.NamedTemporaryFile(
            mode="wb", dir=destination.parent, prefix=f"{destination.name}.binary.",
            delete=False,
        ) as temporary_binary:
            binary_path = Path(temporary_binary.name)
        copy_member(archive_path, archive_format, member_name, binary_path)
        os.chmod(binary_path, 0o755)
        os.replace(binary_path, destination)
        binary_path = None
        return actual_sha256
    finally:
        if archive_path is not None:
            archive_path.unlink(missing_ok=True)
        if binary_path is not None:
            binary_path.unlink(missing_ok=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True,
                        help="destination path for the verified etcdctl binary")
    arguments = parser.parse_args()

    try:
        filename, expected_sha256, archive_format = current_archive()
        destination = arguments.output.expanduser().absolute()
        actual_sha256 = download_binary(destination, filename, expected_sha256, archive_format)
    except (OSError, ValueError, KeyError, zipfile.BadZipFile, tarfile.TarError) as error:
        parser.error(f"could not install locked etcdctl v{VERSION}: {error}")

    print(f"verified etcdctl v{VERSION} archive SHA-256 {actual_sha256}", file=sys.stderr)
    print(destination)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
