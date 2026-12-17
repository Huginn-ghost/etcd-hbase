#!/usr/bin/env python3
"""Seed J09's isolated Maven repository with cached external release artifacts."""
import os
from pathlib import Path
import shutil
import sys


def seed(source: Path, destination: Path) -> int:
    source = source.absolute()
    destination = destination.absolute()
    if source == destination or destination.is_relative_to(source) or source.is_relative_to(destination):
        raise ValueError("Maven cache source and isolated repository must not overlap")
    if not source.exists():
        return 0
    if source.is_symlink() or not source.is_dir():
        raise ValueError("Maven cache source must be a directory")
    if destination.is_symlink() or destination.exists() and not destination.is_dir():
        raise ValueError("isolated Maven repository must be a directory")
    destination.mkdir(parents=True, exist_ok=True)
    copied = 0
    for parent, dirs, files in os.walk(source, followlinks=False):
        parent = Path(parent)
        relative = parent.relative_to(source)
        dirs[:] = [name for name in dirs if not (parent / name).is_symlink()
                   and not name.endswith("-SNAPSHOT")
                   and relative / name != Path("io/etcdhbase")]
        if not files:
            continue
        target = destination / relative
        # A local repository may already exist on developer machines. Never follow its links.
        for part in (destination, *[destination / Path(*relative.parts[:i])
                                    for i in range(1, len(relative.parts) + 1)]):
            if part.is_symlink():
                raise ValueError("isolated Maven repository contains a symbolic link")
        target.mkdir(parents=True, exist_ok=True)
        for name in files:
            item = parent / name
            output = target / name
            if item.is_symlink() or not item.is_file() or name.endswith((".lastUpdated", ".lock")):
                continue
            if output.is_symlink():
                raise ValueError("isolated Maven repository contains a symbolic link")
            if not output.exists():
                shutil.copyfile(item, output)
                copied += 1
    return copied


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: seed-j09-maven-cache.py SOURCE DESTINATION")
    print(f"J09 external cache: {seed(Path(sys.argv[1]), Path(sys.argv[2]))} files seeded")
