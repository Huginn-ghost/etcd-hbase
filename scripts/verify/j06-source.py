#!/usr/bin/env python3
"""Capture the actual checkout without assuming a full local Git clone in CI."""
import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def git(root, *arguments, optional=False):
    result = subprocess.run(["git", "-C", str(root), *arguments], text=True, capture_output=True)
    if result.returncode:
        if optional:
            return None
        raise ValueError("source metadata cannot be inspected")
    return result.stdout.strip()


def revision(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{40}", value):
        raise ValueError("source revision is invalid")
    return value


def remote_target_ref(root, base_ref):
    if not isinstance(base_ref, str) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._/-]*", base_ref) or ".." in base_ref:
        raise ValueError("pull request base ref is invalid")
    remote_ref = f"refs/remotes/origin/{base_ref}"
    target = git(root, "rev-parse", "--verify", "-q", remote_ref, optional=True)
    if target is not None:
        return target
    result = subprocess.run(
        ["git", "-C", str(root), "fetch", "--quiet", "--no-tags", "origin",
         f"+refs/heads/{base_ref}:{remote_ref}"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    if result.returncode:
        raise ValueError("pull request integration target cannot be fetched")
    target = git(root, "rev-parse", "--verify", "-q", remote_ref, optional=True)
    if target is None:
        raise ValueError("pull request integration target cannot be fetched")
    return target


def git_ancestor(root, base, descendant):
    result = subprocess.run(
        ["git", "-C", str(root), "merge-base", "--is-ancestor", base, descendant],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    return result.returncode == 0


def matches_pull_request_integration(root, checkout, head, parents, event_base, event_base_ref):
    if checkout == head:
        return "pr-head"
    if len(parents) != 2 or parents[1] != head:
        raise ValueError("checkout does not match the pull request integration")
    integration_base = parents[0]
    if integration_base != event_base:
        if git(root, "cat-file", "-e", f"{event_base}^{{commit}}", optional=True) is None:
            target = remote_target_ref(root, event_base_ref)
            if git(root, "cat-file", "-e", f"{event_base}^{{commit}}", optional=True) is None:
                if not git_ancestor(root, integration_base, target):
                    raise ValueError("pull request integration base does not follow the event base")
            elif not git_ancestor(root, event_base, integration_base):
                raise ValueError("pull request integration base does not follow the event base")
        elif not git_ancestor(root, event_base, integration_base):
            raise ValueError("pull request integration base does not follow the event base")
    return "pr-merge"


def capture(root, event=None):
    checkout = revision(git(root, "rev-parse", "HEAD"))
    parents = [revision(line.split()[1]) for line in git(root, "cat-file", "-p", checkout).split("\n\n", 1)[0].splitlines() if line.startswith("parent ")]
    pull_request = event.get("pull_request") if event is not None else None
    if pull_request is not None:
        base = revision(pull_request["base"]["sha"])
        head = revision(pull_request["head"]["sha"])
        checkout_kind = matches_pull_request_integration(
            root, checkout, head, parents, base, pull_request["base"].get("ref"),
        )
    else:
        base = git(root, "rev-parse", "--verify", "-q", "refs/remotes/origin/main", optional=True) if event is None else None
        head = checkout
        checkout_kind = "local" if event is None else "ci-non-pr"
    return {"head": checkout, "checkout": checkout, "pr_head": head, "base": base,
            "checkout_kind": checkout_kind, "parents": parents,
            "tracked_dirty": bool(git(root, "status", "--porcelain", "--untracked-files=no")),
            "started_at": datetime.datetime.now(datetime.timezone.utc).isoformat()}


def main():
    root = Path(__file__).resolve().parents[2]
    event_path = os.environ.get("GITHUB_EVENT_PATH")
    event = json.loads(Path(event_path).read_text()) if event_path else None
    metadata = capture(root, event)
    (Path(sys.argv[1]) / "source.json").write_text(json.dumps(metadata, indent=2) + "\n")


if __name__ == "__main__":
    main()
