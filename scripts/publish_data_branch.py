#!/usr/bin/env python3
"""Publish one source-owned snapshot into the append-only ``data`` branch."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

MAX_FILE_BYTES = 90 * 1024 * 1024
MAX_SNAPSHOT_BYTES = 256 * 1024 * 1024


class PublishError(RuntimeError):
    """A bounded, safe-to-print publication failure."""


def _git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )
    if check and result.returncode:
        command = args[0].upper().replace("-", "_")
        raise PublishError(f"GIT_{command}_FAILED")
    return result


def _target_parts(value: str) -> tuple[str, ...]:
    if not value or "\\" in value or value.startswith("/"):
        raise PublishError("INVALID_TARGET_PATH")
    raw_parts = value.split("/")
    if any(part in {"", ".", ".."} for part in raw_parts):
        raise PublishError("INVALID_TARGET_PATH")
    if any(
        not part.replace("-", "").replace("_", "").replace(".", "").isalnum()
        for part in raw_parts
    ):
        raise PublishError("INVALID_TARGET_PATH")

    parts = tuple(raw_parts)
    if parts[:2] == ("arthikamf", "am"):
        return parts
    if parts[0] == "datasets" and len(parts) >= 5:
        return parts
    raise PublishError("TARGET_OUTSIDE_DATA_NAMESPACE")


def _validate_source(source: Path) -> Path:
    if source.is_symlink():
        raise PublishError("SOURCE_ROOT_IS_SYMLINK")
    try:
        resolved = source.resolve(strict=True)
    except OSError as exc:
        raise PublishError("SOURCE_DIRECTORY_UNAVAILABLE") from exc
    if not resolved.is_dir():
        raise PublishError("SOURCE_NOT_DIRECTORY")
    if not any(resolved.iterdir()):
        raise PublishError("SOURCE_EMPTY")
    total_bytes = 0
    for path in resolved.rglob("*"):
        if (
            path.is_symlink()
            or path.name.startswith(".")
            or not (path.is_dir() or path.is_file())
        ):
            raise PublishError("SOURCE_CONTAINS_UNSUPPORTED_FILE")
        if path.is_file():
            metadata = path.stat()
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_mode & 0o111:
                raise PublishError("SOURCE_CONTAINS_UNSAFE_FILE")
            if metadata.st_size > MAX_FILE_BYTES:
                raise PublishError("SOURCE_FILE_EXCEEDS_GIT_LIMIT")
            total_bytes += metadata.st_size
            if total_bytes > MAX_SNAPSHOT_BYTES:
                raise PublishError("SNAPSHOT_EXCEEDS_GIT_BUDGET")
    return resolved


def _validate_manifest(source: Path) -> None:
    manifest = source / "manifest.json"
    if not manifest.is_file() or manifest.is_symlink():
        raise PublishError("SNAPSHOT_MANIFEST_MISSING")
    try:
        value = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise PublishError("SNAPSHOT_MANIFEST_INVALID") from exc
    if not isinstance(value, dict):
        raise PublishError("SNAPSHOT_MANIFEST_INVALID")


def _same_tree(source: Path, target: Path) -> bool:
    source_files = {
        path.relative_to(source).as_posix(): path
        for path in source.rglob("*")
        if path.is_file()
    }
    target_files: dict[str, Path] = {}
    for path in target.rglob("*"):
        if (
            path.is_symlink()
            or path.name.startswith(".")
            or not (path.is_dir() or path.is_file())
        ):
            raise PublishError("TARGET_CONTAINS_UNSUPPORTED_FILE")
        if path.is_file():
            metadata = path.stat()
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_mode & 0o111:
                raise PublishError("TARGET_CONTAINS_UNSAFE_FILE")
            target_files[path.relative_to(target).as_posix()] = path
    return source_files.keys() == target_files.keys() and all(
        source_files[name].read_bytes() == target_files[name].read_bytes()
        for name in source_files
    )


def _replace_snapshot(
    source: Path, target: Path, repo: Path, *, require_manifest: bool
) -> None:
    source = _validate_source(source)
    if require_manifest:
        _validate_manifest(source)
    repo = repo.resolve(strict=True)
    for ancestor in (target, *target.parents):
        if ancestor == repo.parent:
            break
        if ancestor.exists() and ancestor.is_symlink():
            raise PublishError("TARGET_PATH_CONTAINS_SYMLINK")
    target_parent = target.parent
    target_parent.mkdir(parents=True, exist_ok=True)
    resolved_parent = target_parent.resolve(strict=True)
    if not resolved_parent.is_relative_to(repo):
        raise PublishError("TARGET_ESCAPES_REPOSITORY")
    if target.exists() and target.is_symlink():
        raise PublishError("TARGET_IS_SYMLINK")
    if require_manifest and target.exists():
        if not target.is_dir():
            raise PublishError("SNAPSHOT_PATH_ALREADY_EXISTS")
        if not _same_tree(source, target):
            raise PublishError("SNAPSHOT_PATH_IMMUTABLE")
    resolved_target = target.resolve(strict=False)
    if (
        source == resolved_target
        or source.is_relative_to(resolved_target)
        or resolved_target.is_relative_to(source)
    ):
        raise PublishError("SOURCE_OVERLAPS_TARGET")

    staging = Path(tempfile.mkdtemp(prefix=".data-publish-", dir=target_parent))
    staged_tree = staging / "new"
    backup_tree = staging / "old"
    moved_old = False
    try:
        shutil.copytree(source, staged_tree, copy_function=shutil.copy2)
        if target.exists():
            target.rename(backup_tree)
            moved_old = True
        try:
            staged_tree.rename(target)
        except OSError:
            if moved_old and backup_tree.exists() and not target.exists():
                backup_tree.rename(target)
                moved_old = False
            raise
    except OSError as exc:
        raise PublishError("SNAPSHOT_COPY_FAILED") from exc
    finally:
        shutil.rmtree(staging, ignore_errors=False)


def _publish(repo: Path, target: str, message: str, attempts: int) -> str:
    branch = _git(repo, "branch", "--show-current").stdout.strip()
    if branch != "data":
        raise PublishError("CHECKOUT_IS_NOT_DATA_BRANCH")

    _git(repo, "config", "user.name", "github-actions[bot]")
    _git(repo, "config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com")
    _git(repo, "add", "-A", "--", target)
    staged = _git(repo, "diff", "--cached", "--quiet", "--", target, check=False)
    if staged.returncode == 0:
        return "no_change"
    if staged.returncode != 1:
        raise PublishError("GIT_DIFF_FAILED")

    _git(repo, "commit", "-m", message)
    for attempt in range(1, attempts + 1):
        push = _git(repo, "push", "origin", "HEAD:refs/heads/data", check=False)
        if push.returncode == 0:
            return _git(repo, "rev-parse", "HEAD").stdout.strip()

        _git(repo, "fetch", "origin", "refs/heads/data")
        remote_is_ancestor = _git(
            repo, "merge-base", "--is-ancestor", "FETCH_HEAD", "HEAD", check=False
        )
        if remote_is_ancestor.returncode == 1:
            rebase = _git(repo, "rebase", "FETCH_HEAD", check=False)
            if rebase.returncode:
                _git(repo, "rebase", "--abort", check=False)
                raise PublishError("DATA_BRANCH_PATH_CONFLICT")
        elif remote_is_ancestor.returncode != 0:
            raise PublishError("DATA_BRANCH_ANCESTRY_CHECK_FAILED")

        if attempt < attempts:
            time.sleep(min(attempt, 3))

    raise PublishError("DATA_BRANCH_PUSH_RETRIES_EXHAUSTED")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True, help="Checkout of the data branch")
    parser.add_argument("--source", type=Path, required=True, help="Validated snapshot directory")
    parser.add_argument("--target", required=True, help="Source-owned path within the data branch")
    parser.add_argument("--message", help="Short commit message without source payload data")
    parser.add_argument("--attempts", type=int, default=5)
    args = parser.parse_args(argv)
    if not 1 <= args.attempts <= 5:
        parser.error("--attempts must be between 1 and 5")

    try:
        parts = _target_parts(args.target)
        repo = args.repo.resolve(strict=True)
        target = repo.joinpath(*parts)
        _replace_snapshot(
            args.source, target, repo, require_manifest=parts[0] == "datasets"
        )

        message = args.message or f"Publish data snapshot {args.target}"
        if (
            not message.strip()
            or len(message) > 160
            or any(ord(char) < 32 for char in message)
        ):
            raise PublishError("INVALID_COMMIT_MESSAGE")
        result = _publish(repo, "/".join(parts), message, args.attempts)
    except PublishError as exc:
        print(f"ERROR {exc}", file=sys.stderr)
        return 1
    except OSError:
        print("ERROR LOCAL_FILESYSTEM_FAILURE", file=sys.stderr)
        return 1

    if result == "no_change":
        print(f"DATA_BRANCH_NO_CHANGE path={args.target}")
    else:
        print(f"DATA_BRANCH_PUBLISHED path={args.target} commit={result}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
