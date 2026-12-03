from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "publish_data_branch.py"


def git(path: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(path), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def init_remote(tmp_path: Path) -> Path:
    remote = tmp_path / "origin.git"
    seed = tmp_path / "seed"
    remote.mkdir()
    seed.mkdir()
    subprocess.run(["git", "init", "--bare", "--initial-branch=data", str(remote)], check=True)
    subprocess.run(["git", "init", "--initial-branch=data", str(seed)], check=True)
    git(seed, "config", "user.name", "test")
    git(seed, "config", "user.email", "test@example.invalid")
    (seed / "README.txt").write_text("data branch\n", encoding="utf-8")
    git(seed, "add", "README.txt")
    git(seed, "commit", "-m", "Initialize data branch")
    git(seed, "remote", "add", "origin", str(remote))
    git(seed, "push", "-u", "origin", "data")
    return remote


def clone(remote: Path, target: Path) -> Path:
    subprocess.run(
        ["git", "clone", "--branch", "data", str(remote), str(target)],
        check=True,
        capture_output=True,
    )
    return target


def run_publisher(repo: Path, source: Path, target: str) -> subprocess.CompletedProcess[str]:
    env = {
        **os.environ,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_TERMINAL_PROMPT": "0",
    }
    return subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--repo",
            str(repo),
            "--source",
            str(source),
            "--target",
            target,
        ],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )


def snapshot(path: Path, content: str) -> Path:
    path.mkdir(parents=True)
    (path / "manifest.json").write_text('{"complete":true}\n', encoding="utf-8")
    (path / "payload.csv").write_text(content, encoding="utf-8")
    return path


def test_stale_writers_rebase_disjoint_source_paths(tmp_path: Path) -> None:
    remote = init_remote(tmp_path)
    writer_a = clone(remote, tmp_path / "writer-a")
    writer_b = clone(remote, tmp_path / "writer-b")
    source_a = snapshot(tmp_path / "source-a", "nse\n")
    source_b = snapshot(tmp_path / "source-b", "bse\n")

    first = run_publisher(writer_a, source_a, "datasets/equity_eod/nse/github/2026-12-03")
    second = run_publisher(writer_b, source_b, "datasets/equity_eod/bse/github/2026-12-03")

    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    git(writer_a, "fetch", "origin", "data")
    tree = git(writer_a, "ls-tree", "-r", "--name-only", "origin/data")
    assert "datasets/equity_eod/nse/github/2026-12-03/payload.csv" in tree
    assert "datasets/equity_eod/bse/github/2026-12-03/payload.csv" in tree
    assert git(writer_a, "rev-list", "--count", "origin/data") == "3"


def test_same_path_conflict_fails_without_overwriting_remote_snapshot(
    tmp_path: Path,
) -> None:
    remote = init_remote(tmp_path)
    writer_a = clone(remote, tmp_path / "writer-a")
    writer_b = clone(remote, tmp_path / "writer-b")
    first_source = snapshot(tmp_path / "source-a", "first\n")
    second_source = snapshot(tmp_path / "source-b", "second\n")
    target = "datasets/mf_nav/amfi/github/2026-12-03"

    first = run_publisher(writer_a, first_source, target)
    second = run_publisher(writer_b, second_source, target)

    assert first.returncode == 0, first.stderr
    assert second.returncode == 1
    assert "DATA_BRANCH_PATH_CONFLICT" in second.stderr
    git(writer_a, "fetch", "origin", "data")
    content = git(
        writer_a,
        "show",
        "origin/data:datasets/mf_nav/amfi/github/2026-12-03/payload.csv",
    )
    assert content == "first"


def test_existing_dataset_snapshot_path_is_immutable(tmp_path: Path) -> None:
    remote = init_remote(tmp_path)
    writer = clone(remote, tmp_path / "writer")
    target = "datasets/mf_nav/amfi/github/2026-12-03"

    first = run_publisher(writer, snapshot(tmp_path / "first", "first\n"), target)
    changed = run_publisher(writer, snapshot(tmp_path / "changed", "changed\n"), target)

    assert first.returncode == 0, first.stderr
    assert changed.returncode == 1
    assert "SNAPSHOT_PATH_IMMUTABLE" in changed.stderr
    assert git(writer, "show", f"HEAD:{target}/payload.csv") == "first"


@pytest.mark.parametrize(
    ("manifest", "error"),
    [
        (None, "SNAPSHOT_MANIFEST_MISSING"),
        ("not-json", "SNAPSHOT_MANIFEST_INVALID"),
        ("[]", "SNAPSHOT_MANIFEST_INVALID"),
    ],
)
def test_rejects_missing_or_invalid_dataset_manifest(
    tmp_path: Path, manifest: str | None, error: str
) -> None:
    remote = init_remote(tmp_path)
    writer = clone(remote, tmp_path / "writer")
    source = tmp_path / "source"
    source.mkdir()
    (source / "payload.csv").write_text("payload\n", encoding="utf-8")
    if manifest is not None:
        (source / "manifest.json").write_text(manifest, encoding="utf-8")

    result = run_publisher(writer, source, "datasets/mf_nav/amfi/github/2026-12-03")

    assert result.returncode == 1
    assert error in result.stderr


@pytest.mark.parametrize(
    ("target", "error"),
    [
        ("../outside", "INVALID_TARGET_PATH"),
        ("datasets/../../outside", "INVALID_TARGET_PATH"),
        ("unrelated/file", "TARGET_OUTSIDE_DATA_NAMESPACE"),
    ],
)
def test_rejects_targets_outside_source_namespaces(
    tmp_path: Path, target: str, error: str
) -> None:
    remote = init_remote(tmp_path)
    writer = clone(remote, tmp_path / "writer")
    source = snapshot(tmp_path / "source", "payload\n")

    result = run_publisher(writer, source, target)

    assert result.returncode == 1
    assert error in result.stderr


def test_rejects_symlinked_source_members(tmp_path: Path) -> None:
    remote = init_remote(tmp_path)
    writer = clone(remote, tmp_path / "writer")
    source = tmp_path / "source"
    source.mkdir()
    external = tmp_path / "external"
    external.write_text("outside\n", encoding="utf-8")
    (source / "payload.csv").symlink_to(external)

    result = run_publisher(writer, source, "datasets/mf_nav/amfi/github/2026-12-03")

    assert result.returncode == 1
    assert "SOURCE_CONTAINS_UNSUPPORTED_FILE" in result.stderr


@pytest.mark.parametrize("member_name", [".secret", "payload.sh"])
def test_rejects_hidden_and_executable_source_members(
    tmp_path: Path, member_name: str
) -> None:
    remote = init_remote(tmp_path)
    writer = clone(remote, tmp_path / "writer")
    source = snapshot(tmp_path / "source", "payload\n")
    member = source / member_name
    member.write_text("unsafe\n", encoding="utf-8")
    if member_name.endswith(".sh"):
        member.chmod(0o755)

    result = run_publisher(writer, source, "datasets/mf_nav/amfi/github/2026-12-03")

    assert result.returncode == 1
    error = (
        "SOURCE_CONTAINS_UNSUPPORTED_FILE"
        if member_name.startswith(".")
        else "SOURCE_CONTAINS_UNSAFE_FILE"
    )
    assert error in result.stderr


def test_unchanged_snapshot_does_not_create_a_commit(tmp_path: Path) -> None:
    remote = init_remote(tmp_path)
    writer = clone(remote, tmp_path / "writer")
    source = snapshot(tmp_path / "source", "same\n")
    target = "datasets/mf_nav/amfi/github/2026-12-03"

    first = run_publisher(writer, source, target)
    first_head = git(writer, "rev-parse", "HEAD")
    second = run_publisher(writer, source, target)

    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    assert "DATA_BRANCH_NO_CHANGE" in second.stdout
    assert git(writer, "rev-parse", "HEAD") == first_head
