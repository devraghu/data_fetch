from __future__ import annotations

import gzip
import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import pytest
from market_data import extracted
from market_data.artifacts import BlobStore
from market_data.collector import DateRange, load_registry
from market_data.package_e_run import build_retained_candidate
from market_data.source_publication import public_candidate, publish_snapshot
import market_data.source_publication as source_publication

REGISTRY = load_registry()
RAW_NAV = (
    b"Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;Scheme Name;Plan;Option;"
    b"Net Asset Value;Date\n"
    b"Open Ended Schemes(Equity Scheme - Large Cap Fund)\n"
    b"Example Mutual Fund\n"
    b"1001;;;Synthetic Large Fund;Regular Plan;Growth;10.5;03-Dec-2026\n"
    b"1002;;;Synthetic Small Fund;Direct Plan;Growth;20.25;03-Dec-2026\n"
)


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    )
    return result.stdout.strip()


def _init_checkout(tmp_path: Path) -> Path:
    remote = tmp_path / "origin.git"
    seed = tmp_path / "seed"
    checkout = tmp_path / "data"
    subprocess.run(
        ["git", "init", "--bare", "--initial-branch=data", str(remote)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "init", "--initial-branch=data", str(seed)],
        check=True,
        capture_output=True,
    )
    _git(seed, "config", "user.name", "test")
    _git(seed, "config", "user.email", "test@example.invalid")
    (seed / "README.txt").write_text("data branch\n", encoding="utf-8")
    _git(seed, "add", "README.txt")
    _git(seed, "commit", "-m", "Initialize data branch")
    _git(seed, "remote", "add", "origin", str(remote))
    _git(seed, "push", "-u", "origin", "data")
    subprocess.run(
        ["git", "clone", "--branch", "data", str(remote), str(checkout)],
        check=True,
        capture_output=True,
    )
    _git(checkout, "config", "user.name", "test")
    _git(checkout, "config", "user.email", "test@example.invalid")
    return checkout


def _private_nav_candidate(raw: bytes, fetched_at: datetime):
    from datetime import date
    from zoneinfo import ZoneInfo

    from market_data.amfi_nav_package import build_amfi_nav_baseline

    day = fetched_at.astimezone(ZoneInfo("Asia/Kolkata")).date()
    return build_amfi_nav_baseline(
        raw,
        DateRange(date(2026, 12, 3), day),
        fetched_at=fetched_at,
        created_at=fetched_at,
        collector_commit="a" * 40,
        registry=REGISTRY,
    )


def _nav_candidate(raw: bytes, fetched_at: datetime):
    return public_candidate(
        _private_nav_candidate(raw, fetched_at), lane="amfi_nav", registry=REGISTRY
    )


def _scheme_candidate(raw: bytes, fetched_at: datetime):
    from market_data.amfi_metadata_package import (
        build_amfi_scheme_master_candidate,
        collect_amfi_scheme_master,
    )
    from market_data.collector import TaskKey  # noqa: F401

    day = fetched_at.astimezone(__import__("zoneinfo").ZoneInfo("Asia/Kolkata")).date()
    return public_candidate(
        build_amfi_scheme_master_candidate(
            raw,
            DateRange(day, day),
            fetched_at=fetched_at,
            created_at=fetched_at,
            collector_commit="a" * 40,
            registry=REGISTRY,
        ),
        lane="amfi_scheme_master",
        registry=REGISTRY,
    )


def _all_files(repo: Path) -> list[str]:
    return _git(repo, "ls-tree", "-r", "--name-only", "HEAD").splitlines()


def test_extracted_publication_writes_only_gzip_batch_under_year_month(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    monkeypatch.setattr(source_publication, "_repository_is_trusted", lambda _: True)
    repo = _init_checkout(tmp_path)
    first = _nav_candidate(RAW_NAV, datetime(2026, 12, 4, 6, tzinfo=UTC))
    batch_path, commit, state = publish_snapshot(
        first, repo=repo, registry=REGISTRY, lane="amfi_nav"
    )
    assert state == "published"
    assert batch_path.relative_to(repo).as_posix().startswith(
        "datasets/mf_nav/amfi/github/amfi_navall/amfi_nav/2026/12/extracted-"
    )
    files = _all_files(repo)
    assert sorted(files) == sorted(
        [
            "README.txt",
            f"{batch_path.relative_to(repo).as_posix()}/manifest.json",
            f"{batch_path.relative_to(repo).as_posix()}/observations.jsonl.gz",
        ]
    )
    committed = [name for name in files if name != "README.txt"]
    assert not any(
        name.endswith((".txt", ".html", ".pdf", ".csv", ".json"))
        and "manifest" not in name
        for name in committed
    )
    assert all(
        name.endswith(("manifest.json", "observations.jsonl.gz")) for name in committed
    )
    stored = extracted.read_batch_directory(batch_path, REGISTRY)
    assert stored.manifest["kind"] == "baseline"
    assert stored.manifest["sequence"] == 0
    assert stored.manifest["provenance"]["raw_retained"] is False
    assert stored.manifest["provenance"]["raw_members"]
    assert stored.manifest["members"][0]["role"] == "normalized"
    assert stored.manifest["members"][0]["content_type"] == "application/gzip"
    assert len(stored.rows) == 2

    second = _nav_candidate(RAW_NAV, datetime(2026, 12, 5, 6, tzinfo=UTC))
    same_path, same_commit, same_state = publish_snapshot(
        second, repo=repo, registry=REGISTRY, lane="amfi_nav"
    )
    assert same_state == "no_change"
    assert same_commit == commit
    assert same_path == batch_path
    assert _all_files(repo) == files


def test_extracted_delta_stores_only_new_and_changed_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    monkeypatch.setattr(source_publication, "_repository_is_trusted", lambda _: True)
    repo = _init_checkout(tmp_path)
    first = _nav_candidate(RAW_NAV, datetime(2026, 12, 4, 6, tzinfo=UTC))
    first_path, _, _ = publish_snapshot(
        first, repo=repo, registry=REGISTRY, lane="amfi_nav"
    )
    updated_raw = RAW_NAV.replace(
        b"1001;;;Synthetic Large Fund;Regular Plan;Growth;10.5;03-Dec-2026",
        b"1001;;;Synthetic Large Fund;Regular Plan;Growth;11.25;03-Dec-2026",
    ) + b"1003;;;Synthetic New Fund;Direct Plan;Growth;30.0;04-Dec-2026\n"
    second = _nav_candidate(updated_raw, datetime(2026, 12, 5, 6, tzinfo=UTC))
    second_path, _, state = publish_snapshot(
        second, repo=repo, registry=REGISTRY, lane="amfi_nav"
    )
    assert state == "published"
    assert second_path != first_path
    baseline = extracted.read_batch_directory(first_path, REGISTRY)
    delta = extracted.read_batch_directory(second_path, REGISTRY)
    assert delta.manifest["kind"] == "delta"
    assert delta.manifest["sequence"] == 1
    assert delta.manifest["parent_id"] == baseline.manifest["batch_id"]
    assert delta.manifest["base_id"] == baseline.manifest["batch_id"]
    assert len(delta.rows) == 2
    by_code = {row["subject"]["key"]: row for row in delta.rows}
    assert set(by_code) == {"1001", "1003"}
    assert by_code["1001"]["revision"] == 1
    assert by_code["1001"]["revision_status"] == "corrected"
    assert by_code["1001"]["values"]["nav"] == "11.25"
    assert by_code["1003"]["revision"] == 0
    assert by_code["1003"]["values"]["nav"] == "30.0"
    assert "1002" not in by_code


def test_snapshot_lane_skips_unchanged_daily_snapshot_and_stores_changed_entity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    monkeypatch.setattr(source_publication, "_repository_is_trusted", lambda _: True)
    repo = _init_checkout(tmp_path)
    raw_day3 = (
        b"Open-ended schemes (sample)\nTest Mutual Fund\n"
        b"Scheme Code;ISINDivPayout/ISINGrowth;ISINDivReinvestment;SchemeName;"
        b"Net Asset Value;Date\n"
        b"1001;;;Synthetic Scheme;10.5;03-Dec-2026\n"
        b"1002;;;Second Scheme;20.5;03-Dec-2026\n"
    )
    third = _scheme_candidate(raw_day3, datetime(2026, 12, 3, 6, tzinfo=UTC))
    path1, commit1, state1 = publish_snapshot(
        third, repo=repo, registry=REGISTRY, lane="amfi_scheme_master"
    )
    assert state1 == "published"
    raw_day4 = raw_day3.replace(b"03-Dec-2026", b"04-Dec-2026")
    fourth = _scheme_candidate(raw_day4, datetime(2026, 12, 4, 6, tzinfo=UTC))
    path2, commit2, state2 = publish_snapshot(
        fourth, repo=repo, registry=REGISTRY, lane="amfi_scheme_master"
    )
    assert state2 == "no_change"
    assert commit2 == commit1
    assert path2 == path1

    raw_day5 = raw_day4.replace(
        b"1002;;;Second Scheme", b"1002;;;Renamed Scheme"
    ).replace(b"04-Dec-2026", b"05-Dec-2026")
    fifth = _scheme_candidate(raw_day5, datetime(2026, 12, 5, 6, tzinfo=UTC))
    path3, _, state3 = publish_snapshot(
        fifth, repo=repo, registry=REGISTRY, lane="amfi_scheme_master"
    )
    assert state3 == "published"
    delta = extracted.read_batch_directory(path3, REGISTRY)
    assert delta.manifest["kind"] == "delta"
    assert len(delta.rows) == 1
    row = delta.rows[0]
    assert row["subject"]["key"] == "1002"
    assert row["values"]["name"] == "Renamed Scheme"
    assert row["revision"] == 1
    assert row["revision_status"] == "corrected"


def test_extracted_batch_rejects_tampered_gzip_and_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    monkeypatch.setattr(source_publication, "_repository_is_trusted", lambda _: True)
    repo = _init_checkout(tmp_path)
    first = _nav_candidate(RAW_NAV, datetime(2026, 12, 4, 6, tzinfo=UTC))
    batch_path, _, _ = publish_snapshot(
        first, repo=repo, registry=REGISTRY, lane="amfi_nav"
    )
    payload = batch_path / "observations.jsonl.gz"
    original = payload.read_bytes()
    payload.write_bytes(original[:-1] + bytes([original[-1] ^ 0xFF]))
    with pytest.raises(extracted.ExtractedError):
        extracted.read_batch_directory(batch_path, REGISTRY)
    payload.write_bytes(original)
    manifest = json.loads((batch_path / "manifest.json").read_text(encoding="utf-8"))
    manifest["provenance"]["raw_members"][0]["bytes"] = "forbidden"
    (batch_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(extracted.ExtractedError, match="EXTRACTED_RAW_BYTES_FORBIDDEN"):
        extracted.read_batch_directory(batch_path, REGISTRY)


def test_extracted_cli_publication_reports_new_layout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from market_data import cli

    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    monkeypatch.setattr(source_publication, "_repository_is_trusted", lambda _: True)
    repo = _init_checkout(tmp_path)
    candidate = _private_nav_candidate(RAW_NAV, datetime(2026, 12, 4, 6, tzinfo=UTC))
    monkeypatch.setattr(cli, "collect_source", lambda *_args, **_kwargs: candidate)
    monkeypatch.setattr(cli, "collector_commit", lambda: "a" * 40)
    status = cli.source(
        [
            "--lane",
            "amfi_nav",
            "--start",
            "2026-12-04",
            "--end",
            "2026-12-04",
            "--confirm-publication",
            "--data-repo",
            str(repo),
        ]
    )
    assert status == 0
    report = json.loads(capsys.readouterr().out)
    assert report["state"] == "published"
    assert report["path"].startswith(
        "datasets/mf_nav/amfi/github/amfi_navall/amfi_nav/2026/12/extracted-"
    )
    assert report["path"].endswith(report["snapshot"])
    assert not any("raw/" in name for name in _all_files(repo))
