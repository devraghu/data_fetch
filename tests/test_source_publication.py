from __future__ import annotations

import json
import subprocess
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from market_data.amfi_metadata_package import (
    build_amfi_aum_candidate,
    build_amfi_scheme_master_candidate,
    verify_amfi_aum_candidate,
    verify_amfi_scheme_master_candidate,
)
from market_data.amfi_nav_package import build_amfi_nav_baseline
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, load_registry
from market_data.package_e import NORMALIZED_MEMBER, rows_from_jsonl
from market_data.packages import encode
from market_data.source_publication import (
    SOURCE_GRANTS,
    SOURCE_LANES,
    SourcePublicationError,
    collect_source,
    collector_commit,
    default_source_window,
    public_candidate,
    publish_snapshot,
    validate_data_checkout,
)

REGISTRY = load_registry()
RAW_AMFI = (
    b"Open-ended schemes (sample)\n"
    b"Test Mutual Fund\n"
    b"Scheme Code;ISINDivPayout/ISINGrowth;ISINDivReinvestment;"
    b"SchemeName;Net Asset Value;Date\n"
    b"1001;;;Synthetic Scheme;10.5;03-Dec-2026\n"
)
OBSERVATION_DAY = date(2026, 12, 3)


def candidate(*, timestamp_day: int = 4) -> CandidatePackage:
    timestamp = datetime(2026, 12, timestamp_day, tzinfo=UTC)
    return build_amfi_nav_baseline(
        RAW_AMFI,
        DateRange(OBSERVATION_DAY, OBSERVATION_DAY),
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )


def git(path: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(path), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def init_data_checkout(tmp_path: Path) -> Path:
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
    git(seed, "config", "user.name", "test")
    git(seed, "config", "user.email", "test@example.invalid")
    (seed / "README.txt").write_text("data branch\n", encoding="utf-8")
    git(seed, "add", "README.txt")
    git(seed, "commit", "-m", "Initialize data branch")
    git(seed, "remote", "add", "origin", str(remote))
    git(seed, "push", "-u", "origin", "data")
    subprocess.run(
        ["git", "clone", "--branch", "data", str(remote), str(checkout)],
        check=True,
        capture_output=True,
    )
    git(checkout, "config", "user.name", "test")
    git(checkout, "config", "user.email", "test@example.invalid")
    return checkout


def test_source_lane_allowlist_and_grants_are_fixed() -> None:
    assert len(SOURCE_LANES) == 28
    assert len(SOURCE_GRANTS) == 23
    assert SOURCE_LANES["amfi_scheme_master"].task.acquisition_route == "github"
    assert SOURCE_LANES["amfi_aum"].task.acquisition_route == "github"
    with pytest.raises(SourcePublicationError, match="SOURCE_LANE_NOT_ALLOWED"):
        default_source_window("arbitrary_url")


def test_amfi_aum_default_window_is_latest_completed_quarter() -> None:
    assert default_source_window("amfi_aum", date(2026, 12, 4)) == DateRange(
        date(2026, 7, 1), date(2026, 9, 30)
    )


def test_amfi_scheme_master_uses_latest_explicit_source_date() -> None:
    raw = (
        b"Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;"
        b"Scheme Name;Net Asset Value;Date\n"
        b"Open Ended Schemes(Debt Scheme)\nExample Mutual Fund\n"
        b"101;;;Income Scheme;10.5;02-Dec-2026\n"
        b"202;;;Other Scheme;11.25;03-Dec-2026\n"
    )
    timestamp = datetime(2026, 12, 4, tzinfo=UTC)
    candidate = build_amfi_scheme_master_candidate(
        raw,
        DateRange(date(2026, 12, 4), date(2026, 12, 4)),
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )

    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert {row["observed"]["start"] for row in rows} == {"2026-12-03"}
    assert candidate.manifest["partitions"][0]["expected_range"] == {
        "start": "2026-12-03",
        "end": "2026-12-03",
    }
    verify_amfi_scheme_master_candidate(candidate.manifest, candidate.members, REGISTRY)
    assert (
        public_candidate(candidate, lane="amfi_scheme_master", registry=REGISTRY).manifest[
            "classification"
        ]
        == "public_eligible"
    )


def test_amfi_scheme_master_requires_a_source_date_not_after_capture() -> None:
    raw = (
        b"Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;"
        b"Scheme Name;Net Asset Value;Date\n"
        b"Open Ended Schemes(Debt Scheme)\nExample Mutual Fund\n"
        b"101;;;Income Scheme;10.5;05-Dec-2026\n"
    )
    timestamp = datetime(2026, 12, 4, tzinfo=UTC)
    with pytest.raises(CollectorError, match="SOURCE_DATE_UNAVAILABLE"):
        build_amfi_scheme_master_candidate(
            raw,
            DateRange(date(2026, 12, 4), date(2026, 12, 4)),
            fetched_at=timestamp,
            created_at=timestamp,
            collector_commit="b" * 40,
            registry=REGISTRY,
        )


def test_amfi_aum_candidate_preserves_quarterly_components() -> None:
    years = b'{"data":[{"id":26,"financial_year":"2026-27"}]}'
    periods = b'{"data":{"periods":[{"id":3,"period":"Jul-Sep"}]}}'
    schemes = (
        b'{"data":[{"schemes":[{"AMFI_Code":101,"AverageAumForTheMonth":'
        b'{"ExcludingFundOfFundsDomesticButIncludingFundOfFundsOverseas":"123.45",'
        b'"FundOfFundsDomestic":"6.7"}}]}]}'
    )
    requested = DateRange(date(2026, 7, 1), date(2026, 9, 30))
    timestamp = datetime(2026, 12, 4, tzinfo=UTC)
    candidate = build_amfi_aum_candidate(
        years,
        periods,
        schemes,
        requested,
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )

    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert {row["values"]["amount"] for row in rows} == {"123.45", "6.7"}
    assert {row["frequency"] for row in rows} == {"quarter"}
    verify_amfi_aum_candidate(candidate.manifest, candidate.members, REGISTRY)
    assert (
        public_candidate(candidate, lane="amfi_aum", registry=REGISTRY).manifest["classification"]
        == "public_eligible"
    )


def test_collector_commit_requires_a_clean_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkout = init_data_checkout(tmp_path)
    monkeypatch.chdir(checkout)
    assert collector_commit() == git(checkout, "rev-parse", "HEAD")

    (checkout / "uncommitted.txt").write_text("not committed\n", encoding="utf-8")
    with pytest.raises(SourcePublicationError, match="COLLECTOR_CHECKOUT_DIRTY"):
        collector_commit()


@pytest.mark.parametrize("lane", ["nsdl_fpi", "rbi_sgb_event", "rbi_policy_notice"])
def test_document_lanes_require_an_explicit_source_id(tmp_path: Path, lane: str) -> None:
    with pytest.raises(SourcePublicationError, match="SOURCE_DOCUMENT_ID_REQUIRED"):
        collect_source(
            BlobStore(tmp_path / "cache"),
            lane=lane,
            window=DateRange(OBSERVATION_DAY, OBSERVATION_DAY),
            collector_commit="b" * 40,
            registry=REGISTRY,
        )


def test_snapshot_identity_ignores_fetch_and_creation_timestamps() -> None:
    first = public_candidate(candidate(timestamp_day=4), lane="amfi_nav", registry=REGISTRY)
    later = public_candidate(candidate(timestamp_day=5), lane="amfi_nav", registry=REGISTRY)

    assert first.manifest["snapshot_id"] == later.manifest["snapshot_id"]
    assert first.manifest["created_at"] != later.manifest["created_at"]
    assert first.manifest["fetched_at"] != later.manifest["fetched_at"]


def test_public_candidate_rejects_ungranted_task_and_html() -> None:
    original = candidate()
    wrong_task = json.loads(encode(original.manifest))
    wrong_task["provider_id"] = "unlisted-provider"
    with pytest.raises(SourcePublicationError, match="PUBLICATION_GRANT_REQUIRED"):
        public_candidate(
            CandidatePackage(wrong_task, dict(original.members)),
            lane="amfi_nav",
            registry=REGISTRY,
        )

    html_manifest = json.loads(encode(original.manifest))
    html_manifest["members"].append({"content_type": "text/html"})
    with pytest.raises(SourcePublicationError, match="RAW_HTML_NOT_PUBLIC_ELIGIBLE"):
        public_candidate(
            CandidatePackage(html_manifest, dict(original.members)),
            lane="amfi_nav",
            registry=REGISTRY,
        )


@pytest.mark.parametrize("checkout_state", ["dirty", "wrong-branch", "untrusted-origin"])
def test_data_checkout_rejects_untrusted_or_dirty_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, checkout_state: str
) -> None:
    checkout = init_data_checkout(tmp_path)
    if checkout_state == "dirty":
        monkeypatch.setattr("market_data.source_publication._repository_is_trusted", lambda _: True)
        (checkout / "unexpected.txt").write_text("dirty\n", encoding="utf-8")
    elif checkout_state == "wrong-branch":
        monkeypatch.setattr("market_data.source_publication._repository_is_trusted", lambda _: True)
        git(checkout, "switch", "-c", "not-data")

    with pytest.raises(SourcePublicationError, match="UNTRUSTED_OR_DIRTY_DATA_CHECKOUT"):
        validate_data_checkout(checkout)


def test_publish_is_immutable_reuses_timestamps_and_reads_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Publication resolves the trusted collector checkout from the working
    # directory; the installed-wheel CI job starts pytest in a temporary dir.
    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    checkout = init_data_checkout(tmp_path)
    monkeypatch.setattr("market_data.source_publication._repository_is_trusted", lambda _: True)
    first = public_candidate(candidate(timestamp_day=4), lane="amfi_nav", registry=REGISTRY)
    second = public_candidate(candidate(timestamp_day=5), lane="amfi_nav", registry=REGISTRY)

    _, first_commit, first_state = publish_snapshot(first, repo=checkout, registry=REGISTRY)
    snapshot_path = f"datasets/mf_nav/amfi/github/{first.manifest['snapshot_id']}"
    assert first_state == "published"
    assert git(checkout, "rev-parse", "HEAD") == first_commit
    stored_manifest = json.loads(git(checkout, "show", f"HEAD:{snapshot_path}/manifest.json"))
    assert stored_manifest["fetched_at"] == first.manifest["fetched_at"]
    for name, content in first.members.items():
        result = subprocess.run(
            ["git", "-C", str(checkout), "show", f"HEAD:{snapshot_path}/{name}"],
            check=True,
            capture_output=True,
        )
        assert result.stdout == content

    _, second_commit, second_state = publish_snapshot(second, repo=checkout, registry=REGISTRY)
    assert second_state == "no_change"
    assert second_commit == first_commit
    reused_manifest = json.loads(git(checkout, "show", f"HEAD:{snapshot_path}/manifest.json"))
    assert reused_manifest["created_at"] == first.manifest["created_at"]
    assert reused_manifest["fetched_at"] == first.manifest["fetched_at"]
