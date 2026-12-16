"""Fixed-lane source collection and append-only data-branch publication."""

from __future__ import annotations

import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from zoneinfo import ZoneInfo

from market_data import contracts_v1 as contract
from market_data import extracted
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.github_proof import REPOSITORY
from market_data.packages import PublicationGrant, encode

OPERATOR_RIGHTS_REF = "operator_confirmed_stage1_publication_2026_11_20"
_SNAPSHOT_PREFIX = "source-"
_TIMESTAMP_FIELDS = ("created_at", "fetched_at")
_NORMALIZED_MEMBER = "normalized/observations.jsonl"
PUBLIC_HTML_EVIDENCE_LANES = frozenset(
    {
        "groww_cash_flows",
        "nsdl_fpi",
        "rbi_handbook_policy",
        "rbi_handbook_reserve_ratio",
        "rbi_policy_notice",
        "rbi_reference_fx",
        "rbi_sgb_event",
    }
)


class SourcePublicationError(ValueError):
    """A stable, safe-to-print source-publication failure."""


@dataclass(frozen=True, slots=True)
class SourceLane:
    task: TaskKey
    source_refs: frozenset[str]
    collector: str = "package_e"
    document_id_required: bool = False
    local_only: bool = False


def _lane(
    dataset: str,
    provider: str,
    source_refs: str | tuple[str, ...],
    *,
    collector: str = "package_e",
    document_id_required: bool = False,
    acquisition_route: str | None = None,
    local_only: bool = False,
) -> SourceLane:
    refs = (source_refs,) if isinstance(source_refs, str) else source_refs
    return SourceLane(
        TaskKey(
            dataset,
            provider,
            acquisition_route or ("github" if collector == "amfi_nav" else "local_direct"),
        ),
        frozenset(refs),
        collector,
        document_id_required,
        local_only,
    )


SOURCE_LANES: dict[str, SourceLane] = {
    "amfi_nav": _lane("mf_nav", "amfi", "amfi_navall", collector="amfi_nav"),
    "amfi_scheme_master": _lane(
        "mf_scheme_master",
        "amfi",
        "amfi_navall_scheme_master",
        collector="amfi_metadata",
        acquisition_route="github",
    ),
    "tigzig_scheme_master": _lane(
        "mf_scheme_master",
        "tigzig",
        "tigzig_mf_scheme_master_latest_snapshot_csv",
        acquisition_route="github",
    ),
    "amfi_aum": _lane(
        "mf_aum",
        "amfi",
        "amfi_average_aum_schemewise",
        collector="amfi_metadata",
        acquisition_route="github",
    ),
    "amfi_benchmark_map": _lane(
        "mf_benchmark_map",
        "amfi",
        "amfi_benchmark_category_join",
        collector="amfi_metadata",
        acquisition_route="github",
    ),
    "trendlyne_profiles": _lane(
        "mf_profiles",
        "trendlyne",
        "trendlyne_scheme_profile_page",
        collector="trendlyne_metadata",
        local_only=True,
    ),
    "trendlyne_ter": _lane(
        "mf_ter",
        "trendlyne",
        "trendlyne_scheme_ter_page",
        collector="trendlyne_metadata",
        local_only=True,
    ),
    "trendlyne_holdings": _lane(
        "mf_holdings",
        "trendlyne",
        "trendlyne_scheme_holdings_page",
        collector="trendlyne_metadata",
        local_only=True,
    ),
    "nse_equity_master": _lane(
        "equity_master",
        "nse",
        "nse_equity_master_list_csv",
        acquisition_route="github",
    ),
    "nse_equity_eod": _lane(
        "equity_eod",
        "nse",
        "nse_cm_equity_bhavcopy_csv",
        local_only=True,
    ),
    "bse_equity_eod": _lane(
        "equity_eod",
        "bse",
        "bse_cm_equity_bhavcopy_csv",
        local_only=True,
    ),
    "nse_corporate_actions": _lane(
        "corporate_actions",
        "nse",
        "nse_corporate_actions_api_json",
        acquisition_route="github",
    ),
    "bse_corporate_actions": _lane(
        "corporate_actions",
        "bse",
        "bse_corporate_actions_forthcoming_json",
        local_only=True,
    ),
    "nse_index_price": _lane(
        "index_price",
        "nse",
        "nse_index_close_all_csv",
        acquisition_route="github",
    ),
    "nse_index_volatility": _lane(
        "index_price",
        "nse",
        "nse_index_close_all_csv",
        acquisition_route="github",
    ),
    "nifty50_gross_tri": _lane(
        "index_tri",
        "nifty_indices",
        "nifty_indices_tri_form_json",
        acquisition_route="github",
    ),
    "nifty50_net_tri": _lane(
        "index_tri",
        "nifty_indices",
        "nifty_indices_tri_form_json",
        acquisition_route="github",
    ),
    "nsdl_fpi": _lane(
        "flows_fpi_monthly",
        "nsdl",
        "nsdl_fpi_yearwise_rpttype6_html",
    ),
    "rbi_sgb_event": _lane(
        "sgb_events",
        "rbi",
        "rbi_sgb_redemption_press_release_html",
        document_id_required=True,
    ),
    "rbi_sgb_master": _lane(
        "sgb_master",
        "rbi",
        "rbi_sgb_notification_projection_json",
        acquisition_route="github",
    ),
    "sgb_cashflow_seed": _lane(
        "sgb_cashflows",
        "indian_market_historical_data",
        "indian_market_historical_data_sgb_cash_flows_csv",
        acquisition_route="github",
    ),
    "rates_short_tenor": _lane(
        "rates_short_tenor",
        "measure_of_india",
        "measure_of_india_rbi_tbill_auction_csv",
        acquisition_route="github",
    ),
    "equity_lifecycle_events": _lane(
        "equity_lifecycle_events",
        "stocks_events",
        "stocks_events_lifecycle_api_json",
        acquisition_route="github",
    ),
    "rbi_policy_notice": _lane(
        "policy_rates",
        "rbi",
        "rbi_press_release_notice_html",
        document_id_required=True,
    ),
    "nse_sgb_quotes": _lane(
        "sgb_quotes",
        "nse",
        ("nse_cm_udiff_bhavcopy_csv", "nse_cm_legacy_sgb_bhavcopy_csv"),
        local_only=True,
    ),
    "nse_participant_oi": _lane("flows_participant_oi", "nse", "nsccl_fao_participant_oi_csv"),
    "rbi_reference_fx": _lane("fx_rates", "rbi", "rbi_reference_rate_archive_html"),
    "usd_inr": _lane("fx_rates", "yahoo", "yahoo_chart_usd_inr"),
    "eur_inr": _lane("fx_rates", "yahoo", "yahoo_chart_inr_pair"),
    "gbp_inr": _lane("fx_rates", "yahoo", "yahoo_chart_inr_pair"),
    "jpy_inr": _lane("fx_rates", "yahoo", "yahoo_chart_inr_pair"),
    "nse_cash_flows": _lane("flows_cash", "nse", "nse_fiidii_trade_react_json"),
    "tigzig_fpi_daily": _lane("flows_fpi_daily", "nsdl", "tigzig_tremor_india_fpi_daily_csv"),
    "ibja_daily": _lane("bullion_observed", "ibja", "ibja_daily_report"),
    "groww_cash_flows": _lane("flows_cash", "groww", "groww_cash_dashboard_html"),
    "gold_futures_proxy": _lane("bullion_proxy", "yahoo", "yahoo_chart_gc_si_futures"),
    "gold_purity_proxy": _lane("bullion_proxy", "yahoo", "yahoo_chart_gc_si_futures"),
    "silver_futures_proxy": _lane("bullion_proxy", "yahoo", "yahoo_chart_gc_si_futures"),
    "silver_purity_proxy": _lane("bullion_proxy", "yahoo", "yahoo_chart_gc_si_futures"),
    "fred_cpi": _lane("cpi", "fred", "fred_fredgraph_csv"),
    "investing_10y": _lane("rates_10y", "investing", "investing_api_historical_24014"),
    "oecd_cpi": _lane("cpi", "oecd", "oecd_india_cpi_sdmx_csv"),
    "rbi_handbook_policy": _lane("policy_rates", "rbi", "rbi_handbook_table_40_html"),
    "rbi_handbook_reserve_ratio": _lane("policy_rates", "rbi", "rbi_handbook_table_40_html"),
    "investing_10y_page": _lane(
        "rates_10y",
        "investing",
        "investing_in10y_historical_page",
        local_only=True,
    ),
    "mospi_cpi": _lane("cpi", "mospi", "mospi_cpi_api_2024_general"),
}

SOURCE_GRANTS = frozenset(
    PublicationGrant(REPOSITORY, lane.task, source_ref, OPERATOR_RIGHTS_REF)
    for lane in SOURCE_LANES.values()
    if not lane.local_only
    for source_ref in lane.source_refs
)


def _git(repo: Path, *args: str, check: bool = True) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )
    if check and result.returncode:
        raise SourcePublicationError("SOURCE_REPOSITORY_COMMAND_FAILED")
    return result.stdout.strip()


def collector_commit() -> str:
    root = _collector_root()
    result = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )
    value = result.stdout.strip()
    if result.returncode or not re.fullmatch(r"[0-9a-f]{40}", value):
        raise SourcePublicationError("COLLECTOR_COMMIT_REQUIRED")
    if _git(root, "status", "--porcelain", "--untracked-files=all"):
        raise SourcePublicationError("COLLECTOR_CHECKOUT_DIRTY")
    return value


def _collector_root() -> Path:
    result = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )
    if result.returncode:
        raise SourcePublicationError("COLLECTOR_CHECKOUT_REQUIRED")
    try:
        return Path(result.stdout.strip()).resolve(strict=True)
    except OSError:
        raise SourcePublicationError("COLLECTOR_CHECKOUT_REQUIRED") from None


def _stable_member_bytes(path: str, content: bytes) -> bytes:
    """Exclude fetch-time provenance from identity, but retain it in stored bytes."""
    if path != _NORMALIZED_MEMBER:
        return content
    rows: list[bytes] = []
    for line in content.splitlines():
        row = contract.strict_json(line)
        if not isinstance(row, dict):
            raise SourcePublicationError("NORMALIZED_MEMBER_INVALID")
        row.pop("fetched_at", None)
        rows.append(encode(row))
    result = b"\n".join(rows)
    if content.endswith(b"\n"):
        result += b"\n"
    return result


def _repository_is_trusted(repo: Path) -> bool:
    origin = _git(repo, "remote", "get-url", "origin", check=False)
    if not origin or any(char.isspace() for char in origin):
        return False
    if origin == "git@github.com:devraghu/data_fetch.git":
        return True
    if origin == "ssh://git@github.com/devraghu/data_fetch.git":
        return True
    try:
        parsed = urlsplit(origin)
        port = parsed.port
    except ValueError:
        return False
    return (
        parsed.scheme == "https"
        and parsed.hostname == "github.com"
        and port in {None, 443}
        and parsed.username is None
        and parsed.password is None
        and not parsed.query
        and not parsed.fragment
        and parsed.path.removesuffix(".git") == "/devraghu/data_fetch"
    )


def validate_data_checkout(repo: Path) -> Path:
    """Require a clean checkout of the exact public repository's data branch."""
    try:
        resolved = repo.resolve(strict=True)
    except OSError:
        raise SourcePublicationError("DATA_CHECKOUT_UNAVAILABLE") from None
    if (
        not resolved.is_dir()
        or _git(resolved, "rev-parse", "--show-toplevel") != str(resolved)
        or _git(resolved, "branch", "--show-current") != "data"
        or not _repository_is_trusted(resolved)
        or _git(resolved, "status", "--porcelain", "--untracked-files=all")
    ):
        raise SourcePublicationError("UNTRUSTED_OR_DIRTY_DATA_CHECKOUT")
    return resolved


def default_source_window(lane: str, today: date | None = None) -> DateRange:
    if lane not in SOURCE_LANES:
        raise SourcePublicationError("SOURCE_LANE_NOT_ALLOWED")
    collection_now: datetime | None = None
    if today is None:
        if lane in {"nse_equity_eod", "bse_equity_eod", "nse_sgb_quotes"}:
            collection_now = datetime.now(ZoneInfo("Asia/Kolkata"))
            today = collection_now.date()
        else:
            today = (
                datetime.now(ZoneInfo("Asia/Kolkata")).date()
                if lane
                in {
                    "amfi_nav",
                    "amfi_scheme_master",
                    "tigzig_scheme_master",
                    "amfi_aum",
                    "amfi_benchmark_map",
                    "trendlyne_profiles",
                    "trendlyne_ter",
                    "trendlyne_holdings",
                    "nse_equity_master",
                    "nse_corporate_actions",
                    "bse_corporate_actions",
                    "nse_index_price",
                    "nse_index_volatility",
                    "nse_participant_oi",
                    "nifty50_gross_tri",
                    "nifty50_net_tri",
                    "nsdl_fpi",
                    "rbi_sgb_master",
                    "equity_lifecycle_events",
                    "rates_short_tenor",
                }
                else datetime.now(UTC).date()
            )
    if lane == "amfi_nav":
        return DateRange(today - timedelta(days=29), today)
    try:
        from market_data.package_e_run import default_collection_window

        return default_collection_window(lane, today, now=collection_now)
    except ValueError:
        raise SourcePublicationError("SOURCE_DATE_RANGE_REQUIRED") from None


def collect_source(
    store: BlobStore,
    *,
    lane: str,
    window: DateRange,
    collector_commit: str,
    registry: contract.Document,
    document_id: int | None = None,
) -> CandidatePackage:
    spec = SOURCE_LANES.get(lane)
    if spec is None:
        raise SourcePublicationError("SOURCE_LANE_NOT_ALLOWED")
    if spec.document_id_required:
        if type(document_id) is not int or not 1 <= document_id <= 99_999_999:
            raise SourcePublicationError("SOURCE_DOCUMENT_ID_REQUIRED")
    elif document_id is not None:
        raise SourcePublicationError("SOURCE_DOCUMENT_ID_NOT_ALLOWED")

    if spec.collector == "amfi_nav":
        from market_data.amfi_collect import collect_navall
        from market_data.transport import https_response

        candidate = collect_navall(
            store,
            window,
            collector_commit=collector_commit,
            open_response=https_response,
        )
    else:
        from market_data.package_e_run import collect_candidate

        candidate = collect_candidate(
            store,
            lane=lane,
            window=window,
            collector_commit=collector_commit,
            registry=registry,
            document_id=document_id,
        )
    _validate_source_candidate(candidate, spec)
    return candidate


def _validate_source_candidate(candidate: CandidatePackage, spec: SourceLane) -> None:
    if any(candidate.manifest.get(key) != value for key, value in spec.task.fields().items()):
        raise SourcePublicationError("SOURCE_TASK_MISMATCH")
    if candidate.manifest.get("source_ref") not in spec.source_refs:
        raise SourcePublicationError("SOURCE_REF_NOT_GRANTED")


def collect_source_documents(
    store: BlobStore,
    *,
    lane: str,
    window: DateRange,
    collector_commit: str,
    registry: contract.Document,
    open_response: object | None = None,
    open_post_response: object | None = None,
) -> tuple[tuple[CandidatePackage, ...], tuple[date, ...]]:
    """Discover and collect one document lane over a bounded date window."""
    spec = SOURCE_LANES.get(lane)
    if spec is None:
        raise SourcePublicationError("SOURCE_LANE_NOT_ALLOWED")
    if not spec.document_id_required:
        raise SourcePublicationError("SOURCE_DOCUMENT_LANE_REQUIRED")
    from market_data.transport import https_post_response, https_response

    get = https_response if open_response is None else open_response
    post = https_post_response if open_post_response is None else open_post_response
    if lane == "rbi_policy_notice":
        from market_data.package_e_run import collect_rbi_policy_notices

        candidates, missing = collect_rbi_policy_notices(
            store,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=get,
            open_post_response=post,
        )
    elif lane == "rbi_sgb_event":
        from market_data.package_e_run import collect_rbi_sgb_events

        candidates, missing = collect_rbi_sgb_events(
            store,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=get,
        )
    else:
        raise SourcePublicationError("SOURCE_LANE_NOT_ALLOWED")
    for candidate in candidates:
        _validate_source_candidate(candidate, spec)
    return tuple(candidates), tuple(missing)


def public_candidate(
    candidate: CandidatePackage,
    *,
    lane: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Verify a source candidate, apply the exact grant, and bind stable identity."""
    spec = SOURCE_LANES.get(lane)
    if spec is None:
        raise SourcePublicationError("SOURCE_LANE_NOT_ALLOWED")
    if spec.local_only:
        raise SourcePublicationError("SOURCE_LANE_LOCAL_ONLY")
    manifest = json.loads(encode(candidate.manifest))
    task = TaskKey(
        manifest.get("dataset_id", ""),
        manifest.get("provider_id", ""),
        manifest.get("acquisition_route", ""),
    )
    grant = PublicationGrant(
        REPOSITORY,
        task,
        manifest.get("source_ref", ""),
        OPERATOR_RIGHTS_REF,
    )
    if (
        task != spec.task
        or manifest.get("source_ref") not in spec.source_refs
        or grant not in SOURCE_GRANTS
    ):
        raise SourcePublicationError("PUBLICATION_GRANT_REQUIRED")
    if manifest.get("kind") != "baseline" or manifest.get("parent_id") is not None:
        raise SourcePublicationError("SOURCE_BASELINE_REQUIRED")
    contains_html = any(
        member.get("content_type") == "text/html" for member in manifest.get("members", [])
    )
    if contains_html and lane not in PUBLIC_HTML_EVIDENCE_LANES:
        raise SourcePublicationError("RAW_HTML_NOT_PUBLIC_ELIGIBLE")

    try:
        if spec.collector == "amfi_nav":
            from market_data.amfi_nav_package import verify_amfi_nav_baseline

            verify_amfi_nav_baseline(manifest, candidate.members, registry)
        else:
            from market_data.package_e_run import verify_manual_native

            verify_manual_native(manifest, candidate.members, registry)
    except (KeyError, TypeError, ValueError):
        raise SourcePublicationError("SOURCE_EVIDENCE_VERIFICATION_FAILED") from None

    manifest.update(
        delivery_host="github",
        classification="public_eligible",
        rights_ref=OPERATOR_RIGHTS_REF,
        published_at=None,
    )
    stable = {
        key: value
        for key, value in manifest.items()
        if key not in {"snapshot_id", "base_id", *_TIMESTAMP_FIELDS}
    }
    stable["members"] = json.loads(encode(manifest["members"]))
    stable_members = {member["path"]: member for member in stable["members"]}
    for path, content in candidate.members.items():
        normalized = _stable_member_bytes(path, content)
        if normalized != content:
            stable_members[path]["sha256"] = sha256(normalized).hexdigest()
            stable_members[path]["size_bytes"] = len(normalized)
    snapshot = _SNAPSHOT_PREFIX + sha256(encode(stable)).hexdigest()
    manifest.update(snapshot_id=snapshot, base_id=snapshot, parent_id=None, sequence=0)
    try:
        contract.manifest(manifest, registry)
        if spec.collector == "amfi_nav":
            rows = [
                contract.strict_json(line)
                for line in candidate.members["normalized/observations.jsonl"].splitlines()
                if line
            ]
            contract.verify_records(manifest, rows, registry)
        else:
            from market_data.package_e import verify_package_e_candidate

            verify_package_e_candidate(manifest, candidate.members, registry)
    except (KeyError, TypeError, ValueError):
        raise SourcePublicationError("PUBLIC_PACKAGE_VALIDATION_FAILED") from None
    return CandidatePackage(manifest, dict(candidate.members))


def _snapshot_path(manifest: contract.Document) -> str:
    return "/".join(
        (
            "datasets",
            manifest["dataset_id"],
            manifest["provider_id"],
            manifest["acquisition_route"],
            manifest["snapshot_id"],
        )
    )


def _target_directory(repo: Path, target: str) -> Path:
    root = repo.resolve(strict=True)
    result = root.joinpath(*target.split("/"))
    for ancestor in (result, *result.parents):
        if ancestor == root.parent:
            break
        if ancestor.exists() and ancestor.is_symlink():
            raise SourcePublicationError("DATA_SNAPSHOT_PATH_UNSAFE")
    if not result.resolve(strict=False).is_relative_to(root):
        raise SourcePublicationError("DATA_SNAPSHOT_PATH_UNSAFE")
    return result


def _reuse_existing_manifest(
    candidate: CandidatePackage,
    *,
    repo: Path,
    target: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Reuse first-fetch timestamps only when an immutable snapshot is identical."""
    path = _target_directory(repo, target)
    if not path.exists():
        return candidate
    if not path.is_dir() or path.is_symlink():
        raise SourcePublicationError("SNAPSHOT_PATH_COLLISION")

    expected_paths = {"manifest.json", *candidate.members}
    actual_paths: set[str] = set()
    for item in path.rglob("*"):
        if item.is_symlink() or item.name.startswith("."):
            raise SourcePublicationError("EXISTING_SNAPSHOT_UNSAFE")
        if item.is_file():
            metadata = item.stat()
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_mode & 0o111:
                raise SourcePublicationError("EXISTING_SNAPSHOT_UNSAFE")
            actual_paths.add(item.relative_to(path).as_posix())
    if actual_paths != expected_paths:
        raise SourcePublicationError("SNAPSHOT_PATH_COLLISION")

    try:
        old_manifest = contract.strict_json((path / "manifest.json").read_bytes())
        contract.manifest(old_manifest, registry)
        old_members = {name: (path / name).read_bytes() for name in candidate.members}
        for name, content in candidate.members.items():
            previous = old_members[name]
            if name == _NORMALIZED_MEMBER:
                if _stable_member_bytes(name, previous) != _stable_member_bytes(name, content):
                    raise SourcePublicationError("SNAPSHOT_ID_COLLISION")
            elif previous != content:
                raise SourcePublicationError("SNAPSHOT_ID_COLLISION")
        candidate_manifest = json.loads(encode(candidate.manifest))
        for key in _TIMESTAMP_FIELDS:
            candidate_manifest[key] = old_manifest[key]
        old_descriptors = {member["path"]: member for member in old_manifest["members"]}
        for descriptor in candidate_manifest["members"]:
            if descriptor["path"] == _NORMALIZED_MEMBER:
                descriptor.update(old_descriptors[_NORMALIZED_MEMBER])
        if candidate_manifest != old_manifest:
            raise SourcePublicationError("SNAPSHOT_ID_COLLISION")
    except SourcePublicationError:
        raise
    except (OSError, KeyError, TypeError, ValueError):
        raise SourcePublicationError("EXISTING_SNAPSHOT_INVALID") from None
    return CandidatePackage(old_manifest, old_members)


_SEMANTIC_IDENTITY_FIELDS = (
    "schema_version",
    "dataset_id",
    "provider_id",
    "acquisition_route",
    "delivery_host",
    "classification",
    "source_ref",
    "rights_ref",
    "lineage_group",
    "collector_version",
    "mapping_version",
    "normalization_version",
    "selection_policy_version",
    "frequency",
    "unit",
    "basis",
    "kind",
    "quality",
    "errors",
)
_SEMANTIC_PARTITION_EXCLUDED = frozenset({"expected_range", "partition_id"})


def _semantic_view(manifest: contract.Document, normalized: bytes) -> contract.Document:
    stable_normalized = _stable_member_bytes(_NORMALIZED_MEMBER, normalized)
    return {
        "identity": {field: manifest.get(field) for field in _SEMANTIC_IDENTITY_FIELDS},
        "raw_members": sorted(
            [
                member.get("path"),
                member.get("content_type"),
                member.get("role"),
                member.get("sha256"),
                member.get("size_bytes"),
            ]
            for member in manifest.get("members", [])
            if isinstance(member, dict) and member.get("role") != "normalized"
        ),
        "normalized_sha256": sha256(stable_normalized).hexdigest(),
        "normalized_size_bytes": len(stable_normalized),
        "partitions": [
            {
                key: value
                for key, value in partition.items()
                if key not in _SEMANTIC_PARTITION_EXCLUDED
            }
            for partition in manifest.get("partitions", [])
            if isinstance(partition, dict)
        ],
    }


def _find_unchanged_snapshot(
    candidate: CandidatePackage,
    *,
    repo: Path,
    target: str,
    registry: contract.Document,
) -> Path | None:
    """Find an existing snapshot with identical evidence and observations.

    Fetch-time stamps, collector commit, expected request dates and partition
    ids are not duplicate data. Raw evidence digests, normalized observations
    and declared coverage semantics are compared before skipping publication.
    """
    parts = target.split("/")
    if len(parts) != 5 or parts[0] != "datasets":
        return None
    base = _target_directory(repo, "/".join(parts[:4]))
    if not base.is_dir() or base.is_symlink():
        return None
    current = sha256(
        encode(_semantic_view(candidate.manifest, candidate.members[_NORMALIZED_MEMBER]))
    ).hexdigest()
    checked = 0
    for directory in sorted(base.iterdir(), key=lambda item: item.name):
        if directory.name == parts[4]:
            continue
        checked += 1
        if checked > 1024:
            return None
        if directory.is_symlink() or not directory.is_dir():
            return None
        manifest_path = directory / "manifest.json"
        if manifest_path.is_symlink() or not manifest_path.is_file():
            return None
        try:
            if manifest_path.stat().st_size > 1024 * 1024:
                return None
            manifest = contract.strict_json(manifest_path.read_bytes())
            contract.manifest(manifest, registry)
        except (OSError, TypeError, ValueError):
            return None
        if (
            manifest.get("kind") != "baseline"
            or manifest.get("dataset_id") != candidate.manifest["dataset_id"]
            or manifest.get("provider_id") != candidate.manifest["provider_id"]
            or manifest.get("acquisition_route") != candidate.manifest["acquisition_route"]
            or manifest.get("source_ref") != candidate.manifest["source_ref"]
        ):
            continue
        normalized_member = next(
            (
                item
                for item in manifest.get("members", [])
                if isinstance(item, dict) and item.get("role") == "normalized"
            ),
            None,
        )
        if (
            normalized_member is None
            or normalized_member.get("path") != _NORMALIZED_MEMBER
            or type(normalized_member.get("size_bytes")) is not int
        ):
            return None
        normalized_path = directory / _NORMALIZED_MEMBER
        if normalized_path.is_symlink() or not normalized_path.is_file():
            return None
        size_limit = max(0, normalized_member["size_bytes"]) + 1024
        if normalized_path.stat().st_size > size_limit:
            return None
        try:
            normalized = normalized_path.read_bytes()
        except OSError:
            return None
        if (
            len(normalized) != normalized_member["size_bytes"]
            or sha256(normalized).hexdigest() != normalized_member.get("sha256")
        ):
            return None
        if (
            sha256(encode(_semantic_view(manifest, normalized))).hexdigest() == current
        ):
            return directory
    return None


def write_snapshot_directory(candidate: CandidatePackage, output: Path) -> Path:
    """Write a new validated snapshot directory without overwriting existing files."""
    if output.exists() or output.is_symlink():
        raise SourcePublicationError("OUTPUT_PATH_ALREADY_EXISTS")
    parent = output.parent
    try:
        parent_resolved = parent.resolve(strict=True)
    except OSError:
        raise SourcePublicationError("OUTPUT_PARENT_UNAVAILABLE") from None
    if not parent_resolved.is_dir():
        raise SourcePublicationError("OUTPUT_PARENT_UNSAFE")
    output = parent_resolved / output.name
    if output.exists() or output.is_symlink():
        raise SourcePublicationError("OUTPUT_PATH_ALREADY_EXISTS")

    try:
        output.mkdir()
        for name, content in candidate.members.items():
            contract.safe_path(name)
            path = output.joinpath(*name.split("/"))
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as target:
                target.write(content)
        with (output / "manifest.json").open("xb") as target:
            target.write(encode(candidate.manifest) + b"\n")
    except (OSError, ValueError):
        shutil.rmtree(output, ignore_errors=True)
        raise SourcePublicationError("SNAPSHOT_STAGING_FAILED") from None
    return output


def _resolve_lane_name(manifest: Mapping[str, Any]) -> str:  # noqa: C901
    """Resolve a validated manifest back to its fixed source lane name."""
    task = (
        manifest.get("dataset_id"),
        manifest.get("provider_id"),
        manifest.get("acquisition_route"),
    )
    source_ref = manifest.get("source_ref")
    candidates = [
        name
        for name, spec in SOURCE_LANES.items()
        if (
            spec.task.dataset_id,
            spec.task.provider_id,
            spec.task.acquisition_route,
        )
        == task
        and source_ref in spec.source_refs
    ]
    if len(candidates) == 1:
        return candidates[0]
    names = set(candidates)
    basis = str(manifest.get("basis"))
    partitions = manifest.get("partitions")
    part = partitions[0] if isinstance(partitions, list) and partitions else {}
    scope = str(part.get("scope", "")) if isinstance(part, dict) else ""
    partition_id = str(part.get("partition_id", "")) if isinstance(part, dict) else ""
    match: str | None = None
    if names <= {"nse_index_price", "nse_index_volatility"}:
        match = {"price": "nse_index_price", "volatility": "nse_index_volatility"}.get(basis)
    elif names <= {"nifty50_gross_tri", "nifty50_net_tri"}:
        match = {"gross_tr": "nifty50_gross_tri", "net_tr": "nifty50_net_tri"}.get(basis)
    elif names <= {"usd_inr", "eur_inr", "gbp_inr", "jpy_inr"}:
        if source_ref == "yahoo_chart_usd_inr":
            match = "usd_inr"
        else:
            for name in candidates:
                if scope.startswith(f"{name}_") or scope == name:
                    match = name
                    break
    elif names <= {
        "gold_futures_proxy",
        "gold_purity_proxy",
        "silver_futures_proxy",
        "silver_purity_proxy",
    }:
        metal = (
            "gold"
            if "gold" in partition_id or "gold" in scope
            else ("silver" if "silver" in partition_id or "silver" in scope else None)
        )
        suffix = {"futures_fx": "futures_proxy", "purity_derived": "purity_proxy"}.get(basis)
        if metal and suffix:
            match = f"{metal}_{suffix}"
    elif names <= {"rbi_handbook_policy", "rbi_handbook_reserve_ratio"}:
        match = {
            "policy": "rbi_handbook_policy",
            "reserve_ratio": "rbi_handbook_reserve_ratio",
        }.get(basis)
    if match in names:
        return match
    raise SourcePublicationError("SOURCE_LANE_AMBIGUOUS")


def _verify_remote_extracted(
    repo: Path,
    *,
    target: str,
    built: extracted.BuiltExtractedBatch,
) -> str:
    _git(repo, "fetch", "origin", "refs/heads/data")
    commit = _git(repo, "rev-parse", "FETCH_HEAD")
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise SourcePublicationError("DATA_BRANCH_READBACK_FAILED")
    if built.manifest is None or built.compressed is None:
        raise SourcePublicationError("DATA_BRANCH_READBACK_FAILED")
    expected = {
        extracted.MANIFEST_FILE: encode(built.manifest) + b"\n",
        extracted.OBSERVATIONS_FILE: built.compressed,
    }
    for name, content in expected.items():
        path = f"{target}/{name}"
        readback = subprocess.run(
            ["git", "-C", str(repo), "show", f"FETCH_HEAD:{path}"],
            check=False,
            capture_output=True,
        )
        if readback.returncode or readback.stdout != content:
            raise SourcePublicationError("DATA_BRANCH_READBACK_FAILED")
    return commit


def publish_snapshot(  # noqa: C901
    candidate: CandidatePackage,
    *,
    repo: Path,
    registry: contract.Document,
    output: Path | None = None,
    lane: str | None = None,
) -> tuple[Path, str, str]:
    """Publish one immutable extracted delta batch and verify the fetched branch tree.

    Raw candidate bytes are validated before this call but are never written to
    the data branch. Only ``manifest.json`` and ``observations.jsonl.gz`` are
    committed under ``datasets/<task>/<source_ref>/<lane>/YYYY/MM/<batch>/``.
    """
    repo = validate_data_checkout(repo)
    lane_name = lane or _resolve_lane_name(candidate.manifest)
    if lane_name not in SOURCE_LANES:
        raise SourcePublicationError("SOURCE_LANE_NOT_ALLOWED")
    spec = SOURCE_LANES[lane_name]
    if spec.local_only:
        raise SourcePublicationError("SOURCE_LANE_LOCAL_ONLY")
    built = extracted.build_extracted_batch(
        candidate,
        repo=repo,
        lane=lane_name,
        registry=registry,
    )
    if built.state == "no_change":
        commit = _git(repo, "rev-parse", "HEAD")
        if built.existing_path is not None:
            return built.existing_path, commit, "no_change"
        raise SourcePublicationError("SOURCE_NO_CHANGE_WITHOUT_BATCH")
    assert built.manifest is not None
    target = extracted.batch_target_path(built.manifest, lane=lane_name)
    target_path = _target_directory(repo, target)
    if target_path.exists():
        raise SourcePublicationError("EXTRACTED_BATCH_PATH_COLLISION")

    if output is not None:
        output = output.expanduser().absolute()
        if output.resolve(strict=False).is_relative_to(repo) or repo.is_relative_to(
            output.resolve(strict=False)
        ):
            raise SourcePublicationError("OUTPUT_OVERLAPS_DATA_CHECKOUT")
        snapshot_dir = extracted.write_extracted_batch_directory(built, output)
        cleanup = False
    else:
        temporary = tempfile.TemporaryDirectory(prefix="market-data-extracted-")
        snapshot_dir = Path(temporary.name) / "batch"
        cleanup = True
        extracted.write_extracted_batch_directory(built, snapshot_dir)

    script = _collector_root() / "scripts" / "publish_data_branch.py"
    if not script.is_file():
        raise SourcePublicationError("DATA_BRANCH_WRITER_UNAVAILABLE")
    message = (
        f"Publish extracted {built.manifest['dataset_id']} "
        f"{built.manifest['batch_id'][:40]}"
    )
    result = subprocess.run(
        [
            os.fspath(Path(sys.executable)),
            os.fspath(script),
            "--repo",
            os.fspath(repo),
            "--source",
            os.fspath(snapshot_dir),
            "--target",
            target,
            "--message",
            message,
        ],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )
    if result.returncode:
        if cleanup:
            temporary.cleanup()
        raise SourcePublicationError("DATA_BRANCH_PUBLISH_FAILED")
    if cleanup:
        temporary.cleanup()
    commit = _verify_remote_extracted(repo, target=target, built=built)
    state = "no_change" if "DATA_BRANCH_NO_CHANGE" in result.stdout else "published"
    return repo.joinpath(*target.split("/")), commit, state
