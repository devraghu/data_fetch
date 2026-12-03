"""Build a private, baseline-only AMFI NAVAll candidate from retained bytes."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from hashlib import sha256

from zoneinfo import ZoneInfo

from market_data import contracts_v1 as contract
from market_data.amfi_nav import NavAllRow, parse_navall
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey

AMFI_NAV = TaskKey("mf_nav", "amfi", "github")
_IST = ZoneInfo("Asia/Kolkata")
_SEMANTICS = {"frequency": "day", "unit": "inr_per_unit", "basis": "nav"}
_RAW = "raw/NAVAll.txt"
_NORMALIZED = "normalized/observations.jsonl"


def _encode(document: object) -> bytes:
    return json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _stamp(value: datetime) -> str:
    if value.utcoffset() is None:
        raise CollectorError("AMFI_TIMESTAMP_REQUIRES_TIMEZONE")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _record(row: NavAllRow, evidence: str, fetched_at: str) -> contract.Document:
    assert row.date is not None and row.nav is not None
    day = row.date.isoformat()
    return {
        "schema_version": 1,
        **AMFI_NAV.fields(),
        **_SEMANTICS,
        "subject": {"kind": "scheme", "namespace": "amfi", "key": row.code},
        "provider_key": row.code,
        "observation_key": row.code,
        "observed": {"start": day, "end": day},
        "session_timezone": "Asia/Kolkata",
        "published_at": None,
        "observed_at": None,
        "fetched_at": fetched_at,
        "evidence": evidence,
        "revision": 0,
        "revision_status": "unknown",
        "data_class": "observed",
        "quality": "passed",
        "values": {
            "nav": format(row.nav, "f"),
            "repurchase_price": None,
            "sale_price": None,
        },
    }


def _warnings(issues: dict[str, int], outside_window: int) -> list[contract.Document]:
    counts = dict(issues)
    if outside_window:
        counts["AMFI_NAV_OUTSIDE_REQUEST"] = outside_window
    codes = sorted(counts)
    if len(codes) > 10:
        counts["OTHER_AMFI_NAV_WARNINGS"] = sum(counts[code] for code in codes[9:])
        codes = [*codes[:9], "OTHER_AMFI_NAV_WARNINGS"]
    return [
        {
            "code": code,
            "category": "source_quality",
            "stage": "validate",
            "http_code": None,
            "subprocess_code": None,
            "retryable": False,
            "message": f"{counts[code]} occurrence(s); see retained NAVAll evidence",
            "attempt_count": 1,
            "sample_ref": _RAW,
        }
        for code in codes
    ]


def build_amfi_nav_baseline(
    raw: bytes,
    requested: DateRange,
    *,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
    publication_rights_ref: str | None = None,
) -> CandidatePackage:
    """Stage GitHub-route input, not a verified receipt or publication decision.

    The caller owns acquisition provenance and source time qualification. The
    package is always partial and is not eligible absence evidence. An explicit
    rights reference prepares a delivery candidate; the publisher still demands
    its repository-scoped grant.
    """
    fetched, created = _stamp(fetched_at), _stamp(created_at)
    if requested.end > fetched_at.astimezone(_IST).date():
        raise CollectorError("AMFI_REQUEST_AFTER_FETCH_DAY")
    parsed = parse_navall(raw)
    if any(day > fetched_at.astimezone(_IST).date() for day in parsed.nav_days):
        raise CollectorError("AMFI_NAV_DATE_AFTER_FETCH_DAY")
    selected = sorted(
        (
            row
            for row in parsed.rows
            if row.issue is None
            and row.code not in parsed.duplicate_codes
            and row.date is not None
            and requested.start <= row.date <= requested.end
        ),
        key=lambda row: (row.date, row.code),
    )
    if not selected:
        if parsed.nav_days and max(parsed.nav_days) < requested.start:
            raise CollectorError("AMFI_NAV_STALE")
        raise CollectorError("AMFI_NO_USABLE_OBSERVATIONS")
    rows = [_record(row, parsed.sha256, fetched) for row in selected]
    members = {_RAW: raw, _NORMALIZED: b"".join(_encode(row) + b"\n" for row in rows)}
    member_meta = [
        {
            "path": name,
            "sha256": sha256(members[name]).hexdigest(),
            "size_bytes": len(members[name]),
            "content_type": media,
            "role": role,
        }
        for name, media, role in (
            (_RAW, "text/plain", "raw"),
            (_NORMALIZED, "application/x-ndjson", "normalized"),
        )
    ]
    manifest = {
        "schema_version": 1,
        **AMFI_NAV.fields(),
        **_SEMANTICS,
        "delivery_host": "github" if publication_rights_ref else "local",
        "classification": "public_eligible" if publication_rights_ref else "private_market",
        "source_ref": "amfi_navall",
        "rights_ref": publication_rights_ref or "private_review_only",
        "lineage_group": "amfi_publication",
        "collector_version": "amfi_navall_v1",
        "collector_commit": collector_commit,
        "created_at": created,
        "fetched_at": fetched,
        "published_at": None,
        "mapping_version": "amfi_scheme_code_v1",
        "normalization_version": "amfi_navall_v1",
        "selection_policy_version": "amfi_daily_exact_v1",
        "kind": "baseline",
        "parent_id": None,
        "sequence": 0,
        "members": member_meta,
        "partitions": [
            {
                "partition_id": "requested_nav_window",
                "scope": "amfi_navall_unqualified",
                "expected_range": requested.fields(),
                "observed_range": {
                    "start": rows[0]["observed"]["start"],
                    "end": rows[-1]["observed"]["end"],
                },
                "observed_count": len(rows),
                "expected_count": None,
                "missing": [],
                "state": "partial",
                "universe": "unknown",
                "universe_evidence": None,
                "covered_fields": ["nav"],
                "unavailable_fields": ["repurchase_price", "sale_price"],
                "accepted_through": None,
            }
        ],
        "quality": "warning",
        "errors": _warnings(
            parsed.issues,
            sum(
                count
                for day, count in parsed.nav_days.items()
                if not requested.start <= day <= requested.end
            ),
        ),
    }
    snapshot = "amfi-navall-" + sha256(_encode(manifest)).hexdigest()
    manifest.update(snapshot_id=snapshot, base_id=snapshot)
    contract.verify_records(manifest, rows, registry)
    return CandidatePackage(manifest, members)


def verify_amfi_nav_baseline(
    manifest: contract.Document, members: dict[str, bytes], registry: contract.Document
) -> None:
    """Bind normalized bytes and coverage to raw evidence before any later import."""
    contract.manifest(manifest, registry)
    partitions = manifest["partitions"]
    if (
        any(manifest[key] != value for key, value in AMFI_NAV.fields().items())
        or len(partitions) != 1
        or members.keys() != {_RAW, _NORMALIZED}
        or manifest["fetched_at"] is None
    ):
        raise CollectorError("UNQUALIFIED_AMFI_BASELINE")
    window = partitions[0]["expected_range"]
    rebuilt = build_amfi_nav_baseline(
        members[_RAW],
        DateRange(date.fromisoformat(window["start"]), date.fromisoformat(window["end"])),
        fetched_at=contract.instant(manifest["fetched_at"]),
        created_at=contract.instant(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
        publication_rights_ref=(
            manifest["rights_ref"] if manifest["classification"] == "public_eligible" else None
        ),
    )
    if manifest != rebuilt.manifest or members != rebuilt.members:
        raise CollectorError("AMFI_BASELINE_EVIDENCE_MISMATCH")
