"""Bounded private MFAPI history packages from retained per-scheme responses."""

from __future__ import annotations

from datetime import UTC, date, datetime
from hashlib import sha256

from market_data import contracts_v1 as contract
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.mfapi_nav import parse_history
from market_data.packages import encode

MFAPI = TaskKey("mf_nav", "mfapi", "local_direct")
POLICY = "mfapi_repair_exact_v1"
RAW = "raw/mfapi-history.json"
NORMALIZED = "normalized/observations.jsonl"
_SEMANTICS = {"frequency": "day", "unit": "inr_per_unit", "basis": "nav"}


def _timestamp(value: datetime) -> str:
    if value.utcoffset() is None:
        raise CollectorError("MFAPI_FETCH_TIME_REQUIRES_TIMEZONE")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def build_history_candidate(
    raw: bytes,
    *,
    code: str,
    window: DateRange,
    wanted: tuple[date, ...],
    fetched_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Prepare exact observations, not invented provider revision order."""
    fetched = _timestamp(fetched_at)
    days = tuple(sorted(set(wanted)))
    contract.require(
        len(days) == len(wanted)
        and 0 < len(days) <= 256
        and all(window.start <= day <= window.end for day in days),
        "invalid MFAPI requested days",
    )
    observed = parse_history(raw, code)
    if any(day < window.start or day > window.end for day in observed):
        raise CollectorError("MFAPI_HISTORY_OUTSIDE_REQUEST")
    chosen = [day for day in days if day in observed]
    if not chosen:
        raise CollectorError("MFAPI_HISTORY_NO_OBSERVATIONS")
    digest = sha256(raw).hexdigest()
    rows = [
        {
            "schema_version": 1,
            **MFAPI.fields(),
            **_SEMANTICS,
            "subject": {"kind": "scheme", "namespace": "amfi", "key": code},
            "provider_key": code,
            "observation_key": code,
            "observed": DateRange(day, day).fields(),
            "session_timezone": "Asia/Kolkata",
            "published_at": None,
            "fetched_at": fetched,
            "observed_at": None,
            "evidence": digest,
            "revision": 0,
            "revision_status": "unknown",
            "data_class": "observed",
            "quality": "passed",
            "values": dict(nav=format(observed[day], "f"), repurchase_price=None, sale_price=None),
        }
        for day in chosen
    ]
    normalized = b"".join(encode(row) + b"\n" for row in rows)
    members = {RAW: raw, NORMALIZED: normalized}
    manifest = {
        "schema_version": 1,
        **MFAPI.fields(),
        **_SEMANTICS,
        "delivery_host": "local",
        "classification": "private_market",
        "source_ref": f"mfapi_history:{code}",
        "rights_ref": "private_review_only",
        "lineage_group": "amfi_publication",
        "collector_version": "mfapi_history_v1",
        "collector_commit": collector_commit,
        "created_at": fetched,
        "fetched_at": fetched,
        "published_at": None,
        "mapping_version": "amfi_scheme_code_v1",
        "normalization_version": "mfapi_history_v1",
        "selection_policy_version": POLICY,
        "kind": "baseline",
        "parent_id": None,
        "sequence": 0,
        "members": [
            dict(
                path=path,
                sha256=sha256(members[path]).hexdigest(),
                size_bytes=len(members[path]),
                content_type=media,
                role=role,
            )
            for path, media, role in (
                (RAW, "application/json", "raw"),
                (NORMALIZED, "application/x-ndjson", "normalized"),
            )
        ],
        "partitions": [
            {
                "partition_id": f"mfapi_history_{code}",
                "scope": f"mfapi_history:{code}",
                "expected_range": window.fields(),
                "observed_range": DateRange(chosen[0], chosen[-1]).fields(),
                "observed_count": len(rows),
                "expected_count": len(days),
                "missing": [DateRange(day, day).fields() for day in days if day not in observed],
                "state": "partial",
                "universe": "unknown",
                "universe_evidence": None,
                "covered_fields": ["nav"],
                "unavailable_fields": ["repurchase_price", "sale_price"],
                "accepted_through": None,
            },
        ],
        "quality": "warning",
        "errors": [],
    }
    ident = "mfapi-history-" + sha256(encode(manifest)).hexdigest()
    manifest.update(snapshot_id=ident, base_id=ident)
    contract.verify_records(manifest, rows, registry)
    return CandidatePackage(manifest, members)


def verify_history_candidate(
    manifest: contract.Document, supplied: dict[str, bytes], registry: contract.Document
) -> None:
    contract.manifest(manifest, registry)
    if (
        supplied.keys() != {RAW, NORMALIZED}
        or len(manifest["partitions"]) != 1
        or manifest["fetched_at"] is None
        or not manifest["source_ref"].startswith("mfapi_history:")
    ):
        raise CollectorError("UNQUALIFIED_MFAPI_HISTORY_PACKAGE")
    (part,) = manifest["partitions"]
    normalized = supplied[NORMALIZED].splitlines()
    if not 0 < len(normalized) <= 256:
        raise CollectorError("MFAPI_HISTORY_RECORD_LIMIT")
    days = [date.fromisoformat(item["start"]) for item in part["missing"]]
    for line in normalized:
        record = contract.strict_json(line)
        contract.observation(record, registry)
        days.append(date.fromisoformat(record["observed"]["start"]))
    window = part["expected_range"]
    rebuilt = build_history_candidate(
        supplied[RAW],
        code=manifest["source_ref"].split(":", 1)[1],
        window=DateRange(date.fromisoformat(window["start"]), date.fromisoformat(window["end"])),
        wanted=tuple(days),
        fetched_at=contract.instant(manifest["fetched_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != supplied:
        raise CollectorError("MFAPI_HISTORY_EVIDENCE_MISMATCH")
