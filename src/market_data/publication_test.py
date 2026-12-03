"""Isolated synthetic package used only by the manual GitHub publication test."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from typing import Final

from market_data import contracts_v1 as contract
from market_data.collector import CandidatePackage, TaskKey
from market_data.packages import encode

TEST_TASK = TaskKey("mf_nav", "mfapi", "github")
TEST_SOURCE_REF: Final = "synthetic_publication_test"
TEST_RIGHTS_REF: Final = "operator_authorized_test_fixture"
_CREATED = datetime(2024, 2, 29, 12, 1, tzinfo=UTC)
_FETCHED = datetime(2024, 2, 29, 12, 0, tzinfo=UTC)


def build_publication_test_candidate(
    registry: contract.Document,
    *,
    task: TaskKey = TEST_TASK,
    nav_value: str = "1.0",
) -> CandidatePackage:
    """Build deterministic, non-source bytes for the `test` release namespace."""
    if not isinstance(nav_value, str):
        raise ValueError("invalid synthetic NAV value")
    try:
        numeric_nav = Decimal(nav_value)
    except InvalidOperation:
        raise ValueError("invalid synthetic NAV value") from None
    if not numeric_nav.is_finite() or numeric_nav < 0:
        raise ValueError("invalid synthetic NAV value")
    day = date(2024, 2, 29).isoformat()
    raw = encode({"fixture_version": 1, "rows": [{"day": day, "nav": nav_value}]}) + b"\n"
    evidence = sha256(raw).hexdigest()
    row: contract.Document = {
        "schema_version": 1,
        **task.fields(),
        "subject": {"kind": "scheme", "namespace": "fixture", "key": "synthetic_nav"},
        "provider_key": "synthetic_nav",
        "observation_key": "synthetic_nav",
        "observed": {"start": day, "end": day},
        "frequency": "day",
        "unit": "inr_per_unit",
        "basis": "nav",
        "session_timezone": "Asia/Kolkata",
        "published_at": None,
        "fetched_at": _FETCHED.isoformat().replace("+00:00", "Z"),
        "observed_at": None,
        "evidence": evidence,
        "revision": 0,
        "revision_status": "unknown",
        "data_class": "observed",
        "quality": "warning",
        "values": {"nav": nav_value, "repurchase_price": None, "sale_price": None},
    }
    members = {
        "raw/synthetic.json": raw,
        "normalized/observations.jsonl": encode(row) + b"\n",
    }
    manifest: contract.Document = {
        "schema_version": 1,
        **task.fields(),
        "delivery_host": "github",
        "classification": "public_eligible",
        "source_ref": TEST_SOURCE_REF,
        "rights_ref": TEST_RIGHTS_REF,
        "lineage_group": "synthetic_publication_test",
        "collector_version": "synthetic_publication_test_v1",
        "collector_commit": "0" * 40,
        "created_at": _CREATED.isoformat().replace("+00:00", "Z"),
        "fetched_at": _FETCHED.isoformat().replace("+00:00", "Z"),
        "published_at": None,
        "mapping_version": "synthetic_test_v1",
        "normalization_version": "synthetic_test_v1",
        "selection_policy_version": "synthetic_test_v1",
        "frequency": "day",
        "unit": "inr_per_unit",
        "basis": "nav",
        "kind": "baseline",
        "parent_id": None,
        "sequence": 0,
        "members": [
            {
                "path": name,
                "sha256": sha256(raw).hexdigest(),
                "size_bytes": len(raw),
                "content_type": media,
                "role": role,
            }
            for name, raw, media, role in (
                ("raw/synthetic.json", members["raw/synthetic.json"], "application/json", "raw"),
                (
                    "normalized/observations.jsonl",
                    members["normalized/observations.jsonl"],
                    "application/x-ndjson",
                    "normalized",
                ),
            )
        ],
        "partitions": [
            {
                "partition_id": "synthetic_fixture",
                "scope": "synthetic_publication_test",
                "expected_range": {"start": day, "end": day},
                "observed_range": {"start": day, "end": day},
                "observed_count": 1,
                "expected_count": 1,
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
        "errors": [],
    }
    seed = encode(
        {
            "task": task.fields(),
            "source_ref": manifest["source_ref"],
            "rights_ref": manifest["rights_ref"],
            "members": manifest["members"],
            "created_at": manifest["created_at"],
        }
    )
    snapshot = "publication-test-" + sha256(seed).hexdigest()[:40]
    manifest.update(snapshot_id=snapshot, base_id=snapshot)
    contract.manifest(manifest, registry)
    contract.verify_records(manifest, (row,), registry)
    return CandidatePackage(manifest, members)
