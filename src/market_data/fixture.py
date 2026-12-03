"""Synthetic MF NAV adapter. Never consults the network or writes files."""

import json
from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

from market_data import contracts_v1 as contract
from market_data.collector import (
    FIXTURE_BYTES_LIMIT,
    FIXTURE_ROWS_LIMIT,
    CandidatePackage,
    CollectorError,
    DateRange,
    TaskKey,
)

FIXTURE_TASK = TaskKey("mf_nav", "mfapi", "local_direct")


def json_bytes(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


class NavFixture:
    """The registry tuple is a wire-shape fixture, not provider access/approval."""

    def __init__(self, path: Path, registry: contract.Document):
        self.path = path
        self.registry = registry

    def fetch(self, requested: DateRange) -> bytes:
        if not self.path.is_file():
            raise CollectorError("fixture must be a regular file")
        with self.path.open("rb") as source:
            raw = source.read(FIXTURE_BYTES_LIMIT + 1)
        if not raw or len(raw) > FIXTURE_BYTES_LIMIT:
            raise CollectorError("fixture size outside bounds")
        return raw

    def parse(self, raw: bytes, requested: DateRange) -> list[contract.Document]:
        fixture = contract.strict_json(raw.decode("utf-8"))
        contract.shape(
            fixture,
            fixture_version=contract.version,
            rows=contract.array(
                lambda row: contract.shape(row, day="date", nav="decimal"),
                maximum=FIXTURE_ROWS_LIMIT,
            ),
        )
        evidence = sha256(raw).hexdigest()
        all_days = [row["day"] for row in fixture["rows"]]
        contract.require(len(set(all_days)) == len(all_days), "duplicate fixture day")
        records = []
        for row in sorted(fixture["rows"], key=lambda item: item["day"]):
            day = date.fromisoformat(row["day"])
            # Reject malformed NAV even outside the requested interval.
            contract.require(Decimal(row["nav"]) > 0, "nonpositive fixture NAV")
            if not requested.start <= day <= requested.end:
                continue
            records.append(
                {
                    "schema_version": 1,
                    **FIXTURE_TASK.fields(),
                    "subject": {"kind": "scheme", "namespace": "fixture", "key": "synthetic_nav"},
                    "provider_key": "synthetic_nav",
                    "observation_key": "synthetic_nav",
                    "observed": {"start": row["day"], "end": row["day"]},
                    "frequency": "day",
                    "unit": "inr_per_unit",
                    "basis": "nav",
                    "session_timezone": "Asia/Kolkata",
                    "published_at": None,
                    "fetched_at": None,
                    "observed_at": None,
                    "evidence": evidence,
                    "revision": 0,
                    "revision_status": "unknown",
                    "data_class": "observed",
                    "quality": "passed",
                    "values": {"nav": row["nav"], "repurchase_price": None, "sale_price": None},
                }
            )
        return records

    def validate(self, records: list[contract.Document]) -> None:
        for record in records:
            contract.observation(record, self.registry)

    def package(
        self, raw: bytes, records: list[contract.Document], requested: DateRange
    ) -> CandidatePackage:
        if not records:
            raise CollectorError("no selected records")
        members = {
            "raw/synthetic.json": raw,
            "normalized/observations.jsonl": b"".join(json_bytes(row) + b"\n" for row in records),
        }
        member_meta = [
            {
                "path": name,
                "sha256": sha256(value).hexdigest(),
                "size_bytes": len(value),
                "content_type": mime,
                "role": role,
            }
            for (name, value), mime, role in zip(
                members.items(),
                ("application/json", "application/x-ndjson"),
                ("raw", "normalized"),
                strict=True,
            )
        ]
        snapshot = (
            "fixture-"
            + sha256(
                json_bytes([FIXTURE_TASK.fields(), requested.fields(), member_meta])
            ).hexdigest()[:40]
        )
        manifest = {
            "schema_version": 1,
            "snapshot_id": snapshot,
            **FIXTURE_TASK.fields(),
            "delivery_host": "local",
            "classification": "private_market",
            "source_ref": "synthetic_fixture_only",
            "rights_ref": "test_only",
            "lineage_group": "synthetic_fixture",
            "collector_version": "fixture_v1",
            # Constant synthetic values make offline replay byte-for-byte reproducible.
            "collector_commit": "0" * 40,
            "created_at": "2000-01-01T00:00:00Z",
            "fetched_at": None,
            "published_at": None,
            "mapping_version": "fixture_v1",
            "normalization_version": "fixture_v1",
            "selection_policy_version": "no_selection",
            "frequency": "day",
            "unit": "inr_per_unit",
            "basis": "nav",
            "kind": "baseline",
            "base_id": snapshot,
            "parent_id": None,
            "sequence": 0,
            "members": member_meta,
            "partitions": [
                {
                    "partition_id": "synthetic",
                    "scope": "synthetic_fixture",
                    "expected_range": requested.fields(),
                    "observed_range": {
                        "start": records[0]["observed"]["start"],
                        "end": records[-1]["observed"]["end"],
                    },
                    "observed_count": len(records),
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
            "errors": [],
        }
        contract.verify_records(manifest, records, self.registry)
        return CandidatePackage(manifest, members)
