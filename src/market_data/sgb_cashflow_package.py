"""Pinned third-party SGB scheduled-cashflow seed collection.

The public fork's CSV is a compiled, unverified schedule, not an RBI
publication and never evidence of a completed payment. Its source-reported
amounts and methodology are retained with warning quality and explicit
third-party lineage. The source commit and byte identities are fixed; no
provider or formula fallback is permitted.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime
from hashlib import sha1, sha256
from pathlib import Path

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import (
    NORMALIZED_MEMBER,
    PackageEError,
    build_package_e_candidate,
    rows_from_jsonl,
    validate_package_e_rows,
)
from market_data.package_e_sgb import read_sgb_cashflow_seed
from market_data.transport import Downloader, OpenResponse, https_response

SGB_CASHFLOW_SEED_TASK = TaskKey("sgb_cashflows", "indian_market_historical_data", "github")
SGB_CASHFLOW_SEED_SOURCE_REF = "indian_market_historical_data_sgb_cash_flows_csv"
SGB_CASHFLOW_SEED_MAPPING_VERSION = "pinned_fork_sgb_cashflows_v1"
SGB_CASHFLOW_SEED_URL = (
    "https://raw.githubusercontent.com/devraghu/indian-market-historical-data/"
    "6ce5d698011faeb65e2f0260d1f62bc9f801b1e8/data/SGB/sgb_cash_flows.csv"
)
SGB_CASHFLOW_SEED_HOST = "raw.githubusercontent.com"
SGB_CASHFLOW_SEED_COMMIT = "6ce5d698011faeb65e2f0260d1f62bc9f801b1e8"
SGB_CASHFLOW_SEED_GIT_BLOB = "5248664b442dcb17f2f0762c44fef3bcdba9354e"
SGB_CASHFLOW_SEED_SHA256 = "7738441b677a5afbf9abdce7b0d44c0117051fbf15fd3c911839893ba93ed97f"
SGB_CASHFLOW_SEED_SIZE = 74_535
SGB_CASHFLOW_SEED_ROW_COUNT = 1_139
SGB_CASHFLOW_SEED_START = date(2016, 5, 30)
SGB_CASHFLOW_SEED_END = date(2032, 2, 21)
SGB_CASHFLOW_SEED_RECOVERY_DAYS = 30
SGB_CASHFLOW_SEED_BYTES_LIMIT = 128 * 1024
SGB_CASHFLOW_SEED_RAW_MEMBER = "raw/sgb_cash_flows.csv"
SGB_CASHFLOW_SEED_PIN_MEMBER = "raw/source_pin.json"
_PUBLICATION_FIELDS = {
    "delivery_host",
    "classification",
    "rights_ref",
    "published_at",
    "snapshot_id",
    "base_id",
    "parent_id",
    "sequence",
}


def default_sgb_cashflow_seed_window() -> DateRange:
    """Return the full audited seed interval, including its future schedule rows."""
    return DateRange(SGB_CASHFLOW_SEED_START, SGB_CASHFLOW_SEED_END)


def _validate_window(requested: DateRange) -> None:
    baseline = default_sgb_cashflow_seed_window()
    if requested == baseline:
        return
    if (
        requested.start < SGB_CASHFLOW_SEED_START
        or requested.end > SGB_CASHFLOW_SEED_END
        or (requested.end - requested.start).days >= SGB_CASHFLOW_SEED_RECOVERY_DAYS
    ):
        raise CollectorError("SGB_CASHFLOW_SEED_RECOVERY_WINDOW")


def _git_blob_sha1(raw: bytes) -> str:
    header = f"blob {len(raw)}\0".encode("ascii")
    return sha1(header + raw).hexdigest()


def _source_pin() -> bytes:
    return json.dumps(
        {
            "schema": "pinned_third_party_seed_v1",
            "repository": "devraghu/indian-market-historical-data",
            "commit": SGB_CASHFLOW_SEED_COMMIT,
            "path": "data/SGB/sgb_cash_flows.csv",
            "source_url": SGB_CASHFLOW_SEED_URL,
            "git_blob_sha1": SGB_CASHFLOW_SEED_GIT_BLOB,
            "sha256": SGB_CASHFLOW_SEED_SHA256,
            "size_bytes": SGB_CASHFLOW_SEED_SIZE,
            "row_count": SGB_CASHFLOW_SEED_ROW_COUNT,
            "observed_date_range": {
                "start": SGB_CASHFLOW_SEED_START.isoformat(),
                "end": SGB_CASHFLOW_SEED_END.isoformat(),
            },
            "caveat": (
                "compiled third-party schedule; not verified RBI terms or confirmed payment "
                "history"
            ),
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("ascii")


def _validate_source(raw: bytes) -> tuple[contract.Document, ...]:
    if type(raw) is not bytes or len(raw) != SGB_CASHFLOW_SEED_SIZE:
        raise CollectorError("SGB_CASHFLOW_SEED_SIZE")
    if (
        sha256(raw).hexdigest() != SGB_CASHFLOW_SEED_SHA256
        or _git_blob_sha1(raw) != SGB_CASHFLOW_SEED_GIT_BLOB
    ):
        raise CollectorError("SGB_CASHFLOW_SEED_PIN_MISMATCH")
    try:
        rows = read_sgb_cashflow_seed(raw)
    except PackageEError as exc:
        raise CollectorError(str(exc)) from None
    if len(rows) != SGB_CASHFLOW_SEED_ROW_COUNT:
        raise CollectorError("SGB_CASHFLOW_SEED_ROW_COUNT")
    observed_dates = [row["observed"]["start"] for row in rows]
    if (
        min(observed_dates) != SGB_CASHFLOW_SEED_START.isoformat()
        or max(observed_dates) != SGB_CASHFLOW_SEED_END.isoformat()
    ):
        raise CollectorError("SGB_CASHFLOW_SEED_DATE_RANGE")
    return rows


def build_sgb_cashflow_seed_candidate(
    raw: bytes,
    *,
    requested: DateRange,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Build a caveated public baseline from the exact pinned third-party CSV."""
    _validate_window(requested)
    if not re.fullmatch(r"[0-9a-f]{40}", collector_commit):
        raise CollectorError("SGB_CASHFLOW_SEED_COLLECTOR_COMMIT")
    if fetched_at.tzinfo is None or fetched_at.utcoffset() is None:
        raise CollectorError("SGB_CASHFLOW_SEED_FETCH_TIME")
    if created_at.tzinfo is None or created_at.utcoffset() is None or created_at < fetched_at:
        raise CollectorError("SGB_CASHFLOW_SEED_CREATED_TIME")

    evidence = sha256(raw).hexdigest()
    fetched = fetched_at.astimezone(UTC).isoformat().replace("+00:00", "Z")
    rows = []
    for source_row in _validate_source(raw):
        payment_date = date.fromisoformat(source_row["observed"]["start"])
        if not requested.start <= payment_date <= requested.end:
            continue
        row = dict(source_row)
        row.update(SGB_CASHFLOW_SEED_TASK.fields())
        row["unit"] = "inr_per_gram"
        row["fetched_at"] = fetched
        row["evidence"] = evidence
        # The source values are already flagged derived/warning by the audited
        # seed parser; retain its formula IDs and do not infer payment status.
        rows.append(row)
    if not rows:
        raise CollectorError("SGB_CASHFLOW_SEED_NO_ROWS_IN_WINDOW")
    partition_id = "sgb_cashflow_seed_" f"{requested.start:%Y%m%d}_{requested.end:%Y%m%d}"
    return build_package_e_candidate(
        task=SGB_CASHFLOW_SEED_TASK,
        rows=rows,
        raw_members={
            SGB_CASHFLOW_SEED_RAW_MEMBER: (raw, "text/csv"),
            SGB_CASHFLOW_SEED_PIN_MEMBER: (_source_pin(), "application/json"),
        },
        requested=requested,
        partition_id=partition_id,
        scope="third_party_compiled_sgb_cashflow_schedule",
        source_ref=SGB_CASHFLOW_SEED_SOURCE_REF,
        mapping_version=SGB_CASHFLOW_SEED_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def collect_sgb_cashflow_seed_candidate(
    store: BlobStore,
    *,
    requested: DateRange,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse = https_response,
) -> CandidatePackage:
    """Fetch the pinned public-fork CSV once and build the selected date window."""
    _validate_window(requested)
    downloader = Downloader(store, frozenset({SGB_CASHFLOW_SEED_HOST}), open_response=open_response)

    def validate_csv(path: Path) -> None:
        _validate_source(path.read_bytes())

    receipt = downloader.fetch(
        SGB_CASHFLOW_SEED_URL,
        "text/plain",
        limit=SGB_CASHFLOW_SEED_BYTES_LIMIT,
        validate=validate_csv,
    )
    return build_sgb_cashflow_seed_candidate(
        store.verify(receipt.blob).read_bytes(),
        requested=requested,
        fetched_at=receipt.fetched_at,
        created_at=datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
    )


def verify_sgb_cashflow_seed_candidate(
    manifest: Mapping[str, object],
    members: Mapping[str, bytes],
    registry: contract.Document,
) -> None:
    """Rebuild the public cash-flow projection from pinned CSV plus source pin."""
    doc = dict(manifest)
    contract.manifest(doc, registry)
    if (
        doc.get("dataset_id") != SGB_CASHFLOW_SEED_TASK.dataset_id
        or doc.get("provider_id") != SGB_CASHFLOW_SEED_TASK.provider_id
        or doc.get("acquisition_route") != SGB_CASHFLOW_SEED_TASK.acquisition_route
        or doc.get("source_ref") != SGB_CASHFLOW_SEED_SOURCE_REF
        or doc.get("mapping_version") != SGB_CASHFLOW_SEED_MAPPING_VERSION
    ):
        raise CollectorError("SGB_CASHFLOW_SEED_PACKAGE_INVALID")
    partitions = doc.get("partitions")
    if (
        not isinstance(partitions, list)
        or len(partitions) != 1
        or not isinstance(partitions[0], dict)
    ):
        raise CollectorError("SGB_CASHFLOW_SEED_PACKAGE_INVALID")
    partition = partitions[0]
    expected_range = partition.get("expected_range")
    if not isinstance(expected_range, dict):
        raise CollectorError("SGB_CASHFLOW_SEED_PACKAGE_INVALID")
    requested = DateRange(
        date.fromisoformat(str(expected_range.get("start"))),
        date.fromisoformat(str(expected_range.get("end"))),
    )
    _validate_window(requested)
    if (
        partition.get("partition_id")
        != f"sgb_cashflow_seed_{requested.start:%Y%m%d}_{requested.end:%Y%m%d}"
        or partition.get("scope") != "third_party_compiled_sgb_cashflow_schedule"
    ):
        raise CollectorError("SGB_CASHFLOW_SEED_PACKAGE_INVALID")
    if set(members) != {
        SGB_CASHFLOW_SEED_RAW_MEMBER,
        SGB_CASHFLOW_SEED_PIN_MEMBER,
        NORMALIZED_MEMBER,
    }:
        raise CollectorError("SGB_CASHFLOW_SEED_MEMBER_SET")
    if members[SGB_CASHFLOW_SEED_PIN_MEMBER] != _source_pin():
        raise CollectorError("SGB_CASHFLOW_SEED_PIN_MISMATCH")
    rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(doc, rows_from_jsonl(members[NORMALIZED_MEMBER]), registry)
    fetched_at = doc.get("fetched_at")
    created_at = doc.get("created_at")
    if not isinstance(fetched_at, str) or not isinstance(created_at, str):
        raise CollectorError("SGB_CASHFLOW_SEED_TIMESTAMP")
    rebuilt = build_sgb_cashflow_seed_candidate(
        members[SGB_CASHFLOW_SEED_RAW_MEMBER],
        requested=requested,
        fetched_at=contract.instant(fetched_at),
        created_at=contract.instant(created_at),
        collector_commit=str(doc.get("collector_commit", "")),
        registry=registry,
    )
    source_manifest = {key: value for key, value in doc.items() if key not in _PUBLICATION_FIELDS}
    rebuilt_manifest = {
        key: value for key, value in rebuilt.manifest.items() if key not in _PUBLICATION_FIELDS
    }
    if source_manifest != rebuilt_manifest or rebuilt.members != dict(members):
        raise CollectorError("SGB_CASHFLOW_SEED_PROJECTION_MISMATCH")
