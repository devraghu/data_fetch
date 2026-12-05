"""NIFTY 50 gross/net total-return-index packages from the public Nifty form."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Any

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import NORMALIZED_MEMBER, build_package_e_candidate
from market_data.transport import (
    NIFTY_TRI_FORM_URL,
    NIFTY_TRI_HOST,
    Downloader,
    OpenPostResponse,
    https_post_response,
)

NIFTY_TRI_TASK = TaskKey("index_tri", "nifty_indices", "github")
NIFTY_TRI_SOURCE_REF = "nifty_indices_tri_form_json"
NIFTY_TRI_MAPPING_VERSION = "nifty_indices_tri_form_v1"
NIFTY_TRI_MAX_DAYS = 30
NIFTY_TRI_BYTES_LIMIT = 2 * 1024 * 1024
NIFTY_TRI_MAX_RECORDS = 50_000
NIFTY_TRI_INDEX_NAME = "NIFTY 50"
NIFTY_TRI_INDEX_KEY = "NIFTY_50"
NIFTY_TRI_RAW_PREFIX = "raw/nifty_indices/nifty50_tri_form_"
_NIFTY_TRI_CORE = frozenset(
    {"Index Name", "Date", "TotalReturnsIndex", "RequestNumber", "NTR_Value"}
)
_NIFTY_TRI_FIELD = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,63}\Z")
_NIFTY_TRI_LEVEL = re.compile(r"(?:0|[1-9][0-9]{0,15})(?:\.[0-9]{1,10})?\Z")
_NIFTY_TRI_DATE = re.compile(r"([0-9]{2}) ([A-Z][a-z]{2}) ([0-9]{4})\Z")
_NIFTY_TRI_MONTHS = (
    "Jan",
    "Feb",
    "Mar",
    "Apr",
    "May",
    "Jun",
    "Jul",
    "Aug",
    "Sep",
    "Oct",
    "Nov",
    "Dec",
)
_NIFTY_TRI_MONTH_NUMBERS = {name: index for index, name in enumerate(_NIFTY_TRI_MONTHS, 1)}
_NIFTY_TRI_ERRORS = frozenset({"error", "errors", "exception", "message", "stacktrace"})
_NIFTY_TRI_RAW_MEMBER = re.compile(
    r"raw/nifty_indices/nifty50_tri_form_([0-9]{8})_([0-9]{8})\.json\Z"
)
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


@dataclass(frozen=True, slots=True)
class _TriRow:
    day: date
    total_returns_index: str
    net_total_return_index: str


def default_nifty_tri_window(today: date) -> DateRange:
    """Return a bounded 30-date overlap ending on the Asia/Kolkata date."""
    if type(today) is not date:
        raise ValueError("NIFTY_TRI_WINDOW")
    return DateRange(today - timedelta(days=NIFTY_TRI_MAX_DAYS - 1), today)


def _validate_window(requested: DateRange) -> None:
    if (
        type(requested.start) is not date
        or type(requested.end) is not date
        or requested.start > requested.end
        or (requested.end - requested.start).days >= NIFTY_TRI_MAX_DAYS
    ):
        raise CollectorError("NIFTY_TRI_WINDOW")


def _source_date(value: str) -> date:
    match = _NIFTY_TRI_DATE.fullmatch(value)
    if match is None or match.group(2) not in _NIFTY_TRI_MONTH_NUMBERS:
        raise CollectorError("NIFTY_TRI_DATE_INVALID")
    day, month, year = (
        int(match.group(1)),
        _NIFTY_TRI_MONTH_NUMBERS[match.group(2)],
        int(match.group(3)),
    )
    try:
        return date(year, month, day)
    except ValueError:
        raise CollectorError("NIFTY_TRI_DATE_INVALID") from None


def _scalar(value: Any) -> bool:
    if value is None or type(value) in {bool, int}:
        return True
    if isinstance(value, str):
        return len(value) <= 1024
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, Decimal):
        return value.is_finite()
    return False


def _level(value: str) -> str:
    if not _NIFTY_TRI_LEVEL.fullmatch(value) or Decimal(value) <= 0:
        raise CollectorError("NIFTY_TRI_LEVEL_INVALID")
    return value


def _cinfo(requested: DateRange) -> str:
    def short_date(day: date) -> str:
        return f"{day.day:02d}-{_NIFTY_TRI_MONTHS[day.month - 1]}-{day.year:04d}"

    inner = (
        f"{{'name':'{NIFTY_TRI_INDEX_NAME}','startDate':'{short_date(requested.start)}',"
        f"'endDate':'{short_date(requested.end)}','indexName':'{NIFTY_TRI_INDEX_NAME}'}}"
    )
    return json.dumps({"cinfo": inner}, separators=(",", ":"))


def parse_nifty_tri_form(payload: bytes, *, requested: DateRange) -> dict[date, _TriRow]:
    """Parse the documented public-form array; retain gross and net as distinct fields."""
    _validate_window(requested)
    if not 0 < len(payload) <= NIFTY_TRI_BYTES_LIMIT:
        raise CollectorError("NIFTY_TRI_PAYLOAD_SIZE")
    try:
        document = contract.strict_json(payload, parse_float=Decimal)
    except (ValueError, RecursionError, OverflowError):
        raise CollectorError("NIFTY_TRI_JSON_INVALID") from None
    if not isinstance(document, list) or not document or len(document) > NIFTY_TRI_MAX_RECORDS:
        raise CollectorError("NIFTY_TRI_ENVELOPE_INVALID")

    rows: dict[date, _TriRow] = {}
    for item in document:
        if (
            not isinstance(item, dict)
            or not item
            or len(item) > 64
            or not _NIFTY_TRI_CORE <= set(item)
            or any(
                not isinstance(item[key], str) or not item[key].strip() for key in _NIFTY_TRI_CORE
            )
            or any(
                not isinstance(key, str)
                or (key not in _NIFTY_TRI_CORE and not _NIFTY_TRI_FIELD.fullmatch(key))
                or key.casefold() in _NIFTY_TRI_ERRORS
                or not _scalar(value)
                for key, value in item.items()
            )
        ):
            raise CollectorError("NIFTY_TRI_RECORD_INVALID")
        if item["Index Name"].strip().upper() != NIFTY_TRI_INDEX_NAME:
            raise CollectorError("NIFTY_TRI_INDEX_MISMATCH")
        day = _source_date(item["Date"])
        if not requested.start <= day <= requested.end or day in rows:
            raise CollectorError("NIFTY_TRI_DATE_SCOPE")
        rows[day] = _TriRow(
            day=day,
            total_returns_index=_level(item["TotalReturnsIndex"]),
            net_total_return_index=_level(item["NTR_Value"]),
        )
    return rows


def _raw_path(requested: DateRange) -> str:
    return f"{NIFTY_TRI_RAW_PREFIX}{requested.start:%Y%m%d}_" f"{requested.end:%Y%m%d}.json"


def _fetch_report(
    store: BlobStore,
    requested: DateRange,
    open_post_response: OpenPostResponse,
) -> tuple[bytes, dict[date, _TriRow], datetime]:
    def validate(path: Path) -> None:
        parse_nifty_tri_form(path.read_bytes(), requested=requested)

    receipt = Downloader(
        store,
        frozenset({NIFTY_TRI_HOST}),
        open_post_response=open_post_response,
    ).fetch(
        NIFTY_TRI_FORM_URL,
        "text/html",
        limit=NIFTY_TRI_BYTES_LIMIT,
        validate=validate,
        timeout=8,
        total_timeout=20,
        nifty_tri_cinfo=_cinfo(requested),
    )
    raw = store.verify(receipt.blob).read_bytes()
    return raw, parse_nifty_tri_form(raw, requested=requested), receipt.fetched_at


def _stamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise CollectorError("NIFTY_TRI_TIMESTAMP")
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _observations(
    records: Mapping[date, _TriRow],
    *,
    basis: str,
    fetched_at: datetime,
    raw: bytes,
    registry: contract.Document,
) -> list[contract.Document]:
    if basis not in {"gross_tr", "net_tr"}:
        raise CollectorError("NIFTY_TRI_BASIS")
    evidence = sha256(raw).hexdigest()
    fetched = _stamp(fetched_at)
    rows: list[contract.Document] = []
    for day, report_row in sorted(records.items()):
        close = (
            report_row.total_returns_index
            if basis == "gross_tr"
            else report_row.net_total_return_index
        )
        row: contract.Document = {
            "schema_version": 1,
            "dataset_id": "index_tri",
            "provider_id": "nifty_indices",
            "acquisition_route": "github",
            "subject": {
                "kind": "index",
                "namespace": "nifty_indices",
                "key": NIFTY_TRI_INDEX_KEY,
            },
            "provider_key": "nifty_indices_nifty50",
            "observation_key": f"nifty50_{basis}_{day:%Y%m%d}",
            "observed": {"start": day.isoformat(), "end": day.isoformat()},
            "frequency": "session",
            "unit": "index_points",
            "basis": basis,
            "session_timezone": "Asia/Kolkata",
            "published_at": None,
            "fetched_at": fetched,
            "observed_at": None,
            "evidence": evidence,
            "revision": 0,
            "revision_status": "unknown",
            "quality": "warning",
            "data_class": "observed",
            "values": {"close": close, "currency": None},
        }
        contract.observation(row, registry)
        rows.append(row)
    return rows


def _coalesce_missing(missing: set[date]) -> tuple[DateRange, ...]:
    if not missing:
        return ()
    ordered = sorted(missing)
    ranges: list[DateRange] = []
    start = end = ordered[0]
    for day in ordered[1:]:
        if day == end + timedelta(days=1):
            end = day
        else:
            ranges.append(DateRange(start, end))
            start = end = day
    ranges.append(DateRange(start, end))
    return tuple(ranges)


def _build_candidate(
    *,
    records: Mapping[date, _TriRow],
    raw: bytes,
    requested: DateRange,
    basis: str,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    rows = _observations(
        records,
        basis=basis,
        fetched_at=fetched_at,
        raw=raw,
        registry=registry,
    )
    if not rows:
        raise CollectorError("NIFTY_TRI_NO_USABLE_ROWS")
    present = set(records)
    missing = {
        requested.start + timedelta(days=offset)
        for offset in range((requested.end - requested.start).days + 1)
        if requested.start + timedelta(days=offset) not in present
    }
    return build_package_e_candidate(
        task=NIFTY_TRI_TASK,
        rows=rows,
        raw_members={
            _raw_path(requested): (raw, "application/json"),
        },
        requested=requested,
        partition_id=f"nifty50_{basis}_daily",
        scope="nifty50",
        source_ref=NIFTY_TRI_SOURCE_REF,
        mapping_version=NIFTY_TRI_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=_coalesce_missing(missing),
    )


def collect_nifty_tri_candidate(
    store: BlobStore,
    *,
    requested: DateRange,
    basis: str,
    collector_commit: str,
    registry: contract.Document,
    open_post_response: OpenPostResponse = https_post_response,
    now: datetime | None = None,
) -> CandidatePackage:
    """Collect one explicitly selected gross or net series using the fixed form POST."""
    _validate_window(requested)
    if basis not in {"gross_tr", "net_tr"}:
        raise CollectorError("NIFTY_TRI_BASIS")
    raw, records, fetched_at = _fetch_report(store, requested, open_post_response)
    created_at = now or datetime.now(UTC)
    if created_at.tzinfo is None or created_at.utcoffset() is None:
        raise CollectorError("NIFTY_TRI_TIMESTAMP")
    created_at = max(created_at.astimezone(UTC), fetched_at)
    candidate = _build_candidate(
        records=records,
        raw=raw,
        requested=requested,
        basis=basis,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )
    verify_nifty_tri_candidate(candidate.manifest, candidate.members, registry)
    return candidate


def _timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID") from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")
    return parsed.astimezone(UTC)


def _package_range(partition: Mapping[str, Any]) -> DateRange:
    expected = partition.get("expected_range")
    if not isinstance(expected, dict):
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")
    start, end = expected.get("start"), expected.get("end")
    if not isinstance(start, str) or not isinstance(end, str):
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")
    try:
        requested = DateRange(date.fromisoformat(start), date.fromisoformat(end))
    except ValueError:
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID") from None
    _validate_window(requested)
    return requested


def verify_nifty_tri_candidate(  # noqa: C901 - validate and rebuild source-bound package projection
    manifest: Mapping[str, object],
    members: Mapping[str, bytes],
    registry: contract.Document,
) -> None:
    """Rebuild the selected TRI projection and date coverage from retained JSON."""
    doc = dict(manifest)
    contract.manifest(doc, registry)
    if (
        doc.get("dataset_id") != "index_tri"
        or doc.get("provider_id") != "nifty_indices"
        or doc.get("acquisition_route") != "github"
        or doc.get("source_ref") != NIFTY_TRI_SOURCE_REF
        or doc.get("mapping_version") != NIFTY_TRI_MAPPING_VERSION
    ):
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")
    partitions = doc.get("partitions")
    if (
        not isinstance(partitions, list)
        or len(partitions) != 1
        or not isinstance(partitions[0], dict)
    ):
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")
    partition = partitions[0]
    basis = doc.get("basis")
    if (
        basis not in {"gross_tr", "net_tr"}
        or partition.get("partition_id") != f"nifty50_{basis}_daily"
        or partition.get("scope") != "nifty50"
    ):
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")
    requested = _package_range(partition)
    fetched_at = _timestamp(doc.get("fetched_at"))
    created_at = _timestamp(doc.get("created_at"))
    if created_at < fetched_at:
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")

    raw_members: dict[str, bytes] = {}
    records: dict[date, _TriRow] | None = None
    for path, content in members.items():
        if path == NORMALIZED_MEMBER:
            continue
        match = _NIFTY_TRI_RAW_MEMBER.fullmatch(path)
        if match is None or not isinstance(content, bytes):
            raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")
        start = datetime.strptime(match.group(1), "%Y%m%d").date()
        end = datetime.strptime(match.group(2), "%Y%m%d").date()
        if start != requested.start or end != requested.end or path != _raw_path(requested):
            raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")
        records = parse_nifty_tri_form(content, requested=requested)
        raw_members[path] = content
    if len(raw_members) != 1 or records is None or NORMALIZED_MEMBER not in members:
        raise CollectorError("NIFTY_TRI_PACKAGE_INVALID")

    rebuilt = _build_candidate(
        records=records,
        raw=next(iter(raw_members.values())),
        requested=requested,
        basis=str(basis),
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=str(doc.get("collector_commit", "")),
        registry=registry,
    )
    source_manifest = {key: value for key, value in doc.items() if key not in _PUBLICATION_FIELDS}
    rebuilt_manifest = {
        key: value for key, value in rebuilt.manifest.items() if key not in _PUBLICATION_FIELDS
    }
    if source_manifest != rebuilt_manifest or rebuilt.members != dict(members):
        raise CollectorError("NIFTY_TRI_PROJECTION_MISMATCH")
