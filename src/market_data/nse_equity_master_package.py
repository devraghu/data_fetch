"""Current NSE equity-list snapshot package."""

from __future__ import annotations

import csv
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime
from hashlib import sha256
from io import StringIO
from pathlib import Path

from zoneinfo import ZoneInfo

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import (
    NORMALIZED_MEMBER,
    build_package_e_candidate,
    rows_from_jsonl,
)
from market_data.packages import encode
from market_data.transport import Downloader, OpenResponse, https_response

NSE_EQUITY_MASTER_TASK = TaskKey("equity_master", "nse", "github")
NSE_EQUITY_MASTER_SOURCE_REF = "nse_equity_master_list_csv"
NSE_EQUITY_MASTER_URL = "https://archives.nseindia.com/content/equities/EQUITY_L.csv"
NSE_EQUITY_MASTER_RAW_MEMBER = "raw/nse/equity_master.csv"
NSE_EQUITY_MASTER_MAPPING_VERSION = "nse_equity_master_csv_v1"

_HEADER = (
    "SYMBOL",
    "NAME OF COMPANY",
    "SERIES",
    "DATE OF LISTING",
    "PAID UP VALUE",
    "MARKET LOT",
    "ISIN NUMBER",
    "FACE VALUE",
)
_LISTING_DATE = re.compile(r"[0-9]{2}-[A-Za-z]{3}-[0-9]{4}")
_MAX_BYTES = 32 * 1024**2
_MAX_ROWS = 100_000
_MAX_TEXT = 300
_IST = ZoneInfo("Asia/Kolkata")


def _stamp(value: datetime) -> str:
    if value.utcoffset() is None:
        raise CollectorError("NSE_EQUITY_MASTER_TIMEZONE_REQUIRED")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _capture_day(value: datetime) -> date:
    if value.utcoffset() is None:
        raise CollectorError("NSE_EQUITY_MASTER_TIMEZONE_REQUIRED")
    return value.astimezone(_IST).date()


def _text(value: str, *, required: bool = False) -> str:
    cleaned = value.strip()
    if len(cleaned) > _MAX_TEXT or not cleaned.isprintable() or (required and not cleaned):
        raise CollectorError("NSE_EQUITY_MASTER_ROW_INVALID")
    return cleaned


def _validate_listing_date(value: str) -> None:
    if not value:
        return
    if _LISTING_DATE.fullmatch(value) is None:
        raise CollectorError("NSE_EQUITY_MASTER_DATE_INVALID")
    try:
        datetime.strptime(value.title(), "%d-%b-%Y")
    except ValueError:
        raise CollectorError("NSE_EQUITY_MASTER_DATE_INVALID") from None


def parse_nse_equity_master(raw: bytes) -> list[tuple[str, str, str | None]]:
    """Validate the NSE CSV and return exact source symbol, series and ISIN values."""
    if not raw or len(raw) > _MAX_BYTES or b"\0" in raw:
        raise CollectorError("NSE_EQUITY_MASTER_SIZE")
    try:
        reader = csv.reader(StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
        if tuple(value.strip() for value in next(reader, ())) != _HEADER:
            raise CollectorError("NSE_EQUITY_MASTER_SCHEMA_MISMATCH")
        listings: list[tuple[str, str, str | None]] = []
        seen: set[tuple[str, str]] = set()
        for fields in reader:
            if not any(value.strip() for value in fields):
                continue
            if len(fields) != len(_HEADER) or any(len(value) > _MAX_TEXT for value in fields):
                raise CollectorError("NSE_EQUITY_MASTER_ROW_INVALID")
            symbol, company, series, listed_on, paid_up, market_lot, isin, face_value = (
                _text(value) for value in fields
            )
            symbol = _text(symbol, required=True)
            _text(company, required=True)
            series = _text(series, required=True)
            if series == "-":
                raise CollectorError("NSE_EQUITY_MASTER_SERIES_INVALID")
            _validate_listing_date(listed_on)
            if not paid_up or not market_lot or not face_value:
                raise CollectorError("NSE_EQUITY_MASTER_ROW_INVALID")
            if isin:
                try:
                    contract.isin(isin)
                except (TypeError, ValueError):
                    raise CollectorError("NSE_EQUITY_MASTER_ISIN_INVALID") from None
            key = (symbol, series)
            if key in seen:
                raise CollectorError("NSE_EQUITY_MASTER_DUPLICATE_LISTING")
            seen.add(key)
            listings.append((symbol, series, isin or None))
            if len(listings) > _MAX_ROWS:
                raise CollectorError("NSE_EQUITY_MASTER_ROW_LIMIT")
    except (csv.Error, UnicodeDecodeError):
        raise CollectorError("NSE_EQUITY_MASTER_CSV_INVALID") from None
    if not listings:
        raise CollectorError("NSE_EQUITY_MASTER_EMPTY")
    return listings


def _records(
    raw: bytes,
    *,
    window: DateRange,
    fetched_at: datetime,
    registry: contract.Document,
) -> list[contract.Document]:
    observed_on = _capture_day(fetched_at)
    if window.start != observed_on or window.end != observed_on:
        raise CollectorError("NSE_EQUITY_MASTER_CURRENT_SNAPSHOT_ONLY")
    fetched = _stamp(fetched_at)
    evidence = sha256(raw).hexdigest()
    rows: list[contract.Document] = []
    for symbol, series, isin in parse_nse_equity_master(raw):
        identity = sha256(f"{symbol}\0{series}".encode()).hexdigest()
        key = f"nse_{identity[:32]}"
        row = {
            "schema_version": 1,
            **NSE_EQUITY_MASTER_TASK.fields(),
            "subject": {"kind": "listing", "namespace": "nse", "key": key},
            "provider_key": key,
            "observation_key": f"listing_{identity[:32]}",
            "observed": window.fields(),
            "frequency": "snapshot",
            "unit": "reference",
            "basis": "listing_master",
            "session_timezone": None,
            "published_at": None,
            "fetched_at": fetched,
            "observed_at": None,
            "evidence": evidence,
            "revision": 0,
            "revision_status": "unknown",
            "data_class": "observed",
            "quality": "warning",
            "values": {
                "security_id": None,
                "exchange": "NSE",
                "listing_series": series,
                "symbol": symbol,
                "isin": isin,
                "effective_from": None,
                "effective_to": None,
                "source_status": None,
            },
        }
        contract.observation(row, registry)
        rows.append(row)
    return rows


def _sorted_rows(rows: list[contract.Document]) -> list[contract.Document]:
    return sorted(
        rows,
        key=lambda row: (
            row["observed"]["start"],
            row["observed"]["end"],
            row["observation_key"],
            row["subject"]["namespace"],
            row["subject"]["key"],
        ),
    )


def _validate_csv_path(path: Path) -> None:
    parse_nse_equity_master(path.read_bytes())


def collect_nse_equity_master_candidate(
    store: BlobStore,
    *,
    requested: DateRange,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse = https_response,
    now: datetime | None = None,
) -> CandidatePackage:
    """Collect today's NSE listing file; historical dates are explicitly unavailable."""
    today = _capture_day(now or datetime.now(UTC))
    if requested.start != today or requested.end != today:
        raise CollectorError("NSE_EQUITY_MASTER_CURRENT_SNAPSHOT_ONLY")

    receipt = Downloader(
        store,
        frozenset({"archives.nseindia.com"}),
        open_response=open_response,
    ).fetch(
        NSE_EQUITY_MASTER_URL,
        "text/csv",
        limit=_MAX_BYTES,
        validate=_validate_csv_path,
        package_e_query="nse_equity_master",
    )
    raw = store.verify(receipt.blob).read_bytes()
    rows = _records(raw, window=requested, fetched_at=receipt.fetched_at, registry=registry)
    return build_package_e_candidate(
        task=NSE_EQUITY_MASTER_TASK,
        rows=rows,
        raw_members={NSE_EQUITY_MASTER_RAW_MEMBER: (raw, "text/csv")},
        requested=requested,
        partition_id="nse_equity_master",
        scope="current_list_snapshot",
        source_ref=NSE_EQUITY_MASTER_SOURCE_REF,
        mapping_version=NSE_EQUITY_MASTER_MAPPING_VERSION,
        fetched_at=receipt.fetched_at,
        created_at=datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
    )


def verify_nse_equity_master_candidate(
    manifest: Mapping[str, object],
    members: Mapping[str, bytes],
    registry: contract.Document,
) -> None:
    """Rebuild the listing rows from retained NSE CSV bytes before publication."""
    contract.manifest(dict(manifest), registry)
    if (
        any(manifest.get(key) != value for key, value in NSE_EQUITY_MASTER_TASK.fields().items())
        or manifest.get("source_ref") != NSE_EQUITY_MASTER_SOURCE_REF
        or manifest.get("mapping_version") != NSE_EQUITY_MASTER_MAPPING_VERSION
        or set(members) != {NSE_EQUITY_MASTER_RAW_MEMBER, NORMALIZED_MEMBER}
    ):
        raise CollectorError("NSE_EQUITY_MASTER_PACKAGE_INVALID")
    raw = members[NSE_EQUITY_MASTER_RAW_MEMBER]
    fetched_text = manifest.get("fetched_at")
    partitions = manifest.get("partitions")
    if (
        not isinstance(fetched_text, str)
        or not isinstance(partitions, list)
        or len(partitions) != 1
    ):
        raise CollectorError("NSE_EQUITY_MASTER_PACKAGE_INVALID")
    try:
        fetched_at = datetime.fromisoformat(fetched_text.replace("Z", "+00:00"))
        period = partitions[0]["expected_range"]
        requested = DateRange(
            date.fromisoformat(period["start"]), date.fromisoformat(period["end"])
        )
    except (KeyError, TypeError, ValueError):
        raise CollectorError("NSE_EQUITY_MASTER_PACKAGE_INVALID") from None
    expected = _sorted_rows(
        _records(raw, window=requested, fetched_at=fetched_at, registry=registry)
    )
    rows_from_jsonl(members[NORMALIZED_MEMBER])
    if b"".join(encode(row) + b"\n" for row in expected) != members[NORMALIZED_MEMBER]:
        raise CollectorError("NSE_EQUITY_MASTER_SOURCE_PROJECTION_MISMATCH")
