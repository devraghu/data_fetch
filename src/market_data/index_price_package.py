"""NSE closing-index report packages for supported price and volatility series."""

from __future__ import annotations

import csv
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from io import StringIO
from pathlib import Path
from typing import Any

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import NORMALIZED_MEMBER, build_package_e_candidate
from market_data.transport import Downloader, FetchError, OpenResponse, https_response

NSE_INDEX_PRICE_TASK = TaskKey("index_price", "nse", "github")
NSE_INDEX_PRICE_SOURCE_REF = "nse_index_close_all_csv"
NSE_INDEX_PRICE_MAPPING_VERSION = "nse_index_close_all_v1"
NSE_INDEX_PRICE_HOST = "nsearchives.nseindia.com"
NSE_INDEX_PRICE_BYTES_LIMIT = 2 * 1024 * 1024
NSE_INDEX_PRICE_MAX_DAYS = 30
NSE_INDEX_PRICE_RAW_PREFIX = "raw/nse/index_close_all_"
_NSE_INDEX_URL = "https://nsearchives.nseindia.com/content/indices/ind_close_all_{day:%d%m%Y}.csv"
_SUPPORTED_INDEXES = {
    "INDIA_VIX": "India VIX",
    "NIFTY_100": "Nifty 100",
    "NIFTY_200": "Nifty 200",
    "NIFTY_50": "Nifty 50",
    "NIFTY_500": "Nifty 500",
    "NIFTY_BANK": "Nifty Bank",
    "NIFTY_IT": "Nifty IT",
    "NIFTY_MIDCAP_50": "Nifty Midcap 50",
    "NIFTY_PHARMA": "Nifty Pharma",
}
_NSE_INDEX_KEYS = {name: key for key, name in _SUPPORTED_INDEXES.items()}
_NSE_INDEX_HEADER = (
    "Index Name",
    "Index Date",
    "Open Index Value",
    "High Index Value",
    "Low Index Value",
    "Closing Index Value",
    "Points Change",
    "Change(%)",
    "Volume",
    "Turnover (Rs. Cr.)",
    "P/E",
    "P/B",
    "Div Yield",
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
_DECIMAL_TEXT = re.compile(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?\Z")
_INTEGER_TEXT = re.compile(r"(?:0|[1-9][0-9]*)\Z")
_RAW_MEMBER = re.compile(r"raw/nse/index_close_all_(\d{8})\.csv\Z")


@dataclass(frozen=True, slots=True)
class _IndexBar:
    index_key: str
    values: dict[str, str | int | None]


@dataclass(frozen=True, slots=True)
class _Report:
    bars: dict[str, _IndexBar]
    unsupported_rows: int


@dataclass(slots=True)
class _Collection:
    raw_members: dict[str, tuple[bytes, str]]
    reports: dict[date, _Report]
    fetched_at: list[datetime]
    errors: list[dict[str, object]]


def default_nse_index_window(today: date) -> DateRange:
    """Return a 30-date overlap ending on the current Asia/Kolkata date."""
    if type(today) is not date:
        raise ValueError("NSE_INDEX_WINDOW")
    return DateRange(today - timedelta(days=NSE_INDEX_PRICE_MAX_DAYS - 1), today)


def _decimal(value: str, *, required: bool = False) -> Decimal | None:
    text = value.strip()
    if text in ("", "-"):
        if required:
            raise CollectorError("NSE_INDEX_CLOSE_MISSING")
        return None
    if not _DECIMAL_TEXT.fullmatch(text):
        raise CollectorError("NSE_INDEX_NUMBER_INVALID")
    try:
        result = Decimal(text)
    except InvalidOperation:
        raise CollectorError("NSE_INDEX_NUMBER_INVALID") from None
    scale = result.as_tuple().exponent
    if (
        not result.is_finite()
        or result < 0
        or result >= Decimal("1e38")
        or (isinstance(scale, int) and scale < -38 and not result.is_zero())
    ):
        raise CollectorError("NSE_INDEX_NUMBER_INVALID")
    if required and result == 0:
        raise CollectorError("NSE_INDEX_CLOSE_NONPOSITIVE")
    return Decimal(0) if result.is_zero() else result


def _volume(value: str) -> int | None:
    text = value.strip()
    if text in ("", "-"):
        return None
    if not _INTEGER_TEXT.fullmatch(text):
        raise CollectorError("NSE_INDEX_VOLUME_INVALID")
    result = int(text)
    if result > 10**18:
        raise CollectorError("NSE_INDEX_VOLUME_INVALID")
    return result


def _bar(row: Sequence[str], index_key: str) -> _IndexBar:
    opening, high, low, close = (
        _decimal(row[column], required=column == 5) for column in (2, 3, 4, 5)
    )
    assert close is not None
    if any(value == 0 for value in (opening, high, low) if value is not None):
        raise CollectorError("NSE_INDEX_OHLC_NONPOSITIVE")
    if any(
        (high is not None and value > high) or (low is not None and value < low)
        for value in (close, opening, high, low)
        if value is not None
    ):
        raise CollectorError("NSE_INDEX_OHLC_INVALID")
    return _IndexBar(
        index_key=index_key,
        values={
            "open": None if opening is None else format(opening, "f"),
            "high": None if high is None else format(high, "f"),
            "low": None if low is None else format(low, "f"),
            "close": format(close, "f"),
            "volume": _volume(row[8]),
        },
    )


def parse_nse_index_report(payload: bytes, *, day: date) -> _Report:
    """Strictly parse one official NSE daily report and count unmapped names."""
    if type(day) is not date or not 0 < len(payload) <= NSE_INDEX_PRICE_BYTES_LIMIT:
        raise CollectorError("NSE_INDEX_REPORT_SCOPE")
    try:
        entries = csv.reader(
            StringIO(payload.decode("utf-8-sig"), newline=""),
            strict=True,
        )
        if tuple(next(entries, ())) != _NSE_INDEX_HEADER:
            raise CollectorError("NSE_INDEX_REPORT_SCHEMA")
        expected_day = day.strftime("%d-%m-%Y")
        bars: dict[str, _IndexBar] = {}
        unsupported = 0
        for number, row in enumerate(entries, 1):
            if (
                number > 2_000
                or len(row) != len(_NSE_INDEX_HEADER)
                or row[1] != expected_day
                or not row[0]
            ):
                raise CollectorError("NSE_INDEX_REPORT_ROW")
            index_key = _NSE_INDEX_KEYS.get(row[0])
            if index_key is None:
                unsupported += 1
                continue
            if index_key in bars:
                raise CollectorError("NSE_INDEX_DUPLICATE_SESSION")
            bars[index_key] = _bar(row, index_key)
    except (UnicodeDecodeError, csv.Error):
        raise CollectorError("NSE_INDEX_REPORT_ENCODING") from None
    if not bars and not unsupported:
        raise CollectorError("NSE_INDEX_REPORT_EMPTY_UNVERIFIED")
    return _Report(bars, unsupported)


def _stamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise CollectorError("NSE_INDEX_TIMESTAMP")
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _requested_dates(requested: DateRange) -> tuple[date, ...]:
    if (
        type(requested.start) is not date
        or type(requested.end) is not date
        or requested.start > requested.end
        or (requested.end - requested.start).days >= NSE_INDEX_PRICE_MAX_DAYS
    ):
        raise CollectorError("NSE_INDEX_WINDOW")
    return tuple(
        requested.start + timedelta(days=offset)
        for offset in range((requested.end - requested.start).days + 1)
    )


def _raw_path(day: date) -> str:
    return f"{NSE_INDEX_PRICE_RAW_PREFIX}{day:%d%m%Y}.csv"


def _fetch_report(
    store: BlobStore,
    day: date,
    open_response: OpenResponse,
) -> tuple[bytes, _Report, datetime]:
    url = _NSE_INDEX_URL.format(day=day)

    def validate(path: Path) -> None:
        parse_nse_index_report(path.read_bytes(), day=day)

    receipt = Downloader(
        store,
        frozenset({NSE_INDEX_PRICE_HOST}),
        open_response=open_response,
    ).fetch(
        url,
        "text/csv",
        limit=NSE_INDEX_PRICE_BYTES_LIMIT,
        validate=validate,
        timeout=15,
        total_timeout=30,
    )
    raw = store.verify(receipt.blob).read_bytes()
    return raw, parse_nse_index_report(raw, day=day), receipt.fetched_at


def _error(
    code: str,
    day: date | None,
    *,
    stage: str,
    category: str,
    http_code: int | None = None,
    retryable: bool = False,
) -> dict[str, object]:
    date_text = "requested index session" if day is None else day.isoformat()
    return {
        "code": code,
        "category": category,
        "stage": stage,
        "http_code": http_code,
        "subprocess_code": None,
        "retryable": retryable,
        "message": f"{date_text} index report unavailable or unusable",
        "attempt_count": 1,
        "sample_ref": None,
    }


def _limit_errors(items: Sequence[dict[str, object]]) -> list[dict[str, object]]:
    if len(items) <= 10:
        return list(items)
    retained = list(items[:9])
    retained.append(
        {
            "code": "NSE_INDEX_ADDITIONAL_ISSUES",
            "category": "coverage",
            "stage": "collect",
            "http_code": None,
            "subprocess_code": None,
            "retryable": False,
            "message": (
                f"{len(items) - 9} further dates or rows are reflected in coverage/raw members"
            ),
            "attempt_count": 1,
            "sample_ref": None,
        }
    )
    return retained


def _collect_reports(
    store: BlobStore,
    requested_dates: Sequence[date],
    open_response: OpenResponse,
) -> _Collection:
    result = _Collection({}, {}, [], [])
    for day in requested_dates:
        try:
            raw, report, fetched_at = _fetch_report(store, day, open_response)
        except FetchError as exc:
            parse_failure = str(exc) == "INVALID_RESPONSE"
            result.errors.append(
                _error(
                    "NSE_INDEX_REPORT_INVALID" if parse_failure else str(exc),
                    day,
                    stage="parse" if parse_failure else "fetch",
                    category="validation" if parse_failure else "transport",
                    http_code=exc.status,
                    retryable=exc.retryable,
                )
            )
            if exc.status in {401, 403, 429} or exc.retryable:
                break
        except (OSError, ValueError):
            result.errors.append(
                _error(
                    "NSE_INDEX_REPORT_INVALID",
                    day,
                    stage="parse",
                    category="validation",
                )
            )
        else:
            result.raw_members[_raw_path(day)] = (raw, "text/csv")
            result.reports[day] = report
            result.fetched_at.append(fetched_at)
    return result


def _selected(bar: _IndexBar, basis: str) -> bool:
    return (bar.index_key == "INDIA_VIX") == (basis == "volatility")


def _observations(
    reports: Mapping[date, _Report],
    *,
    basis: str,
    fetched_at: datetime,
    raw_members: Mapping[str, tuple[bytes, str]],
    registry: contract.Document,
) -> list[contract.Document]:
    rows: list[contract.Document] = []
    fetched = _stamp(fetched_at)
    evidence_by_day = {
        datetime.strptime(match.group(1), "%d%m%Y").date(): sha256(raw).hexdigest()
        for path, (raw, _media) in raw_members.items()
        if (match := _RAW_MEMBER.fullmatch(path)) is not None
    }
    for day, report in sorted(reports.items()):
        evidence = evidence_by_day[day]
        for index_key, bar in sorted(report.bars.items()):
            if not _selected(bar, basis):
                continue
            identity = sha256(f"nse\0{index_key}".encode()).hexdigest()[:32]
            row: contract.Document = {
                "schema_version": 1,
                "dataset_id": "index_price",
                "provider_id": "nse",
                "acquisition_route": "github",
                "subject": {"kind": "index", "namespace": "nse", "key": index_key},
                "provider_key": f"nse_index_{identity}",
                "observation_key": f"nse_index_{day:%Y%m%d}_{identity}",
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
                "values": {
                    **bar.values,
                    "currency": None,
                    "proxy_for": None,
                },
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
    reports: Mapping[date, _Report],
    raw_members: Mapping[str, tuple[bytes, str]],
    requested: DateRange,
    basis: str,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
    errors: Sequence[dict[str, object]],
) -> CandidatePackage:
    if basis not in {"price", "volatility"}:
        raise CollectorError("NSE_INDEX_BASIS")
    rows = _observations(
        reports,
        basis=basis,
        fetched_at=fetched_at,
        raw_members=raw_members,
        registry=registry,
    )
    if not rows:
        raise CollectorError("NSE_INDEX_NO_USABLE_ROWS")
    observed_dates = {date.fromisoformat(row["observed"]["start"]) for row in rows}
    missing = {
        requested.start + timedelta(days=offset)
        for offset in range((requested.end - requested.start).days + 1)
        if requested.start + timedelta(days=offset) not in observed_dates
    }
    candidate = build_package_e_candidate(
        task=NSE_INDEX_PRICE_TASK,
        rows=rows,
        raw_members=raw_members,
        requested=requested,
        partition_id=f"nse_index_{basis}_daily",
        scope="index_instruments",
        source_ref=NSE_INDEX_PRICE_SOURCE_REF,
        mapping_version=NSE_INDEX_PRICE_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=_coalesce_missing(missing),
    )
    candidate.manifest["errors"] = _limit_errors(errors)
    contract.manifest(candidate.manifest, registry)
    return candidate


def collect_nse_index_candidate(
    store: BlobStore,
    *,
    requested: DateRange,
    basis: str,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse = https_response,
    now: datetime | None = None,
) -> CandidatePackage:
    """Collect at most 30 requested dates without inferring exchange holidays."""
    requested_dates = _requested_dates(requested)
    if basis not in {"price", "volatility"}:
        raise CollectorError("NSE_INDEX_BASIS")
    collection = _collect_reports(store, requested_dates, open_response)
    if not collection.raw_members or not collection.fetched_at:
        raise CollectorError("NSE_INDEX_NO_USABLE_REPORTS")
    fetched_at = max(collection.fetched_at)
    errors = list(collection.errors)
    unsupported = sum(report.unsupported_rows for report in collection.reports.values())
    if unsupported:
        errors.append(
            _error(
                "NSE_INDEX_UNSUPPORTED_ROWS",
                None,
                stage="normalize",
                category="coverage",
            )
        )
        errors[-1]["message"] = (
            f"{unsupported} report rows have unmapped index names; retained in raw evidence"
        )
    created_at = now or datetime.now(UTC)
    if created_at.tzinfo is None or created_at.utcoffset() is None:
        raise CollectorError("NSE_INDEX_TIMESTAMP")
    created_at = max(created_at.astimezone(UTC), fetched_at)
    candidate = _build_candidate(
        reports=collection.reports,
        raw_members=collection.raw_members,
        requested=requested,
        basis=basis,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        errors=errors,
    )
    verify_nse_index_candidate(candidate.manifest, candidate.members, registry)
    return candidate


def _timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID") from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID")
    return parsed.astimezone(UTC)


def _package_range(partition: Mapping[str, Any]) -> DateRange:
    expected = partition.get("expected_range")
    if not isinstance(expected, dict):
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID")
    start, end = expected.get("start"), expected.get("end")
    if not isinstance(start, str) or not isinstance(end, str):
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID")
    try:
        requested = DateRange(date.fromisoformat(start), date.fromisoformat(end))
    except ValueError:
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID") from None
    _requested_dates(requested)
    return requested


def verify_nse_index_candidate(
    manifest: Mapping[str, object],
    members: Mapping[str, bytes],
    registry: contract.Document,
) -> None:
    """Rebuild the supported index projection and coverage from retained CSVs."""
    doc = dict(manifest)
    contract.manifest(doc, registry)
    if (
        doc.get("dataset_id") != "index_price"
        or doc.get("provider_id") != "nse"
        or doc.get("acquisition_route") != "github"
        or doc.get("source_ref") != NSE_INDEX_PRICE_SOURCE_REF
        or doc.get("mapping_version") != NSE_INDEX_PRICE_MAPPING_VERSION
    ):
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID")
    partitions = doc.get("partitions")
    if (
        not isinstance(partitions, list)
        or len(partitions) != 1
        or not isinstance(partitions[0], dict)
    ):
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID")
    partition = partitions[0]
    basis = doc.get("basis")
    if (
        basis not in {"price", "volatility"}
        or partition.get("partition_id") != f"nse_index_{basis}_daily"
        or partition.get("scope") != "index_instruments"
    ):
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID")
    requested = _package_range(partition)
    fetched_at = _timestamp(doc.get("fetched_at"))
    created_at = _timestamp(doc.get("created_at"))
    if created_at < fetched_at:
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID")

    raw_members: dict[str, tuple[bytes, str]] = {}
    reports: dict[date, _Report] = {}
    for path, content in members.items():
        if path == NORMALIZED_MEMBER:
            continue
        match = _RAW_MEMBER.fullmatch(path)
        if match is None or not isinstance(content, bytes):
            raise CollectorError("NSE_INDEX_PACKAGE_INVALID")
        day = datetime.strptime(match.group(1), "%d%m%Y").date()
        if day < requested.start or day > requested.end or path != _raw_path(day):
            raise CollectorError("NSE_INDEX_PACKAGE_INVALID")
        reports[day] = parse_nse_index_report(content, day=day)
        raw_members[path] = (content, "text/csv")
    if not raw_members or NORMALIZED_MEMBER not in members:
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID")

    errors = doc.get("errors")
    if not isinstance(errors, list) or not all(isinstance(item, dict) for item in errors):
        raise CollectorError("NSE_INDEX_PACKAGE_INVALID")
    rebuilt = _build_candidate(
        reports=reports,
        raw_members=raw_members,
        requested=requested,
        basis=str(basis),
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=str(doc.get("collector_commit", "")),
        registry=registry,
        errors=errors,
    )
    source_manifest = {key: value for key, value in doc.items() if key not in _PUBLICATION_FIELDS}
    rebuilt_manifest = {
        key: value for key, value in rebuilt.manifest.items() if key not in _PUBLICATION_FIELDS
    }
    if source_manifest != rebuilt_manifest or rebuilt.members != dict(members):
        raise CollectorError("NSE_INDEX_PROJECTION_MISMATCH")
