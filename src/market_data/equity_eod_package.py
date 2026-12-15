"""Dated official NSE/BSE cash-market EOD packages.

The collector keeps the exchange report bytes and emits only `STK` cash-market
rows from UDiFF reports. NSE's older equity-only bhavcopy has its own parser.
No adjusted close, dividends, split terms, or no-event coverage is inferred.
"""

from __future__ import annotations

import csv
import re
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from functools import partial
from hashlib import sha256
from io import BytesIO, StringIO
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import NORMALIZED_MEMBER, build_package_e_candidate, rows_from_jsonl
from market_data.packages import encode
from market_data.transport import Downloader, FetchError, OpenResponse, Response, https_response

NSE_EQUITY_EOD_TASK = TaskKey("equity_eod", "nse", "local_direct")
BSE_EQUITY_EOD_TASK = TaskKey("equity_eod", "bse", "local_direct")
NSE_EQUITY_EOD_SOURCE_REF = "nse_cm_equity_bhavcopy_csv"
BSE_EQUITY_EOD_SOURCE_REF = "bse_cm_equity_bhavcopy_csv"
NSE_EQUITY_EOD_MAPPING_VERSION = "nse_equity_eod_udiff_legacy_v1"
BSE_EQUITY_EOD_MAPPING_VERSION = "bse_equity_eod_udiff_v1"
NSE_UDIFF_START = date(2024, 7, 8)

_UDIFF_HEADER = tuple(
    "TradDt BizDt Sgmt Src FinInstrmTp FinInstrmId ISIN TckrSymb SctySrs XpryDt "
    "FininstrmActlXpryDt StrkPric OptnTp FinInstrmNm OpnPric HghPric LwPric ClsPric "
    "LastPric PrvsClsgPric UndrlygPric SttlmPric OpnIntrst ChngInOpnIntrst TtlTradgVol "
    "TtlTrfVal TtlNbOfTxsExctd SsnId NewBrdLotQty Rmks Rsvd1 Rsvd2 Rsvd3 Rsvd4".split()
)
_NSE_LEGACY_HEADER = tuple(
    "SYMBOL SERIES OPEN HIGH LOW CLOSE LAST PREVCLOSE TOTTRDQTY TOTTRDVAL "
    "TIMESTAMP TOTALTRADES ISIN".split()
)
_PORTABLE_SOURCE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,47}")
_SERIES = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,31}")
_DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]{0,37})(?:\.[0-9]{1,38})?")
_RAW_LIMIT = 64 * 1024**2
_ROW_LIMIT = 100_000
_MAX_DAYS = 30
_BSE_REPORT_ATTEMPTS = 3
_BSE_REPORT_RETRY_DELAY_SECONDS = 1.0


@dataclass(frozen=True, slots=True)
class _EodBar:
    source_key: str
    symbol: str
    series: str
    day: date
    open: str | None
    high: str | None
    low: str | None
    close: str
    volume: int | None


@dataclass(frozen=True, slots=True)
class _Report:
    bars: tuple[_EodBar, ...]
    excluded_instruments: int
    unpriced_equities: int


@dataclass(slots=True)
class _ReportCollection:
    raw_members: dict[str, tuple[bytes, str]]
    reports: list[tuple[date, _Report, str]]
    fetched_times: list[datetime]
    missing: set[date]
    errors: list[dict[str, object]]

    @classmethod
    def empty(cls) -> _ReportCollection:
        return cls({}, [], [], set(), [])


def _stamp(value: datetime) -> str:
    if value.utcoffset() is None:
        raise CollectorError("EQUITY_EOD_FETCH_TIMEZONE_REQUIRED")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _day_text(value: date) -> str:
    if type(value) is not date:
        raise CollectorError("EQUITY_EOD_DATE_REQUIRED")
    return value.isoformat()


def _decimal(value: str, *, required: bool) -> str | None:
    text = value.strip()
    if not text:
        if required:
            raise CollectorError("EQUITY_EOD_PRICE_MISSING")
        return None
    if _DECIMAL.fullmatch(text) is None:
        raise CollectorError("EQUITY_EOD_PRICE_INVALID")
    try:
        number = Decimal(text)
    except InvalidOperation:
        raise CollectorError("EQUITY_EOD_PRICE_INVALID") from None
    if not number.is_finite() or number < 0:
        raise CollectorError("EQUITY_EOD_PRICE_INVALID")
    return format(number, "f")


def _volume(value: str) -> int | None:
    text = value.strip()
    if not text:
        return None
    if re.fullmatch(r"[0-9]{1,18}", text) is None:
        raise CollectorError("EQUITY_EOD_VOLUME_INVALID")
    return int(text)


def _fields(raw: bytes) -> list[list[str]]:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= _RAW_LIMIT or b"\0" in raw:
        raise CollectorError("EQUITY_EOD_REPORT_SIZE")
    try:
        return list(csv.reader(StringIO(raw.decode("utf-8-sig"), newline=""), strict=True))
    except (csv.Error, UnicodeDecodeError):
        raise CollectorError("EQUITY_EOD_CSV_INVALID") from None


def _udiff_bar(
    row: Mapping[str, str],
    exchange: str,
    expected_day: date,
    seen: set[tuple[str, str]],
) -> tuple[str, _EodBar | None]:
    if row["TradDt"] != _day_text(expected_day) or row["Src"] != exchange or row["Sgmt"] != "CM":
        raise CollectorError("EQUITY_EOD_UDIFF_REPORT_SCOPE")
    instrument_type = row["FinInstrmTp"].strip()
    if not instrument_type:
        raise CollectorError("EQUITY_EOD_UDIFF_INSTRUMENT_TYPE")
    if instrument_type != "STK":
        return "excluded", None

    source_key = row["FinInstrmId"].strip()
    symbol = row["TckrSymb"].strip()
    series = row["SctySrs"].strip()
    if (
        _PORTABLE_SOURCE_ID.fullmatch(source_key) is None
        or not symbol
        or len(symbol) > 128
        or not symbol.isprintable()
        or _SERIES.fullmatch(series) is None
    ):
        raise CollectorError("EQUITY_EOD_UDIFF_IDENTITY")
    key = source_key, series
    if key in seen:
        raise CollectorError("EQUITY_EOD_DUPLICATE_LISTING_SESSION")
    seen.add(key)
    close = _decimal(row["ClsPric"], required=False)
    if close is None or Decimal(close) <= 0:
        return "unpriced", None
    return (
        "priced",
        _EodBar(
            source_key,
            symbol,
            series,
            expected_day,
            _decimal(row["OpnPric"], required=False),
            _decimal(row["HghPric"], required=False),
            _decimal(row["LwPric"], required=False),
            close,
            _volume(row["TtlTradgVol"]),
        ),
    )


def _udiff_report(raw: bytes, exchange: str, expected_day: date) -> _Report:
    parsed = _fields(raw)
    if not parsed or tuple(cell.strip() for cell in parsed[0]) != _UDIFF_HEADER:
        raise CollectorError("EQUITY_EOD_UDIFF_SCHEMA")
    bars: list[_EodBar] = []
    excluded = unpriced = 0
    seen: set[tuple[str, str]] = set()
    for number, cells in enumerate(parsed[1:], 1):
        if not cells or not any(cell.strip() for cell in cells):
            continue
        if number > _ROW_LIMIT or len(cells) != len(_UDIFF_HEADER):
            raise CollectorError("EQUITY_EOD_UDIFF_ROW_SHAPE")
        row = {str(name): cell for name, cell in zip(_UDIFF_HEADER, cells, strict=True)}
        outcome, bar = _udiff_bar(row, exchange, expected_day, seen)
        if outcome == "excluded":
            excluded += 1
        elif outcome == "unpriced":
            unpriced += 1
        elif bar is not None:
            bars.append(bar)
    return _Report(tuple(bars), excluded, unpriced)


def _legacy_report(raw: bytes, expected_day: date) -> _Report:
    parsed = _fields(raw)
    if not parsed or tuple(cell.strip() for cell in parsed[0]) != _NSE_LEGACY_HEADER:
        raise CollectorError("EQUITY_EOD_NSE_LEGACY_SCHEMA")
    bars: list[_EodBar] = []
    unpriced = 0
    seen: set[tuple[str, str]] = set()
    for number, cells in enumerate(parsed[1:], 1):
        if not cells or not any(cell.strip() for cell in cells):
            continue
        if number > _ROW_LIMIT or len(cells) != len(_NSE_LEGACY_HEADER):
            raise CollectorError("EQUITY_EOD_NSE_LEGACY_ROW_SHAPE")
        row = dict(zip(_NSE_LEGACY_HEADER, cells, strict=True))
        try:
            row_day = datetime.strptime(row["TIMESTAMP"].strip().title(), "%d-%b-%Y").date()
        except ValueError:
            raise CollectorError("EQUITY_EOD_NSE_LEGACY_DATE") from None
        symbol, series = row["SYMBOL"].strip(), row["SERIES"].strip()
        if row_day != expected_day or not symbol or len(symbol) > 128 or not symbol.isprintable():
            raise CollectorError("EQUITY_EOD_NSE_LEGACY_REPORT_SCOPE")
        if _SERIES.fullmatch(series) is None:
            raise CollectorError("EQUITY_EOD_NSE_LEGACY_IDENTITY")
        key = symbol, series
        if key in seen:
            raise CollectorError("EQUITY_EOD_DUPLICATE_LISTING_SESSION")
        seen.add(key)
        close = _decimal(row["CLOSE"], required=False)
        if close is None or Decimal(close) <= 0:
            unpriced += 1
            continue
        bars.append(
            _EodBar(
                symbol,
                symbol,
                series,
                expected_day,
                _decimal(row["OPEN"], required=False),
                _decimal(row["HIGH"], required=False),
                _decimal(row["LOW"], required=False),
                close,
                _volume(row["TOTTRDQTY"]),
            )
        )
    return _Report(tuple(bars), 0, unpriced)


def _parse_report(raw: bytes, exchange: str, day: date, *, legacy_nse: bool = False) -> _Report:
    if exchange not in {"NSE", "BSE"} or (legacy_nse and exchange != "NSE"):
        raise CollectorError("EQUITY_EOD_SOURCE_SCOPE")
    if legacy_nse:
        return _legacy_report(raw, day)
    return _udiff_report(raw, exchange, day)


def _rows(
    report: _Report,
    exchange: str,
    evidence: str,
    fetched_at: datetime,
    registry: contract.Document,
) -> list[contract.Document]:
    fetched = _stamp(fetched_at)
    rows: list[contract.Document] = []
    for bar in report.bars:
        identity = sha256(f"{exchange}\0{bar.source_key}\0{bar.series}".encode()).hexdigest()
        provider_key = f"{exchange.casefold()}_{identity[:32]}"
        task = NSE_EQUITY_EOD_TASK if exchange == "NSE" else BSE_EQUITY_EOD_TASK
        row: contract.Document = {
            "schema_version": 1,
            "dataset_id": "equity_eod",
            "provider_id": exchange.casefold(),
            "acquisition_route": task.acquisition_route,
            "subject": {
                "kind": "listing",
                "namespace": exchange.casefold(),
                "key": provider_key,
            },
            "provider_key": provider_key,
            "observation_key": f"eod_{bar.day:%Y%m%d}_{identity[:32]}",
            "observed": {"start": bar.day.isoformat(), "end": bar.day.isoformat()},
            "frequency": "session",
            "unit": "inr_per_share",
            "basis": "exchange_raw",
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
                "date": bar.day.isoformat(),
                "exchange": exchange,
                "listing_series": bar.series,
                "open": bar.open,
                "high": bar.high,
                "low": bar.low,
                "close": bar.close,
                "adj_close": None,
                "adj_close_basis": None,
                "volume": bar.volume,
                "dividends": None,
                "stock_splits": None,
                "event_coverage": "unknown",
            },
        }
        contract.observation(row, registry)
        rows.append(row)
    return rows


def _single_csv(raw: bytes) -> bytes:
    if not 0 < len(raw) <= _RAW_LIMIT:
        raise CollectorError("EQUITY_EOD_ARCHIVE_SIZE")
    try:
        with ZipFile(BytesIO(raw)) as archive:
            entries = archive.infolist()
            if len(entries) != 1:
                raise CollectorError("EQUITY_EOD_ARCHIVE_MEMBERS")
            entry = entries[0]
            if (
                re.fullmatch(r"[A-Za-z0-9_.-]+\.csv", entry.filename, re.IGNORECASE) is None
                or entry.compress_type not in {ZIP_STORED, ZIP_DEFLATED}
                or entry.flag_bits & 1
                or not 0 < entry.file_size <= _RAW_LIMIT
            ):
                raise CollectorError("EQUITY_EOD_ARCHIVE_MEMBER")
            with archive.open(entry) as stream:
                member = stream.read(_RAW_LIMIT + 1)
            if len(member) != entry.file_size or len(member) > _RAW_LIMIT:
                raise CollectorError("EQUITY_EOD_ARCHIVE_SIZE")
            return member
    except BadZipFile:
        raise CollectorError("EQUITY_EOD_ARCHIVE_INVALID") from None


def _source_request(exchange: str, day: date) -> tuple[str, str, str, bool, bool]:
    if exchange == "NSE" and day < NSE_UDIFF_START:
        month = day.strftime("%b").upper()
        name = f"cm{day.day:02}{month}{day.year}bhav.csv.zip"
        return (
            "archives.nseindia.com",
            f"https://archives.nseindia.com/content/historical/EQUITIES/{day.year}/{month}/{name}",
            "application/zip",
            True,
            True,
        )
    if exchange == "NSE":
        name = f"BhavCopy_NSE_CM_0_0_0_{day:%Y%m%d}_F_0000.csv.zip"
        return (
            "nsearchives.nseindia.com",
            f"https://nsearchives.nseindia.com/content/cm/{name}",
            "application/zip",
            True,
            False,
        )
    name = f"BhavCopy_BSE_CM_0_0_0_{day:%Y%m%d}_F_0000.CSV"
    return (
        "www.bseindia.com",
        f"https://www.bseindia.com/download/BhavCopy/Equity/{name}",
        "text/csv",
        False,
        False,
    )


def _dates(window: DateRange) -> tuple[date, ...]:
    if type(window) is not DateRange or (window.end - window.start).days >= _MAX_DAYS:
        raise CollectorError("EQUITY_EOD_RECOVERY_WINDOW")
    return tuple(
        window.start + timedelta(days=offset)
        for offset in range((window.end - window.start).days + 1)
    )


def _raw_path(exchange: str, day: date, *, archive: bool, legacy: bool) -> str:
    suffix = "legacy.zip" if legacy else ("udiff.zip" if archive else "udiff.csv")
    return f"raw/{exchange.casefold()}/equity_eod_{day:%Y%m%d}_{suffix}"


def _coalesce(days: set[date]) -> list[DateRange]:
    periods: list[DateRange] = []
    for day in sorted(days):
        if periods and periods[-1].end + timedelta(days=1) == day:
            periods[-1] = DateRange(periods[-1].start, day)
        else:
            periods.append(DateRange(day, day))
    return periods


def _errors(items: list[dict[str, object]]) -> list[dict[str, object]]:
    if len(items) <= 10:
        return items
    retained = items[:9]
    retained.append(
        {
            "code": "EQUITY_EOD_ADDITIONAL_DATES",
            "category": "coverage",
            "stage": "fetch",
            "http_code": None,
            "subprocess_code": None,
            "retryable": False,
            "message": (
                f"{len(items) - 9} additional dates are listed in " "partition missing coverage"
            ),
            "attempt_count": 1,
            "sample_ref": None,
        }
    )
    return retained


def _error(
    code: str,
    day: date,
    *,
    stage: str,
    category: str,
    http_code: int | None = None,
    retryable: bool = False,
    attempt_count: int = 1,
) -> dict[str, object]:
    return {
        "code": code,
        "category": category,
        "stage": stage,
        "http_code": http_code,
        "subprocess_code": None,
        "retryable": retryable,
        "message": f"{day.isoformat()} exchange report unavailable or unusable",
        "attempt_count": attempt_count,
        "sample_ref": None,
    }


class _BseCsvResponse:
    """Present BSE's octet-stream bhavcopy body to the strict CSV transfer checks."""

    def __init__(self, response: Response):
        self._response = response
        self.status = response.status

    def getheader(self, name: str) -> str | None:
        value = self._response.getheader(name)
        if (
            name.lower() == "content-type"
            and value is not None
            and value.split(";", 1)[0].strip().lower() == "application/octet-stream"
        ):
            return "text/csv"
        return value

    def read1(self, size: int) -> bytes:
        return self._response.read1(size)

    def close(self) -> None:
        self._response.close()


@contextmanager
def _bse_csv_response(
    open_response: OpenResponse,
    url: str,
    headers: Mapping[str, str],
    timeout: float,
) -> Iterator[Response]:
    with open_response(url, headers, timeout) as response:
        yield _BseCsvResponse(response)


def _fetch_report(
    store: BlobStore,
    exchange: str,
    day: date,
    open_response: OpenResponse,
) -> tuple[bytes, str, _Report, datetime, bool, bool]:
    host, url, media, archive, legacy = _source_request(exchange, day)

    def validate(
        path: Path,
        expected_day: date = day,
        use_archive: bool = archive,
        use_legacy: bool = legacy,
    ) -> None:
        raw = path.read_bytes()
        csv_bytes = _single_csv(raw) if use_archive else raw
        _parse_report(csv_bytes, exchange, expected_day, legacy_nse=use_legacy)

    transport: OpenResponse = (
        partial(_bse_csv_response, open_response) if exchange == "BSE" else open_response
    )
    receipt = Downloader(store, frozenset({host}), open_response=transport).fetch(
        url,
        media,
        limit=_RAW_LIMIT,
        validate=validate,
        timeout=15,
        total_timeout=30,
    )
    raw = store.verify(receipt.blob).read_bytes()
    csv_bytes = _single_csv(raw) if archive else raw
    return (
        raw,
        media,
        _parse_report(csv_bytes, exchange, day, legacy_nse=legacy),
        receipt.fetched_at,
        archive,
        legacy,
    )


class _ReportFetchError(Exception):
    def __init__(self, error: FetchError, attempts: int):
        super().__init__(str(error))
        self.error = error
        self.attempts = attempts


def _bse_report_transient(error: FetchError) -> bool:
    code = str(error)
    if code == "CONTENT_TYPE":
        return True
    return code == "UPSTREAM_STATUS" and error.status in {404, 502, 503, 504}


def _fetch_report_with_retry(
    store: BlobStore,
    exchange: str,
    day: date,
    open_response: OpenResponse,
) -> tuple[tuple[bytes, str, _Report, datetime, bool, bool], int]:
    attempts = _BSE_REPORT_ATTEMPTS if exchange == "BSE" else 1
    for attempt in range(1, attempts + 1):
        try:
            return _fetch_report(store, exchange, day, open_response), attempt
        except FetchError as error:
            if exchange != "BSE" or attempt >= attempts or not _bse_report_transient(error):
                raise _ReportFetchError(error, attempt) from error
            time.sleep(_BSE_REPORT_RETRY_DELAY_SECONDS * attempt)
    raise AssertionError("unreachable")


def _collect_reports(
    store: BlobStore,
    exchange: str,
    requested_days: tuple[date, ...],
    open_response: OpenResponse,
) -> _ReportCollection:
    collection = _ReportCollection.empty()
    for index, day in enumerate(requested_days):
        try:
            (raw, media, report, fetched_at, archive, legacy), _attempts = (
                _fetch_report_with_retry(store, exchange, day, open_response)
            )
            collection.raw_members[_raw_path(exchange, day, archive=archive, legacy=legacy)] = (
                raw,
                media,
            )
            collection.reports.append((day, report, sha256(raw).hexdigest()))
            collection.fetched_times.append(fetched_at)
            if not report.bars:
                collection.missing.add(day)
                collection.errors.append(
                    _error(
                        "EQUITY_EOD_NO_STOCK_ROWS",
                        day,
                        stage="parse",
                        category="coverage",
                    )
                )
            if report.unpriced_equities:
                collection.errors.append(
                    _error(
                        "EQUITY_EOD_UNPRICED_STOCK_ROWS",
                        day,
                        stage="parse",
                        category="coverage",
                    )
                )
        except _ReportFetchError as failure:
            exc = failure.error
            collection.missing.add(day)
            collection.errors.append(
                _error(
                    str(exc),
                    day,
                    stage="fetch",
                    category="transport",
                    http_code=exc.status,
                    retryable=exc.retryable,
                    attempt_count=failure.attempts,
                )
            )
            if exc.status in {401, 403, 429} or exc.retryable:
                collection.missing.update(requested_days[index + 1 :])
                break
        except (CollectorError, ValueError, OSError):
            collection.missing.add(day)
            collection.errors.append(
                _error(
                    "EQUITY_EOD_REPORT_INVALID",
                    day,
                    stage="parse",
                    category="validation",
                )
            )
    return collection


def collect_equity_eod_candidate(
    store: BlobStore,
    *,
    exchange: str,
    requested: DateRange,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse = https_response,
    now: datetime | None = None,
) -> CandidatePackage:
    """Fetch one date or a bounded 30-calendar-day interval without holiday inference."""
    exchange = exchange.upper()
    if exchange not in {"NSE", "BSE"}:
        raise CollectorError("EQUITY_EOD_SOURCE_SCOPE")
    requested_days = _dates(requested)
    task = NSE_EQUITY_EOD_TASK if exchange == "NSE" else BSE_EQUITY_EOD_TASK
    source_ref = NSE_EQUITY_EOD_SOURCE_REF if exchange == "NSE" else BSE_EQUITY_EOD_SOURCE_REF
    mapping_version = (
        NSE_EQUITY_EOD_MAPPING_VERSION if exchange == "NSE" else BSE_EQUITY_EOD_MAPPING_VERSION
    )
    collection = _collect_reports(store, exchange, requested_days, open_response)
    if not collection.reports or not any(report.bars for _, report, _ in collection.reports):
        raise CollectorError("EQUITY_EOD_NO_USABLE_REPORTS")

    fetched_at = max(collection.fetched_times)
    rows: list[contract.Document] = []
    for _, report, evidence in collection.reports:
        rows.extend(_rows(report, exchange, evidence, fetched_at, registry))
    candidate = build_package_e_candidate(
        task=task,
        rows=rows,
        raw_members=collection.raw_members,
        requested=requested,
        partition_id=f"{exchange.casefold()}_cash_equity_eod",
        scope="stock_instruments",
        source_ref=source_ref,
        mapping_version=mapping_version,
        fetched_at=fetched_at,
        created_at=now or datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
        missing=_coalesce(collection.missing),
    )
    candidate.manifest["errors"] = _errors(collection.errors)
    contract.manifest(candidate.manifest, registry)
    verify_equity_eod_candidate(candidate.manifest, candidate.members, registry)
    return candidate


def verify_equity_eod_candidate(
    manifest: Mapping[str, object],
    members: Mapping[str, bytes],
    registry: contract.Document,
) -> None:
    """Rebuild normalized stock rows from the exact retained exchange reports."""
    contract.manifest(dict(manifest), registry)
    exchange = _package_exchange(manifest, members)
    partition = _package_partition(manifest)
    if (
        partition.get("partition_id") != f"{exchange.casefold()}_cash_equity_eod"
        or partition.get("scope") != "stock_instruments"
    ):
        raise CollectorError("EQUITY_EOD_PACKAGE_INVALID")
    requested, fetched_at = _package_range(partition, manifest)
    raw_dates, rows = _verify_raw_members(exchange, members, requested, fetched_at, registry)
    _verify_coverage(raw_dates, _missing_dates(partition), requested, rows)
    _verify_normalized_projection(rows, members)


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


def _package_exchange(manifest: Mapping[str, object], members: Mapping[str, bytes]) -> str:
    source_ref = manifest.get("source_ref")
    if not isinstance(source_ref, str):
        raise CollectorError("EQUITY_EOD_PACKAGE_SOURCE")
    exchange = {
        NSE_EQUITY_EOD_SOURCE_REF: "NSE",
        BSE_EQUITY_EOD_SOURCE_REF: "BSE",
    }.get(source_ref)
    if exchange is None:
        raise CollectorError("EQUITY_EOD_PACKAGE_SOURCE")
    task = NSE_EQUITY_EOD_TASK if exchange == "NSE" else BSE_EQUITY_EOD_TASK
    mapping_version = (
        NSE_EQUITY_EOD_MAPPING_VERSION if exchange == "NSE" else BSE_EQUITY_EOD_MAPPING_VERSION
    )
    if (
        any(manifest.get(key) != value for key, value in task.fields().items())
        or manifest.get("mapping_version") != mapping_version
        or manifest.get("frequency") != "session"
        or manifest.get("unit") != "inr_per_share"
        or manifest.get("basis") != "exchange_raw"
        or manifest.get("kind") != "baseline"
        or NORMALIZED_MEMBER not in members
    ):
        raise CollectorError("EQUITY_EOD_PACKAGE_INVALID")
    return exchange


def _package_partition(manifest: Mapping[str, object]) -> dict[str, object]:
    partitions = manifest.get("partitions")
    if not isinstance(partitions, list) or len(partitions) != 1:
        raise CollectorError("EQUITY_EOD_PACKAGE_INVALID")
    partition = partitions[0]
    if not isinstance(partition, dict):
        raise CollectorError("EQUITY_EOD_PACKAGE_INVALID")
    return partition


def _package_range(
    partition: Mapping[str, object], manifest: Mapping[str, object]
) -> tuple[DateRange, datetime]:
    period = partition.get("expected_range")
    fetched_text = manifest.get("fetched_at")
    if not isinstance(period, dict) or not isinstance(fetched_text, str):
        raise CollectorError("EQUITY_EOD_PACKAGE_INVALID")
    try:
        requested = DateRange(
            date.fromisoformat(period["start"]),
            date.fromisoformat(period["end"]),
        )
        fetched_at = datetime.fromisoformat(fetched_text.replace("Z", "+00:00"))
        _dates(requested)
    except (KeyError, TypeError, ValueError):
        raise CollectorError("EQUITY_EOD_PACKAGE_INVALID") from None
    return requested, fetched_at


def _verify_raw_members(
    exchange: str,
    members: Mapping[str, bytes],
    requested: DateRange,
    fetched_at: datetime,
    registry: contract.Document,
) -> tuple[set[date], list[contract.Document]]:
    raw_items = {name: raw for name, raw in members.items() if name != NORMALIZED_MEMBER}
    if not raw_items:
        raise CollectorError("EQUITY_EOD_RAW_MEMBER_MISSING")
    requested_days = set(_dates(requested))
    raw_dates: set[date] = set()
    rows: list[contract.Document] = []
    for name, raw in raw_items.items():
        match = re.fullmatch(
            rf"raw/{exchange.casefold()}/equity_eod_([0-9]{{8}})_(?:legacy\.zip|udiff\.zip|udiff\.csv)",
            name,
        )
        if match is None:
            raise CollectorError("EQUITY_EOD_RAW_MEMBER_SCOPE")
        try:
            day = datetime.strptime(match.group(1), "%Y%m%d").date()
        except ValueError:
            raise CollectorError("EQUITY_EOD_RAW_MEMBER_SCOPE") from None
        if day not in requested_days or day in raw_dates:
            raise CollectorError("EQUITY_EOD_RAW_MEMBER_SCOPE")
        raw_dates.add(day)
        legacy = name.endswith("_legacy.zip")
        archive = name.endswith(".zip")
        expected_legacy = exchange == "NSE" and day < NSE_UDIFF_START
        if legacy != expected_legacy:
            raise CollectorError("EQUITY_EOD_RAW_MEMBER_FORMAT")
        csv_bytes = _single_csv(raw) if archive else raw
        report = _parse_report(csv_bytes, exchange, day, legacy_nse=legacy)
        rows.extend(_rows(report, exchange, sha256(raw).hexdigest(), fetched_at, registry))
    return raw_dates, rows


def _missing_dates(partition: Mapping[str, object]) -> set[date]:
    missing = partition.get("missing")
    if not isinstance(missing, list):
        raise CollectorError("EQUITY_EOD_MISSING_COVERAGE")
    missing_dates: set[date] = set()
    try:
        for period in missing:
            if not isinstance(period, dict):
                raise ValueError
            start = date.fromisoformat(period["start"])
            end = date.fromisoformat(period["end"])
            if end < start:
                raise ValueError
            missing_dates.update(
                start + timedelta(days=offset) for offset in range((end - start).days + 1)
            )
    except (KeyError, TypeError, ValueError):
        raise CollectorError("EQUITY_EOD_MISSING_COVERAGE") from None
    return missing_dates


def _verify_coverage(
    raw_dates: set[date],
    missing_dates: set[date],
    requested: DateRange,
    rows: list[contract.Document],
) -> None:
    requested_days = set(_dates(requested))
    row_dates = {date.fromisoformat(row["observed"]["start"]) for row in rows}
    if (
        row_dates & missing_dates
        or not row_dates <= raw_dates
        or not missing_dates <= requested_days
        or raw_dates | missing_dates != requested_days
    ):
        raise CollectorError("EQUITY_EOD_COVERAGE_MISMATCH")


def _verify_normalized_projection(
    rows: list[contract.Document], members: Mapping[str, bytes]
) -> None:
    normalized = members[NORMALIZED_MEMBER]
    rows_from_jsonl(normalized)
    expected = b"".join(encode(row) + b"\n" for row in _sorted_rows(rows))
    if expected != normalized:
        raise CollectorError("EQUITY_EOD_SOURCE_PROJECTION_MISMATCH")
