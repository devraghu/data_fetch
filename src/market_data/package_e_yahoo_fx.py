"""Bounded Yahoo INR-pair acquisition and replay; no forward fill.

The default collection path uses the yfinance client with a serial two-second
request delay, as required for GitHub-hosted lanes. A bounded chart-JSON path
remains for retained fixtures and the bullion USD conversion input.
"""

import math
import time as clock
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from pathlib import Path

from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.contracts_v1 import Document, strict_json
from market_data.packages import encode
from market_data.transport import Downloader, OpenResponse, https_response

SOURCE_REF = "yahoo_chart_usd_inr"
PAIR_SOURCE_REF = "yahoo_chart_inr_pair"
YAHOO_CHART_HOST = "query1.finance.yahoo.com"
_PAIR = {
    "INR=X": "USD",
    "USDINR=X": "USD",
    "EURINR=X": "EUR",
    "GBPINR=X": "GBP",
    "JPYINR=X": "JPY",
}
YFINANCE_SYMBOLS = {
    "usd_inr": "USDINR=X",
    "eur_inr": "EURINR=X",
    "jpy_inr": "JPYINR=X",
    "gbp_inr": "GBPINR=X",
}
YAHOO_REQUEST_DELAY_SECONDS = 2.0
YFINANCE_REQUEST_DELAY_SECONDS = YAHOO_REQUEST_DELAY_SECONDS
_YFINANCE_COLUMNS = ("Open", "High", "Low", "Close", "Adj Close", "Volume")
_YFINANCE_ROW_KEYS = {
    "timestamp",
    "day",
    "open",
    "high",
    "low",
    "close",
    "adj_close",
    "volume",
}
_YFINANCE_EVIDENCE_KEYS = {
    "schema_version",
    "provider",
    "symbol",
    "reported_symbol",
    "currency",
    "instrument_type",
    "data_granularity",
    "exchange_timezone",
    "requested",
    "fetched_at",
    "rows",
}
_LIMIT = 2 * 1024**2


def inr_symbol(scope: str) -> str:
    for symbol, base in _PAIR.items():
        if scope == f"{base.lower()}_inr_per_1":
            return symbol
    raise ValueError("YAHOO_FX_SCOPE")


def pace_yahoo_request() -> None:
    """Sleep once before one Yahoo request; all Yahoo lanes share this floor."""
    clock.sleep(YAHOO_REQUEST_DELAY_SECONDS)


def yfinance_symbol(lane: str) -> str:
    try:
        return YFINANCE_SYMBOLS[lane]
    except KeyError:
        raise ValueError("YAHOO_FX_SCOPE") from None


def build_usd_inr_candidate(
    raw: bytes,
    *,
    requested: DateRange,
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """Bind the projected daily closes to the exact retained chart."""
    return build_inr_candidate(
        raw,
        symbol="INR=X",
        requested=requested,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def build_inr_candidate(
    raw: bytes,
    *,
    symbol: str,
    requested: DateRange,
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """One pair per candidate, with explicit identity and per-one quote basis."""
    if _is_yfinance_evidence(raw):
        return build_yfinance_inr_candidate(
            raw,
            symbol=symbol,
            requested=requested,
            fetched_at=fetched_at,
            created_at=created_at,
            collector_commit=collector_commit,
            registry=registry,
        )
    chart = read_inr_chart(
        raw, symbol=symbol, start=requested.start, end=requested.end, fetched_at=fetched_at
    )
    pair = f"{_PAIR[symbol].lower()}_inr"
    return _assemble_inr_candidate(
        chart.rows,
        chart.missing,
        raw=raw,
        raw_member=f"raw/{pair}_chart.json",
        symbol=symbol,
        requested=requested,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def _assemble_inr_candidate(
    rows: tuple[Document, ...],
    missing: tuple[date, ...],
    *,
    raw: bytes,
    raw_member: str,
    symbol: str,
    requested: DateRange,
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    from market_data.package_e import build_package_e_candidate

    pair = f"{_PAIR[symbol].lower()}_inr"
    legacy = symbol in {"INR=X", "USDINR=X"}
    return build_package_e_candidate(
        task=TaskKey("fx_rates", "yahoo", "local_direct"),
        rows=rows,
        raw_members={raw_member: (raw, "application/json")},
        requested=requested,
        partition_id=pair,
        scope=f"{pair}_per_1",
        source_ref=SOURCE_REF if legacy else PAIR_SOURCE_REF,
        mapping_version="yahoo_usd_inr_1" if legacy else "yahoo_inr_pair_1",
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=tuple(DateRange(day, day) for day in missing),
    )


def _validate_inr_bounds(symbol: str, requested: DateRange) -> None:
    if (
        symbol not in _PAIR
        or requested.start < date(1970, 1, 1)
        or not 0 <= (requested.end - requested.start).days < 366
        or requested.end >= datetime.now(UTC).date()
    ):
        raise ValueError("YAHOO_FX_BOUNDS")


def collect_inr_candidate(
    store: BlobStore,
    *,
    symbol: str,
    requested: DateRange,
    collector_commit: str,
    registry: Document,
    open_response: OpenResponse = https_response,
) -> CandidatePackage:
    """Send one bounded chart request. A 429 or invalid chart is not retried."""
    _validate_inr_bounds(symbol, requested)
    if open_response is https_response:
        pace_yahoo_request()
    start = int(datetime.combine(requested.start, time.min, UTC).timestamp())
    end = int(datetime.combine(requested.end + timedelta(days=1), time.min, UTC).timestamp())

    def validate(path: Path) -> None:
        read_inr_chart(path.read_bytes(), symbol=symbol, start=requested.start, end=requested.end)

    received = Downloader(store, frozenset({YAHOO_CHART_HOST}), open_response=open_response).fetch(
        f"https://{YAHOO_CHART_HOST}/v8/finance/chart/{symbol.replace('=', '%3D')}"
        f"?period1={start}&period2={end}&interval=1d",
        "application/json",
        limit=_LIMIT,
        validate=validate,
        timeout=10,
        total_timeout=20,
        allow_yahoo_chart=True,
    )
    return build_inr_candidate(
        store.verify(received.blob).read_bytes(),
        symbol=symbol,
        requested=requested,
        fetched_at=received.fetched_at,
        created_at=datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
    )


def collect_yfinance_inr_candidate(
    *,
    lane: str,
    requested: DateRange,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """Fetch one pair through yfinance with a serial two-second delay.

    Each workflow lane runs in its own process and sleeps before its single
    provider request. There is no retry and no alternate provider/fallback.
    """
    symbol = yfinance_symbol(lane)
    _validate_inr_bounds(symbol, requested)
    pace_yahoo_request()
    try:
        import yfinance
        from yfinance.exceptions import YFRateLimitError
    except ImportError:
        raise ValueError("YAHOO_FX_YFINANCE_REQUIRED") from None
    ticker = yfinance.Ticker(symbol)
    try:
        frame = ticker.history(
            start=requested.start.isoformat(),
            end=(requested.end + timedelta(days=1)).isoformat(),
            interval="1d",
            auto_adjust=False,
            actions=False,
            timeout=20,
        )
        metadata = ticker.history_metadata
    except YFRateLimitError:
        raise ValueError("YAHOO_FX_RATE_LIMIT") from None
    except Exception:
        raise ValueError("YAHOO_FX_UPSTREAM") from None
    fetched_at = datetime.now(UTC)
    raw = _yfinance_evidence(frame, metadata, symbol, requested, fetched_at)
    return build_yfinance_inr_candidate(
        raw,
        symbol=symbol,
        requested=requested,
        fetched_at=fetched_at,
        created_at=datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
    )


def _is_yfinance_evidence(raw: bytes) -> bool:
    if not 0 < len(raw) <= _LIMIT:
        return False
    try:
        document = strict_json(raw)
    except (ValueError, RecursionError, OverflowError):
        return False
    return (
        isinstance(document, dict)
        and document.get("schema_version") == 1
        and document.get("provider") == "yfinance"
    )


def _yfinance_evidence(
    frame: object,
    metadata: object,
    symbol: str,
    requested: DateRange,
    fetched_at: datetime,
) -> bytes:
    if not isinstance(metadata, Mapping):
        raise ValueError("YAHOO_FX_SCHEMA")
    reported_symbol = metadata.get("symbol")
    if (
        reported_symbol not in {symbol, "INR=X" if symbol == "USDINR=X" else symbol}
        or metadata.get("currency") != "INR"
        or metadata.get("instrumentType") != "CURRENCY"
        # Some yfinance releases retain "1h" in history_metadata for a daily
        # request; the returned rows below are independently validated as one
        # strictly increasing source day each before evidence is emitted.
        or metadata.get("dataGranularity") not in {"1d", "1h"}
    ):
        raise ValueError("YAHOO_FX_IDENTITY")
    zone_name = metadata.get("exchangeTimezoneName")
    if not isinstance(zone_name, str):
        raise ValueError("YAHOO_FX_SCHEMA")
    try:
        zone = ZoneInfo(zone_name)
    except (ZoneInfoNotFoundError, ValueError):
        raise ValueError("YAHOO_FX_SCHEMA") from None
    if frame is None or getattr(frame, "empty", True):
        raise ValueError("YAHOO_FX_NO_DATA")
    columns = set(getattr(frame, "columns", ()))
    if not set(_YFINANCE_COLUMNS) <= columns:
        raise ValueError("YAHOO_FX_SCHEMA")
    rows: list[dict[str, object]] = []
    previous: date | None = None
    for stamp, row in frame.iterrows():
        if hasattr(stamp, "to_pydatetime"):
            instant = stamp.to_pydatetime()
        elif isinstance(stamp, datetime):
            instant = stamp
        else:
            raise ValueError("YAHOO_FX_TIMESTAMP")
        if instant.tzinfo is None or instant.utcoffset() is None:
            raise ValueError("YAHOO_FX_TIMESTAMP")
        local = instant.astimezone(zone)
        day = local.date()
        if not requested.start <= day <= requested.end:
            raise ValueError("YAHOO_FX_DATE_SCOPE")
        if previous is not None and day <= previous:
            raise ValueError("YAHOO_FX_DATE_SCOPE")
        if instant > fetched_at:
            raise ValueError("YAHOO_FX_FETCH_TIME")
        previous = day
        values = {
            key: _yfinance_value(row[column])
            for column, key in (
                ("Open", "open"),
                ("High", "high"),
                ("Low", "low"),
                ("Close", "close"),
                ("Adj Close", "adj_close"),
                ("Volume", "volume"),
            )
        }
        rows.append({"timestamp": instant.isoformat(), "day": day.isoformat(), **values})
    if not 1 <= len(rows) <= 366:
        raise ValueError("YAHOO_FX_SCHEMA")
    return encode(
        {
            "schema_version": 1,
            "provider": "yfinance",
            "symbol": symbol,
            "reported_symbol": reported_symbol,
            "currency": "INR",
            "instrument_type": "CURRENCY",
            "data_granularity": "1d",
            "exchange_timezone": zone.key,
            "requested": requested.fields(),
            "fetched_at": _utc(fetched_at),
            "rows": rows,
        }
    )


def _yfinance_value(value: object) -> str | None:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError("YAHOO_FX_RATE") from None
    if math.isnan(number):
        return None
    if math.isinf(number):
        raise ValueError("YAHOO_FX_RATE")
    try:
        decimal = Decimal(str(value))
    except InvalidOperation:
        raise ValueError("YAHOO_FX_RATE") from None
    if not decimal.is_finite():
        raise ValueError("YAHOO_FX_RATE")
    return format(decimal, "f")


def build_yfinance_inr_candidate(
    raw: bytes,
    *,
    symbol: str,
    requested: DateRange,
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """Rebuild normalized rows from retained yfinance history evidence."""
    if fetched_at is None or fetched_at.utcoffset() is None:
        raise ValueError("YAHOO_FX_FETCH_TIME")
    evidence_symbol, rows, missing = _read_yfinance_evidence(
        raw, expected_symbol=symbol, requested=requested, fetched_at=fetched_at
    )
    pair = f"{_PAIR[evidence_symbol].lower()}_inr"
    return _assemble_inr_candidate(
        rows,
        missing,
        raw=raw,
        raw_member=f"raw/{pair}_yfinance_history.json",
        symbol=evidence_symbol,
        requested=requested,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def _read_yfinance_evidence(
    raw: bytes,
    *,
    expected_symbol: str,
    requested: DateRange,
    fetched_at: datetime,
) -> tuple[str, tuple[Document, ...], tuple[date, ...]]:
    if not 0 < len(raw) <= _LIMIT:
        raise ValueError("YAHOO_FX_SCHEMA")
    try:
        document = strict_json(raw)
    except (ValueError, RecursionError, OverflowError):
        raise ValueError("YAHOO_FX_SCHEMA") from None
    if not isinstance(document, dict) or set(document) != _YFINANCE_EVIDENCE_KEYS:
        raise ValueError("YAHOO_FX_SCHEMA")
    symbol = document["symbol"]
    reported_symbol = document["reported_symbol"]
    if (
        document["schema_version"] != 1
        or document["provider"] != "yfinance"
        or document["currency"] != "INR"
        or document["instrument_type"] != "CURRENCY"
        or document["data_granularity"] != "1d"
        or not isinstance(symbol, str)
        or symbol not in _PAIR
        or not isinstance(reported_symbol, str)
        or reported_symbol not in {symbol, "INR=X" if symbol == "USDINR=X" else symbol}
        or (
            symbol != expected_symbol
            and not (expected_symbol == "INR=X" and symbol == "USDINR=X")
        )
    ):
        raise ValueError("YAHOO_FX_IDENTITY")
    zone_name = document["exchange_timezone"]
    if not isinstance(zone_name, str):
        raise ValueError("YAHOO_FX_SCHEMA")
    try:
        zone = ZoneInfo(zone_name)
    except (ZoneInfoNotFoundError, ValueError):
        raise ValueError("YAHOO_FX_SCHEMA") from None
    if (
        document["requested"] != requested.fields()
        or document["fetched_at"] != _utc(fetched_at)
    ):
        raise ValueError("YAHOO_FX_DATE_SCOPE")
    raw_rows = document["rows"]
    if type(raw_rows) is not list or not 1 <= len(raw_rows) <= 366:
        raise ValueError("YAHOO_FX_SCHEMA")
    base = _PAIR[symbol]
    evidence = sha256(raw).hexdigest()
    rows: list[Document] = []
    missing: list[date] = []
    previous: date | None = None
    for item in raw_rows:
        if not isinstance(item, dict) or set(item) != _YFINANCE_ROW_KEYS:
            raise ValueError("YAHOO_FX_SCHEMA")
        timestamp = item["timestamp"]
        day_text = item["day"]
        if not isinstance(timestamp, str) or not isinstance(day_text, str):
            raise ValueError("YAHOO_FX_SCHEMA")
        try:
            parsed_day = date.fromisoformat(day_text)
            instant = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        except ValueError:
            raise ValueError("YAHOO_FX_TIMESTAMP") from None
        if instant.tzinfo is None or instant.utcoffset() is None:
            raise ValueError("YAHOO_FX_TIMESTAMP")
        if instant.astimezone(zone).date() != parsed_day:
            raise ValueError("YAHOO_FX_DATE_SCOPE")
        if not requested.start <= parsed_day <= requested.end:
            raise ValueError("YAHOO_FX_DATE_SCOPE")
        if previous is not None and parsed_day <= previous:
            raise ValueError("YAHOO_FX_DATE_SCOPE")
        if instant > fetched_at:
            raise ValueError("YAHOO_FX_FETCH_TIME")
        previous = parsed_day
        for key in ("open", "high", "low", "close", "adj_close", "volume"):
            if item[key] is not None and not isinstance(item[key], str):
                raise ValueError("YAHOO_FX_SCHEMA")
        close = item["close"]
        if close is None:
            missing.append(parsed_day)
            continue
        rate = _rate_text(close)
        rows.append(
            dict(
                schema_version=1,
                dataset_id="fx_rates",
                provider_id="yahoo",
                acquisition_route="local_direct",
                subject=dict(
                    kind="series", namespace="yahoo", key=f"{base.lower()}_inr_per_1"
                ),
                provider_key=symbol.replace("=", ":eq:"),
                observation_key="daily_close",
                observed=dict(start=parsed_day.isoformat(), end=parsed_day.isoformat()),
                frequency="day",
                unit="quote_per_base",
                basis="spot",
                session_timezone=zone.key,
                published_at=None,
                fetched_at=_utc(fetched_at),
                observed_at=_utc(instant),
                evidence=evidence,
                revision=0,
                revision_status="unknown",
                data_class="observed",
                quality="warning",
                values=dict(base=base, quote="INR", base_quantity="1", rate=rate),
            )
        )
    return symbol, tuple(rows), tuple(missing)


def _rate_text(value: str) -> str:
    if not 0 < len(value) <= 100:
        raise ValueError("YAHOO_FX_RATE")
    try:
        number = Decimal(value)
    except InvalidOperation:
        raise ValueError("YAHOO_FX_RATE") from None
    if not number.is_finite() or not 0 < number < Decimal("1e38"):
        raise ValueError("YAHOO_FX_RATE")
    exponent = number.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -38:
        raise ValueError("YAHOO_FX_RATE")
    return format(number, "f")


@dataclass(frozen=True, slots=True)
class UsdInrChart:
    rows: tuple[Document, ...]
    missing: tuple[date, ...]  # Explicit unvalued timestamps, not a calendar gap list.


def read_usd_inr_chart(
    raw: bytes, *, start: date, end: date, fetched_at: datetime | None = None
) -> UsdInrChart:
    """Compatibility reader for the original USD alias."""
    return read_inr_chart(raw, symbol="INR=X", start=start, end=end, fetched_at=fetched_at)


def read_inr_chart(
    raw: bytes, *, symbol: str, start: date, end: date, fetched_at: datetime | None = None
) -> UsdInrChart:
    """Parse one explicit Yahoo daily currency symbol, with no alias fallback."""
    if symbol not in _PAIR or not (0 <= (end - start).days < 366 and 0 < len(raw) <= _LIMIT):
        raise ValueError("YAHOO_FX_BOUNDS")
    if fetched_at is not None and fetched_at.utcoffset() is None:
        raise ValueError("YAHOO_FX_FETCH_TIME")
    fetched = _utc(fetched_at) if fetched_at is not None else None
    series, zone = _series(raw, symbol)
    base = _PAIR[symbol]
    timestamps = series.get("timestamp")
    try:
        indicators = series["indicators"]["quote"]
        closes = indicators[0]["close"] if len(indicators) == 1 else None
    except (KeyError, IndexError, TypeError):
        raise ValueError("YAHOO_FX_SCHEMA") from None
    if (
        type(timestamps) is not list
        or type(closes) is not list
        or not 1 <= len(timestamps) == len(closes) <= 366
    ):
        raise ValueError("YAHOO_FX_SCHEMA")
    evidence = sha256(raw).hexdigest()
    rows = []
    missing = []
    previous: date | None = None
    for stamp, close in zip(timestamps, closes, strict=True):
        instant, day = _source_day(stamp, zone)
        if (previous is not None and day <= previous) or not start <= day <= end:
            raise ValueError("YAHOO_FX_DATE_SCOPE")
        if fetched_at is not None and instant > fetched_at:
            raise ValueError("YAHOO_FX_FETCH_TIME")
        previous = day
        if close is None:
            missing.append(day)
            continue
        rate = _rate(close)
        rows.append(
            dict(
                schema_version=1,
                dataset_id="fx_rates",
                provider_id="yahoo",
                acquisition_route="local_direct",
                subject=dict(kind="series", namespace="yahoo", key=f"{base.lower()}_inr_per_1"),
                provider_key=symbol.replace("=", ":eq:"),
                observation_key="daily_close",
                observed=dict(start=day.isoformat(), end=day.isoformat()),
                frequency="day",
                unit="quote_per_base",
                basis="spot",
                session_timezone=zone.key,
                published_at=None,
                fetched_at=fetched,
                observed_at=_utc(instant),
                evidence=evidence,
                revision=0,
                revision_status="unknown",
                data_class="observed",
                quality="warning",
                values=dict(base=base, quote="INR", base_quantity="1", rate=rate),
            )
        )
    return UsdInrChart(tuple(rows), tuple(missing))


def _symbol_alias_matches(requested: str, reported: str) -> bool:
    """Yahoo publishes USD/INR chart metadata under either synonymous ticker."""
    if reported == requested:
        return True
    return requested in {"INR=X", "USDINR=X"} and reported in {"INR=X", "USDINR=X"}


def _series(raw: bytes, symbol: str) -> tuple[Document, ZoneInfo]:
    try:
        chart = strict_json(raw, parse_float=Decimal)["chart"]
        series = chart["result"]
        if chart["error"] is not None or type(series) is not list or len(series) != 1:
            raise ValueError("YAHOO_FX_RESPONSE")
        data = series[0]
        meta = data["meta"]
        if (
            not _symbol_alias_matches(symbol, meta["symbol"])
            or meta["currency"] != "INR"
            or meta["instrumentType"] != "CURRENCY"
            or meta["dataGranularity"] != "1d"
        ):
            raise ValueError("YAHOO_FX_IDENTITY")
        zone = ZoneInfo(meta["exchangeTimezoneName"])
    except (KeyError, TypeError, ZoneInfoNotFoundError):
        raise ValueError("YAHOO_FX_SCHEMA") from None
    return data, zone


def _source_day(value: object, zone: ZoneInfo) -> tuple[datetime, date]:
    if type(value) is not int or not 0 <= value <= 253_402_000_000:
        raise ValueError("YAHOO_FX_TIMESTAMP")
    instant = datetime.fromtimestamp(value, UTC)
    return instant, instant.astimezone(zone).date()


def _utc(instant: datetime) -> str:
    return instant.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _rate(value: object) -> str:
    if type(value) is not int and type(value) is not Decimal:
        raise ValueError("YAHOO_FX_RATE")
    number = Decimal(value)
    if not number.is_finite() or not 0 < number < Decimal("1e38"):
        raise ValueError("YAHOO_FX_RATE")
    exponent = number.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -38:
        raise ValueError("YAHOO_FX_RATE")
    return format(number, "f")
