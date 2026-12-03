"""Bounded Yahoo INR-pair chart acquisition and replay; no forward fill."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.contracts_v1 import Document, strict_json
from market_data.transport import Downloader, OpenResponse, https_response

SOURCE_REF = "yahoo_chart_usd_inr"
PAIR_SOURCE_REF = "yahoo_chart_inr_pair"
YAHOO_CHART_HOST = "query1.finance.yahoo.com"
_PAIR = {"INR=X": "USD", "EURINR=X": "EUR", "GBPINR=X": "GBP", "JPYINR=X": "JPY"}
_LIMIT = 2 * 1024**2


def inr_symbol(scope: str) -> str:
    for symbol, base in _PAIR.items():
        if scope == f"{base.lower()}_inr_per_1":
            return symbol
    raise ValueError("YAHOO_FX_SCOPE")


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
    from market_data.package_e import build_package_e_candidate

    chart = read_inr_chart(
        raw, symbol=symbol, start=requested.start, end=requested.end, fetched_at=fetched_at
    )
    pair = f"{_PAIR[symbol].lower()}_inr"
    legacy = symbol == "INR=X"
    return build_package_e_candidate(
        task=TaskKey("fx_rates", "yahoo", "local_direct"),
        rows=chart.rows,
        raw_members={f"raw/{pair}_chart.json": (raw, "application/json")},
        requested=requested,
        partition_id=pair,
        scope=f"{pair}_per_1",
        source_ref=SOURCE_REF if legacy else PAIR_SOURCE_REF,
        mapping_version="yahoo_usd_inr_1" if legacy else "yahoo_inr_pair_1",
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=tuple(DateRange(day, day) for day in chart.missing),
    )


def collect_inr_candidate(
    store: BlobStore,
    *,
    symbol: str,
    requested: DateRange,
    collector_commit: str,
    registry: Document,
    open_response: OpenResponse = https_response,
) -> CandidatePackage:
    """Send one bounded request. A 429 or invalid chart is not retried."""
    if (
        symbol not in _PAIR
        or requested.start < date(1970, 1, 1)
        or not 0 <= (requested.end - requested.start).days < 366
        or requested.end >= datetime.now(UTC).date()
    ):
        raise ValueError("YAHOO_FX_BOUNDS")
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


def _series(raw: bytes, symbol: str) -> tuple[Document, ZoneInfo]:
    try:
        chart = strict_json(raw, parse_float=Decimal)["chart"]
        series = chart["result"]
        if chart["error"] is not None or type(series) is not list or len(series) != 1:
            raise ValueError("YAHOO_FX_RESPONSE")
        data = series[0]
        meta = data["meta"]
        if (
            meta["symbol"] != symbol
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
