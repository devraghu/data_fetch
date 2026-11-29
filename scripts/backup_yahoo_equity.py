"""Collect a bounded, attributable Yahoo EOD backup for NSE or BSE listings."""

import argparse
import base64
import csv
import gzip
import hashlib
import io
import json
import math
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import date, datetime
from datetime import time as day_time
from pathlib import Path
from typing import Callable

from zoneinfo import ZoneInfo

NSE_MASTER_URL = "https://archives.nseindia.com/content/equities/EQUITY_L.csv"
BSE_MASTER_URL = (
    "https://api.bseindia.com/BseIndiaAPI/api/LitsOfScripCSVDownload/w"
    "?Group=&Scripcode=&segment=Equity&status="
)
YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{ticker}"

MAX_MASTER_BYTES = 64 * 1024 * 1024
MAX_CHART_BYTES = 2 * 1024 * 1024
MAX_WINDOW_DAYS = 30
MAX_TICKERS = 10_000
MAX_RESPONSE_BYTES_TOTAL = 256 * 1024 * 1024
REQUEST_TIMEOUT_SECONDS = 20
PACE_SECONDS = 1.0
MAX_RETRIES = 2
MAX_RETRY_WAIT_SECONDS = 120
MAX_CONSECUTIVE_BLOCKS = 3
MAX_ERROR_SAMPLES = 10
MARKET_TZ = ZoneInfo("Asia/Kolkata")

UNIVERSE_FIELDS = (
    "exchange",
    "source_row",
    "symbol",
    "company_name",
    "series",
    "isin",
    "listing_date",
    "yahoo_ticker",
    "mapping_status",
    "mapping_reason",
    "source_fields_json",
)
PRICE_FIELDS = (
    "exchange",
    "ticker",
    "provider",
    "price_basis",
    "date",
    "open",
    "high",
    "low",
    "close",
    "adj_close",
    "currency",
    "volume",
    "dividend_amount",
    "split_numerator",
    "split_denominator",
    "response_sha256",
)
OUTCOME_FIELDS = (
    "ticker",
    "symbols",
    "listing_matches",
    "state",
    "observation_rows",
    "missing_adj_close_rows",
    "response_sha256",
    "error_code",
)


class CollectionError(ValueError):
    """A stable, sanitized source or input failure."""

    def __init__(self, code: str, retry_after: int | None = None):
        super().__init__(code)
        self.code = code
        self.retry_after = retry_after


@dataclass(frozen=True)
class MasterListing:
    exchange: str
    source_row: int
    symbol: str
    company_name: str
    series: str
    isin: str
    listing_date: str
    yahoo_ticker: str
    mapping_status: str
    mapping_reason: str
    source_fields: dict[str, str]


@dataclass(frozen=True)
class MasterColumns:
    symbol: str | None
    company_name: str | None
    series: str | None
    isin: str | None
    listing_date: str | None
    security_id: str | None = None


@dataclass
class RunStats:
    fetched: int = 0
    successful: int = 0
    partial: int = 0
    failed: int = 0
    missing_adjusted_total: int = 0
    total_response_bytes: int = 0
    consecutive_blocks: int = 0
    stopped_code: str | None = None
    outcomes: list[dict[str, object]] = field(default_factory=list)
    error_samples: list[dict[str, str]] = field(default_factory=list)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def normalized_header(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", value.strip().lower())


def source_column(headers: dict[str, str], aliases: tuple[str, ...], required: bool) -> str | None:
    matches = [headers[alias] for alias in aliases if alias in headers]
    if len(matches) > 1:
        raise CollectionError("MASTER_COLUMN_AMBIGUOUS")
    if matches:
        return matches[0]
    if required:
        raise CollectionError("MASTER_HEADER_UNQUALIFIED")
    return None


def _column_value(row: dict[str, str], column: str | None) -> str:
    if column is None:
        return ""
    return (row.get(column) or "").strip()


def _ticker_for(exchange: str, symbol: str) -> tuple[str, str]:
    if exchange == "NSE":
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9&._-]{0,63}", symbol):
            return f"{symbol.upper()}.NS", ""
        return "", "NSE_SYMBOL_UNMAPPED"
    if exchange == "BSE":
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9&._-]{0,63}", symbol):
            return f"{symbol.upper()}.BO", ""
        return "", "BSE_SECURITY_ID_UNMAPPED"
    raise CollectionError("EXCHANGE_UNSUPPORTED")


def _normalized_headers(original_headers: list[str]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for original in original_headers:
        normalized = normalized_header(original)
        if not normalized or normalized in headers:
            raise CollectionError("MASTER_HEADER_UNQUALIFIED")
        headers[normalized] = original
    return headers


def _master_columns(exchange: str, headers: dict[str, str]) -> MasterColumns:
    if exchange == "NSE":
        return MasterColumns(
            symbol=source_column(headers, ("symbol",), True),
            company_name=source_column(headers, ("nameofcompany",), True),
            series=source_column(headers, ("series",), True),
            isin=source_column(headers, ("isinnumber", "isin"), True),
            listing_date=source_column(headers, ("dateoflisting", "listingdate"), True),
        )
    if exchange == "BSE":
        return MasterColumns(
            symbol=source_column(headers, ("securitycode",), True),
            company_name=source_column(
                headers, ("issuername",) if "issuername" in headers else ("securityname",), True
            ),
            series=source_column(headers, ("group",), True),
            isin=source_column(headers, ("isinno",), True),
            listing_date=None,
            security_id=source_column(headers, ("securityid",), True),
        )
    raise CollectionError("EXCHANGE_UNSUPPORTED")


def _master_listing(
    row: dict[str | None, str | None],
    source_row: int,
    exchange: str,
    columns: MasterColumns,
) -> MasterListing | None:
    if None in row:
        extra = row[None]
        if exchange != "BSE" or not isinstance(extra, list) or any(extra):
            raise CollectionError("MASTER_ROW_WIDTH")
        row = {key: value for key, value in row.items() if key is not None}
    values = {str(key): (value or "").strip() for key, value in row.items()}
    if not any(values.values()):
        return None
    symbol = _column_value(values, columns.symbol)
    if not symbol:
        ticker, reason = "", "MASTER_SYMBOL_MISSING"
    elif exchange == "BSE":
        if re.fullmatch(r"[0-9]{1,12}", symbol):
            ticker, reason = _ticker_for(exchange, _column_value(values, columns.security_id))
        else:
            ticker, reason = "", "BSE_SCRIP_CODE_UNMAPPED"
    else:
        ticker, reason = _ticker_for(exchange, symbol)
    return MasterListing(
        exchange=exchange,
        source_row=source_row,
        symbol=symbol,
        company_name=_column_value(values, columns.company_name),
        series=_column_value(values, columns.series),
        isin=_column_value(values, columns.isin),
        listing_date=_column_value(values, columns.listing_date),
        yahoo_ticker=ticker,
        mapping_status="mapped" if ticker else "unmapped",
        mapping_reason=reason,
        source_fields=values,
    )


def parse_master(raw: bytes, exchange: str) -> list[MasterListing]:
    if exchange not in {"NSE", "BSE"}:
        raise CollectionError("EXCHANGE_UNSUPPORTED")
    if not 0 < len(raw) <= MAX_MASTER_BYTES or b"\0" in raw:
        raise CollectionError("MASTER_OUTSIDE_BOUNDS")

    try:
        text = raw.decode("utf-8-sig")
        reader = csv.DictReader(io.StringIO(text, newline=""), strict=True)
        original_headers = reader.fieldnames or []
    except (UnicodeDecodeError, csv.Error):
        raise CollectionError("MASTER_CSV_INVALID") from None

    columns = _master_columns(exchange, _normalized_headers(original_headers))

    listings: list[MasterListing] = []
    try:
        for source_row, row in enumerate(reader, start=2):
            listing = _master_listing(row, source_row, exchange, columns)
            if listing is not None:
                listings.append(listing)
    except csv.Error:
        raise CollectionError("MASTER_CSV_INVALID") from None

    if not listings:
        raise CollectionError("MASTER_ROWS_MISSING")
    return listings


def select_tickers(
    listings: list[MasterListing], symbols: str | None
) -> tuple[list[str], list[str]]:
    by_ticker: dict[str, list[MasterListing]] = {}
    for listing in listings:
        if listing.yahoo_ticker:
            by_ticker.setdefault(listing.yahoo_ticker, []).append(listing)
    if symbols is None or not symbols.strip():
        return sorted(by_ticker), []

    requested = [item.strip().upper() for item in re.split(r"[,;\n]", symbols) if item.strip()]
    if not requested or len(requested) != len(set(requested)):
        raise CollectionError("SYMBOL_INPUT_INVALID")
    available = {
        listing.symbol.upper(): listing.yahoo_ticker for listing in listings if listing.yahoo_ticker
    }
    missing = sorted(set(requested) - set(available))
    if missing:
        raise CollectionError("SYMBOL_NOT_IN_MASTER")
    selected = sorted({available[symbol] for symbol in requested})
    return selected, requested


def parse_dates(start_text: str, end_text: str) -> tuple[date, date]:
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", start_text) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}", end_text
    ):
        raise CollectionError("DATE_FORMAT_INVALID")
    try:
        start = date.fromisoformat(start_text)
        end = date.fromisoformat(end_text)
    except ValueError:
        raise CollectionError("DATE_FORMAT_INVALID") from None
    if (end - start).days < 1 or (end - start).days > MAX_WINDOW_DAYS:
        raise CollectionError("DATE_WINDOW_OUTSIDE_BOUNDS")
    return start, end


def source_master_url(exchange: str, symbols: str | None = None) -> str:
    if exchange == "NSE":
        return NSE_MASTER_URL
    if exchange == "BSE":
        code = (symbols or "").strip()
        if re.fullmatch(r"[0-9]{1,12}", code):
            return BSE_MASTER_URL.replace("Scripcode=&", f"Scripcode={code}&") + "Active"
        return BSE_MASTER_URL
    raise CollectionError("MASTER_SOURCE_INVALID")


def _read_limited(response, limit: int) -> bytes:
    if response.headers.get("Content-Encoding") not in (None, "identity"):
        raise CollectionError("HTTP_CONTENT_ENCODING_UNEXPECTED")
    raw = response.read(limit + 1)
    if len(raw) > limit or not raw:
        raise CollectionError("HTTP_BODY_OUTSIDE_BOUNDS")
    declared = response.headers.get("Content-Length")
    if declared is not None and (
        re.fullmatch(r"[0-9]{1,12}", declared) is None or int(declared) != len(raw)
    ):
        raise CollectionError("HTTP_LENGTH_MISMATCH")
    return raw


def fetch_bounded(url: str, limit: int, opener=None) -> bytes:
    if opener is None:
        opener = urllib.request.build_opener(NoRedirect())
    request = urllib.request.Request(
        url,
        headers={
            "Accept": "text/csv,application/json,*/*",
            "Accept-Encoding": "identity",
            "User-Agent": "ArthikaMF/1.0 (bounded Yahoo EOD backup)",
        },
    )
    try:
        with opener.open(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
            if response.status != 200 or response.geturl() != url:
                raise CollectionError("HTTP_RESPONSE_UNEXPECTED")
            return _read_limited(response, limit)
    except urllib.error.HTTPError as error:
        raise CollectionError(f"HTTP_STATUS_{error.code}") from None
    except urllib.error.URLError:
        raise CollectionError("HTTP_TRANSPORT_ERROR") from None


def yahoo_chart_url(ticker: str, start: date, end: date) -> str:
    period1 = int(datetime.combine(start, day_time.min, MARKET_TZ).timestamp())
    period2 = int(datetime.combine(end, day_time.min, MARKET_TZ).timestamp())
    query = urllib.parse.urlencode(
        {
            "period1": period1,
            "period2": period2,
            "interval": "1d",
            "events": "div,splits",
        }
    )
    encoded_ticker = urllib.parse.quote(ticker, safe="")
    return f"{YAHOO_CHART_URL.format(ticker=encoded_ticker)}?{query}"


def _retry_after_seconds(headers) -> int | None:
    value = headers.get("Retry-After") if headers else None
    if value is None:
        return None
    if re.fullmatch(r"[0-9]{1,5}", value.strip()):
        return int(value.strip())
    try:
        from email.utils import parsedate_to_datetime

        retry_at = parsedate_to_datetime(value)
        if retry_at.tzinfo is None:
            return None
        return max(0, int((retry_at - datetime.now(retry_at.tzinfo)).total_seconds()))
    except (TypeError, ValueError, OverflowError):
        return None


def _fetch_yahoo_once(request, opener) -> bytes:
    try:
        with opener.open(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
            if response.status != 200 or response.geturl() != request.full_url:
                raise CollectionError("YAHOO_HTTP_RESPONSE_UNEXPECTED")
            return _read_limited(response, MAX_CHART_BYTES)
    except urllib.error.HTTPError as error:
        raise CollectionError(
            f"YAHOO_HTTP_{error.code}",
            retry_after=_retry_after_seconds(error.headers),
        ) from None
    except urllib.error.URLError:
        raise CollectionError("YAHOO_TRANSPORT_ERROR") from None


def _retryable_yahoo_error(code: str) -> bool:
    return code in {
        "YAHOO_HTTP_429",
        "YAHOO_HTTP_500",
        "YAHOO_HTTP_502",
        "YAHOO_HTTP_503",
        "YAHOO_HTTP_504",
        "YAHOO_TRANSPORT_ERROR",
    }


def fetch_yahoo_chart(
    ticker: str,
    start: date,
    end: date,
    *,
    opener=None,
    sleeper: Callable[[float], None] = time.sleep,
) -> bytes:
    if opener is None:
        opener = urllib.request.build_opener(NoRedirect())
    url = yahoo_chart_url(ticker, start, end)
    request = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "Accept-Encoding": "identity",
            "User-Agent": "ArthikaMF/1.0 (bounded Yahoo EOD backup)",
        },
    )
    for attempt in range(MAX_RETRIES + 1):
        try:
            return _fetch_yahoo_once(request, opener)
        except CollectionError as error:
            if not _retryable_yahoo_error(error.code) or attempt >= MAX_RETRIES:
                raise
            wait = error.retry_after
            if wait is None:
                multiplier = 5 if error.code == "YAHOO_TRANSPORT_ERROR" else 10
                wait = min(multiplier * (2**attempt), MAX_RETRY_WAIT_SECONDS)
            if wait > MAX_RETRY_WAIT_SECONDS:
                raise CollectionError("YAHOO_RETRY_AFTER_TOO_LONG") from None
            sleeper(wait)
    raise CollectionError("YAHOO_RETRY_EXHAUSTED")


def _finite_number(value):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CollectionError("YAHOO_FIELD_INVALID")
    try:
        finite = math.isfinite(value)
    except OverflowError:
        finite = False
    if not finite:
        raise CollectionError("YAHOO_FIELD_INVALID")
    return value


def _event_date(value: str) -> date:
    try:
        timestamp = int(value)
        return datetime.fromtimestamp(timestamp, MARKET_TZ).date()
    except (TypeError, ValueError, OverflowError, OSError):
        raise CollectionError("YAHOO_EVENT_DATE_INVALID") from None


def _chart_result(raw: bytes, ticker: str) -> tuple[dict, str]:
    try:
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise CollectionError("YAHOO_JSON_INVALID") from None
    chart = payload.get("chart") if isinstance(payload, dict) else None
    if not isinstance(chart, dict) or chart.get("error") is not None:
        raise CollectionError("YAHOO_CHART_ERROR")
    results = chart.get("result")
    if not isinstance(results, list) or len(results) != 1 or not isinstance(results[0], dict):
        raise CollectionError("YAHOO_RESULT_SHAPE_INVALID")
    result = results[0]
    meta = result.get("meta") or {}
    if not isinstance(meta, dict):
        raise CollectionError("YAHOO_META_SHAPE_INVALID")
    if meta.get("currency") != "INR":
        raise CollectionError("YAHOO_CURRENCY_UNEXPECTED")
    symbol = meta.get("symbol")
    if (symbol is not None and symbol != ticker) or (
        ticker.endswith(".BO") and (symbol != ticker or meta.get("exchangeName") != "BSE")
    ):
        raise CollectionError("YAHOO_LISTING_MISMATCH")
    return result, meta["currency"]


def _chart_arrays(result: dict) -> tuple[list, dict[str, list], list | None]:
    timestamps = result.get("timestamp")
    indicators = result.get("indicators")
    if not isinstance(timestamps, list) or not timestamps or not isinstance(indicators, dict):
        raise CollectionError("YAHOO_OBSERVATIONS_MISSING")
    quotes = indicators.get("quote")
    if not isinstance(quotes, list) or len(quotes) != 1 or not isinstance(quotes[0], dict):
        raise CollectionError("YAHOO_QUOTE_SHAPE_INVALID")
    quote = quotes[0]
    adjusted = indicators.get("adjclose")
    adjusted_values = None
    if isinstance(adjusted, list) and len(adjusted) == 1 and isinstance(adjusted[0], dict):
        adjusted_values = adjusted[0].get("adjclose")

    required_arrays = ("open", "high", "low", "close", "volume")
    arrays: dict[str, list] = {}
    for field_name in required_arrays:
        values = quote.get(field_name)
        if not isinstance(values, list) or len(values) != len(timestamps):
            raise CollectionError("YAHOO_QUOTE_ARRAY_INVALID")
        arrays[field_name] = values
    if adjusted_values is not None and (
        not isinstance(adjusted_values, list) or len(adjusted_values) != len(timestamps)
    ):
        raise CollectionError("YAHOO_ADJ_CLOSE_ARRAY_INVALID")
    return timestamps, arrays, adjusted_values


def _chart_actions(result: dict) -> tuple[dict[date, object], dict[date, tuple[object, object]]]:
    events = result.get("events") or {}
    if not isinstance(events, dict):
        raise CollectionError("YAHOO_EVENTS_SHAPE_INVALID")
    dividends: dict[date, object] = {}
    dividend_events = events.get("dividends") or {}
    split_events = events.get("splits") or {}
    if not isinstance(dividend_events, dict) or not isinstance(split_events, dict):
        raise CollectionError("YAHOO_EVENTS_SHAPE_INVALID")
    for event_time, event in dividend_events.items():
        if not isinstance(event, dict):
            raise CollectionError("YAHOO_DIVIDEND_EVENT_INVALID")
        dividends[_event_date(event_time)] = _finite_number(event.get("amount"))
    splits: dict[date, tuple[object, object]] = {}
    for event_time, event in split_events.items():
        if not isinstance(event, dict):
            raise CollectionError("YAHOO_SPLIT_EVENT_INVALID")
        day = _event_date(event_time)
        numerator = _finite_number(event.get("numerator"))
        denominator = _finite_number(event.get("denominator"))
        if numerator is None or denominator in (None, 0):
            raise CollectionError("YAHOO_SPLIT_EVENT_INVALID")
        splits[day] = (numerator, denominator)
    return dividends, splits


def _chart_rows(
    ticker: str,
    start: date,
    end: date,
    response_sha256: str,
    currency: str,
    timestamps: list,
    arrays: dict[str, list],
    adjusted_values: list | None,
    dividends: dict[date, object],
    splits: dict[date, tuple[object, object]],
) -> tuple[list[dict[str, object]], int]:
    rows: list[dict[str, object]] = []
    missing_adjusted = 0
    seen_dates: set[date] = set()
    prior_date: date | None = None
    for index, timestamp in enumerate(timestamps):
        if isinstance(timestamp, bool) or not isinstance(timestamp, int):
            raise CollectionError("YAHOO_TIMESTAMP_INVALID")
        observed = datetime.fromtimestamp(timestamp, MARKET_TZ).date()
        if observed < start or observed >= end:
            raise CollectionError("YAHOO_DATE_OUTSIDE_WINDOW")
        if observed in seen_dates or (prior_date is not None and observed < prior_date):
            raise CollectionError("YAHOO_TIMESTAMP_ORDER_INVALID")
        seen_dates.add(observed)
        prior_date = observed
        adjusted_close = (
            _finite_number(adjusted_values[index]) if adjusted_values is not None else None
        )
        if adjusted_close is None:
            missing_adjusted += 1
        split = splits.get(observed, (None, None))
        row = {
            "exchange": "NSE" if ticker.endswith(".NS") else "BSE",
            "ticker": ticker,
            "provider": "yahoo",
            "price_basis": "provider_reported",
            "date": observed.isoformat(),
            "open": _finite_number(arrays["open"][index]),
            "high": _finite_number(arrays["high"][index]),
            "low": _finite_number(arrays["low"][index]),
            "close": _finite_number(arrays["close"][index]),
            "adj_close": adjusted_close,
            "currency": currency,
            "volume": _finite_number(arrays["volume"][index]),
            "dividend_amount": dividends.get(observed),
            "split_numerator": split[0],
            "split_denominator": split[1],
            "response_sha256": response_sha256,
        }
        rows.append(row)
    return rows, missing_adjusted


def parse_chart_response(
    raw: bytes, ticker: str, start: date, end: date, response_sha256: str
) -> tuple[list[dict[str, object]], int]:
    result, currency = _chart_result(raw, ticker)
    timestamps, arrays, adjusted_values = _chart_arrays(result)
    dividends, splits = _chart_actions(result)
    return _chart_rows(
        ticker,
        start,
        end,
        response_sha256,
        currency,
        timestamps,
        arrays,
        adjusted_values,
        dividends,
        splits,
    )


def write_master_csv(path: Path, listings: list[MasterListing]) -> None:
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=UNIVERSE_FIELDS)
        writer.writeheader()
        for listing in listings:
            writer.writerow(
                {
                    "exchange": listing.exchange,
                    "source_row": listing.source_row,
                    "symbol": listing.symbol,
                    "company_name": listing.company_name,
                    "series": listing.series,
                    "isin": listing.isin,
                    "listing_date": listing.listing_date,
                    "yahoo_ticker": listing.yahoo_ticker,
                    "mapping_status": listing.mapping_status,
                    "mapping_reason": listing.mapping_reason,
                    "source_fields_json": json.dumps(
                        listing.source_fields, sort_keys=True, ensure_ascii=False
                    ),
                }
            )


def _write_csv_row(writer, row: dict[str, object]) -> None:
    writer.writerow({key: "" if value is None else value for key, value in row.items()})


def _artifact_digests(output: Path) -> dict[str, dict[str, object]]:
    artifacts: dict[str, dict[str, object]] = {}
    for path in sorted(output.iterdir()):
        if not path.is_file() or path.name in {"receipt.json", "SHA256SUMS"}:
            continue
        artifacts[path.name] = {
            "bytes": path.stat().st_size,
            "sha256": _sha256_file(path),
        }
    return artifacts


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_checksums(output: Path) -> None:
    paths = sorted(
        path for path in output.iterdir() if path.is_file() and path.name != "SHA256SUMS"
    )
    lines = []
    for path in paths:
        lines.append(f"{_sha256_file(path)}  {path.name}")
    (output / "SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _outcome_row(
    ticker: str,
    matches: list[MasterListing],
    state: str,
    observations: int = 0,
    missing_adjusted: int = 0,
    response_hash: str = "",
    error_code: str = "",
) -> dict[str, object]:
    return {
        "ticker": ticker,
        "symbols": "|".join(sorted({item.symbol for item in matches if item.symbol})),
        "listing_matches": len(matches),
        "state": state,
        "observation_rows": observations,
        "missing_adj_close_rows": missing_adjusted,
        "response_sha256": response_hash,
        "error_code": error_code,
    }


def _record_failure(stats: RunStats, ticker: str, error: CollectionError) -> None:
    stats.failed += 1
    if len(stats.error_samples) < MAX_ERROR_SAMPLES:
        stats.error_samples.append({"ticker": ticker, "code": error.code})
    if error.code in {
        "YAHOO_HTTP_403",
        "YAHOO_HTTP_429",
        "YAHOO_RETRY_AFTER_TOO_LONG",
        "YAHOO_TOTAL_RESPONSE_BUDGET_EXCEEDED",
    }:
        stats.stopped_code = error.code
    elif error.code.startswith("YAHOO_HTTP_5") or error.code in {
        "YAHOO_TRANSPORT_ERROR",
        "YAHOO_HTTP_RESPONSE_UNEXPECTED",
    }:
        stats.consecutive_blocks += 1
        if stats.consecutive_blocks >= MAX_CONSECUTIVE_BLOCKS:
            stats.stopped_code = "TRANSIENT_FAILURE_THRESHOLD"
    else:
        stats.consecutive_blocks = 0


def _collect_ticker(
    ticker: str,
    matches: list[MasterListing],
    start: date,
    end: date,
    chart_fetcher: Callable[[str, date, date], bytes],
    quote_writer,
    raw_stream,
    stats: RunStats,
) -> dict[str, object]:
    stats.fetched += 1
    response_hash = ""
    try:
        raw_response = chart_fetcher(ticker, start, end)
        if not 0 < len(raw_response) <= MAX_CHART_BYTES:
            raise CollectionError("YAHOO_RESPONSE_OUTSIDE_BOUNDS")
        stats.total_response_bytes += len(raw_response)
        if stats.total_response_bytes > MAX_RESPONSE_BYTES_TOTAL:
            raise CollectionError("YAHOO_TOTAL_RESPONSE_BUDGET_EXCEEDED")
        response_hash = hashlib.sha256(raw_response).hexdigest()
        raw_record = (
            json.dumps(
                {
                    "ticker": ticker,
                    "sha256": response_hash,
                    "response_base64": base64.b64encode(raw_response).decode("ascii"),
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
            + b"\n"
        )
        raw_stream.write(raw_record)
        rows, missing_adjusted = parse_chart_response(
            raw_response, ticker, start, end, response_hash
        )
        for row in rows:
            _write_csv_row(quote_writer, row)
        stats.missing_adjusted_total += missing_adjusted
        if missing_adjusted:
            stats.partial += 1
            state = "partial"
            error_code = "ADJ_CLOSE_MISSING"
        else:
            stats.successful += 1
            state = "success"
            error_code = ""
        stats.consecutive_blocks = 0
        return _outcome_row(
            ticker, matches, state, len(rows), missing_adjusted, response_hash, error_code
        )
    except CollectionError as error:
        _record_failure(stats, ticker, error)
        return _outcome_row(
            ticker,
            matches,
            "failed",
            response_hash=response_hash,
            error_code=error.code,
        )


def _append_unmapped(
    listings: list[MasterListing],
    outcome_writer,
    stats: RunStats,
) -> int:
    unmapped = [listing for listing in listings if not listing.yahoo_ticker]
    for listing in unmapped:
        result = _outcome_row(
            "",
            [listing],
            "unmapped",
            error_code=listing.mapping_reason,
        )
        stats.outcomes.append(result)
        _write_csv_row(outcome_writer, result)
        if len(stats.error_samples) < MAX_ERROR_SAMPLES:
            stats.error_samples.append({"ticker": listing.symbol, "code": listing.mapping_reason})
    return len(unmapped)


def _run_tickers(
    tickers: list[str],
    listing_groups: dict[str, list[MasterListing]],
    start: date,
    end: date,
    exchange: str,
    chart_fetcher: Callable[[str, date, date], bytes],
    sleeper: Callable[[float], None],
    quote_writer,
    outcome_writer,
    raw_stream,
) -> RunStats:
    stats = RunStats()
    for index, ticker in enumerate(tickers):
        matches = listing_groups[ticker]
        if stats.stopped_code:
            result = _outcome_row(
                ticker,
                matches,
                "not_attempted",
                error_code="CIRCUIT_BREAKER_" + stats.stopped_code,
            )
        else:
            result = _collect_ticker(
                ticker,
                matches,
                start,
                end,
                chart_fetcher,
                quote_writer,
                raw_stream,
                stats,
            )
        stats.outcomes.append(result)
        _write_csv_row(outcome_writer, result)
        if stats.fetched and stats.fetched % 100 == 0:
            print(
                f"PROGRESS exchange={exchange} attempted={stats.fetched} "
                f"success={stats.successful} partial={stats.partial} failed={stats.failed}"
            )
        if index + 1 < len(tickers) and not stats.stopped_code:
            sleeper(PACE_SECONDS)
    return stats


def collect(
    *,
    exchange: str,
    raw_master: bytes,
    master_url: str,
    start: date,
    end: date,
    output: Path,
    symbols: str | None = None,
    master_delivery: str = "https",
    chart_fetcher: Callable[[str, date, date], bytes] = fetch_yahoo_chart,
    sleeper: Callable[[float], None] = time.sleep,
) -> dict[str, object]:
    listings = parse_master(raw_master, exchange)
    tickers, selected_symbols = select_tickers(listings, symbols)
    if len(tickers) > MAX_TICKERS:
        raise CollectionError("YAHOO_TICKER_COUNT_OUTSIDE_BOUNDS")
    if output.exists():
        raise CollectionError("OUTPUT_ALREADY_EXISTS")
    output.mkdir(parents=True)

    (output / f"{exchange}_EQUITY_MASTER.csv").write_bytes(raw_master)
    write_master_csv(output / "universe.csv", listings)
    listing_groups: dict[str, list[MasterListing]] = {}
    for listing in listings:
        if listing.yahoo_ticker:
            listing_groups.setdefault(listing.yahoo_ticker, []).append(listing)

    with (
        (output / "yahoo_eod.csv").open("w", newline="", encoding="utf-8") as quote_stream,
        (output / "ticker_outcomes.csv").open("w", newline="", encoding="utf-8") as outcome_stream,
        gzip.GzipFile(
            filename=str(output / "yahoo_chart_raw.jsonl.gz"), mode="wb", mtime=0
        ) as raw_stream,
    ):
        quote_writer = csv.DictWriter(quote_stream, fieldnames=PRICE_FIELDS)
        quote_writer.writeheader()
        outcome_writer = csv.DictWriter(outcome_stream, fieldnames=OUTCOME_FIELDS)
        outcome_writer.writeheader()
        stats = _run_tickers(
            tickers,
            listing_groups,
            start,
            end,
            exchange,
            chart_fetcher,
            sleeper,
            quote_writer,
            outcome_writer,
            raw_stream,
        )
        unmapped_count = _append_unmapped(listings, outcome_writer, stats)

    not_attempted_count = sum(1 for result in stats.outcomes if result["state"] == "not_attempted")
    run_outcome = (
        "success"
        if stats.failed == 0
        and stats.partial == 0
        and not_attempted_count == 0
        and unmapped_count == 0
        else "partial"
    )
    receipt = {
        "schema_version": 1,
        "provider": "yahoo",
        "provider_label": "Yahoo Finance",
        "yahoo_chart_endpoint": YAHOO_CHART_URL,
        "price_basis": "provider_reported",
        "price_fields": [
            "open",
            "high",
            "low",
            "close",
            "adj_close",
            "volume",
            "dividend_amount",
            "split_numerator",
            "split_denominator",
        ],
        "exchange": exchange,
        "master_source_url": master_url,
        "master_delivery": master_delivery,
        "master_snapshot_label": (
            "undated_filtered_export" if exchange == "BSE" else "source_date_unreported"
        ),
        "master_retrieved_at": (
            datetime.now(MARKET_TZ).isoformat() if master_delivery == "https" else None
        ),
        "master_bytes": len(raw_master),
        "master_sha256": hashlib.sha256(raw_master).hexdigest(),
        "requested_start": start.isoformat(),
        "requested_end_exclusive": end.isoformat(),
        "requested_symbols": selected_symbols,
        "universe_rows": len(listings),
        "mapped_listing_rows": sum(bool(row.yahoo_ticker) for row in listings),
        "unmapped_listing_rows": unmapped_count,
        "unique_yahoo_tickers": len(tickers),
        "attempted_tickers": stats.fetched,
        "successful_tickers": stats.successful,
        "partial_tickers": stats.partial,
        "failed_tickers": stats.failed,
        "not_attempted_tickers": not_attempted_count,
        "observation_rows": sum(int(row["observation_rows"]) for row in stats.outcomes),
        "missing_adj_close_rows": stats.missing_adjusted_total,
        "raw_yahoo_response_bytes": stats.total_response_bytes,
        "coverage": "unknown",
        "outcome": run_outcome,
        "circuit_breaker": stats.stopped_code,
        "error_samples": stats.error_samples,
        "created_at": datetime.now(MARKET_TZ).isoformat(),
        "artifacts": _artifact_digests(output),
    }
    (output / "receipt.json").write_text(
        json.dumps(receipt, sort_keys=True, indent=2) + "\n", encoding="utf-8"
    )
    _write_checksums(output)
    return receipt


def _synthetic_chart(ticker: str | None = None) -> bytes:
    start = int(datetime(2024, 10, 23, tzinfo=MARKET_TZ).timestamp())
    next_day = int(datetime(2024, 10, 24, tzinfo=MARKET_TZ).timestamp())
    next_day_2 = int(datetime(2024, 10, 25, tzinfo=MARKET_TZ).timestamp())
    next_day_3 = int(datetime(2024, 10, 28, tzinfo=MARKET_TZ).timestamp())
    return json.dumps(
        {
            "chart": {
                "result": [
                    {
                        "meta": {
                            "currency": "INR",
                            "symbol": ticker,
                            "exchangeName": "BSE" if ticker and ticker.endswith(".BO") else "NSI",
                        },
                        "timestamp": [start, next_day, next_day_2, next_day_3],
                        "indicators": {
                            "quote": [
                                {
                                    "open": [100, 101, 102, 51],
                                    "high": [102, 103, 104, 52],
                                    "low": [99, 100, 101, 50],
                                    "close": [101, 102, 103, 51],
                                    "volume": [10, 11, 12, 20],
                                }
                            ],
                            "adjclose": [{"adjclose": [100, 101, 102, 51]}],
                        },
                        "events": {
                            "dividends": {str(next_day_2): {"amount": 2.0, "date": next_day_2}},
                            "splits": {
                                str(next_day_3): {
                                    "numerator": 2,
                                    "denominator": 1,
                                    "date": next_day_3,
                                }
                            },
                        },
                    }
                ],
                "error": None,
            }
        },
        separators=(",", ":"),
    ).encode()


def create_synthetic_package(output: Path, exchange: str = "NSE") -> dict[str, object]:
    if exchange == "NSE":
        raw_master = (
            b"SYMBOL,NAME OF COMPANY,SERIES,ISIN NUMBER,DATE OF LISTING\n"
            b"FIXTURE,Fixture Industries Ltd,EQ,INE000A01000,01-Jan-2000\n"
        )
    elif exchange == "BSE":
        raw_master = (
            b"Security Code,Issuer Name,Security Id,Security Name,Status,Group,Face Value,"
            b"ISIN No,Instrument\n"
            b"500001,Fixture Industries Ltd,FIXTURE,Fixture Industries Ltd,Active,A ,10.00,"
            b"INE000A01000,Equity,,,,,\n"
        )
    else:
        raise CollectionError("EXCHANGE_UNSUPPORTED")
    master_url = source_master_url(exchange)
    return collect(
        exchange=exchange,
        raw_master=raw_master,
        master_url=master_url,
        start=date(2024, 10, 23),
        end=date(2024, 10, 29),
        output=output,
        chart_fetcher=lambda ticker, _start, _end: _synthetic_chart(ticker),
        sleeper=lambda _seconds: None,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--exchange", choices=("NSE", "BSE"), required=False)
    parser.add_argument("--start-date")
    parser.add_argument("--end-date", help="Exclusive end date")
    parser.add_argument("--symbols", help="Comma-separated exact master symbols/codes")
    bse_input = parser.add_mutually_exclusive_group()
    bse_input.add_argument(
        "--bse-master-file", type=Path, help="Local official BSE CSV export for one active scrip"
    )
    bse_input.add_argument("--bse-runner-export", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--synthetic", action="store_true")
    args = parser.parse_args()

    try:
        if args.synthetic:
            if args.exchange is None:
                raise CollectionError("EXCHANGE_REQUIRED")
            receipt = create_synthetic_package(args.output, args.exchange)
        else:
            if args.exchange is None or not args.start_date or not args.end_date:
                raise CollectionError("REQUIRED_INPUT_MISSING")
            start, end = parse_dates(args.start_date, args.end_date)
            master_url = source_master_url(args.exchange, args.symbols)
            delivery = "https"
            if args.bse_runner_export:
                raw_master = read_bse_runner_export(args.exchange, args.symbols)
                delivery = "reviewed_browser_export"
            elif args.bse_master_file is not None:
                raw_master = read_bse_master_export(
                    args.exchange, args.symbols, args.bse_master_file
                )
                delivery = "local_browser_export"
            else:
                raw_master = fetch_bounded(master_url, MAX_MASTER_BYTES)
            receipt = collect(
                exchange=args.exchange,
                raw_master=raw_master,
                master_url=master_url,
                start=start,
                end=end,
                output=args.output,
                symbols=args.symbols,
                master_delivery=delivery,
            )
        print(json.dumps(receipt, sort_keys=True))
        if receipt["outcome"] != "success":
            raise SystemExit(3)
    except CollectionError as error:
        raise SystemExit(error.code) from None


def read_bse_master_export(exchange: str, symbols: str | None, path: Path) -> bytes:
    try:
        with path.open("rb") as file:
            raw = file.read(MAX_MASTER_BYTES + 1)
    except OSError:
        raise CollectionError("BSE_EXPORT_UNREADABLE") from None
    validate_bse_export(exchange, symbols, raw)
    return raw


def read_bse_runner_export(exchange: str, symbols: str | None) -> bytes:
    encoded = os.environ.get("BSE_EXPORT_BASE64", "")
    digest = os.environ.get("BSE_EXPORT_SHA256", "")
    if not 0 < len(encoded) <= 8192 or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise CollectionError("BSE_EXPORT_INPUT_INVALID")
    try:
        raw = base64.b64decode(encoded, validate=True)
    except ValueError:
        raise CollectionError("BSE_EXPORT_INPUT_INVALID") from None
    if hashlib.sha256(raw).hexdigest() != digest:
        raise CollectionError("BSE_EXPORT_HASH_MISMATCH")
    validate_bse_export(exchange, symbols, raw)
    return raw


def validate_bse_export(exchange: str, symbols: str | None, raw: bytes) -> None:
    code = (symbols or "").strip()
    if exchange != "BSE" or not re.fullmatch(r"[0-9]{1,12}", code):
        raise CollectionError("BSE_EXPORT_SINGLE_CODE_REQUIRED")
    listings = parse_master(raw, exchange)
    if len(listings) != 1 or listings[0].symbol != code:
        raise CollectionError("BSE_EXPORT_CODE_MISMATCH")
    fields = {normalized_header(key): value for key, value in listings[0].source_fields.items()}
    if fields.get("status") != "Active" or fields.get("instrument") != "Equity":
        raise CollectionError("BSE_EXPORT_SCOPE_MISMATCH")


if __name__ == "__main__":
    main()
