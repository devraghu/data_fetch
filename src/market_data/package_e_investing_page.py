"""Offline Investing.com India 10Y HTML page projection (Package E, ING1.33).

This module owns one source-native format: the sanitized page projection
derived from the Investing.com India 10-Year historical-data HTML page. The
caller supplies retained page bytes; this module validates the page identity,
reads exactly one ``__NEXT_DATA__`` state document, and emits a canonical,
token-free JSON projection containing only the six approved row fields and
the original page digest. The original HTML is never retained: it may carry
session tokens, counters or unrelated embedded state.

The projection is deliberately a derived evidence member, not the provider
response. Rows in the projection are ordered ascending by day. The reader
then filters the projection to the requested inclusive date window, builds
daily benchmark-yield observations under the existing Package E contracts,
and runs the shared ``rates_10y`` financial validator (including OHLC
ordering) before returning them. A baseline candidate retains the canonical
projection as its private raw member and binds normalized rows to the
projection digest; the projection itself records the original page digest.

Accepted page identity is exact: one canonical link whose ``href`` is
``CANONICAL_HREF`` and one ``<script id="__NEXT_DATA__"
type="application/json">`` element whose state path is the historical-data
table used by the retained page form. There is no alternate route, URL,
state path or provider fallback. Timestamps must be day-aligned ISO UTC
strings (``YYYY-MM-DDT00:00:00Z``). OHLC values must be wire-decimal
strings; the percentage change may be a signed wire-decimal string or a
JSON number. Rows may arrive in any order, are normalized ascending, and
duplicate days are rejected. Rows outside the requested window are not
packaged; an empty selection is an error. No network I/O, persistence,
scheduling, correction handling or publication happens here.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
from typing import Any

from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.contracts_v1 import Document, strict_json

CANONICAL_HREF = "https://www.investing.com/rates-bonds/india-10-year-bond-yield-historical-data"
PAGE_BYTES_LIMIT = 32 * 1024**2
MAX_PAGE_ROWS = 100_000
PROJECTION_SCHEMA = "investing_in10y_page_projection_v1"
TASK = TaskKey("rates_10y", "investing", "local_direct")
RAW_MEMBER = "raw/in10y_page_projection.json"
SOURCE_REF = "investing_in10y_historical_page"
MAPPING_VERSION = "investing_in10y_page_rows_v1"
ROW_FIELDS = (
    "rowDateTimestamp",
    "last_openRaw",
    "last_maxRaw",
    "last_minRaw",
    "last_closeRaw",
    "change_precentRaw",
)
# Upstream spelling ("precent") is part of the page contract and is not
# corrected here; the projection keeps the provider's field names.
_OHLC_FIELDS = {
    "last_openRaw": "OPEN",
    "last_maxRaw": "HIGH",
    "last_minRaw": "LOW",
    "last_closeRaw": "CLOSE",
}
_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T00:00:00Z")
_WIRE_DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]{0,37})(?:\.[0-9]{1,38})?")
_DIGEST = re.compile(r"[0-9a-f]{64}")


class InvestingPageError(ValueError):
    """Stable ``CODE`` messages; never echoes upstream input."""


def _utc(instant: datetime) -> str:
    return instant.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _require_bytes(raw: bytes, code: str) -> None:
    if type(raw) is not bytes or not 0 < len(raw) <= PAGE_BYTES_LIMIT:
        raise InvestingPageError(code)


def _canonical_href(soup: Any) -> None:
    links = soup.find_all("link", rel="canonical")
    if len(links) != 1:
        raise InvestingPageError("INVESTING_PAGE_IDENTITY")
    link = links[0]
    if link.get("href") != CANONICAL_HREF or link.get("rel") != ["canonical"]:
        raise InvestingPageError("INVESTING_PAGE_IDENTITY")


def _state_rows(soup: Any) -> list[Any]:
    scripts = soup.find_all("script", id="__NEXT_DATA__")
    if len(scripts) != 1:
        raise InvestingPageError("INVESTING_PAGE_STATE")
    script = scripts[0]
    if script.get("type") != "application/json":
        raise InvestingPageError("INVESTING_PAGE_STATE")
    text = script.string
    if not isinstance(text, str) or not text.strip():
        raise InvestingPageError("INVESTING_PAGE_STATE")
    try:
        payload = strict_json(text, parse_float=Decimal)
        data = payload["props"]["pageProps"]["state"]["historicalDataStore"]["historicalData"][
            "data"
        ]
    except (ValueError, TypeError, KeyError):
        raise InvestingPageError("INVESTING_PAGE_STATE") from None
    if type(payload) is not dict or type(data) is not list or not data:
        raise InvestingPageError("INVESTING_PAGE_STATE")
    if len(data) > MAX_PAGE_ROWS:
        raise InvestingPageError("INVESTING_PAGE_STATE")
    return data


def _wire_ohlc(value: object, code: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or _WIRE_DECIMAL.fullmatch(value) is None:
        raise InvestingPageError(f"INVESTING_PAGE_{code}")
    return value


def _wire_change(value: object) -> str | None:
    """Keep a signed change at its wire scale; numbers must be exact JSON numbers."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise InvestingPageError("INVESTING_PAGE_CHANGE")
    if isinstance(value, str):
        if _WIRE_DECIMAL.fullmatch(value) is None:
            raise InvestingPageError("INVESTING_PAGE_CHANGE")
        return value
    if type(value) is not int and type(value) is not Decimal:
        raise InvestingPageError("INVESTING_PAGE_CHANGE")
    number = Decimal(value)
    if not number.is_finite() or abs(number) >= Decimal("1e38"):
        raise InvestingPageError("INVESTING_PAGE_CHANGE")
    exponent = number.as_tuple().exponent
    if not isinstance(exponent, int) or exponent < -38:
        raise InvestingPageError("INVESTING_PAGE_CHANGE")
    text = format(number, "f")
    if _WIRE_DECIMAL.fullmatch(text) is None:
        raise InvestingPageError("INVESTING_PAGE_CHANGE")
    return text


def _validated_row(item: object, *, exact: bool) -> dict[str, str | None]:
    if type(item) is not dict or any(field not in item for field in ROW_FIELDS):
        raise InvestingPageError("INVESTING_PAGE_ROW")
    if exact and set(item) != set(ROW_FIELDS):
        raise InvestingPageError("INVESTING_PAGE_ROW")
    stamp = item["rowDateTimestamp"]
    if not isinstance(stamp, str) or _TIMESTAMP.fullmatch(stamp) is None:
        raise InvestingPageError("INVESTING_PAGE_TIMESTAMP")
    try:
        date.fromisoformat(stamp[:10])
    except ValueError:
        raise InvestingPageError("INVESTING_PAGE_TIMESTAMP") from None
    row: dict[str, str | None] = {"rowDateTimestamp": stamp}
    for field, code in _OHLC_FIELDS.items():
        row[field] = _wire_ohlc(item[field], code)
    if row["last_closeRaw"] is None:
        raise InvestingPageError("INVESTING_PAGE_CLOSE")
    row["change_precentRaw"] = _wire_change(item["change_precentRaw"])
    return row


def _finalize_rows(rows: list[dict[str, str | None]]) -> list[dict[str, str | None]]:
    stamps = [row["rowDateTimestamp"] for row in rows]
    if len(stamps) != len(set(stamps)):
        raise InvestingPageError("INVESTING_PAGE_DUPLICATE")
    return sorted(rows, key=lambda row: str(row["rowDateTimestamp"]))


def sanitize_investing_page(raw: bytes) -> bytes:
    """Validate one retained page and return the canonical token-free projection.

    The result is UTF-8/ASCII canonical JSON with exactly three top-level
    fields: ``schema``, ``original_sha256`` and ``rows``. Each row carries
    only the six approved provider fields. Page tokens, session values,
    unrelated ``pageProps`` and extra row keys never enter the projection.
    Rows are sorted ascending by timestamp; duplicate days fail closed.
    """
    _require_bytes(raw, "INVESTING_PAGE_INPUT")
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(raw, "lxml")
    _canonical_href(soup)
    rows = _finalize_rows([_validated_row(item, exact=False) for item in _state_rows(soup)])
    projection = {
        "schema": PROJECTION_SCHEMA,
        "original_sha256": sha256(raw).hexdigest(),
        "rows": rows,
    }
    return json.dumps(projection, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode(
        "ascii"
    )


def _projection_rows(projection: bytes) -> tuple[str, list[dict[str, str | None]]]:
    _require_bytes(projection, "INVESTING_PAGE_PROJECTION")
    try:
        payload = strict_json(projection, parse_float=Decimal)
    except (ValueError, TypeError):
        raise InvestingPageError("INVESTING_PAGE_PROJECTION") from None
    if (
        type(payload) is not dict
        or set(payload) != {"schema", "original_sha256", "rows"}
        or payload["schema"] != PROJECTION_SCHEMA
        or not isinstance(payload["original_sha256"], str)
        or _DIGEST.fullmatch(payload["original_sha256"]) is None
        or type(payload["rows"]) is not list
        or not payload["rows"]
        or len(payload["rows"]) > MAX_PAGE_ROWS
    ):
        raise InvestingPageError("INVESTING_PAGE_PROJECTION")
    rows = _finalize_rows([_validated_row(item, exact=True) for item in payload["rows"]])
    return payload["original_sha256"], rows


def _selected_rows(
    rows: list[dict[str, str | None]], start: date, end: date
) -> list[dict[str, str | None]]:
    if type(start) is not date or type(end) is not date or start > end:
        raise InvestingPageError("INVESTING_PAGE_RANGE")
    selected = [
        row for row in rows if start <= date.fromisoformat(str(row["rowDateTimestamp"])[:10]) <= end
    ]
    if not selected:
        raise InvestingPageError("INVESTING_PAGE_EMPTY")
    return selected


@dataclass(frozen=True, slots=True)
class InvestingPageSeries:
    """Selected daily rows plus the original and projection digests."""

    rows: tuple[Document, ...]
    original_sha256: str
    projection_sha256: str


def _documents(
    rows: list[dict[str, str | None]], *, fetched: str | None, evidence: str
) -> list[Document]:
    from market_data.package_e import PACKAGE_E_FINANCIAL_VALIDATORS

    validate = PACKAGE_E_FINANCIAL_VALIDATORS[TASK.dataset_id]
    documents: list[Document] = []
    for row in rows:
        day = str(row["rowDateTimestamp"])[:10]
        change = row["change_precentRaw"]
        document: Document = dict(
            schema_version=1,
            **TASK.fields(),
            subject=dict(
                kind="series",
                namespace="investing",
                key="india_10y_government_bond_yield",
            ),
            provider_key="historical_page:24014",
            observation_key="daily_yield",
            observed=dict(start=day, end=day),
            frequency="day",
            unit="percent",
            basis="yield",
            session_timezone=None,
            published_at=None,
            fetched_at=fetched,
            observed_at=None,
            evidence=evidence,
            revision=0,
            revision_status="unknown",
            data_class="observed",
            quality="warning",
            values=dict(
                tenor="10y",
                convention="benchmark_government_bond_yield",
                close=row["last_closeRaw"],
                open=row["last_openRaw"],
                high=row["last_maxRaw"],
                low=row["last_minRaw"],
                change=change,
                change_unit="percent" if change is not None else None,
            ),
        )
        validate(document, TASK.provider_id)
        documents.append(document)
    return documents


def _fetched(fetched_at: datetime | None) -> str | None:
    if fetched_at is None:
        return None
    if not isinstance(fetched_at, datetime) or fetched_at.utcoffset() is None:
        raise InvestingPageError("INVESTING_PAGE_FETCH_TIME")
    return _utc(fetched_at)


def parse_investing_page_projection(
    projection: bytes,
    *,
    start: date,
    end: date,
    fetched_at: datetime | None = None,
) -> InvestingPageSeries:
    """Parse an already-sanitized projection into selected daily observations.

    The projection's exact canonical shape is revalidated, including the six
    approved row keys and the original digest. Rows outside the inclusive
    requested window are filtered out; an empty selection, duplicate days or
    malformed rows fail closed. Rows bind to the projection digest and the
    projection records the original page digest.
    """
    original_sha256, rows = _projection_rows(projection)
    fetched = _fetched(fetched_at)
    selected = _selected_rows(rows, start, end)
    projection_sha256 = sha256(projection).hexdigest()
    return InvestingPageSeries(
        tuple(_documents(selected, fetched=fetched, evidence=projection_sha256)),
        original_sha256,
        projection_sha256,
    )


def read_investing_page_series(
    raw: bytes,
    *,
    start: date,
    end: date,
    fetched_at: datetime | None = None,
) -> InvestingPageSeries:
    """Sanitize one retained HTML page and return selected daily observations."""
    projection = sanitize_investing_page(raw)
    series = parse_investing_page_projection(
        projection, start=start, end=end, fetched_at=fetched_at
    )
    if series.original_sha256 != sha256(raw).hexdigest():
        raise InvestingPageError("INVESTING_PAGE_PROJECTION")
    return series


def build_investing_page_candidate(
    raw: bytes,
    *,
    requested: DateRange,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    fetched_at: datetime | None = None,
) -> CandidatePackage:
    """Build one private baseline candidate from a retained HTML page.

    The canonical projection, not the original page, is retained as the
    private raw member; it carries the original page digest and only the six
    approved fields, so page tokens never survive. Normalized rows bind to
    the projection member digest. The package is partial with unknown
    universe and no accepted watermark; only baseline creation is supported
    here.
    """

    if type(requested) is not DateRange:
        raise InvestingPageError("INVESTING_PAGE_REQUEST")
    projection = sanitize_investing_page(raw)
    series = parse_investing_page_projection(
        projection,
        start=requested.start,
        end=requested.end,
        fetched_at=fetched_at,
    )
    if series.original_sha256 != sha256(raw).hexdigest():
        raise InvestingPageError("INVESTING_PAGE_PROJECTION")
    return build_investing_page_projection_candidate(
        projection,
        requested=requested,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        fetched_at=fetched_at,
    )


def build_investing_page_projection_candidate(
    projection: bytes,
    *,
    requested: DateRange,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    fetched_at: datetime | None = None,
) -> CandidatePackage:
    """Rebuild a candidate from the retained token-free projection."""
    from market_data.package_e import build_package_e_candidate

    series = parse_investing_page_projection(
        projection,
        start=requested.start,
        end=requested.end,
        fetched_at=fetched_at,
    )
    return build_package_e_candidate(
        task=TASK,
        rows=list(series.rows),
        raw_members={RAW_MEMBER: (projection, "application/json")},
        requested=requested,
        partition_id="india_10y_page_yield",
        scope="india_10y_benchmark_yield_percent_day",
        source_ref=SOURCE_REF,
        mapping_version=MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        kind="baseline",
    )
