"""Offline Package E macro collectors: India 10Y, RBI policy events, CPI.

This module owns the source-native parsers and private candidate builders for
three Package E datasets: ``rates_10y`` (ING1.33, the Investing.com India
10-Year historical JSON), ``policy_rates`` (ING1.35, the pinned fork's audited
compiled RBI event seed CSV) and ``cpi`` (ING1.36, the FRED ``fredgraph.csv``
two-column monthly series). Every entry point is offline and deterministic:
caller-retained bytes in, normalized rows plus one private ``local_direct``
candidate out, with the original evidence retained as a manifest member. No
network I/O, persistence, scheduling or publication happens here, and no
value is converted, filled or rounded on the way through.

Evidence the parsers are built from (read-only inspection; no data provider
was contacted and no dataset was downloaded for this module):

* The pinned public fork ``devraghu/indian-market-historical-data`` at commit
  ``6ce5d698011faeb65e2f0260d1f62bc9f801b1e8`` documents the upstream
  acquisition routes and exact row field names through its scripts (Git blob
  ids verified against the ING1.02 tree): ``scripts/build_macro.py``
  (``f8d36a7eec32f0c8688dcec872e96ad1ea19d195``) and
  ``scripts/update_macro.py`` (``5915005b35d15502c9988b9dbc5813c72737d220``)
  read Investing.com ``api/financialdata/historical/24014?start-date=...&
  end-date=...&time-frame=Daily`` rows through exactly ``rowDateTimestamp``,
  ``last_openRaw``, ``last_maxRaw``, ``last_minRaw``, ``last_closeRaw`` and
  ``change_precentRaw`` (the upstream field spelling, including the
  ``precent`` typo), pull CPI from
  ``fred.stlouisfed.org/graph/fredgraph.csv?id=INDCPIALLMINMEI``, and carry
  the hardcoded 91-event RBI policy table that the audited seed serializes.
* The ING1.02 pinned audit corroborates the emitted seed shapes and counts:
  ``rbi_policy_rates`` has 91 event rows (2000-06-05..2026-08-05, SDF null on
  79, MSF null on 39 — identical to the inspected script table),
  ``cpi_inflation`` has 819 monthly rows (1957-01..2025-03 with the first 12
  YoY values null because YoY is derived, not observed), and
  ``in10y_bond_yield`` has 6,901 daily OHLC rows (2000-01-03..2026-09-25).
* ING1.01 dispositions: the Investing.com route returned HTTP 403 to a
  bounded plain request, so no yield sample is verified; the fork's FRED
  ``INDIRLTLT01STM`` fallback is a different source and frequency and is
  deliberately NOT implemented here; RBI publication pages and the MoSPI
  e-Sankhyiki catalogue remain unqualified (HTML only, no machine-readable
  sample retained).

Fail-closed limitations, deliberately not worked around:

* No transport lane exists in this checkout for ``api.investing.com`` or
  ``fred.stlouisfed.org``; these parsers consume caller-retained bytes only.
  The Investing.com wire types have no retained response evidence: the
  parser accepts the documented ``YYYY-MM-DD[ HH:MM[:SS]]`` timestamp string
  and JSON numbers only, and rejects epoch integers or numeric strings. One
  retained authorized response is required to confirm the wire types before
  any live use.
* The ``fredgraph.csv`` header spelling is likewise not retained evidence;
  the parser binds fail-closed to a two-column response whose second header
  field equals the requested series id, so a mislabeled series cannot pass.
* CPI series identity (population, geography, base year, seasonal
  adjustment) is not present in series bytes. It must be supplied explicitly
  per series from provider metadata via :class:`CpiSeriesIdentity`; this
  module never defaults or invents a CPI base, and the official MoSPI
  All-India-Combined series stays a separate unimplemented series.
* The RBI policy seed is a manually compiled event history attributed to RBI
  publications by the pinned fork, not retained RBI bytes. Rows stay
  ``data_class="manual"`` with ``quality="warning"``, ``announced_on``
  stays null because the seed records no announcement dates, and promotion
  to official requires attributable RBI publications.
* Corrections (:func:`select_revision_rows`) re-deliver only the rows whose
  financial values actually changed; a revision may not introduce a new
  observation or drop a prior one, and an unchanged re-delivery is an error
  rather than a silent no-op package.

Official notice lane (added under the approved one-sample test download):

* :func:`read_rbi_policy_notice` parses one dated RBI press-release notice
  page retained at
  ``https://www.rbi.org.in/Scripts/BS_PressReleaseDisplay.aspx?prid=63744``
  (HTTP 200, ``text/html``, 150,324 bytes, SHA-256
  ``418596e6e97535b0ddbcbdd9827fa79a38e07090fcb8f99383e5a13c1d81c43a``,
  one GET, no redirects). The accepted form is exactly that retained page:
  one ``table.tablebg`` notice block with a ``Date : <Month> <D>, <YYYY>``
  row, a title row, a ``tr.tablecontent1`` body, and exactly one
  ``YYYY-YYYY/NNNN`` press-release number inside the body. The qualified
  decision sentences are the retained forms: an MPC vote
  ``increase ... policy repo rate ... to X per cent`` (the symmetric
  ``reduce`` verb is accepted as its mirror but awaits one retained sample;
  "unchanged at" forms are rejected until evidenced) and the coupled
  ``SDF ... stands adjusted at X per cent and the MSF rate and the Bank
  Rate at Y per cent`` corridor sentence. The retained notice states no
  effective date, so ``effective_on`` stays null rather than being assumed
  from the announcement date. Notices carry ``data_class="observed"`` from
  attributable official bytes, unlike the compiled seed's ``manual`` rows.
* :func:`build_rbi_policy_notice_candidate` packages one notice per
  candidate with the page bytes as raw evidence under
  ``raw/rbi_policy_notice.html`` (``text/html`` is an allowed private raw
  member media type for ``policy_rates``; the original page is retained,
  never normalized). Notice corrections keep their own mapping lineage
  (``rbi_policy_notice_rows_v1``) and therefore never silently correct
  compiled-seed rows: cross-source reconciliation belongs to the local
  importer.
"""

from __future__ import annotations

import csv
import io
import json
import re
from calendar import monthrange
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from typing import Any

from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.contracts_v1 import Document, strict_json

RAW_BYTES_LIMIT = 2 * 1024**2
FRED_CPI_RESPONSE_LIMIT = 64 * 1024
FRED_CPI_MAX_MONTHS = 900
FRED_CPI_HISTORY_START = date(1957, 1, 1)
# Compatibility snapshot for callers; collection validates its upper bound at run time.
FRED_CPI_HISTORY_END = datetime.now(UTC).date().replace(day=1) - timedelta(days=1)
WIRE_DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]{0,37})(?:\.[0-9]{1,38})?")
IN10Y_TASK = TaskKey("rates_10y", "investing", "local_direct")
IN10Y_RAW_MEMBER = "raw/in10y_historical.json"
IN10Y_SOURCE_REF = "investing_api_historical_24014"
IN10Y_MAPPING_VERSION = "investing_in10y_raw_columns_v1"
IN10Y_ARCHIVE_MAPPING_VERSION = "investing_in10y_archive_v2"
# Exact upstream row fields read by the pinned fork scripts; "precent" is the
# upstream spelling, not a typo introduced here.
IN10Y_ROW_FIELDS = (
    "rowDateTimestamp",
    "last_openRaw",
    "last_maxRaw",
    "last_minRaw",
    "last_closeRaw",
    "change_precentRaw",
)
POLICY_TASK = TaskKey("policy_rates", "rbi", "local_direct")
POLICY_RAW_MEMBER = "raw/rbi_policy_rates.csv"
POLICY_SOURCE_REF = "pinned_fork_rbi_policy_seed_csv"
POLICY_MAPPING_VERSION = "rbi_policy_seed_columns_v1"
POLICY_BASIS_FIELDS: dict[str, tuple[tuple[str, str], ...]] = {
    # normalized basis -> ((seed column, portable rate_type id), ...)
    "policy": (
        ("Repo", "repo"),
        ("Reverse_Repo", "reverse_repo"),
        ("SDF", "sdf"),
        ("MSF", "msf"),
        ("Bank_Rate", "bank_rate"),
    ),
    "reserve_ratio": (
        ("CRR", "crr"),
        ("SLR", "slr"),
    ),
}
POLICY_SEED_HEADER = (
    "Date",
    "Repo",
    "Reverse_Repo",
    "SDF",
    "MSF",
    "Bank_Rate",
    "CRR",
    "SLR",
    "Event",
)
CPI_TASK = TaskKey("cpi", "fred", "local_direct")
CPI_SOURCE_REF = "fred_fredgraph_csv"
CPI_MAPPING_VERSION = "fred_graph_csv_two_column_v1"
CPI_MISSING_MARKER = "."
MOSPI_CPI_TASK = TaskKey("cpi", "mospi", "local_direct")
MOSPI_CPI_SOURCE_REF = "mospi_cpi_api_2024_general"
MOSPI_CPI_RAW_MEMBER = "raw/mospi_cpi.json"
RBI_NOTICE_SOURCE_REF = "rbi_press_release_notice_html"
RBI_NOTICE_MAPPING_VERSION = "rbi_policy_notice_rows_v1"
RBI_NOTICE_RAW_MEMBER = "raw/rbi_policy_notice.html"
_IN10Y_TIMESTAMP = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2})(?:T00:00:00Z|[ T][0-9]{2}:[0-9]{2}(?::[0-9]{2})?)?"
)
# The retained notice evidences the abbreviated month form ("Oct 07, 2026");
# full-name or "Sept" spellings are rejected until a sample shows them.
_NOTICE_MONTHS = {
    "Jan": 1,
    "Feb": 2,
    "Mar": 3,
    "Apr": 4,
    "May": 5,
    "Jun": 6,
    "Jul": 7,
    "Aug": 8,
    "Sep": 9,
    "Oct": 10,
    "Nov": 11,
    "Dec": 12,
}
_NOTICE_DATE = re.compile(r"Date : ([A-Z][a-z]{2,8}) ([0-9]{1,2}), ([0-9]{4})")
_NOTICE_RELEASE = re.compile(r"([0-9]{4}-[0-9]{4}/[0-9]{3,5})")
_NOTICE_REPO = re.compile(
    r"(?:(?:increase|reduce)[^.]{0,120}?policy repo rate[^.]{0,80}?to"
    r"|keep (?:the )?policy repo rate unchanged at)"
    r" ([0-9]{1,2}(?:\.[0-9]{1,4})?) per cent"
)
# The retained coupled corridor sentence gives SDF its own level and one
# shared level for the MSF rate and the Bank Rate.
_NOTICE_CORRIDOR = re.compile(
    r"standing deposit facility \(SDF\) rate stands adjusted at"
    r" ([0-9]{1,2}(?:\.[0-9]{1,4})?) per cent and the marginal standing"
    r" facility \(MSF\) rate and the Bank Rate at"
    r" ([0-9]{1,2}(?:\.[0-9]{1,4})?) per cent"
)


class MacroError(ValueError):
    """Stable ``CODE`` messages; never echoes upstream input."""


def _utc(instant: datetime) -> str:
    return instant.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _wire_decimal(value: object, code: str) -> str:
    """Accept a JSON number (or int/Decimal) and keep its exact wire scale."""
    if type(value) is not int and type(value) is not Decimal:
        raise MacroError(code)
    number = Decimal(value)
    if not number.is_finite() or not 0 < number < Decimal("1e38"):
        raise MacroError(code)
    exponent = number.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -38:
        raise MacroError(code)
    return format(number, "f")


def _in10y_yield(value: object, code: str) -> str:
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,38}(?:\.[0-9]{1,38})?", value):
        value = Decimal(value)
    return _wire_decimal(value, code)


def _in10y_optional_yield(value: object, code: str) -> str | None:
    return None if value is None else _in10y_yield(value, code)


def _signed_wire_decimal(value: object, code: str) -> str | None:
    """Preserve a signed percentage change; unlike a yield it may be zero."""
    if value is None:
        return None
    if type(value) is not int and type(value) is not Decimal:
        raise MacroError(code)
    number = Decimal(value)
    if not number.is_finite() or abs(number) >= Decimal("1e38"):
        raise MacroError(code)
    exponent = number.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -38:
        raise MacroError(code)
    return format(number, "f")


# --- Shared revision selection -----------------------------------------------------


def _revision_key(row: object) -> tuple[str, str, str]:
    if type(row) is not dict:
        raise MacroError("REVISION_ROW_SHAPE")
    try:
        observed = row["observed"]
        key = row["observation_key"]
        return (key, observed["start"], observed["end"])
    except (KeyError, TypeError):
        raise MacroError("REVISION_ROW_SHAPE") from None


def _fresh_revision_keys(rows: Sequence[Document]) -> None:
    keys = [_revision_key(row) for row in rows]
    if len(keys) != len(set(keys)):
        raise MacroError("REVISION_FRESH_DUPLICATE")


def select_revision_rows(
    prior_rows: Sequence[Document], fresh_rows: Sequence[Document], *, value_fields: tuple[str, ...]
) -> list[Document]:
    """Select and stamp the rows a revised document actually corrects.

    Mirrors the NSCCL correction semantics for every dataset in this module
    and ``package_e_bullion``: unchanged rows are not re-sent, a new
    observation cannot ride along inside a correction, and a dropped prior
    observation needs operator review instead of a silent fix. Only the
    supplied financial ``value_fields`` decide whether a row changed;
    provenance fields such as evidence digests and input references may
    differ between deliveries without manufacturing a correction.
    """
    if not value_fields or not all(type(name) is str for name in value_fields):
        raise MacroError("REVISION_FIELDS")
    _fresh_revision_keys(fresh_rows)
    prior: dict[tuple[str, str, str], Document] = {}
    for row in prior_rows:
        key = _revision_key(row)
        if key in prior:
            raise MacroError("REVISION_PRIOR_DUPLICATE")
        if type(row["revision"]) is not int or row["revision"] < 0:
            raise MacroError("REVISION_ROW_SHAPE")
        prior[key] = row
    corrections: list[Document] = []
    present: set[tuple[str, str, str]] = set()
    for row in fresh_rows:
        key = _revision_key(row)
        present.add(key)
        old = prior.get(key)
        if old is None:
            raise MacroError("REVISION_NEW_OBSERVATION")
        if tuple(row["values"].get(name) for name in value_fields) == tuple(
            old["values"].get(name) for name in value_fields
        ):
            continue
        corrections.append({**row, "revision": old["revision"] + 1, "revision_status": "corrected"})
    if any(key not in present for key in prior):
        raise MacroError("REVISION_DROPPED_OBSERVATION")
    if not corrections:
        raise MacroError("REVISION_NOTHING_CORRECTED")
    return corrections


def _package_kind(parent: object, prior_rows: object) -> str:
    if parent is None:
        if prior_rows is not None:
            raise MacroError("REVISION_INPUT: prior rows need their parent manifest")
        return "baseline"
    if type(parent) is not dict:
        raise MacroError("REVISION_PARENT: the parent must be a manifest document")
    return "correction" if prior_rows is not None else "delta"


# --- ING1.33: Investing.com India 10-Year historical JSON ----------------------------


@dataclass(frozen=True, slots=True)
class In10ySeries:
    rows: tuple[Document, ...]


def read_in10y_series(
    raw: bytes, *, start: date, end: date, fetched_at: datetime | None = None
) -> In10ySeries:
    """Parse one bounded historical window of the fork-documented response.

    Accept legacy numeric fields and the current API's decimal-string yields
    without rounding. The date is taken from ``rowDateTimestamp`` without
    claiming an observation time. Normalize either monotonic order and
    reject duplicated or out-of-window dates.
    """
    if type(start) is not date or type(end) is not date:
        raise MacroError("IN10Y_INPUT")
    if not 0 <= (end - start).days < 366 or not 0 < len(raw) <= RAW_BYTES_LIMIT:
        raise MacroError("IN10Y_BOUNDS")
    if fetched_at is not None and fetched_at.utcoffset() is None:
        raise MacroError("IN10Y_FETCH_TIME")
    fetched = _utc(fetched_at) if fetched_at is not None else None
    try:
        payload = strict_json(raw, parse_float=Decimal)
        data = payload["data"]
    except (ValueError, TypeError, KeyError):
        raise MacroError("IN10Y_RESPONSE") from None
    if type(payload) is not dict or type(data) is not list or not data:
        raise MacroError("IN10Y_RESPONSE")
    evidence = sha256(raw).hexdigest()
    rows: list[Document] = []
    days: list[date] = []
    for item in data:
        if type(item) is not dict or any(field not in item for field in IN10Y_ROW_FIELDS):
            raise MacroError("IN10Y_ROW")
        day = _in10y_day(item["rowDateTimestamp"])
        if not start <= day <= end:
            raise MacroError("IN10Y_DATE_SCOPE")
        days.append(day)
        close = _in10y_yield(item["last_closeRaw"], "IN10Y_CLOSE")
        change = _signed_wire_decimal(item["change_precentRaw"], "IN10Y_CHANGE")
        open_yield = _in10y_optional_yield(item["last_openRaw"], "IN10Y_OPEN")
        high = _in10y_optional_yield(item["last_maxRaw"], "IN10Y_HIGH")
        low = _in10y_optional_yield(item["last_minRaw"], "IN10Y_LOW")
        if low is not None and high is not None and Decimal(low) <= Decimal(high):
            # Some dated Investing rows report a close outside their intraday range.
            # Keep the reported close as warning-quality; retain the range in raw only.
            if not Decimal(low) <= Decimal(close) <= Decimal(high):
                open_yield = high = low = None
        rows.append(
            dict(
                schema_version=1,
                **IN10Y_TASK.fields(),
                subject=dict(
                    kind="series", namespace="investing", key="india_10y_government_bond_yield"
                ),
                provider_key="financialdata:24014",
                observation_key="daily_yield",
                observed=dict(start=day.isoformat(), end=day.isoformat()),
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
                    close=close,
                    open=open_yield,
                    high=high,
                    low=low,
                    change=change,
                    change_unit="percent" if change is not None else None,
                ),
            )
        )
    ordered = sorted(set(days))
    if days == ordered[::-1]:
        rows.reverse()
    elif days != ordered:
        raise MacroError("IN10Y_DATE_ORDER")
    return In10ySeries(tuple(rows))


def _in10y_day(value: object) -> date:
    if type(value) is not str or _IN10Y_TIMESTAMP.fullmatch(value) is None:
        raise MacroError("IN10Y_TIMESTAMP")
    try:
        return date.fromisoformat(_IN10Y_TIMESTAMP.fullmatch(value).group(1))  # type: ignore[union-attr]
    except ValueError:
        raise MacroError("IN10Y_TIMESTAMP") from None


def sanitize_in10y_page(raw: bytes) -> bytes:
    """Produce a whitelisted, token-free page projection and original digest.

    This projection is derived evidence, not the original provider response.
    No unselected HTML, embedded state, credentials or session fields survive.
    """
    if type(raw) is not bytes or not 0 < len(raw) <= RAW_BYTES_LIMIT:
        raise MacroError("IN10Y_PAGE_INPUT")
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(raw, "lxml")
    links = soup.find_all("link", rel="canonical")
    canonical = "https://www.investing.com/rates-bonds/india-10-year-bond-yield-historical-data"
    if len(links) != 1 or links[0].get("href") != canonical:
        raise MacroError("IN10Y_PAGE_IDENTITY")
    scripts = soup.find_all("script", id="__NEXT_DATA__", type="application/json")
    if len(scripts) != 1 or scripts[0].string is None:
        raise MacroError("IN10Y_PAGE_STATE")
    try:
        state = strict_json(scripts[0].string.encode(), parse_float=Decimal)
        data = state["props"]["pageProps"]["state"]["historicalDataStore"]["historicalData"]["data"]
        if type(data) is not list or not 1 <= len(data) <= 366:
            raise ValueError
        projected = []
        for item in data:
            if type(item) is not dict or any(key not in item for key in IN10Y_ROW_FIELDS):
                raise ValueError
            stamp = item["rowDateTimestamp"]
            if (
                type(stamp) is not str
                or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T00:00:00Z", stamp) is None
            ):
                raise ValueError
            date.fromisoformat(stamp[:10])
            row: dict[str, str | None] = {"rowDateTimestamp": stamp}
            for key in IN10Y_ROW_FIELDS[1:]:
                value = item[key]
                if value is None:
                    row[key] = None
                    continue
                if type(value) not in (str, int, Decimal):
                    raise ValueError
                value = str(value)
                if WIRE_DECIMAL.fullmatch(value) is None:
                    raise ValueError
                row[key] = value
            projected.append(row)
    except (ValueError, TypeError, KeyError):
        raise MacroError("IN10Y_PAGE_STATE") from None
    return json.dumps(
        {
            "schema": "investing_in10y_page_projection_v1",
            "original_sha256": sha256(raw).hexdigest(),
            "rows": projected,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode()


def build_in10y_candidate(
    raw: bytes,
    *,
    requested: DateRange,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    fetched_at: datetime | None = None,
    parent: Document | None = None,
    prior_rows: list[Document] | None = None,
    archive_identity: bool | None = None,
) -> CandidatePackage:
    """Build one private baseline/delta/correction candidate from retained JSON.

    A baseline carries every parsed daily yield of the requested window. A
    correction additionally needs the parent manifest plus its retained rows
    and re-delivers only the days whose yield values changed. Publication,
    scheduling and canonical acceptance stay out of scope; the package stays
    partial with unknown universe.
    """
    from market_data.package_e import build_package_e_candidate

    kind = _package_kind(parent, prior_rows)
    series = read_in10y_series(raw, start=requested.start, end=requested.end, fetched_at=fetched_at)
    rows: list[Document] = list(series.rows)
    if archive_identity is None:
        archive_identity = (
            parent is None or parent["mapping_version"] == IN10Y_ARCHIVE_MAPPING_VERSION
        )
    if archive_identity:
        rows = [
            row | {"subject": row["subject"] | {"key": "india_10y_government_bond_yield_archive"}}
            for row in rows
        ]
    if kind == "correction" and prior_rows is not None:
        rows = select_revision_rows(
            prior_rows, rows, value_fields=("open", "high", "low", "close", "change")
        )
    return build_package_e_candidate(
        task=IN10Y_TASK,
        rows=rows,
        raw_members={IN10Y_RAW_MEMBER: (raw, "application/json")},
        requested=requested,
        partition_id="india_10y_yield",
        scope="india_10y_benchmark_yield_percent_day",
        source_ref=IN10Y_SOURCE_REF,
        mapping_version=IN10Y_ARCHIVE_MAPPING_VERSION
        if archive_identity
        else IN10Y_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        kind=kind,
        parent=parent,
    )


# --- ING1.35: audited compiled RBI policy event seed --------------------------------


@dataclass(frozen=True, slots=True)
class PolicyEvents:
    rows: tuple[Document, ...]


def read_rbi_policy_events(raw: bytes, *, basis: str, start: date, end: date) -> PolicyEvents:
    """Parse the audited nine-column seed and split it by basis.

    One event row becomes up to seven normalized observations, one per
    non-null rate field for the requested basis (``policy`` or
    ``reserve_ratio``; the two never mix in one package). An empty seed cell
    means the instrument was not introduced or not reported at that event
    and stays null rather than being fabricated. The seed carries no
    announcement dates, so ``announced_on`` stays null and the event label
    text remains only in the retained raw member.
    """
    if basis not in POLICY_BASIS_FIELDS or type(start) is not date or type(end) is not date:
        raise MacroError("POLICY_INPUT")
    if not 0 < len(raw) <= RAW_BYTES_LIMIT:
        raise MacroError("POLICY_INPUT")
    try:
        text = raw.decode("utf-8").removeprefix("\ufeff")
        records = list(csv.reader(io.StringIO(text, newline="")))
    except (UnicodeDecodeError, csv.Error):
        raise MacroError("POLICY_PARSE") from None
    if not records or tuple(field.strip() for field in records[0]) != POLICY_SEED_HEADER:
        raise MacroError("POLICY_HEADER")
    evidence = sha256(raw).hexdigest()
    return PolicyEvents(
        tuple(_policy_rows(records, basis=basis, start=start, end=end, evidence=evidence))
    )


def _policy_rows(
    records: list[list[str]], *, basis: str, start: date, end: date, evidence: str
) -> list[Document]:
    fields = POLICY_BASIS_FIELDS[basis]
    columns = {column: POLICY_SEED_HEADER.index(column) for column, _ in fields}
    rows: list[Document] = []
    previous: date | None = None
    for record in records[1:]:
        if not record:
            continue
        if len(record) != len(POLICY_SEED_HEADER):
            raise MacroError("POLICY_ROW_SHAPE")
        day = _seed_event_day(record, previous, start, end)
        previous = day
        for column, rate_type in fields:
            cell = record[columns[column]].strip()
            if not cell:
                continue
            if WIRE_DECIMAL.fullmatch(cell) is None or Decimal(cell) < 0:
                raise MacroError("POLICY_RATE")
            rows.append(_policy_observation(day, basis, rate_type, cell, evidence))
    return rows


def _seed_event_day(record: Sequence[str], previous: date | None, start: date, end: date) -> date:
    try:
        day = date.fromisoformat(record[0].strip())
    except ValueError:
        raise MacroError("POLICY_DATE") from None
    if previous is not None and day <= previous:
        raise MacroError("POLICY_DATE_ORDER")
    if not start <= day <= end:
        raise MacroError("POLICY_DATE_SCOPE")
    return day


def _policy_observation(
    day: date, basis: str, rate_type: str, rate: str, evidence: str
) -> Document:
    return dict(
        schema_version=1,
        **POLICY_TASK.fields(),
        subject=dict(
            kind="series",
            namespace="rbi",
            key="monetary_policy" if basis == "policy" else "reserve_requirements",
        ),
        provider_key=f"rbi_{basis}_event",
        observation_key=rate_type,
        observed=dict(start=day.isoformat(), end=day.isoformat()),
        frequency="event",
        unit="percent",
        basis=basis,
        session_timezone=None,
        published_at=None,
        fetched_at=None,
        observed_at=None,
        evidence=evidence,
        revision=0,
        revision_status="unknown",
        data_class="manual",
        quality="warning",
        values=dict(
            rate_type=rate_type,
            rate=rate,
            announced_on=None,
            effective_on=day.isoformat(),
        ),
    )


def build_policy_rates_candidate(
    raw: bytes,
    *,
    basis: str,
    requested: DateRange,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    fetched_at: datetime | None = None,
    parent: Document | None = None,
    prior_rows: list[Document] | None = None,
) -> CandidatePackage:
    """Package one basis of the compiled event history with its retained seed.

    The seed is a manually compiled document, so ``fetched_at`` stays null
    unless the caller actually retained a fetch. Corrections re-deliver only
    the rate values that changed between two seed documents.
    """
    from market_data.package_e import build_package_e_candidate

    kind = _package_kind(parent, prior_rows)
    events = read_rbi_policy_events(raw, basis=basis, start=requested.start, end=requested.end)
    rows: list[Document] = list(events.rows)
    if kind == "correction" and prior_rows is not None:
        rows = select_revision_rows(prior_rows, rows, value_fields=("rate",))
    return build_package_e_candidate(
        task=POLICY_TASK,
        rows=rows,
        raw_members={POLICY_RAW_MEMBER: (raw, "text/csv")},
        requested=requested,
        partition_id=f"rbi_{basis}_events",
        scope=f"rbi_{basis}_event_history",
        source_ref=POLICY_SOURCE_REF,
        mapping_version=POLICY_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        kind=kind,
        parent=parent,
    )


# --- ING1.36: FRED fredgraph.csv monthly CPI series ---------------------------------


@dataclass(frozen=True, slots=True)
class CpiSeriesIdentity:
    """Explicit series identity; never defaulted or invented by this module.

    ``fredgraph.csv`` bytes carry only dates and values. Population,
    geography, base year and seasonal adjustment must come from reviewed
    provider metadata for the exact series, and different official or FRED
    CPI definitions are different series.
    """

    population: str
    geography: str
    base_year: str
    seasonal_adjustment: str

    def validated(self) -> CpiSeriesIdentity:
        for name in ("population", "geography"):
            value = getattr(self, name)
            if type(value) is not str or not value or len(value) > 1000 or not value.isprintable():
                raise MacroError("CPI_IDENTITY")
        for name in ("base_year", "seasonal_adjustment"):
            value = getattr(self, name)
            if (
                type(value) is not str
                or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value) is None
            ):
                raise MacroError("CPI_IDENTITY")
        return self


@dataclass(frozen=True, slots=True)
class FredCpiSeries:
    rows: tuple[Document, ...]
    missing: tuple[DateRange, ...]  # Missing markers and absent months in the requested window.


def read_fred_cpi_series(
    raw: bytes,
    *,
    series_id: str,
    identity: CpiSeriesIdentity,
    start: date,
    end: date,
) -> FredCpiSeries:
    """Parse one two-column FRED series window with fail-closed binding.

    The response must be a two-column CSV whose second header field equals
    the requested series id, so a mislabeled series cannot pass. Monthly
    observations become full-calendar-month periods; FRED's ``.`` marker
    and months omitted from the response become explicit missing months.
    Year-over-year change is a downstream
    derivation (the pinned fork computes it), so ``yoy_percent`` stays null
    here and is reported as unavailable.
    """
    identity.validated()
    if (
        type(series_id) is not str
        or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", series_id) is None
    ):
        raise MacroError("CPI_INPUT")
    if type(start) is not date or type(end) is not date:
        raise MacroError("CPI_INPUT")
    if (
        start > end
        or (end.year - start.year) * 12 + end.month - start.month >= FRED_CPI_MAX_MONTHS
        or start.day != 1
        or end.day != monthrange(end.year, end.month)[1]
        or not 0 < len(raw) <= FRED_CPI_RESPONSE_LIMIT
    ):
        raise MacroError("CPI_WINDOW")
    try:
        text = raw.decode("utf-8").removeprefix("\ufeff")
        records = list(csv.reader(io.StringIO(text, newline="")))
    except (UnicodeDecodeError, csv.Error):
        raise MacroError("CPI_PARSE") from None
    if (
        not records
        or len(records) > FRED_CPI_MAX_MONTHS + 1
        or len(records[0]) != 2
        or records[0][1].strip() != series_id
    ):
        raise MacroError("CPI_SERIES_BINDING")
    evidence = sha256(raw).hexdigest()
    rows, missing = _cpi_rows(
        records, series_id=series_id, identity=identity, start=start, end=end, evidence=evidence
    )
    return FredCpiSeries(tuple(rows), tuple(missing))


def _cpi_rows(
    records: Sequence[Sequence[str]],
    *,
    series_id: str,
    identity: CpiSeriesIdentity,
    start: date,
    end: date,
    evidence: str,
) -> tuple[list[Document], list[DateRange]]:
    rows: list[Document] = []
    missing: list[DateRange] = []
    previous: tuple[int, int] | None = None
    for record in records[1:]:
        if not record:
            continue
        if len(record) != 2:
            raise MacroError("CPI_ROW_SHAPE")
        day, period_end = _cpi_month(record[0], previous, start, end)
        previous = (day.year, day.month)
        value = record[1].strip()
        if value == CPI_MISSING_MARKER:
            missing.append(DateRange(day, period_end))
            continue
        if WIRE_DECIMAL.fullmatch(value) is None or not Decimal(value) > 0:
            raise MacroError("CPI_VALUE")
        rows.append(_cpi_observation(day, period_end, series_id, value, identity, evidence))
    represented = {
        (day.year, day.month)
        for row in rows
        for day in [date.fromisoformat(row["observed"]["start"])]
    }
    represented.update((item.start.year, item.start.month) for item in missing)
    current = start
    while current <= end:
        if (current.year, current.month) not in represented:
            period_end = date(
                current.year, current.month, monthrange(current.year, current.month)[1]
            )
            missing.append(DateRange(current, period_end))
        if current.year == end.year and current.month == end.month:
            break
        current = date(current.year + (current.month == 12), current.month % 12 + 1, 1)
    missing.sort(key=lambda item: item.start)
    return rows, missing


def _cpi_month(
    stamp: str, previous: tuple[int, int] | None, start: date, end: date
) -> tuple[date, date]:
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", stamp) is None or stamp[8:10] != "01":
        raise MacroError("CPI_DATE")
    try:
        day = date.fromisoformat(stamp)
    except ValueError:
        raise MacroError("CPI_DATE") from None
    month = (day.year, day.month)
    if previous is not None and month <= previous:
        raise MacroError("CPI_DATE_ORDER")
    period_end = date(day.year, day.month, monthrange(day.year, day.month)[1])
    if not (start <= day and period_end <= end):
        raise MacroError("CPI_DATE_SCOPE")
    return day, period_end


def _cpi_observation(
    day: date,
    period_end: date,
    series_id: str,
    value: str,
    identity: CpiSeriesIdentity,
    evidence: str,
) -> Document:
    return dict(
        schema_version=1,
        **CPI_TASK.fields(),
        subject=dict(kind="series", namespace="fred", key=series_id),
        provider_key=series_id,
        observation_key="monthly_index",
        observed=dict(start=day.isoformat(), end=period_end.isoformat()),
        frequency="month",
        unit="index_points",
        basis="cpi_index",
        session_timezone=None,
        published_at=None,
        fetched_at=None,
        observed_at=None,
        evidence=evidence,
        revision=0,
        revision_status="unknown",
        data_class="observed",
        quality="warning",
        values=dict(
            value=value,
            yoy_percent=None,
            population=identity.population,
            geography=identity.geography,
            base_year=identity.base_year,
            seasonal_adjustment=identity.seasonal_adjustment,
        ),
    )


def read_mospi_cpi_sample(raw: bytes, *, month: date) -> Document:
    """Read one explicitly requested All-India Combined CPI General sample.

    A partial API page is not proof of complete monthly or historical coverage.
    Reject duplicate general rows, unqualified imputation and unexpected identity.
    """
    if type(month) is not date or month.day != 1 or not 0 < len(raw) <= RAW_BYTES_LIMIT:
        raise MacroError("MOSPI_CPI_INPUT")
    try:
        payload = strict_json(raw)
        data = payload["data"]
        if payload["statusCode"] is not True or type(data) is not list:
            raise ValueError
    except (ValueError, TypeError, KeyError):
        raise MacroError("MOSPI_CPI_RESPONSE") from None
    selected = [row for row in data if type(row) is dict and row.get("division") == "CPI (General)"]
    if len(selected) != 1:
        raise MacroError("MOSPI_CPI_GENERAL")
    row = selected[0]
    if (
        not {
            "base_year",
            "series",
            "year",
            "month",
            "state",
            "sector",
            "division",
            "group",
            "class",
            "sub_class",
            "item",
            "code",
            "index",
            "imputation",
        }.issubset(row)
        or row.get("base_year") != "2024"
        or row.get("series") != "Current"
        or row.get("year") != str(month.year)
        or row.get("month") != month.strftime("%B")
        or row.get("state") != "All India"
        or row.get("sector") != "Combined"
        or any(
            row.get(key) is not None
            for key in ("group", "class", "sub_class", "item", "code", "imputation")
        )
    ):
        raise MacroError("MOSPI_CPI_IDENTITY")
    value = row.get("index")
    if type(value) is not str or WIRE_DECIMAL.fullmatch(value) is None or Decimal(value) <= 0:
        raise MacroError("MOSPI_CPI_VALUE")
    end = date(month.year, month.month, monthrange(month.year, month.month)[1])
    return dict(
        schema_version=1,
        **MOSPI_CPI_TASK.fields(),
        subject=dict(kind="series", namespace="mospi", key="india_combined_general_2024"),
        provider_key="cpi_general_2024",
        observation_key="monthly_index",
        observed=dict(start=month.isoformat(), end=end.isoformat()),
        frequency="month",
        unit="index_points",
        basis="cpi_index",
        session_timezone=None,
        published_at=None,
        fetched_at=None,
        observed_at=None,
        evidence=sha256(raw).hexdigest(),
        revision=0,
        revision_status="unknown",
        data_class="observed",
        quality="warning",
        values=dict(
            value=value,
            yoy_percent=None,
            population="all_india_combined_general",
            geography="india",
            base_year="2024",
            seasonal_adjustment="unknown",
        ),
    )


def build_mospi_cpi_sample_candidate(
    raw: bytes,
    *,
    month: date,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    fetched_at: datetime | None = None,
) -> CandidatePackage:
    """Retain one sampled official response as a private partial candidate."""
    from market_data.package_e import build_package_e_candidate

    if fetched_at is not None and fetched_at.utcoffset() is None:
        raise MacroError("MOSPI_CPI_FETCH_TIME")
    row = read_mospi_cpi_sample(raw, month=month)
    row["fetched_at"] = _utc(fetched_at) if fetched_at is not None else None
    end = date(month.year, month.month, monthrange(month.year, month.month)[1])
    return build_package_e_candidate(
        task=MOSPI_CPI_TASK,
        rows=[row],
        raw_members={MOSPI_CPI_RAW_MEMBER: (raw, "application/json")},
        requested=DateRange(month, end),
        partition_id="mospi_all_india_combined_general_2024",
        scope="mospi_all_india_combined_general_2024_monthly_index",
        source_ref=MOSPI_CPI_SOURCE_REF,
        mapping_version="mospi_cpi_general_2024_v1",
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def build_fred_cpi_candidate(
    raw: bytes,
    *,
    series_id: str,
    identity: CpiSeriesIdentity,
    requested: DateRange,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    fetched_at: datetime | None = None,
    parent: Document | None = None,
    prior_rows: list[Document] | None = None,
) -> CandidatePackage:
    """Package one monthly CPI window with the retained full-series CSV.

    ``fredgraph.csv`` always returns the whole series, so the retained raw
    member is the complete response even when the requested window selects
    a subset. Corrections re-deliver only the months whose index value
    changed.
    """
    from market_data.package_e import build_package_e_candidate

    kind = _package_kind(parent, prior_rows)
    series = read_fred_cpi_series(
        raw, series_id=series_id, identity=identity, start=requested.start, end=requested.end
    )
    rows: list[Document] = list(series.rows)
    if kind == "correction" and prior_rows is not None:
        identity_fields = ("population", "geography", "base_year", "seasonal_adjustment")
        expected_identity = tuple(getattr(identity, name) for name in identity_fields)
        for prior in prior_rows:
            if (
                prior.get("provider_key") != series_id
                or tuple(prior.get("values", {}).get(name) for name in identity_fields)
                != expected_identity
            ):
                raise MacroError("CPI_REVISION_IDENTITY")
        rows = select_revision_rows(prior_rows, rows, value_fields=("value",))
    return build_package_e_candidate(
        task=CPI_TASK,
        rows=rows,
        raw_members={"raw/fred_cpi.csv": (raw, "text/csv")},
        requested=requested,
        partition_id=f"fred_{series_id}".lower(),
        scope=f"fred_cpi_{series_id}_monthly_index",
        source_ref=CPI_SOURCE_REF,
        mapping_version=CPI_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        kind=kind,
        parent=parent,
        missing=series.missing,
    )


# --- ING1.35 (official notice lane): dated RBI press-release pages -------------------


@dataclass(frozen=True, slots=True)
class PolicyNotice:
    announced_on: date
    release_number: str  # Portable id: "/" escaped to ":" for the wire alphabet.
    rows: tuple[Document, ...]


def read_rbi_policy_notice(raw: bytes) -> PolicyNotice:
    """Parse one dated RBI press-release notice page; identity is fail-closed.

    The accepted form is exactly the retained 2026-11-22 sample: one dated
    ``table.tablebg`` notice block (a ``Date : <Month> <D>, <YYYY>`` row, a
    title row, a ``tr.tablecontent1`` body) inside the press-releases page,
    one ``YYYY-YYYY/NNNN`` release number in the body, and the retained
    decision sentence forms. The retained notice states no effective date,
    so ``effective_on`` stays null; only the rates the notice actually
    states become rows, and a page without an MPC repo decision is rejected
    as a non-policy notice rather than emptied.
    """
    if type(raw) is not bytes or not 0 < len(raw) <= RAW_BYTES_LIMIT:
        raise MacroError("RBI_NOTICE_INPUT")
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(raw, "lxml")
    table = _notice_table(soup)
    body = _notice_body(table)
    numbers = _NOTICE_RELEASE.findall(body)
    if not numbers or len(set(numbers)) != 1:
        raise MacroError("RBI_NOTICE_IDENTITY")
    announced = _notice_announced(_notice_date_row(table))
    rates = _notice_rates(body)
    evidence = sha256(raw).hexdigest()
    rows = tuple(
        _notice_observation(announced, rate_type, rate, numbers[0], evidence)
        for rate_type, rate in rates.items()
        if rate is not None
    )
    return PolicyNotice(announced, numbers[0].replace("/", ":"), rows)


def _notice_table(soup: Any) -> Any:
    """The single dated ``table.tablebg`` notice block; ambiguity fails closed."""
    dated = [
        table
        for table in soup.find_all("table", class_="tablebg")
        if _notice_date_row(table) is not None
    ]
    if len(dated) != 1:
        raise MacroError("RBI_NOTICE_PAGE")
    return dated[0]


def _notice_body(table: Any) -> str:
    """The notice body row; a missing or empty body is an unqualified page."""
    body_rows = table.find_all("tr", class_="tablecontent1")
    if not body_rows:
        raise MacroError("RBI_NOTICE_PAGE")
    body = " ".join(body_rows[0].get_text(" ", strip=True).split())
    if not body:
        raise MacroError("RBI_NOTICE_PAGE")
    return body


def _notice_rates(body: str) -> dict[str, str | None]:
    """The stated repo decision and, when present, the coupled corridor levels.

    The retained coupled corridor sentence gives SDF its own level and one
    shared level for the MSF rate and the Bank Rate; a notice without it
    yields only the repo row. Every extracted level must keep the wire
    decimal shape and stay non-negative.
    """
    repo_levels = _NOTICE_REPO.findall(body)
    if not repo_levels:
        raise MacroError("RBI_NOTICE_NO_DECISION")
    if len(set(repo_levels)) != 1:
        raise MacroError("RBI_NOTICE_REPO")
    corridor = _NOTICE_CORRIDOR.findall(body)
    if len(set(corridor)) > 1:
        raise MacroError("RBI_NOTICE_CORRIDOR")
    rates: dict[str, str | None] = {"repo": repo_levels[0]}
    if corridor:
        rates["sdf"], shared = corridor[0]
        rates["msf"] = rates["bank_rate"] = shared
    else:
        rates["sdf"] = rates["msf"] = rates["bank_rate"] = None
    for _rate_type, rate in rates.items():
        if rate is not None and (WIRE_DECIMAL.fullmatch(rate) is None or Decimal(rate) < 0):
            raise MacroError("RBI_NOTICE_VALUE")
    return rates


def _notice_date_row(table: Any) -> Any:
    for row in table.find_all("tr", recursive=True):
        text = row.get_text(" ", strip=True)
        if type(text) is str and _NOTICE_DATE.fullmatch(text):
            return row
    return None


def _notice_announced(date_row: Any) -> date:
    match = _NOTICE_DATE.fullmatch(date_row.get_text(" ", strip=True))
    if match is None or match.group(1) not in _NOTICE_MONTHS:
        raise MacroError("RBI_NOTICE_DATE")
    try:
        return date(int(match.group(3)), _NOTICE_MONTHS[match.group(1)], int(match.group(2)))
    except ValueError:
        raise MacroError("RBI_NOTICE_DATE") from None


def _notice_observation(
    announced: date, rate_type: str, rate: str, release: str, evidence: str
) -> Document:
    return dict(
        schema_version=1,
        **POLICY_TASK.fields(),
        subject=dict(kind="series", namespace="rbi", key="monetary_policy"),
        provider_key=f"rbi_pr:{release.replace('/', ':')}",
        observation_key=rate_type,
        observed=dict(start=announced.isoformat(), end=announced.isoformat()),
        frequency="event",
        unit="percent",
        basis="policy",
        session_timezone=None,
        published_at=None,
        fetched_at=None,
        observed_at=None,
        evidence=evidence,
        revision=0,
        revision_status="unknown",
        data_class="observed",
        quality="warning",
        values=dict(
            rate_type=rate_type,
            rate=rate,
            announced_on=announced.isoformat(),
            effective_on=None,
        ),
    )


def build_rbi_policy_notice_candidate(
    raw: bytes,
    *,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    fetched_at: datetime | None = None,
    parent: Document | None = None,
    prior_rows: list[Document] | None = None,
    archive_identity: bool = False,
) -> CandidatePackage:
    """Package one dated notice with the page bytes as private raw evidence.

    Exactly one notice per candidate (single-notice lane). The raw member is
    the original ``text/html`` page, retained as private evidence — the
    shared contracts allow ``text/html`` raw members for ``policy_rates``.
    Notice corrections keep their own mapping lineage
    (``rbi_policy_notice_rows_v1``) and therefore never silently correct
    compiled-seed rows.
    """
    from market_data.package_e import build_package_e_candidate

    kind = _package_kind(parent, prior_rows)
    notice = read_rbi_policy_notice(raw)
    rows: list[Document] = list(notice.rows)
    if archive_identity:
        rows = [
            row | {"subject": dict(kind="series", namespace="rbi", key=row["provider_key"])}
            for row in rows
        ]
    if kind == "correction" and prior_rows is not None:
        rows = select_revision_rows(prior_rows, rows, value_fields=("rate",))
    return build_package_e_candidate(
        task=POLICY_TASK,
        rows=rows,
        raw_members={RBI_NOTICE_RAW_MEMBER: (raw, "text/html")},
        requested=DateRange(notice.announced_on, notice.announced_on),
        partition_id="rbi_policy_notice_events",
        scope="rbi_policy_notice_event_history",
        source_ref=RBI_NOTICE_SOURCE_REF,
        mapping_version="rbi_policy_notice_archive_v2"
        if archive_identity
        else RBI_NOTICE_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        kind=kind,
        parent=parent,
    )
