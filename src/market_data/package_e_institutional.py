"""ING1.27/29 offline source-native readers: NSE cash and NSDL/Tigzig FPI.

Four Package E collector paths, each bound to retained evidence; nothing
here performs live requests during parsing, persistence, scheduling or
publication:

* :func:`parse_fii_dii_cash_report` — the NSE ``/api/fiidiiTradeReact`` JSON
  report for ``flows_cash`` (ING1.27). The ING1.01 GitHub runner retained a
  complete 217-byte ``application/json; charset=utf-8`` response (SHA-256
  only, no payload) and the pinned fork collector
  ``devraghu/indian-market-historical-data@6ce5d698`` ``fetch_all_flows.py``
  documents the record shape: a JSON list whose records carry exactly
  ``category``/``date``/``buyValue``/``sellValue``/``netValue``, FII/FPI and
  DII category labels, textual report dates (``YYYY-MM-DD``,
  ``DD-Mon-YYYY`` incl. ``Sept``, ``DD/MM/YYYY``, ``YYYY/MM/DD``) and
  INR-crore values. This parser accepts exactly that documented shape —
  one FII-labelled and one DII-labelled record per report date, both
  required — and verifies gross/net arithmetic at exact wire scale without
  re-deriving the source's net values. Values may be JSON numbers or
  decimal text; well-formed three-digit comma grouping is stripped as a
  presentation detail only. No payload was retained, so every fixture in
  ``tests/fixtures`` is synthetic. The endpoint answers the provider's
  current window only and is not date-addressable: history beyond that
  window stays an explicit unknown on this route, the report is a rolling
  multi-date window that may carry sessions beyond the requested one, and
  :func:`build_fii_dii_cash_candidate` therefore carries only the sessions
  inside the requested window — out-of-window sessions stay in the retained
  raw member, never re-emitted, and a report with no in-window session is
  an explicit error — while requested-but-unvalued calendar days are
  recorded as partition ``missing`` entries instead of inferring market
  closure.
* :func:`read_fpi_monthly_seed` — the audited fork seed CSV schema
  ``data/FLOWS/fpi_monthly_history.csv`` for ``flows_fpi_monthly``
  (ING1.29). ING1.02 measured the exact columns ``Year, Month,
  Equity_Net_Cr, Debt_Net_Cr, Total_Net_Cr, Source``, 255 rows from
  2005-01 to 2026-03 with no nulls or duplicates, and the pinned fork
  source hardcodes the ``Source`` label ``NSDL``. Rows are normalized as
  ``unknown_origin``/``historical_seed`` observations: per the source
  matrix the seed's label does not establish authoritative NSDL revisions
  or scope, so no NSDL provider attribution is asserted; the subject
  records the claimed series identity (``nsdl/fpi_monthly_net``) for
  review. The seed's ``Month`` serialization was not retained at
  byte level, so the reader accepts only unambiguous month tokens
  (numbers, three-letter and full month names) and rejects anything
  else.
* :func:`parse_nsdl_fpi_yearwise` — the NSDL native monthly report page
  ``https://fpi.nsdl.co.in/Reports/Yearwise.aspx?RptType=6`` for
  ``flows_fpi_monthly`` (ING1.29). One bounded sample was captured under
  operator authorization on 2026-11-22 (62,493 bytes, SHA-256
  ``09e4c300f56fddb88013a5d767fc6ab94e3cd6b670f53b36f850ca47759f59e8``,
  HTTP 200 ``text/html``, retained privately, never committed): the page
  states ``Monthly FPI Net Investments (Calendar Year - 2026)``, the unit
  cell ``INR Crores``, six category groups (Equity, Debt, Hybrid, Mutual
  Funds, Alternative Investment Funds, Total) over eleven value columns
  (Equity; Debt-General Limit, Debt-VRR, Debt-FAR; Hybrid; Mutual Funds
  Equity, Debt, Hybrid, Solution Oriented, Other; AIF) plus a per-month
  Total, an in-progress month marked ``**`` with an ``up to`` data-as-of
  line, and a calendar-year total row. The parser accepts exactly that
  documented layout, preserves the in-progress month as a ``provisional``
  ``warning`` observation, and keeps the report's own column inventory in
  :class:`NsdlFpiValues`. Two source facts bound the contract mapping:
  NSDL's own per-month Total can disagree with its column sums by one
  (rounding observed in the sample), and the registry's
  ``equity_net``/``debt_net``/``total_net`` trio cannot carry the
  eleven-category report — so rows map ``equity_net`` to the Equity
  column, ``debt_net`` to the full NSDL debt group (General Limit + VRR +
  FAR) and leave ``total_net`` unset rather than assert an identity the
  source does not make. The fork/MrChartist seed instead carried
  Debt-General-Limit-only with a full "total", so seed and native rows do
  not share debt or total semantics and must not be silently reconciled.
  Historical years (the page's 2002-2025 selector) need a per-year
   request whose mechanism was never sampled and stay unknown. The
   committed fixture is synthetic; no sample bytes are committed.
* :func:`parse_tigzig_fpi_daily` — the fixed Tigzig distribution of NSDL's
  daily FPI Monitor CSV. The bounded user-supplied sample had 5,299 entries
  (2004-12-31–2026-11-19); its column dictionary distinguishes the trade date
  from the NSDL reporting date. The 101 entries whose ``more_trading_days``
  field groups multiple dates stay in raw evidence and are excluded from
  daily rows without allocating the aggregate. The operator confirms
  permission to retain and publish this data in the named local/public
  repositories. :func:`build_tigzig_fpi_daily_updates` emits parent-linked
  append/correction packages from later snapshots; disappeared or newly
  grouped prior dates require review. Source publication/revision timestamps
  remain unknown. Tests use synthetic bytes.

The fork's ``fii_dii_cash.csv`` seed is deliberately not parsed because it
merges MrChartist, Groww and NSE rows per date with no per-row scope or
provenance field, leaving no honest subject identity. See
:data:`UNQUALIFIED_NATIVE_ROUTES` for the exact missing operator/source
information.

Financial arithmetic is exact at wire scale (integer coefficients on
parsed decimals), never context-rounded. Packages are built through the
shared :func:`market_data.package_e.build_package_e_candidate` and verified
by re-deriving normalized bytes from the retained raw member, so
normalized-as-raw or hand-edited rows cannot pass
:func:`verify_fii_dii_cash_package` /
:func:`verify_fpi_monthly_seed_package` /
:func:`verify_nsdl_fpi_candidate` /
:func:`verify_tigzig_fpi_daily_candidate`. No dataset claims complete
coverage, no trading-day calendar is inferred, and no value is invented,
forward-filled or silently repaired.
"""

from __future__ import annotations

import csv
import io
import re
from calendar import monthrange
from collections.abc import Mapping, Sequence, Set
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from pathlib import Path

from bs4 import BeautifulSoup

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.package_e import (
    LINEAGE_NAMESPACE,
    NORMALIZED_MEMBER,
    PACKAGE_E_ROW_LIMIT,
    PackageEError,
    build_package_e_candidate,
    rows_from_jsonl,
    validate_package_e_rows,
)
from market_data.transport import Downloader, FetchReceipt, OpenResponse

# --- Shared exact-scale wire helpers -------------------------------------------------


def _utc(value: datetime | None, code: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise PackageEError(f"{code}: timezone-aware datetimes are required")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _coefficients(value: str) -> tuple[int, int]:
    """Exact signed coefficient and exponent; Decimal construction never rounds."""
    try:
        number = Decimal(value)
    except InvalidOperation:
        raise PackageEError("WIRE_DECIMAL: a wire decimal did not parse") from None
    sign, digits, exponent = number.as_tuple()
    if not isinstance(exponent, int):
        # Only NaN/infinity tuples carry a non-integer exponent; wire decimals never do.
        raise PackageEError("WIRE_DECIMAL: only finite decimals are exact")
    magnitude = int("".join(map(str, digits)) or "0")
    return (magnitude if not sign else -magnitude), exponent


def _exact_sum(*values: str) -> tuple[int, int]:
    parts = [_coefficients(value) for value in values]
    exponent = min(part_exponent for _, part_exponent in parts)
    return (
        sum(value * 10 ** (part_exponent - exponent) for value, part_exponent in parts),
        exponent,
    )


def _negated(value: str) -> str:
    return value[1:] if value.startswith("-") else f"-{value}"


def _exact_equals(expected: str, total: int, exponent: int) -> bool:
    value, value_exponent = _coefficients(expected)
    floor = min(exponent, value_exponent)
    return total * 10 ** (exponent - floor) == value * 10 ** (value_exponent - floor)


def _render(total: int, exponent: int) -> str:
    sign = "-" if total < 0 else ""
    digits = str(abs(total))
    if exponent >= 0:
        return f"{sign}{digits}{'0' * exponent}"
    point = len(digits) + exponent
    if point <= 0:
        return f"{sign}0.{'0' * -point}{digits}"
    return f"{sign}{digits[:point]}.{digits[point:]}"


def _exact_add(*values: str) -> str:
    total, exponent = _exact_sum(*values)
    return _render(total, exponent)


_WIRE_DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]{0,37})(?:\.[0-9]{1,38})?")
_MONTH_TOKENS: dict[str, int] = {
    "jan": 1,
    "feb": 2,
    "mar": 3,
    "apr": 4,
    "may": 5,
    "jun": 6,
    "jul": 7,
    "aug": 8,
    "sep": 9,
    "sept": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}


def _month(value: str, code: str) -> int:
    text = value.strip().casefold()
    if text.isdigit() and 1 <= int(text) <= 12:
        return int(text)
    if text in _MONTH_TOKENS:
        return _MONTH_TOKENS[text]
    raise PackageEError(f"{code}: the month token is not an unambiguous month")


def _records(
    raw: bytes,
    columns: tuple[str, ...],
    byte_limit: int,
    record_limit: int,
    code: str,
) -> list[list[str]]:
    if type(raw) is not bytes:
        raise PackageEError(f"{code}_INPUT: the file is bytes")
    if not raw or len(raw) > byte_limit:
        raise PackageEError(f"{code}_SIZE: the file is empty or exceeds the byte bound")
    try:
        text = raw.decode("utf-8").removeprefix("\ufeff")
    except UnicodeDecodeError:
        raise PackageEError(f"{code}_DECODE: the file is not valid UTF-8") from None
    try:
        parsed = list(csv.reader(io.StringIO(text, newline="")))
    except csv.Error:
        raise PackageEError(f"{code}_PARSE: the file is not bounded CSV") from None
    if len(parsed) > record_limit:
        raise PackageEError(f"{code}_RECORD_LIMIT: too many CSV records")
    if not parsed or tuple(field.strip() for field in parsed[0]) != columns:
        raise PackageEError(f"{code}_COLUMNS: header names/order do not match the audited schema")
    return [record for record in parsed[1:] if record]


def _seed_decimal(value: str, code: str) -> str:
    text = value.strip()
    if _WIRE_DECIMAL.fullmatch(text) is None:
        raise PackageEError(f"{code}: the value is not a plain wire decimal")
    return text


def _uncovered(requested: DateRange, covered: Set[date], code: str) -> tuple[DateRange, ...]:
    """Explicit unvalued calendar days; never an inferred market closure."""
    span = (requested.end - requested.start).days
    if span > 366:
        raise PackageEError(f"{code}: the requested window exceeds the bounded span")
    return tuple(
        DateRange(day, day)
        for index in range(span + 1)
        if (day := requested.start + timedelta(days=index)) not in covered
    )


def _validate_fii_dii_window(requested: DateRange) -> None:
    if (requested.end - requested.start).days >= FII_DII_BACKFILL_MAX_DAYS:
        raise PackageEError(
            f"{FII_DII_WINDOW_CODE}: the requested range is limited to "
            f"{FII_DII_BACKFILL_MAX_DAYS} calendar days"
        )


# --- NSE FII/DII cash report (ING1.27) ----------------------------------------------

FII_DII_HOST = "www.nseindia.in"
FII_DII_URL = f"https://{FII_DII_HOST}/api/fiidiiTradeReact"
FII_DII_BYTES_LIMIT = 256 * 1024
FII_DII_RECORD_LIMIT = 4_096
FII_DII_MAPPING_VERSION = "nse_fiidii_cash_columns_v1"
FII_DII_SOURCE_REF = "nse_fiidii_trade_react_json"
FII_DII_RAW_MEMBER = "raw/fiidii_trade_react.json"
FII_DII_TASK = TaskKey("flows_cash", "nse", "local_direct")
FII_DII_SUBJECT = {"kind": "flow_scope", "namespace": "nse", "key": "cash_market"}
FII_DII_WINDOW_CODE = "NSE_FII_DII_WINDOW"
FII_DII_BACKFILL_MAX_DAYS = 30

_FII_DII_KEYS = frozenset({"category", "date", "buyValue", "sellValue", "netValue"})
_FII_DII_ISO_DAY = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})")
_FII_DII_TEXT_DAY = re.compile(r"([0-9]{1,2})-([A-Za-z]+)-([0-9]{4})")
_FII_DII_SLASH_ISO = re.compile(r"([0-9]{4})/([0-9]{1,2})/([0-9]{1,2})")
_FII_DII_SLASH_DAY = re.compile(r"([0-9]{1,2})/([0-9]{1,2})/([0-9]{4})")
_FII_DII_GROUPED = re.compile(r"-?[0-9]{1,3}(?:,[0-9]{3})+(?:\.[0-9]{1,38})?")


@dataclass(frozen=True, slots=True)
class FiiDiiDay:
    """One session's gross buy/sell/net per participant, in source wire text."""

    day: date
    fii_buy: str
    fii_sell: str
    fii_net: str
    dii_buy: str
    dii_sell: str
    dii_net: str


@dataclass(frozen=True, slots=True)
class NseFiiDiiReport:
    days: tuple[FiiDiiDay, ...]


def _participant(category: object) -> str:
    if type(category) is not str:
        raise PackageEError("NSE_FII_DII_CATEGORY: a category label is text")
    label = category.strip()
    if "DII" in label:
        return "dii"
    if "FII" in label or "FPI" in label:
        return "fii"
    raise PackageEError("NSE_FII_DII_CATEGORY: an unrecognized category is never skipped")


def _report_day(value: object) -> date:
    if type(value) is not str:
        raise PackageEError("NSE_FII_DII_DATE: a report date is text")
    text = value.strip()
    match = _FII_DII_ISO_DAY.fullmatch(text)
    if match is not None:
        year, month, day = (int(match.group(index)) for index in (1, 2, 3))
    else:
        match = _FII_DII_SLASH_ISO.fullmatch(text)
        if match is not None:
            year, month, day = (int(match.group(index)) for index in (1, 2, 3))
        else:
            match = _FII_DII_SLASH_DAY.fullmatch(text)
            if match is not None:
                day, month, year = (int(match.group(index)) for index in (1, 2, 3))
            else:
                match = _FII_DII_TEXT_DAY.fullmatch(text)
                if match is None:
                    raise PackageEError(
                        "NSE_FII_DII_DATE: the date is not a documented report form"
                    )
                day, month, year = (
                    int(match.group(1)),
                    _month(match.group(2), "NSE_FII_DII_DATE"),
                    int(match.group(3)),
                )
    try:
        return date(year, month, day)
    except ValueError:
        raise PackageEError("NSE_FII_DII_DATE: the report date is not a calendar date") from None


def _wire_value(value: object) -> str:
    if type(value) is int:
        text = str(value)
    elif type(value) is Decimal:
        if not value.is_finite():
            raise PackageEError("NSE_FII_DII_VALUE: a flow value is a finite number")
        text = format(value, "f")
    elif type(value) is str:
        text = value.strip()
        if _FII_DII_GROUPED.fullmatch(text):
            text = text.replace(",", "")
    else:
        raise PackageEError("NSE_FII_DII_VALUE: a flow value is a number or decimal text")
    if _WIRE_DECIMAL.fullmatch(text) is None:
        raise PackageEError("NSE_FII_DII_VALUE: a flow value is not a wire decimal")
    return text


def _checked_session(day: date, record: Mapping[str, tuple[str, str, str]]) -> FiiDiiDay:
    for participant, (buy, sell, net) in record.items():
        if Decimal(buy) < 0 or Decimal(sell) < 0:
            raise PackageEError(
                f"NSE_FII_DII_GROSS: report date {day.isoformat()} has a negative gross value"
            )
        total, exponent = _exact_sum(buy, _negated(sell))
        if not _exact_equals(net, total, exponent):
            raise PackageEError(
                f"NSE_FII_DII_NET: report date {day.isoformat()} {participant} net must equal "
                "buy - sell at wire scale"
            )
    return FiiDiiDay(
        day=day,
        fii_buy=record["fii"][0],
        fii_sell=record["fii"][1],
        fii_net=record["fii"][2],
        dii_buy=record["dii"][0],
        dii_sell=record["dii"][1],
        dii_net=record["dii"][2],
    )


def parse_fii_dii_cash_report(raw: bytes) -> NseFiiDiiReport:
    """Parse one retained NSE FII/DII cash report; the caller owns provenance.

    The accepted layout is exactly the documented report: a bounded JSON
    list of records carrying the five documented keys, one FII-labelled and
    one DII-labelled record per date, and both participants present. Values
    keep the source's own wire text (comma grouping stripped only as a
    presentation detail); gross/net consistency is verified, never repaired,
    and any other layout is rejected, not reinterpreted.
    """
    if type(raw) is not bytes:
        raise PackageEError("NSE_FII_DII_INPUT: the raw report must be bytes")
    if not raw or len(raw) > FII_DII_BYTES_LIMIT:
        raise PackageEError("NSE_FII_DII_SIZE: the report is empty or exceeds the byte bound")
    try:
        payload = contract.strict_json(raw, parse_float=Decimal)
    except ValueError as exc:
        raise PackageEError(f"NSE_FII_DII_JSON: {exc}") from None
    if type(payload) is not list or not 1 <= len(payload) <= FII_DII_RECORD_LIMIT:
        raise PackageEError("NSE_FII_DII_SHAPE: the report is a bounded non-empty JSON list")
    days: dict[date, dict[str, tuple[str, str, str]]] = {}
    for item in payload:
        if type(item) is not dict or set(item) != _FII_DII_KEYS:
            raise PackageEError("NSE_FII_DII_RECORD: a record carries exactly the documented keys")
        participant = _participant(item["category"])
        day = _report_day(item["date"])
        values: tuple[str, str, str] = (
            _wire_value(item["buyValue"]),
            _wire_value(item["sellValue"]),
            _wire_value(item["netValue"]),
        )
        record = days.setdefault(day, {})
        if participant in record:
            raise PackageEError(
                f"NSE_FII_DII_DUPLICATE: report date {day.isoformat()} repeats a participant label"
            )
        record[participant] = values
    sessions = []
    for day in sorted(days):
        record = days[day]
        if set(record) != {"fii", "dii"}:
            raise PackageEError(
                f"NSE_FII_DII_PARTIAL: report date {day.isoformat()} needs one FII and one DII "
                "record"
            )
        sessions.append(_checked_session(day, record))
    return NseFiiDiiReport(tuple(sessions))


def fii_dii_cash_rows(
    report: NseFiiDiiReport, *, evidence: str, fetched_at: datetime
) -> list[contract.Document]:
    """Project one parsed report into portable session observations.

    The market scope comes from the route itself (the NSE cash-market
    FII/DII trading-activity report); the source supplies no revision
    marker, so ``revision_status`` stays ``unknown`` and ``published_at``
    stays unset rather than being taken from download time. ``total_net``
    is the exact wire-scale sum of the preserved participant nets.
    """
    fetched = _utc(fetched_at, "NSE_FII_DII_FETCH_TIME")
    if fetched is None:
        raise PackageEError("NSE_FII_DII_FETCH_TIME: a live report records its fetch time")
    return [
        {
            "schema_version": 1,
            **FII_DII_TASK.fields(),
            "frequency": "session",
            "unit": "inr_crore",
            "basis": "cash_market",
            "subject": dict(FII_DII_SUBJECT),
            "provider_key": "fiidiiTradeReact",
            "observation_key": "fii_dii_cash",
            "observed": {"start": session.day.isoformat(), "end": session.day.isoformat()},
            "session_timezone": "Asia/Kolkata",
            "published_at": None,
            "fetched_at": fetched,
            "observed_at": None,
            "evidence": evidence,
            "revision": 0,
            "revision_status": "unknown",
            "data_class": "observed",
            "quality": "passed",
            "values": {
                "fii_buy": session.fii_buy,
                "fii_sell": session.fii_sell,
                "fii_net": session.fii_net,
                "dii_buy": session.dii_buy,
                "dii_sell": session.dii_sell,
                "dii_net": session.dii_net,
                "total_net": _exact_add(session.fii_net, session.dii_net),
            },
        }
        for session in report.days
    ]


GROWW_CASH_HOST = "groww.in"
GROWW_CASH_URL = f"https://{GROWW_CASH_HOST}/fii-dii-data"
GROWW_CASH_SOURCE = "groww_cash_dashboard_html"
GROWW_CASH_MEMBER = "raw/groww_cash_dashboard.html"
GROWW_CASH_BYTES_LIMIT = 256 * 1024
_GROWW_CASH_TASK = TaskKey("flows_cash", "groww", "local_direct")


def build_groww_cash_candidate(
    raw: bytes,
    *,
    requested: DateRange,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Use the public trading-session snapshot with a separate reported scope."""
    from bs4 import BeautifulSoup

    _validate_fii_dii_window(requested)
    if not 0 < len(raw) <= GROWW_CASH_BYTES_LIMIT:
        raise PackageEError("GROWW_CASH_BYTES")
    embedded = BeautifulSoup(raw, "html.parser").find_all("script", id="__NEXT_DATA__")
    if len(embedded) != 1 or embedded[0].get("type") != "application/json":
        raise PackageEError("GROWW_CASH_PAGE")
    try:
        data = contract.strict_json(embedded[0].get_text().encode(), parse_float=Decimal)
        records = data["props"]["pageProps"]["initialData"]
    except (ValueError, KeyError, TypeError):
        raise PackageEError("GROWW_CASH_PAGE") from None
    if not isinstance(records, list) or not 0 < len(records) <= 60:
        raise PackageEError("GROWW_CASH_PAGE")
    sessions = {}
    fields = ("grossBuy", "grossSell", "netBuySell")
    for record in records:
        if not isinstance(record, dict) or set(record) != {"date", "fii", "dii"}:
            raise PackageEError("GROWW_CASH_ROW")
        day = _report_day(record["date"])
        if day in sessions or record["date"] != day.isoformat():
            raise PackageEError("GROWW_CASH_DATE")
        parties = {}
        for key in ("fii", "dii"):
            party = record[key]
            if not isinstance(party, dict) or party.keys() != set(fields):
                raise PackageEError("GROWW_CASH_ROW")
            parties[key] = (
                _wire_value(party["grossBuy"]),
                _wire_value(party["grossSell"]),
                _wire_value(party["netBuySell"]),
            )
        sessions[day] = _checked_session(day, parties)
    covered = {day for day in sessions if requested.start <= day <= requested.end}
    if not covered:
        raise PackageEError("GROWW_CASH_WINDOW_UNAVAILABLE")
    rows = fii_dii_cash_rows(
        NseFiiDiiReport(tuple(sessions[day] for day in sorted(covered))),
        evidence=sha256(raw).hexdigest(),
        fetched_at=fetched_at,
    )
    return build_package_e_candidate(
        task=_GROWW_CASH_TASK,
        rows=[
            row
            | _GROWW_CASH_TASK.fields()
            | dict(
                subject=dict(kind="flow_scope", namespace="groww", key="cash_reported_scope"),
                provider_key="groww_cash_dashboard",
                quality="warning",
            )
            for row in rows
        ],
        raw_members={GROWW_CASH_MEMBER: (raw, "text/html")},
        requested=requested,
        partition_id="groww_cash_dashboard",
        scope="groww_reported_cash_scope_unverified",
        source_ref=GROWW_CASH_SOURCE,
        mapping_version="groww_cash_dashboard_v1",
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=_uncovered(requested, covered, "GROWW_CASH_WINDOW"),
    )


def fetch_fii_dii_cash_report(
    store: BlobStore, *, open_response: OpenResponse, timeout: float = 10
) -> FetchReceipt:
    """Retain one report only if its documented JSON shape parses.

    One unauthenticated request through the existing bounded transport: the
    fixed ``www.nseindia.in`` host, no query string, no credentials, no
    retries or redirects. A retained receipt is evidence, not acceptance.
    """

    def validate(path: Path) -> None:
        parse_fii_dii_cash_report(path.read_bytes())

    return Downloader(store, frozenset({FII_DII_HOST}), open_response=open_response).fetch(
        FII_DII_URL,
        "application/json",
        limit=FII_DII_BYTES_LIMIT,
        validate=validate,
        timeout=timeout,
        total_timeout=max(timeout, 20.0),
        package_e_query="nse_fiidii_cash",
    )


def fii_dii_cash_correction_rows(
    prior_rows: Sequence[contract.Document], report_rows: Sequence[contract.Document]
) -> list[contract.Document]:
    """Select and stamp the sessions a revised report actually corrects.

    A revision corrects only report dates whose source values changed:
    unchanged sessions are not re-sent, a new report date cannot ride along
    inside a correction, and a dropped report date needs operator review
    instead of a silent fix.
    """
    fields = ("fii_buy", "fii_sell", "fii_net", "dii_buy", "dii_sell", "dii_net")
    prior: dict[tuple[str, str, str], contract.Document] = {}
    for row in prior_rows:
        if row.get("dataset_id") != "flows_cash" or "observation_key" not in row:
            raise PackageEError("NSE_FII_DII_PRIOR_ROW: prior rows must be FII/DII cash rows")
        key = (row["observation_key"], row["observed"]["start"], row["observed"]["end"])
        if key in prior:
            raise PackageEError("NSE_FII_DII_PRIOR_ROW: a duplicate prior observation")
        prior[key] = row
    corrections: list[contract.Document] = []
    present: set[tuple[str, str, str]] = set()
    for row in report_rows:
        key = (row["observation_key"], row["observed"]["start"], row["observed"]["end"])
        present.add(key)
        old = prior.get(key)
        if old is None:
            raise PackageEError(
                "NSE_FII_DII_UNEXPECTED_NEW: a correction cannot introduce a new report date"
            )
        if tuple(row["values"][field] for field in fields) == tuple(
            old["values"][field] for field in fields
        ):
            continue
        corrections.append({**row, "revision": old["revision"] + 1, "revision_status": "corrected"})
    if any(key not in present for key in prior):
        raise PackageEError(
            "NSE_FII_DII_PRIOR_ROW_NOT_IN_REPORT: the revised report dropped a prior report date"
        )
    if not corrections:
        raise PackageEError("NSE_FII_DII_NOTHING_CORRECTED: the revision changed no source values")
    return corrections


def _require_correction_window(
    prior_rows: Sequence[contract.Document], requested: DateRange
) -> None:
    """A correction window must cover every parent row it can correct.

    Without this check, a window narrower than the parent's rows would
    report an honest in-report session as "dropped by the revised report".
    Malformed prior rows are left to :func:`fii_dii_cash_correction_rows`,
    which raises the precise shape error.
    """
    for row in prior_rows:
        observed = row.get("observed")
        if (
            row.get("dataset_id") != "flows_cash"
            or not isinstance(observed, dict)
            or not isinstance(observed.get("start"), str)
            or not isinstance(observed.get("end"), str)
        ):
            continue
        if not (
            requested.start.isoformat() <= observed["start"]
            and observed["end"] <= requested.end.isoformat()
        ):
            raise PackageEError(
                f"{FII_DII_WINDOW_CODE}: a correction window covers every parent row"
            )


def build_fii_dii_cash_candidate(
    raw: bytes,
    *,
    requested: DateRange,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
    kind: str = "baseline",
    parent: contract.Document | None = None,
    prior_rows: Sequence[contract.Document] | None = None,
) -> CandidatePackage:
    """Build one private local_direct candidate from retained report bytes.

    The report is a rolling multi-date window, so it may carry sessions
    beyond the requested one: baselines and deltas carry only the sessions
    that lie inside the requested window — out-of-window sessions stay in
    the retained raw member, never re-emitted — and a report with no
    session inside the window is an explicit error, never an empty success.
    A correction (``parent`` manifest plus ``prior_rows``) carries only the
    in-window sessions whose values the revised report changed, stamped as
    explicit corrections; the window must cover every parent row.
    Requested-but-unvalued calendar days are recorded as partition
    ``missing`` entries — explicit unknowns, never an inferred market
    closure — and coverage stays partial with unknown universe.
    Publication, scheduling and canonical acceptance stay out of scope.
    """
    _validate_fii_dii_window(requested)
    if kind not in {"baseline", "delta", "correction"}:
        raise PackageEError("NSE_FII_DII_KIND: baseline, delta or correction only")
    if (kind == "baseline") != (parent is None):
        raise PackageEError("NSE_FII_DII_PARENT: only baselines stand alone")
    if (kind == "correction") != (prior_rows is not None):
        raise PackageEError("NSE_FII_DII_CORRECTION_INPUT: corrections need the parent's rows")
    report = parse_fii_dii_cash_report(raw)
    sessions = tuple(
        session for session in report.days if requested.start <= session.day <= requested.end
    )
    if kind != "correction" and not sessions:
        raise PackageEError(
            f"{FII_DII_WINDOW_CODE}: the report carries no session inside the requested window"
        )
    rows = fii_dii_cash_rows(
        NseFiiDiiReport(days=sessions),
        evidence=sha256(raw).hexdigest(),
        fetched_at=fetched_at,
    )
    if kind == "correction" and prior_rows is not None:
        _require_correction_window(prior_rows, requested)
        rows = fii_dii_cash_correction_rows(prior_rows, rows)
    covered = {date.fromisoformat(row["observed"]["start"]) for row in rows}
    return build_package_e_candidate(
        task=FII_DII_TASK,
        rows=rows,
        raw_members={FII_DII_RAW_MEMBER: (raw, "application/json")},
        requested=requested,
        partition_id="nse_fii_dii_cash",
        scope="nse_cash_market_fii_dii",
        source_ref=FII_DII_SOURCE_REF,
        mapping_version=FII_DII_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        kind=kind,
        parent=parent,
        missing=_uncovered(requested, covered, FII_DII_WINDOW_CODE),
    )


def verify_fii_dii_cash_package(
    manifest: contract.Document,
    members: Mapping[str, bytes],
    registry: contract.Document,
    *,
    prior_rows: Sequence[contract.Document] | None = None,
) -> None:
    """Re-derive the package from its own retained raw report before import.

    A baseline or delta must rebuild byte-for-byte from the raw report alone,
    so normalized-as-raw or hand-edited normalized bytes cannot pass. A
    correction additionally needs the parent's retained rows to re-derive
    exactly the changed sessions; ancestry and CAS stay caller-owned.
    """
    if set(members) != {FII_DII_RAW_MEMBER, NORMALIZED_MEMBER}:
        raise PackageEError("NSE_FII_DII_MEMBERS: the package carries exactly raw and normalized")
    if (
        manifest.get("source_ref") != FII_DII_SOURCE_REF
        or manifest.get("mapping_version") != FII_DII_MAPPING_VERSION
        or manifest.get("fetched_at") is None
    ):
        raise PackageEError("NSE_FII_DII_MEMBERS: this is not an NSE FII/DII cash package")
    if (manifest.get("kind") == "correction") != (prior_rows is not None):
        raise PackageEError("NSE_FII_DII_VERIFY_INPUT: corrections need the parent's retained rows")
    rows = rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(manifest, rows, registry)
    [partition] = manifest["partitions"]
    requested = DateRange(
        date.fromisoformat(partition["expected_range"]["start"]),
        date.fromisoformat(partition["expected_range"]["end"]),
    )
    parent = None
    if manifest["kind"] != "baseline":
        parent = {
            **{field: manifest[field] for field in LINEAGE_NAMESPACE},
            "snapshot_id": manifest["parent_id"],
            "base_id": manifest["base_id"],
            "sequence": manifest["sequence"] - 1,
        }
    rebuilt = build_fii_dii_cash_candidate(
        members[FII_DII_RAW_MEMBER],
        requested=requested,
        fetched_at=contract.instant(manifest["fetched_at"]),
        created_at=contract.instant(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
        kind=manifest["kind"],
        parent=parent,
        prior_rows=prior_rows,
    )
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise PackageEError(
            "NSE_FII_DII_EVIDENCE_MISMATCH: normalized bytes are not the parser's projection of "
            "the raw report"
        )


# --- Audited FPI monthly seed (ING1.29) ----------------------------------------------

FPI_SEED_TASK = TaskKey("flows_fpi_monthly", "unknown_origin", "historical_seed")
FPI_SEED_COLUMNS = (
    "Year",
    "Month",
    "Equity_Net_Cr",
    "Debt_Net_Cr",
    "Total_Net_Cr",
    "Source",
)
FPI_SEED_SOURCE_LABEL = "NSDL"
FPI_SEED_BYTES_LIMIT = 512 * 1024
FPI_SEED_RECORD_LIMIT = 2_048
FPI_SEED_MAPPING_VERSION = "fork_fpi_monthly_columns_v1"
FPI_SEED_SOURCE_REF = "fork_fpi_monthly_history_csv"
FPI_SEED_RAW_MEMBER = "raw/fpi_monthly_history.csv"
FPI_SEED_SUBJECT = {"kind": "flow_scope", "namespace": "nsdl", "key": "fpi_monthly_net"}


@dataclass(frozen=True, slots=True)
class FpiMonthlySeed:
    """Quarantined monthly rows plus interior months the seed does not value."""

    rows: tuple[contract.Document, ...]
    missing: tuple[DateRange, ...]


def read_fpi_monthly_seed(raw: bytes) -> FpiMonthlySeed:
    """Normalize the audited monthly-FPI seed CSV into quarantined rows.

    The seed's own ``Source`` label must read ``NSDL`` exactly; rows keep the
    claimed monthly series identity while the ``unknown_origin`` provider
    records that no authoritative NSDL revision or scope has been
    established. Monthly periods are aligned to real calendar boundaries,
    duplicates are rejected, interior months without a seed row are
    returned as explicit ``missing`` periods instead of being silently
    skipped, and the equity/debt/total identity is verified at exact wire
    scale — an internally inconsistent seed row is rejected with its period,
    never silently repaired or forward-filled into daily flows.
    """
    records = _records(
        raw, FPI_SEED_COLUMNS, FPI_SEED_BYTES_LIMIT, FPI_SEED_RECORD_LIMIT, "FPI_SEED"
    )
    evidence = sha256(raw).hexdigest()
    rows: list[contract.Document] = []
    seen: set[tuple[int, int]] = set()
    for record in records:
        if len(record) != len(FPI_SEED_COLUMNS):
            raise PackageEError("FPI_SEED_ROW: a seed row must have exactly the columns")
        year_text, month_text = record[0].strip(), record[1].strip()
        if not re.fullmatch(r"[0-9]{4}", year_text) or not 1900 <= int(year_text) <= 2100:
            raise PackageEError("FPI_SEED_YEAR: the year is not a plausible calendar year")
        year, month = int(year_text), _month(month_text, "FPI_SEED_MONTH")
        if record[5].strip() != FPI_SEED_SOURCE_LABEL:
            raise PackageEError(
                "FPI_SEED_SOURCE: the audited seed carries the documented NSDL source label"
            )
        equity = _seed_decimal(record[2], "FPI_SEED_VALUE")
        debt = _seed_decimal(record[3], "FPI_SEED_VALUE")
        total = _seed_decimal(record[4], "FPI_SEED_VALUE")
        exact, exponent = _exact_sum(equity, debt)
        if not _exact_equals(total, exact, exponent):
            raise PackageEError(
                f"FPI_SEED_TOTAL: {year}-{month:02d} total must equal equity + debt at wire scale"
            )
        if (year, month) in seen:
            raise PackageEError(f"FPI_SEED_DUPLICATE: {year}-{month:02d} appears twice")
        seen.add((year, month))
        rows.append(
            {
                "schema_version": 1,
                **FPI_SEED_TASK.fields(),
                "frequency": "month",
                "unit": "inr_crore",
                "basis": "fpi_net",
                "subject": dict(FPI_SEED_SUBJECT),
                "provider_key": "fpi_monthly_history",
                "observation_key": "net_investment",
                "observed": {
                    "start": date(year, month, 1).isoformat(),
                    "end": date(year, month, monthrange(year, month)[1]).isoformat(),
                },
                "session_timezone": None,
                "published_at": None,
                "fetched_at": None,
                "observed_at": None,
                "evidence": evidence,
                "revision": 0,
                "revision_status": "unknown",
                "data_class": "observed",
                "quality": "warning",
                "values": {"equity_net": equity, "debt_net": debt, "total_net": total},
            }
        )
    if not rows:
        raise PackageEError("FPI_SEED_EMPTY: the seed carries at least one month")
    return FpiMonthlySeed(
        rows=tuple(rows),
        missing=_fpi_missing_months(seen),
    )


def _fpi_missing_months(seen: Set[tuple[int, int]]) -> tuple[DateRange, ...]:
    """Interior months without a seed row, as explicit missing periods."""
    first = min(seen)
    last = max(seen)
    missing: list[DateRange] = []
    for index in range(first[0] * 12 + first[1] - 1, last[0] * 12 + last[1] - 1):
        year, offset = divmod(index, 12)
        month = offset + 1
        if (year, month) in seen:
            continue
        missing.append(
            DateRange(date(year, month, 1), date(year, month, monthrange(year, month)[1]))
        )
    return tuple(missing)


def build_fpi_monthly_seed_candidate(
    raw: bytes,
    *,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Package the audited seed as one private, unattributed baseline.

    The requested window is derived from the seed's own observed span, and
    interior months the seed does not value are recorded as explicit
    ``missing`` periods rather than silently skipped.
    """
    seed = read_fpi_monthly_seed(raw)
    starts = [row["observed"]["start"] for row in seed.rows]
    ends = [row["observed"]["end"] for row in seed.rows]
    requested = DateRange(date.fromisoformat(min(starts)), date.fromisoformat(max(ends)))
    return build_package_e_candidate(
        task=FPI_SEED_TASK,
        rows=seed.rows,
        raw_members={FPI_SEED_RAW_MEMBER: (raw, "text/csv")},
        requested=requested,
        partition_id="fpi_monthly_seed",
        scope="claimed_nsdl_fpi_monthly_net",
        source_ref=FPI_SEED_SOURCE_REF,
        mapping_version=FPI_SEED_MAPPING_VERSION,
        fetched_at=None,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=seed.missing,
    )


def verify_fpi_monthly_seed_package(
    manifest: contract.Document,
    members: Mapping[str, bytes],
    registry: contract.Document,
) -> None:
    """Re-derive the seed package from its retained CSV member before import."""
    if set(members) != {FPI_SEED_RAW_MEMBER, NORMALIZED_MEMBER}:
        raise PackageEError("FPI_SEED_MEMBERS: the package carries exactly raw and normalized")
    if (
        manifest.get("source_ref") != FPI_SEED_SOURCE_REF
        or manifest.get("mapping_version") != FPI_SEED_MAPPING_VERSION
    ):
        raise PackageEError("FPI_SEED_MEMBERS: this is not an audited FPI monthly seed package")
    rows = rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(manifest, rows, registry)
    rebuilt = build_fpi_monthly_seed_candidate(
        members[FPI_SEED_RAW_MEMBER],
        created_at=contract.instant(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise PackageEError(
            "FPI_SEED_EVIDENCE_MISMATCH: normalized bytes are not the reader's projection of "
            "the retained seed"
        )


# --- Tigzig-distributed NSDL daily FPI history (ING1.29) ------------------------------

TIGZIG_FPI_DAILY_TASK = TaskKey("flows_fpi_daily", "nsdl", "local_direct")
TIGZIG_FPI_DAILY_BYTES_LIMIT = 8 * 1024 * 1024
TIGZIG_FPI_DAILY_SOURCE_REF = "tigzig_tremor_india_fpi_daily_csv"
TIGZIG_FPI_DAILY_MAPPING_VERSION = "tigzig_nsdl_fpi_daily_columns_v1"
TIGZIG_FPI_DAILY_SUBJECT = {
    "kind": "flow_scope",
    "namespace": "nsdl",
    "key": "fpi_daily_net",
}
TIGZIG_FPI_DAILY_RAW_MEMBER = "raw/tigzig_india_fpi_daily.csv"
TIGZIG_FPI_DAILY_URL = "https://api.tigzig.com/downloads/tremor_india_fpi_daily.csv"
TIGZIG_FPI_DAILY_HOST = "api.tigzig.com"
TIGZIG_FPI_BACKFILL_MAX_DAYS = 30
_TIGZIG_FPI_DAILY_COLUMNS = (
    "trading_date",
    "nsdl_reporting_date",
    "more_trading_days",
    "total_net_inr_crore",
    "total_net_usd_million",
    "equity_net_inr_crore",
    "equity_net_usd_million",
    "debt_net_inr_crore",
    "debt_net_usd_million",
    "debt_general_net_inr_crore",
    "debt_general_net_usd_million",
    "debt_vrr_net_inr_crore",
    "debt_vrr_net_usd_million",
    "debt_far_net_inr_crore",
    "debt_far_net_usd_million",
    "hybrid_net_inr_crore",
    "hybrid_net_usd_million",
    "mutual_funds_net_inr_crore",
    "mutual_funds_net_usd_million",
    "aif_net_inr_crore",
    "aif_net_usd_million",
    "equity_buy_inr_crore",
    "equity_sell_inr_crore",
    "equity_exchange_net_inr_crore",
    "equity_primary_net_inr_crore",
    "nsdl_usdinr_rate",
)
_TIGZIG_FPI_DAILY_REQUIRED = frozenset(
    {
        "total_net_inr_crore",
        "total_net_usd_million",
        "equity_net_inr_crore",
        "equity_net_usd_million",
        "debt_net_inr_crore",
        "debt_net_usd_million",
        "debt_general_net_inr_crore",
        "debt_general_net_usd_million",
        "equity_buy_inr_crore",
        "equity_sell_inr_crore",
        "nsdl_usdinr_rate",
    }
)
_FPI_DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]{0,17})(?:\.[0-9]{1,12})?")
_FPI_DAILY_NUMERIC_COLUMNS = frozenset(_TIGZIG_FPI_DAILY_COLUMNS[3:])


@dataclass(frozen=True, slots=True)
class TigzigFpiDailyEntry:
    """One source entry, which may cover one or several NSDL trading days."""

    trading_date: date
    reporting_date: date
    combined_days: tuple[date, ...]
    values: tuple[tuple[str, str | None], ...]


@dataclass(frozen=True, slots=True)
class TigzigFpiDailyReport:
    """Validated CSV rows, separated by native one-day vs combined-day scope."""

    daily_entries: tuple[TigzigFpiDailyEntry, ...]
    grouped_entries: tuple[TigzigFpiDailyEntry, ...]

    @property
    def grouped_dates(self) -> tuple[date, ...]:
        return tuple(day for entry in self.grouped_entries for day in entry.combined_days)


def parse_tigzig_fpi_daily(raw: bytes) -> TigzigFpiDailyReport:
    """Read Tigzig's NSDL-derived daily CSV without allocating grouped values.

    Rows with ``more_trading_days`` aggregate two or three trading days in
    one NSDL entry. Those rows remain available in the immutable raw member,
    but are returned separately and never projected into the daily series.
    """
    if type(raw) is not bytes or not 0 < len(raw) <= TIGZIG_FPI_DAILY_BYTES_LIMIT:
        raise PackageEError("TIGZIG_FPI_DAILY_SIZE: CSV is empty or exceeds the byte bound")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise PackageEError("TIGZIG_FPI_DAILY_DECODE: CSV must be UTF-8") from None
    try:
        reader = csv.DictReader(io.StringIO(text, newline=""), strict=True)
        if tuple(reader.fieldnames or ()) != _TIGZIG_FPI_DAILY_COLUMNS:
            raise PackageEError("TIGZIG_FPI_DAILY_COLUMNS: header does not match the pinned layout")
        daily: list[TigzigFpiDailyEntry] = []
        grouped: list[TigzigFpiDailyEntry] = []
        prior_trading_date: date | None = None
        prior_covered_date: date | None = None
        seen_dates: set[date] = set()
        grouped_dates: set[date] = set()
        for record in reader:
            if len(daily) + len(grouped) >= PACKAGE_E_ROW_LIMIT:
                raise PackageEError("TIGZIG_FPI_DAILY_ROWS: CSV exceeds the row limit")
            if None in record or any(value is None for value in record.values()):
                raise PackageEError("TIGZIG_FPI_DAILY_ROW: CSV row has the wrong column count")
            try:
                trading_date = date.fromisoformat(record["trading_date"])
                reporting_date = date.fromisoformat(record["nsdl_reporting_date"])
            except (TypeError, ValueError):
                raise PackageEError(
                    "TIGZIG_FPI_DAILY_DATE: dates must use ISO YYYY-MM-DD"
                ) from None
            if (
                (prior_trading_date is not None and trading_date <= prior_trading_date)
                or trading_date in seen_dates
                or reporting_date < trading_date
            ):
                raise PackageEError(
                    "TIGZIG_FPI_DAILY_DATE_ORDER: source dates are invalid or unordered"
                )
            if prior_covered_date is not None and trading_date <= prior_covered_date:
                raise PackageEError(
                    "TIGZIG_FPI_DAILY_GROUP: grouped dates cross a later source entry"
                )
            prior_trading_date = trading_date
            seen_dates.add(trading_date)
            extra_tokens = (
                tuple(record["more_trading_days"].split(";")) if record["more_trading_days"] else ()
            )
            if len(extra_tokens) > 2 or any(not token for token in extra_tokens):
                raise PackageEError("TIGZIG_FPI_DAILY_GROUP: expected at most two additional dates")
            try:
                combined_days = tuple(date.fromisoformat(token) for token in extra_tokens)
            except ValueError:
                raise PackageEError(
                    "TIGZIG_FPI_DAILY_GROUP: grouped dates must be ISO dates"
                ) from None
            all_days = (trading_date, *combined_days)
            if any(
                day <= trading_date
                or (index > 1 and day <= all_days[index - 1])
                or day in seen_dates
                or day in grouped_dates
                for index, day in enumerate(all_days)
                if index
            ):
                raise PackageEError(
                    "TIGZIG_FPI_DAILY_GROUP: grouped dates overlap or are unordered"
                )
            grouped_dates.update(combined_days)
            prior_covered_date = all_days[-1]
            values: list[tuple[str, str | None]] = []
            for column in _TIGZIG_FPI_DAILY_COLUMNS[3:]:
                number = record[column]
                if not number:
                    if column in _TIGZIG_FPI_DAILY_REQUIRED:
                        raise PackageEError(
                            "TIGZIG_FPI_DAILY_VALUE: a required reported amount is blank"
                        )
                    values.append((column, None))
                    continue
                if _FPI_DECIMAL.fullmatch(number) is None or not Decimal(number).is_finite():
                    raise PackageEError("TIGZIG_FPI_DAILY_VALUE: a numeric field is malformed")
                values.append((column, number))
            entry = TigzigFpiDailyEntry(
                trading_date,
                reporting_date,
                tuple(all_days) if combined_days else (),
                tuple(values),
            )
            (grouped if combined_days else daily).append(entry)
    except csv.Error:
        raise PackageEError("TIGZIG_FPI_DAILY_CSV: malformed CSV encoding") from None
    if not daily and not grouped:
        raise PackageEError("TIGZIG_FPI_DAILY_EMPTY: CSV has no data rows")
    if seen_dates & grouped_dates:
        raise PackageEError("TIGZIG_FPI_DAILY_GROUP: a grouped date also has its own source entry")
    return TigzigFpiDailyReport(tuple(daily), tuple(grouped))


def tigzig_fpi_daily_rows(
    report: TigzigFpiDailyReport, *, evidence: str, fetched_at: datetime | None = None
) -> list[contract.Document]:
    """Project only source entries that represent exactly one trading day."""
    fetched = _utc(fetched_at, "TIGZIG_FPI_DAILY_FETCH_TIME")
    rows: list[contract.Document] = []
    for entry in report.daily_entries:
        rows.append(
            {
                "schema_version": 1,
                **TIGZIG_FPI_DAILY_TASK.fields(),
                "subject": dict(TIGZIG_FPI_DAILY_SUBJECT),
                "provider_key": "nsdl_fpi_daily_report_entry",
                "observation_key": "net_investment",
                "observed": {
                    "start": entry.trading_date.isoformat(),
                    "end": entry.trading_date.isoformat(),
                },
                "frequency": "day",
                "unit": "inr_crore",
                "basis": "fpi_net",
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
                    "nsdl_reporting_date": entry.reporting_date.isoformat(),
                    **dict(entry.values),
                },
            }
        )
    return rows


def build_tigzig_fpi_daily_candidate(
    raw: bytes,
    *,
    requested: DateRange | None = None,
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Build a private daily FPI candidate, leaving grouped entries unallocated."""
    report = parse_tigzig_fpi_daily(raw)
    evidence = sha256(raw).hexdigest()
    if requested is not None:
        _validate_tigzig_fpi_window(requested)
    rows = tigzig_fpi_daily_rows(report, evidence=evidence, fetched_at=fetched_at)
    if requested is not None:
        rows = [
            row
            for row in rows
            if requested.start.isoformat() <= row["observed"]["start"] <= requested.end.isoformat()
        ]
    if not rows:
        raise PackageEError("TIGZIG_FPI_DAILY_NO_SINGLE_DAY_ROWS")
    grouped_dates = tuple(
        day
        for day in report.grouped_dates
        if requested is None or requested.start <= day <= requested.end
    )
    source_dates = [entry.trading_date for entry in report.daily_entries]
    source_dates.extend(report.grouped_dates)
    candidate_window = requested or DateRange(min(source_dates), max(source_dates))
    missing = tuple(DateRange(day, day) for day in grouped_dates)
    return build_package_e_candidate(
        task=TIGZIG_FPI_DAILY_TASK,
        rows=rows,
        raw_members={TIGZIG_FPI_DAILY_RAW_MEMBER: (raw, "text/csv")},
        requested=candidate_window,
        partition_id="nsdl_fpi_daily",
        scope="nsdl_fpi_daily_net",
        source_ref=TIGZIG_FPI_DAILY_SOURCE_REF,
        mapping_version=TIGZIG_FPI_DAILY_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=missing,
    )


def _tigzig_fpi_daily_key(row: contract.Document) -> tuple[str, str, str]:
    try:
        return (row["observation_key"], row["observed"]["start"], row["observed"]["end"])
    except (KeyError, TypeError):
        raise PackageEError("TIGZIG_FPI_DAILY_PRIOR_ROW") from None


def _index_tigzig_fpi_daily_rows(
    rows: Sequence[contract.Document], *, prior: bool
) -> dict[tuple[str, str, str], contract.Document]:
    indexed = {}
    for row in rows:
        identity = _tigzig_fpi_daily_key(row)
        if identity in indexed:
            raise PackageEError(
                "TIGZIG_FPI_DAILY_PRIOR_ROW" if prior else "TIGZIG_FPI_DAILY_DUPLICATE"
            )
        if prior and (
            type(row) is not dict
            or row.get("dataset_id") != "flows_fpi_daily"
            or row.get("provider_id") != "nsdl"
            or row.get("acquisition_route") != "local_direct"
            or type(row.get("revision")) is not int
            or row["revision"] < 0
        ):
            raise PackageEError("TIGZIG_FPI_DAILY_PRIOR_ROW")
        indexed[identity] = row
    return indexed


def _tigzig_fpi_daily_values_changed(old: contract.Document, new: contract.Document) -> bool:
    old_values, new_values = old["values"], new["values"]
    if old_values.get("nsdl_reporting_date") != new_values.get("nsdl_reporting_date"):
        return True
    for name in _TIGZIG_FPI_DAILY_COLUMNS[3:]:
        before, after = old_values.get(name), new_values.get(name)
        if before is None or after is None:
            if before != after:
                return True
        elif Decimal(before) != Decimal(after):
            return True
    return False


def _tigzig_fpi_daily_changes(
    prior_rows: Sequence[contract.Document],
    fresh_rows: Sequence[contract.Document],
    grouped_dates: Sequence[date],
) -> tuple[list[contract.Document], list[contract.Document]]:
    """Split a full snapshot into new rows and explicit corrections.

    Missing prior dates are not deletions: if a date moved into a grouped row
    or disappeared from the source snapshot, require review.
    """
    prior = _index_tigzig_fpi_daily_rows(prior_rows, prior=True)
    fresh = _index_tigzig_fpi_daily_rows(fresh_rows, prior=False)

    prior_days = {identity[1] for identity in prior}
    grouped = {day.isoformat() for day in grouped_dates}
    if prior_days & grouped:
        raise PackageEError("TIGZIG_FPI_DAILY_REVIEW_GROUPED")
    absent = prior_days - {identity[1] for identity in fresh}
    if absent:
        raise PackageEError("TIGZIG_FPI_DAILY_REVIEW_DISAPPEARED")

    appended: list[contract.Document] = []
    corrections: list[contract.Document] = []
    for identity, row in fresh.items():
        old = prior.get(identity)
        if old is None:
            appended.append(row)
            continue
        # Compare decimal meaning, not lexical formatting ("1.0" vs "1.00").
        if _tigzig_fpi_daily_values_changed(old, row):
            corrections.append(
                {
                    **row,
                    "revision": old["revision"] + 1,
                    "revision_status": "corrected",
                }
            )
    return appended, corrections


def build_tigzig_fpi_daily_updates(
    raw: bytes,
    *,
    requested: DateRange | None = None,
    parent: contract.Document,
    prior_rows: Sequence[contract.Document],
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> tuple[CandidatePackage, ...]:
    """Build parent-linked delta/correction packages from a later full CSV.

    New dates and changed historical values use separate package kinds. If
    both occur, the correction package follows the delta package in lineage.
    An identical replay returns an empty tuple. Parent rows must represent the
    latest accepted state; no source publication/revision timestamp is inferred.
    """
    report = parse_tigzig_fpi_daily(raw)
    evidence = sha256(raw).hexdigest()
    current = tigzig_fpi_daily_rows(report, evidence=evidence, fetched_at=fetched_at)
    if requested is not None:
        _validate_tigzig_fpi_window(requested)
        current = [
            row
            for row in current
            if requested.start.isoformat() <= row["observed"]["start"] <= requested.end.isoformat()
        ]
        prior_rows = [
            row
            for row in prior_rows
            if requested.start.isoformat() <= row["observed"]["start"] <= requested.end.isoformat()
        ]
    grouped_dates = tuple(
        day
        for day in report.grouped_dates
        if requested is None or requested.start <= day <= requested.end
    )
    appended, corrections = _tigzig_fpi_daily_changes(prior_rows, current, grouped_dates)
    all_dates = [date.fromisoformat(row["observed"]["start"]) for row in current]
    all_dates.extend(grouped_dates)
    if not all_dates:
        raise PackageEError("TIGZIG_FPI_DAILY_NO_SINGLE_DAY_ROWS")
    candidate_window = requested or DateRange(min(all_dates), max(all_dates))
    missing = tuple(DateRange(day, day) for day in grouped_dates)
    packages: list[CandidatePackage] = []
    lineage_parent = parent
    for kind, rows in (("delta", appended), ("correction", corrections)):
        if not rows:
            continue
        candidate = build_package_e_candidate(
            task=TIGZIG_FPI_DAILY_TASK,
            rows=rows,
            raw_members={TIGZIG_FPI_DAILY_RAW_MEMBER: (raw, "text/csv")},
            requested=candidate_window,
            partition_id="nsdl_fpi_daily",
            scope="nsdl_fpi_daily_net",
            source_ref=TIGZIG_FPI_DAILY_SOURCE_REF,
            mapping_version=TIGZIG_FPI_DAILY_MAPPING_VERSION,
            fetched_at=fetched_at,
            created_at=created_at,
            collector_commit=collector_commit,
            registry=registry,
            kind=kind,
            parent=lineage_parent,
            missing=missing,
        )
        packages.append(candidate)
        lineage_parent = candidate.manifest
    return tuple(packages)


def _validate_tigzig_fpi_window(requested: DateRange) -> None:
    if type(requested) is not DateRange or requested.start > requested.end:
        raise PackageEError("TIGZIG_FPI_DAILY_BACKFILL_WINDOW")


def fetch_tigzig_fpi_daily(
    store: BlobStore, *, open_response: OpenResponse, timeout: float = 10
) -> FetchReceipt:
    """Fetch and retain the one fixed Tigzig CSV route after strict parsing."""

    def validate(path: Path) -> None:
        parse_tigzig_fpi_daily(path.read_bytes())

    return Downloader(
        store,
        frozenset({TIGZIG_FPI_DAILY_HOST}),
        open_response=open_response,
    ).fetch(
        TIGZIG_FPI_DAILY_URL,
        "text/csv",
        limit=TIGZIG_FPI_DAILY_BYTES_LIMIT,
        validate=validate,
        timeout=timeout,
        total_timeout=max(timeout, 20.0),
    )


def verify_tigzig_fpi_daily_candidate(
    manifest: contract.Document,
    members: Mapping[str, bytes],
    registry: contract.Document,
    *,
    prior_rows: Sequence[contract.Document] | None = None,
) -> None:
    """Re-derive normalized daily rows from the retained exact CSV member."""
    if (
        manifest.get("source_ref") != TIGZIG_FPI_DAILY_SOURCE_REF
        or manifest.get("mapping_version") != TIGZIG_FPI_DAILY_MAPPING_VERSION
    ):
        raise PackageEError("TIGZIG_FPI_DAILY_MEMBERS: unexpected source or mapping")
    raw_meta = [item for item in manifest["members"] if item["role"] != "normalized"]
    if len(raw_meta) != 1 or raw_meta[0]["path"] not in members:
        raise PackageEError("TIGZIG_FPI_DAILY_MEMBERS: exactly one raw CSV member is required")
    rows = rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(manifest, rows, registry)
    fetched_at = (
        None if manifest.get("fetched_at") is None else contract.instant(manifest["fetched_at"])
    )
    rebuilt_candidates: tuple[CandidatePackage, ...]
    if manifest["kind"] == "baseline":
        if prior_rows is not None:
            raise PackageEError("TIGZIG_FPI_DAILY_VERIFY_INPUT")
        rebuilt_candidates = (
            build_tigzig_fpi_daily_candidate(
                members[raw_meta[0]["path"]],
                requested=DateRange(
                    date.fromisoformat(manifest["partitions"][0]["expected_range"]["start"]),
                    date.fromisoformat(manifest["partitions"][0]["expected_range"]["end"]),
                ),
                fetched_at=fetched_at,
                created_at=contract.instant(manifest["created_at"]),
                collector_commit=manifest["collector_commit"],
                registry=registry,
            ),
        )
    else:
        if prior_rows is None or manifest["kind"] not in {"delta", "correction"}:
            raise PackageEError("TIGZIG_FPI_DAILY_VERIFY_INPUT")
        parent = {
            **{field: manifest[field] for field in LINEAGE_NAMESPACE},
            "snapshot_id": manifest["parent_id"],
            "base_id": manifest["base_id"],
            "sequence": manifest["sequence"] - 1,
        }
        rebuilt_candidates = build_tigzig_fpi_daily_updates(
            members[raw_meta[0]["path"]],
            requested=DateRange(
                date.fromisoformat(manifest["partitions"][0]["expected_range"]["start"]),
                date.fromisoformat(manifest["partitions"][0]["expected_range"]["end"]),
            ),
            parent=parent,
            prior_rows=prior_rows,
            fetched_at=fetched_at,
            created_at=contract.instant(manifest["created_at"]),
            collector_commit=manifest["collector_commit"],
            registry=registry,
        )
    if not any(
        rebuilt.manifest == manifest and rebuilt.members == dict(members)
        for rebuilt in rebuilt_candidates
    ):
        raise PackageEError(
            "TIGZIG_FPI_DAILY_EVIDENCE_MISMATCH: normalized bytes do not match the retained CSV"
        )


# --- NSDL monthly FPI reference report (ING1.29; not a daily series) -------------------

NSDL_FPI_TASK = TaskKey("flows_fpi_monthly", "nsdl", "local_direct")
NSDL_FPI_BYTES_LIMIT = 512 * 1024
NSDL_FPI_CELL_LIMIT = 4_096
NSDL_FPI_MAPPING_VERSION = "nsdl_fpi_yearwise_columns_v1"
NSDL_FPI_SOURCE_REF = "nsdl_fpi_yearwise_rpttype6_html"
NSDL_FPI_SUBJECT = {"kind": "flow_scope", "namespace": "nsdl", "key": "fpi_monthly_net"}
_NSDL_FPI_BANNER = re.compile(r"Monthly FPI Net Investments \(Calendar Year - ([0-9]{4})\)")
_NSDL_FPI_GROUPS = (
    "Equity",
    "Debt",
    "Hybrid",
    "Mutual Funds",
    "Alternative Investment Funds(AIFs)",
    "Total",
)
_NSDL_FPI_SUBCOLUMNS = (
    "Equity",
    "Debt-General Limit",
    "Debt-VRR",
    "Debt-FAR",
    "Hybrid",
    "Equity",
    "Debt",
    "Hybrid",
    "Solution Oriented",
    "Other",
    "AIF",
)
_NSDL_FPI_AS_OF = re.compile(r"\*\* up to ([0-9]{1,2}) ([A-Za-z]+) ([0-9]{4})")
_NSDL_FPI_INTEGER = re.compile(r"-?[0-9]+")


@dataclass(frozen=True, slots=True)
class NsdlFpiValues:
    """The NSDL report's own eleven value columns plus its per-month Total."""

    equity: int
    debt_general_limit: int
    debt_vrr: int
    debt_far: int
    hybrid: int
    mf_equity: int
    mf_debt: int
    mf_hybrid: int
    mf_solution_oriented: int
    mf_other: int
    aif: int
    total: int

    @property
    def debt(self) -> int:
        """The full NSDL debt group: General Limit + VRR + FAR."""
        return self.debt_general_limit + self.debt_vrr + self.debt_far


@dataclass(frozen=True, slots=True)
class NsdlFpiMonth:
    month: int
    provisional: bool
    values: NsdlFpiValues


@dataclass(frozen=True, slots=True)
class NsdlFpiYearwiseReport:
    """One calendar-year NSDL report; the caller owns provenance."""

    year: int
    as_of: date | None
    months: tuple[NsdlFpiMonth, ...]
    year_total: NsdlFpiValues | None


def _nsdl_cells(raw: bytes, code: str) -> list[str]:
    if type(raw) is not bytes:
        raise PackageEError(f"{code}_INPUT: the report page is bytes")
    if not raw or len(raw) > NSDL_FPI_BYTES_LIMIT:
        raise PackageEError(f"{code}_SIZE: the report page is empty or exceeds the byte bound")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise PackageEError(f"{code}_DECODE: the report page is not valid UTF-8") from None
    soup = BeautifulSoup(text, "html.parser")
    cells = [" ".join(cell.get_text(" ").split()) for cell in soup.find_all(["td", "th"])]
    if len(cells) > NSDL_FPI_CELL_LIMIT:
        raise PackageEError(f"{code}_CELL_LIMIT: the report page has too many cells")
    return cells


def parse_nsdl_fpi_yearwise(raw: bytes) -> NsdlFpiYearwiseReport:
    """Parse one retained NSDL calendar-year monthly FPI report page.

    The accepted layout is exactly the retained sample: a banner cell
    naming the calendar year, one ``INR Crores`` unit cell, the documented
    six-group and eleven-sub-column header rows, month blocks of one label
    plus twelve plain integers, one calendar-year total block, and a
    ``** up to <date>`` data-as-of line. The in-progress month carries the
    ``**`` marker and becomes a provisional observation; NSDL's own
    rounding can leave its Total one away from the column sums, so totals
    are preserved, never cross-checked or repaired. Any other layout is
    rejected, not reinterpreted.
    """
    cells = _nsdl_cells(raw, "NSDL_FPI")
    banner_index = next(
        (index for index, cell in enumerate(cells) if _NSDL_FPI_BANNER.fullmatch(cell)), None
    )
    if banner_index is None:
        raise PackageEError("NSDL_FPI_BANNER: the documented report banner is missing")
    banner = _NSDL_FPI_BANNER.fullmatch(cells[banner_index])
    assert banner is not None
    year = int(banner.group(1))
    try:
        unit_index = cells.index("INR Crores", banner_index)
    except ValueError:
        raise PackageEError(
            "NSDL_FPI_UNIT: the documented INR Crores unit cell is missing"
        ) from None
    group_index = unit_index + 1
    sub_index = group_index + len(_NSDL_FPI_GROUPS)
    data_index = sub_index + len(_NSDL_FPI_SUBCOLUMNS)
    if tuple(cells[group_index : group_index + len(_NSDL_FPI_GROUPS)]) != _NSDL_FPI_GROUPS:
        raise PackageEError("NSDL_FPI_COLUMNS: group headers do not match the documented report")
    if tuple(cells[sub_index : sub_index + len(_NSDL_FPI_SUBCOLUMNS)]) != _NSDL_FPI_SUBCOLUMNS:
        raise PackageEError("NSDL_FPI_COLUMNS: sub-columns do not match the documented report")
    as_of_index = next(
        (
            index
            for index in range(data_index, len(cells))
            if _NSDL_FPI_AS_OF.fullmatch(cells[index])
        ),
        None,
    )
    if as_of_index is None:
        raise PackageEError("NSDL_FPI_AS_OF: the documented data-as-of line is missing")
    match = _NSDL_FPI_AS_OF.fullmatch(cells[as_of_index])
    assert match is not None
    as_of = date(
        int(match.group(3)),
        _month(match.group(2), "NSDL_FPI_AS_OF"),
        int(match.group(1)),
    )
    data = cells[data_index:as_of_index]
    months: list[NsdlFpiMonth] = []
    year_total: NsdlFpiValues | None = None
    position = 0
    while position < len(data):
        label = data[position].removesuffix("**").strip()
        numbers = data[position + 1 : position + 13]
        if len(numbers) != 12 or any(
            _NSDL_FPI_INTEGER.fullmatch(number) is None for number in numbers
        ):
            raise PackageEError("NSDL_FPI_ROW: a month block carries twelve plain integers")
        values = NsdlFpiValues(*map(int, numbers))
        if label == f"Total - {year}":
            if year_total is not None:
                raise PackageEError("NSDL_FPI_TOTAL: the calendar-year total appears twice")
            year_total = values
        else:
            month = _month(label, "NSDL_FPI_MONTH")
            if any(entry.month == month for entry in months):
                raise PackageEError(f"NSDL_FPI_DUPLICATE: month {year}-{month:02d} appears twice")
            if months and month != months[-1].month + 1:
                raise PackageEError("NSDL_FPI_ORDER: month blocks must run chronologically")
            months.append(
                NsdlFpiMonth(month=month, provisional=data[position].endswith("**"), values=values)
            )
        position += 13
    if not months:
        raise PackageEError("NSDL_FPI_EMPTY: the report carries at least one month")
    if year_total is None:
        raise PackageEError("NSDL_FPI_TOTAL: the calendar-year total block is missing")
    provisional = [entry for entry in months if entry.provisional]
    if len(provisional) > 1:
        raise PackageEError("NSDL_FPI_PROVISIONAL: only the latest month may be in progress")
    if provisional:
        if provisional[0] is not months[-1]:
            raise PackageEError("NSDL_FPI_PROVISIONAL: the in-progress month must be last")
        if (as_of.year, as_of.month) != (year, provisional[0].month):
            raise PackageEError(
                "NSDL_FPI_AS_OF: the data-as-of date must lie inside the in-progress month"
            )
    return NsdlFpiYearwiseReport(
        year=year, as_of=as_of, months=tuple(months), year_total=year_total
    )


def nsdl_fpi_monthly_rows(
    report: NsdlFpiYearwiseReport, *, evidence: str, fetched_at: datetime | None = None
) -> list[contract.Document]:
    """Project one parsed NSDL report into portable monthly observations.

    ``equity_net`` is the report's Equity column and ``debt_net`` is its
    full three-column debt group; ``total_net`` stays unset because NSDL's
    Total spans all eleven categories (with observed rounding drift), an
    identity the registry trio cannot honestly carry. The in-progress month
    keeps its ``**`` marker as a ``provisional`` ``warning`` row; complete
    months are unmarked observations with unknown revision status.
    """
    fetched = _utc(fetched_at, "NSDL_FPI_FETCH_TIME")
    rows: list[contract.Document] = []
    for entry in report.months:
        rows.append(
            {
                "schema_version": 1,
                **NSDL_FPI_TASK.fields(),
                "frequency": "month",
                "unit": "inr_crore",
                "basis": "fpi_net",
                "subject": dict(NSDL_FPI_SUBJECT),
                "provider_key": "fpi_yearwise_rpttype6",
                "observation_key": "net_investment",
                "observed": {
                    "start": date(report.year, entry.month, 1).isoformat(),
                    "end": date(
                        report.year, entry.month, monthrange(report.year, entry.month)[1]
                    ).isoformat(),
                },
                "session_timezone": None,
                "published_at": None,
                "fetched_at": fetched,
                "observed_at": None,
                "evidence": evidence,
                "revision": 0,
                "revision_status": "provisional" if entry.provisional else "unknown",
                "data_class": "observed",
                "quality": "warning" if entry.provisional else "passed",
                "values": {
                    "equity_net": str(entry.values.equity),
                    "debt_net": str(entry.values.debt),
                    "total_net": None,
                },
            }
        )
    return rows


def build_nsdl_fpi_candidate(
    raw: bytes,
    *,
    raw_member: str,
    evidence_media: str,
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Build one private local_direct candidate from a retained report page.

    The evidence member name and media are caller-owned (HTML has no
    package member type yet; the parent owns that policy), interior months
    the report does not value become explicit ``missing`` periods, and
    coverage stays partial with unknown universe. The calendar-year total
    row is retained in the raw evidence, never re-emitted as an
    observation.
    """
    report = parse_nsdl_fpi_yearwise(raw)
    rows = nsdl_fpi_monthly_rows(report, evidence=sha256(raw).hexdigest(), fetched_at=fetched_at)
    seen = {(report.year, entry.month) for entry in report.months}
    starts = [row["observed"]["start"] for row in rows]
    ends = [row["observed"]["end"] for row in rows]
    requested = DateRange(date.fromisoformat(min(starts)), date.fromisoformat(max(ends)))
    return build_package_e_candidate(
        task=NSDL_FPI_TASK,
        rows=rows,
        raw_members={raw_member: (raw, evidence_media)},
        requested=requested,
        partition_id=f"nsdl_fpi_{report.year}",
        scope="nsdl_fpi_monthly_net_calendar_year",
        source_ref=NSDL_FPI_SOURCE_REF,
        mapping_version=NSDL_FPI_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=_fpi_missing_months(seen),
    )


def verify_nsdl_fpi_candidate(
    manifest: contract.Document,
    members: Mapping[str, bytes],
    registry: contract.Document,
) -> None:
    """Re-derive the NSDL report package from its retained raw member."""
    if (
        manifest.get("source_ref") != NSDL_FPI_SOURCE_REF
        or manifest.get("mapping_version") != NSDL_FPI_MAPPING_VERSION
    ):
        raise PackageEError("NSDL_FPI_MEMBERS: this is not an NSDL yearwise FPI package")
    raw_meta = [item for item in manifest["members"] if item["role"] != "normalized"]
    if len(raw_meta) != 1 or raw_meta[0]["path"] not in members:
        raise PackageEError("NSDL_FPI_MEMBERS: the package carries exactly one raw member")
    rows = rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(manifest, rows, registry)
    fetched_at = (
        None if manifest.get("fetched_at") is None else contract.instant(manifest["fetched_at"])
    )
    rebuilt = build_nsdl_fpi_candidate(
        members[raw_meta[0]["path"]],
        raw_member=raw_meta[0]["path"],
        evidence_media=raw_meta[0]["content_type"],
        fetched_at=fetched_at,
        created_at=contract.instant(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise PackageEError(
            "NSDL_FPI_EVIDENCE_MISMATCH: normalized bytes are not the parser's projection of "
            "the retained report page"
        )


# --- Blocked native formats -----------------------------------------------------------

UNQUALIFIED_NATIVE_ROUTES: dict[str, str] = {
    "flows_fpi_monthly_history": (
        "The NSDL year selector offers 2002-2025 historical reports, but the retained sample "
        "covers only the default current-year (2026) view; the per-year request mechanism "
        "(aspx postback vs query string) was never sampled. Missing operator/source info: one "
        "retained bounded sample of a historical year before any pre-2026 native collection."
    ),
    "flows_fpi_monthly_scope": (
        "NSDL's native report spans eleven category columns (Equity; Debt-General "
        "Limit/VRR/FAR; Hybrid; Mutual Funds Equity/Debt/Hybrid/Solution Oriented/Other; AIF) "
        "plus a Total with observed one-unit rounding drift, which the registry's "
        "equity_net/debt_net/total_net trio cannot carry. Delivered mapping: equity_net = "
        "Equity, debt_net = the full debt group, total_net unset. The fork/MrChartist seed "
        "instead carried Debt-General-Limit-only with a full total, so seed and native debt "
        "semantics differ. Missing operator decision: extend the registry fields or accept "
        "the delivered mapping before any reconciliation across the two lanes."
    ),
    "flows_cash_seed": (
        "The fork seed data/FLOWS/fii_dii_cash.csv (194 audited rows, 2026-01-14 to "
        "2026-11-18) merges MrChartist, Groww and NSE live rows per date with no per-row "
        "scope or provenance field. Missing operator info: a market-scope decision before any "
        "reconciliation; this seed is not normalized by this module."
    ),
    "flows_cash_history": (
        "The NSE fiidiiTradeReact endpoint answers the provider's current window only and is "
        "not date-addressable, so historical repair is unsupported on this route. Missing "
        "operator/source info: an approved historical archive route for FII/DII cash before "
        "any pre-window history can be collected."
    ),
}
