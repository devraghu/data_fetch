"""Offline Package E bullion collectors: observed reference, futures/FX proxy.

This module owns the source-native parsers and private candidate builders for
the two Package E bullion datasets: ``bullion_observed`` (ING1.37, the pinned
fork's compiled annual RBI Mumbai benchmark table) and ``bullion_proxy``
(ING1.38, Yahoo ``GC=F``/``SI=F`` daily closes combined with the ``INR=X``
daily close through the pinned fork's documented conversion chain). Parser
and builder entry points are offline and deterministic; explicitly named
collector functions acquire bounded source bytes and then use those same
parsers. Candidate output retains the original source evidence. No persistence,
scheduling or publication happens here.

Evidence the collectors are built from:

* ``scripts/build_commodities.py`` of the pinned public fork
  ``devraghu/indian-market-historical-data`` at commit
  ``6ce5d698011faeb65e2f0260d1f62bc9f801b1e8`` (Git blob
  ``12c97ad0b9ef13c96c305e04d2193748976eb8f0``, verified byte-for-byte)
  embeds the annual table ``RBI_HISTORICAL_ANNUAL`` for 1970-2024, labelled
  by that script as "Official RBI Mumbai Annual Bullion Benchmarks", gold
  INR per 10 grams standard 24K and silver INR per 1 kg 999 purity, and
  serializes each year at its December 31 date. The ING1.02 audit
  corroborates the emitted seeds (``GOLD_INR``/``SILVER_INR``, 93 rows,
  1970-2025 one per year plus 37 rows in 2026, no nulls, binary64 doubles).
* ``scripts/update_commodities.py`` (blob
  ``a6c0b6132e8cd8f27653e322cd01313c46ad65c2``, verified byte-for-byte)
  is the inherited daily proxy methodology: take the latest Yahoo ``GC=F``
  and ``SI=F`` close in USD per troy ounce and the ``INR=X`` close, convert
  with one troy ounce = 31.1034768 grams, gold per 10 g = USD close / 31.1034768
  * 10 * USD/INR and silver per 1 kg = USD close / 31.1034768 * 1000 *
  USD/INR, then derive gold 22K (x 22/24), 18K (x 18/24) and per-1 g (per-10 g
  / 10), silver 925 (x 0.925), per-10 g (/ 100) and per-1 g (/ 1000).
 * ING1.01 retained samples: Yahoo ``GC=F``/``SI=F`` chart requests returned
  HTTP 200 with daily bars and quoted identity ``currency="USD"``,
  ``instrumentType="FUTURE"``, ``dataGranularity="1d"``; no derived series
   was validated and these are USD futures, never observed Indian spot.
* One bounded IBJA daily PDF (303,945 bytes) was retrieved from the site's
  dated 30-day-report route for parser qualification (2026-10-14 report;
  SHA-256 ``0ce1abf2f94ed98233fc1afb056a037981355e32ae89f47b3b9e64aa589531b1``).
  The one-page PDF's layout extraction exposes a repeated 12-column AM/PM
  table and dated weekend/market-holiday rows. The IBJA Rates site identifies
  India Bullion and Jewellers Association Ltd. as publisher and states that its
  rates exclude GST and making charges. The PDF metadata creation time is not
  treated as the publication timestamp.

Methodology and honesty boundaries, deliberately explicit:

* The proxy is a separately labelled derivation, not spot: rows keep
  ``data_class="proxy"`` (contract-enforced), the contract basis records the
  front-month composite USD/troy-ounce close with no roll or expiry model,
  and no Indian import duty, GST or dealer premium is included. The pinned
  fork's comment claims an approximate 1.06 domestic multiplier, but its
  code applies none; this module follows the code, not the stale comment.
* The fork's updater takes each chart's last close without checking that
  the input days agree. This collector requires the same source day on
  every input for a valued row and records any misaligned or null-close day
  as an explicit partition ``missing`` entry instead of silently combining
  different sessions.
* The fork rounds every derived price to 2 decimals for storage. This module
  keeps the same operation order and constants in a documented 38-digit
  decimal context (ROUND_HALF_EVEN) without that presentation rounding;
  the difference is retained precision only, recorded by the methodology id.
* The annual observed seed is a manually compiled table attributed to RBI
  Mumbai publications by the pinned fork, not retained RBI bytes: rows stay
  ``data_class="observed"`` (contract-enforced) with ``quality="warning"``,
  annual averages are stored as full-calendar-year periods rather than
  31-December spot quotes, and the tax/premium basis stays explicitly
  ``"unknown"`` because the seed documents none. The fork's two hardcoded
  "recent spot benchmarks" and its 2026 daily updater rows are unattributed
  or proxy-derived and are deliberately not projected as observations; live
  observed daily history requires a bounded native IBJA route. A single report
  is now qualified for layout and reported benchmark semantics, but does not
  establish continuous history or a publication-time field.
"""

from __future__ import annotations

import ast
import csv
import html.parser
import io
import re
import shutil
import subprocess
import time as clock
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from hashlib import sha256
from pathlib import Path
from urllib.parse import parse_qsl, quote, unquote, urljoin, urlsplit, urlunsplit

from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.contracts_v1 import Document, strict_json
from market_data.package_e_macro import (
    RAW_BYTES_LIMIT,
    _package_kind,
    _utc,
    _wire_decimal,
    select_revision_rows,
)
from market_data.package_e_yahoo_fx import YAHOO_REQUEST_DELAY_SECONDS, read_inr_chart
from market_data.transport import Downloader, FetchError, OpenResponse, Response, https_response

BULLION_OBSERVED_TASK = TaskKey("bullion_observed", "rbi", "local_direct")
BULLION_OBSERVED_SOURCE_REF = "pinned_fork_build_commodities_annual"
BULLION_OBSERVED_MAPPING_VERSION = "fork_annual_benchmark_literal_v1"
FORK_SCRIPT_MEMBER = "raw/build_commodities_script.txt"
IBJA_BULLION_TASK = TaskKey("bullion_observed", "ibja", "local_direct")
IBJA_BULLION_SOURCE_REF = "ibja_daily_report"
IBJA_BULLION_MAPPING_VERSION = "ibja_daily_pdftotext_layout_v1"
IBJA_PDF_MEMBER = "raw/ibja_daily_report.pdf"
IBJA_TEXT_MEMBER = "raw/ibja_daily_report.txt"
IBJA_PAGE_URL = "https://ibjarates.com/"
IBJA_HOST = "ibjarates.com"
IBJA_PAGE_BYTES_LIMIT = 2 * 1024 * 1024
IBJA_BACKFILL_MAX_DAYS = 30
_IBJA_PDF_PATH = re.compile(
    r"^/UploadedFiles/30DaysPdf/Pdf_[0-9]+_[0-9]{17}_Daily Opening and Closing Market Rate\.pdf$"
)
_IBJA_COLUMNS = ("date", "metal", "purity", "mass_unit", "am_price", "pm_price", "status")
_IBJA_TEXT_COLUMN_STARTS = (13, 26, 37, 48, 60, 70, 81, 95, 105, 113, 122, 135)
_IBJA_PURITY_UNITS = {
    ("gold", "999"): "10g",
    ("gold", "995"): "10g",
    ("gold", "916"): "10g",
    ("gold", "750"): "10g",
    ("gold", "585"): "10g",
    ("silver", "999"): "kg",
}
FORK_COMMIT = "6ce5d698011faeb65e2f0260d1f62bc9f801b1e8"
FORK_BUILD_COMMODITIES_BLOB = "12c97ad0b9ef13c96c305e04d2193748976eb8f0"
FORK_UPDATE_COMMODITIES_BLOB = "a6c0b6132e8cd8f27653e322cd01313c46ad65c2"
_ANNUAL_ASSIGNMENT = "RBI_HISTORICAL_ANNUAL"

BULLION_PROXY_TASK = TaskKey("bullion_proxy", "yahoo", "local_direct")
BULLION_PROXY_SOURCE_REF = "yahoo_chart_gc_si_futures"
BULLION_PROXY_MAPPING_VERSION = "fork_update_commodities_formula_v1"
BULLION_PROXY_METHODOLOGY = "fork_update_commodities_v1"
BULLION_PROXY_CONTRACT_BASIS = "front_month_composite_usd_troy_oz_daily_close_not_indian_spot"
YAHOO_CHART_HOST = "query1.finance.yahoo.com"
TROY_OZ_TO_GRAMS = Decimal("31.1034768")
_FUTURES_SYMBOL = {"gold": "GC=F", "silver": "SI=F"}
_FX_SYMBOL = "INR=X"
_PROXY_LIMIT = 2 * 1024**2
_DERIVATION = Context(prec=38, rounding=ROUND_HALF_EVEN)
_FUTURES_FX_VARIANTS = {
    "gold": (("24K", "10g"), ("24K", "g")),
    "silver": (("999", "kg"), ("999", "10g"), ("999", "g")),
}
_PURITY_DERIVED_VARIANTS = {
    "gold": (("22K", "10g"), ("22K", "g"), ("18K", "10g"), ("18K", "g")),
    "silver": (("925", "kg"), ("925", "10g"), ("925", "g")),
}
_TIMESTAMP_LIMIT = 253_402_000_000


class BullionError(ValueError):
    """Stable ``CODE`` messages; never echoes upstream input."""


# --- ING1.37: compiled annual RBI Mumbai benchmarks ---------------------------------


@dataclass(frozen=True, slots=True)
class AnnualBenchmarks:
    rows: tuple[Document, ...]


@dataclass(frozen=True, slots=True)
class IbjaDailyReport:
    rows: tuple[Document, ...]
    missing_dates: tuple[date, ...]
    missing_cells: tuple[tuple[date, str, str, str], ...]


class _IbjaReportLinkParser(html.parser.HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._anchor_href: str | None = None
        self._anchor_text: list[str] = []
        self.report_hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.casefold() != "a":
            return
        attributes = dict(attrs)
        self._anchor_href = attributes.get("href")
        self._anchor_text = []

    def handle_data(self, data: str) -> None:
        if self._anchor_href is not None:
            self._anchor_text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.casefold() != "a" or self._anchor_href is None:
            return
        if " ".join(" ".join(self._anchor_text).split()).casefold() == "previous 30 days":
            self.report_hrefs.append(self._anchor_href)
        self._anchor_href = None
        self._anchor_text = []


def ibja_daily_pdf_url(page: bytes) -> str:
    """Resolve the page's single labelled 30-day PDF without following arbitrary links."""
    if type(page) is not bytes or not 0 < len(page) <= IBJA_PAGE_BYTES_LIMIT:
        raise BullionError("BULLION_IBJA_PAGE_SIZE")
    try:
        text = page.decode("utf-8")
        parser = _IbjaReportLinkParser()
        parser.feed(text)
        parser.close()
    except UnicodeDecodeError:
        raise BullionError("BULLION_IBJA_PAGE_PARSE") from None
    if len(parser.report_hrefs) != 1:
        raise BullionError("BULLION_IBJA_PAGE_LINK")
    resolved = urljoin(IBJA_PAGE_URL, parser.report_hrefs[0])
    parsed = urlsplit(resolved)
    if (
        parsed.scheme != "https"
        or parsed.hostname != IBJA_HOST
        or parsed.username is not None
        or parsed.password is not None
        or parsed.port not in (None, 443)
        or parsed.query
        or parsed.fragment
        or _IBJA_PDF_PATH.fullmatch(unquote(parsed.path)) is None
    ):
        raise BullionError("BULLION_IBJA_PAGE_LINK")
    return urlunsplit(("https", IBJA_HOST, quote(unquote(parsed.path), safe="/"), "", ""))


def _validate_ibja_window(requested: DateRange) -> None:
    if (
        type(requested) is not DateRange
        or requested.start > requested.end
        or (requested.end - requested.start).days >= IBJA_BACKFILL_MAX_DAYS
    ):
        raise BullionError("BULLION_IBJA_BACKFILL_WINDOW")


def fetch_ibja_daily_candidate(
    store: BlobStore,
    *,
    requested: DateRange,
    collector_commit: str,
    registry: Document,
    open_response: OpenResponse = https_response,
) -> CandidatePackage:
    """Fetch the page's current Previous-30-Days PDF and build a bounded candidate."""
    _validate_ibja_window(requested)
    downloader = Downloader(store, frozenset({IBJA_HOST}), open_response=open_response)

    def validate_page(path: Path) -> None:
        ibja_daily_pdf_url(path.read_bytes())

    page_receipt = downloader.fetch(
        IBJA_PAGE_URL,
        "text/html",
        limit=IBJA_PAGE_BYTES_LIMIT,
        validate=validate_page,
        timeout=15,
        total_timeout=30,
    )
    page = store.verify(page_receipt.blob).read_bytes()
    pdf_url = ibja_daily_pdf_url(page)

    def validate_pdf(path: Path) -> None:
        read_ibja_daily_pdf(path.read_bytes(), start=requested.start, end=requested.end)

    pdf_receipt = downloader.fetch(
        pdf_url,
        "application/pdf",
        limit=RAW_BYTES_LIMIT,
        validate=validate_pdf,
        timeout=20,
        total_timeout=45,
    )
    pdf = store.verify(pdf_receipt.blob).read_bytes()
    return build_ibja_daily_candidate(
        pdf,
        requested=requested,
        created_at=datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
        fetched_at=pdf_receipt.fetched_at,
    )


def extract_ibja_pdf_text(pdf: bytes) -> bytes:
    """Extract the source PDF's positioned table text using Poppler ``pdftotext``.

    There is no silent parser fallback: the executable must be installed and
    successful. The ``-layout`` output preserves the fixed columns used by the
    source table parser and is retained beside the original PDF.
    """
    if (
        type(pdf) is not bytes
        or not 0 < len(pdf) <= RAW_BYTES_LIMIT
        or not pdf.startswith(b"%PDF-")
    ):
        raise BullionError("BULLION_IBJA_PDF")
    executable = shutil.which("pdftotext")
    if executable is None:
        raise BullionError("BULLION_IBJA_EXTRACTOR_MISSING")
    try:
        result = subprocess.run(
            [executable, "-layout", "-enc", "UTF-8", "-", "-"],
            input=pdf,
            capture_output=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise BullionError("BULLION_IBJA_EXTRACTOR_FAILED") from None
    if result.returncode != 0 or not 0 < len(result.stdout) <= RAW_BYTES_LIMIT:
        raise BullionError("BULLION_IBJA_EXTRACTOR_FAILED")
    return result.stdout


def read_ibja_daily_pdf(pdf: bytes, *, start: date, end: date) -> IbjaDailyReport:
    """Extract and parse the actual IBJA daily opening/closing report layout."""
    extracted_text = extract_ibja_pdf_text(pdf)
    return read_ibja_daily_text(extracted_text, pdf_evidence=pdf, start=start, end=end)


def read_ibja_daily_text(
    extracted_text: bytes, *, pdf_evidence: bytes, start: date, end: date
) -> IbjaDailyReport:
    """Parse positioned ``pdftotext -layout`` output from a retained IBJA PDF."""
    if (
        type(start) is not date
        or type(end) is not date
        or start > end
        or (end - start).days >= IBJA_BACKFILL_MAX_DAYS
        or type(extracted_text) is not bytes
        or not 0 < len(extracted_text) <= RAW_BYTES_LIMIT
    ):
        raise BullionError("BULLION_IBJA_BOUNDS")
    extracted_csv = _ibja_layout_csv(extracted_text, start=start, end=end)
    return read_ibja_daily_table(extracted_csv, start=start, end=end, pdf_evidence=pdf_evidence)


def _ibja_layout_csv(extracted_text: bytes, *, start: date, end: date) -> bytes:
    try:
        text = extracted_text.decode("utf-8")
    except UnicodeDecodeError:
        raise BullionError("BULLION_IBJA_TEXT_ENCODING") from None
    normalized = " ".join(text.split()).casefold()
    required_headers = (
        "opening & closing rates for gold and silver",
        "gold 999",
        "gold 995",
        "gold 916",
        "gold 750",
        "gold 585",
        "silver 999",
        "am price",
        "pm price",
        "10 gms",
        "1 kg",
        "all rates in inr",
    )
    if any(header not in normalized for header in required_headers):
        raise BullionError("BULLION_IBJA_LAYOUT_HEADER")

    lines = text.splitlines()
    dated: list[tuple[int, date, str, list[tuple[str, int]]]] = []
    for index, line in enumerate(lines):
        match = re.match(r"^\s*(\d{2}-[A-Za-z]{3}-\d{2})(.*)$", line)
        if match is None:
            continue
        try:
            day = datetime.strptime(match.group(1), "%d-%b-%y").date()
        except ValueError:
            raise BullionError("BULLION_IBJA_DATE") from None
        if not start <= day <= end:
            continue
        tail = match.group(2)
        tokens = [
            (item.group(), item.start() + len(line) - len(tail))
            for item in re.finditer(r"\S+", tail)
        ]
        dated.append((index, day, tail.strip(), tokens))
    if not dated:
        raise BullionError("BULLION_IBJA_ROWS")

    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(_IBJA_COLUMNS)
    for index, day, tail, tokens in dated:
        status = "trading"
        if tail.upper() in {"SAT", "SUN"}:
            status = "holiday"
            values = [""] * 12
        elif not tokens:
            nearby = [
                line.strip().casefold() for line in lines[index + 1 : index + 4] if line.strip()
            ]
            if "holiday" in nearby:
                status = "holiday"
                values = [""] * 12
            else:
                raise BullionError("BULLION_IBJA_LAYOUT_ROW")
        else:
            if len(tokens) > 12:
                raise BullionError("BULLION_IBJA_LAYOUT_COLUMNS")
            if len(tokens) == 12:
                values = []
                for token, _position in tokens:
                    if token == "-":
                        values.append("")
                    elif token.isdigit():
                        values.append(token)
                    else:
                        raise BullionError("BULLION_IBJA_LAYOUT_ROW")
            else:
                values = [""] * 12
                used: set[int] = set()
                for token, position in tokens:
                    if token != "-" and not token.isdigit():
                        raise BullionError("BULLION_IBJA_LAYOUT_ROW")
                    slot = min(
                        range(12),
                        key=lambda i: abs(position - _IBJA_TEXT_COLUMN_STARTS[i]),
                    )
                    if abs(position - _IBJA_TEXT_COLUMN_STARTS[slot]) > 2 or slot in used:
                        raise BullionError("BULLION_IBJA_LAYOUT_COLUMNS")
                    used.add(slot)
                    values[slot] = "" if token == "-" else token
        if status == "holiday":
            writer.writerow((day.isoformat(), "", "", "", "", "", status))
            continue
        for security_index, (metal, purity, mass_unit) in enumerate(
            (
                ("gold", "999", "10g"),
                ("gold", "995", "10g"),
                ("gold", "916", "10g"),
                ("gold", "750", "10g"),
                ("gold", "585", "10g"),
                ("silver", "999", "kg"),
            )
        ):
            am_price, pm_price = values[security_index * 2 : security_index * 2 + 2]
            writer.writerow(
                (
                    day.isoformat(),
                    "" if status == "holiday" else metal,
                    "" if status == "holiday" else purity,
                    "" if status == "holiday" else mass_unit,
                    am_price,
                    pm_price,
                    status,
                )
            )
    return output.getvalue().encode("utf-8")


def read_ibja_daily_table(
    extracted_csv: bytes, *, start: date, end: date, pdf_evidence: bytes
) -> IbjaDailyReport:
    """Parse a strict normalized table from the IBJA daily PDF extraction.

    Empty AM/PM cells and explicit holiday rows never become prices. This is
    the internal narrow table parser; callers should use ``read_ibja_daily_pdf``.
    """
    if (
        type(start) is not date
        or type(end) is not date
        or start > end
        or (end - start).days >= IBJA_BACKFILL_MAX_DAYS
        or not 0 < len(pdf_evidence) <= RAW_BYTES_LIMIT
        or not pdf_evidence.startswith(b"%PDF-")
        or not 0 < len(extracted_csv) <= RAW_BYTES_LIMIT
    ):
        raise BullionError("BULLION_IBJA_BOUNDS")
    try:
        text = extracted_csv.decode("utf-8-sig")
        reader = csv.DictReader(io.StringIO(text, newline=""))
        if tuple(reader.fieldnames or ()) != _IBJA_COLUMNS:
            raise BullionError("BULLION_IBJA_HEADER")
        source_rows = list(reader)
    except (UnicodeDecodeError, csv.Error):
        raise BullionError("BULLION_IBJA_PARSE") from None
    if not source_rows or len(source_rows) > 5000:
        raise BullionError("BULLION_IBJA_ROWS")

    evidence = sha256(pdf_evidence).hexdigest()
    rows: list[Document] = []
    missing_cells: list[tuple[date, str, str, str]] = []
    seen: set[tuple[date, str, str]] = set()
    date_values: set[date] = set()
    for source in source_rows:
        if None in source or any(value is None for value in source.values()):
            raise BullionError("BULLION_IBJA_ROW")
        try:
            day = date.fromisoformat(source["date"])
        except (TypeError, ValueError):
            raise BullionError("BULLION_IBJA_DATE") from None
        if day.isoformat() != source["date"]:
            raise BullionError("BULLION_IBJA_DATE")
        if not start <= day <= end:
            raise BullionError("BULLION_IBJA_DATE_SCOPE")
        status = source["status"].strip().casefold()
        metal = source["metal"].strip().casefold()
        purity = source["purity"].strip()
        mass_unit = source["mass_unit"].strip()
        key = (day, metal, purity)
        if key in seen:
            raise BullionError("BULLION_IBJA_DUPLICATE")
        seen.add(key)
        date_values.add(day)
        am, pm = source["am_price"].strip(), source["pm_price"].strip()
        if status == "holiday":
            if any((metal, purity, mass_unit, am, pm)):
                raise BullionError("BULLION_IBJA_HOLIDAY_ROW")
            continue
        if status != "trading" or _IBJA_PURITY_UNITS.get((metal, purity)) != mass_unit:
            raise BullionError("BULLION_IBJA_DIMENSION")
        for session, price in (("AM", am), ("PM", pm)):
            if not price:
                missing_cells.append((day, metal, purity, session))
                continue
            try:
                decimal_value = Decimal(price)
                decimal_price = _wire_decimal(decimal_value, "BULLION_IBJA_PRICE")
            except (BullionError, ArithmeticError, ValueError):
                raise BullionError("BULLION_IBJA_PRICE") from None
            if Decimal(decimal_price) <= 0:
                raise BullionError("BULLION_IBJA_PRICE")
            rows.append(
                _ibja_observation(day, metal, purity, mass_unit, session, decimal_price, evidence)
            )
    if not date_values:
        raise BullionError("BULLION_IBJA_ROWS")
    observed_days = {date.fromisoformat(row["observed"]["start"]) for row in rows}
    expected_days = {start + timedelta(days=offset) for offset in range((end - start).days + 1)}
    missing_dates = tuple(sorted(expected_days - observed_days))
    return IbjaDailyReport(tuple(rows), missing_dates, tuple(missing_cells))


def _ibja_observation(
    day: date, metal: str, purity: str, mass_unit: str, session: str, price: str, evidence: str
) -> Document:
    return dict(
        schema_version=1,
        **IBJA_BULLION_TASK.fields(),
        subject=dict(kind="series", namespace="ibja", key="daily_bullion"),
        provider_key="ibja_daily",
        observation_key=f"{metal}:{purity}:{mass_unit}:{session}",
        observed=dict(start=day.isoformat(), end=day.isoformat()),
        frequency="day",
        unit="inr_per_mass",
        basis="reference",
        session_timezone="Asia/Kolkata",
        published_at=None,
        fetched_at=None,
        observed_at=None,
        evidence=evidence,
        revision=0,
        revision_status="unknown",
        data_class="observed",
        quality="warning",
        values=dict(
            metal=metal,
            purity=purity,
            mass_unit=mass_unit,
            location="India",
            tax_premium_basis=("exclusive_of_GST_and_making_charges;other_premiums_unspecified"),
            price=price,
        ),
    )


def build_ibja_daily_candidate(
    pdf: bytes,
    *,
    requested: DateRange,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    fetched_at: datetime | None = None,
) -> CandidatePackage:
    """Build a private daily candidate directly from the retained IBJA PDF."""
    from market_data.package_e import build_package_e_candidate

    _validate_ibja_window(requested)
    extracted_text = extract_ibja_pdf_text(pdf)
    report = read_ibja_daily_text(
        extracted_text,
        pdf_evidence=pdf,
        start=requested.start,
        end=requested.end,
    )
    missing = tuple(DateRange(day, day) for day in report.missing_dates)
    return build_package_e_candidate(
        task=IBJA_BULLION_TASK,
        rows=report.rows,
        raw_members={
            IBJA_PDF_MEMBER: (pdf, "application/pdf"),
            IBJA_TEXT_MEMBER: (extracted_text, "text/plain"),
        },
        requested=requested,
        partition_id="ibja_daily",
        scope="ibja_daily_india_inr_reference",
        source_ref=IBJA_BULLION_SOURCE_REF,
        mapping_version=IBJA_BULLION_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=missing,
    )


def verify_ibja_daily_candidate(
    manifest: Document, members: dict[str, bytes], registry: Document
) -> None:
    """Rebuild a bounded IBJA candidate from its PDF and optional route-page evidence."""
    if (
        manifest.get("source_ref") != IBJA_BULLION_SOURCE_REF
        or manifest.get("mapping_version") != IBJA_BULLION_MAPPING_VERSION
    ):
        raise BullionError("BULLION_IBJA_MEMBERS")
    raw_members = {
        item["path"]: item for item in manifest["members"] if item["role"] != "normalized"
    }
    required = {IBJA_PDF_MEMBER, IBJA_TEXT_MEMBER}
    if set(raw_members) != required:
        raise BullionError("BULLION_IBJA_MEMBERS")
    if any(path not in members for path in raw_members):
        raise BullionError("BULLION_IBJA_MEMBERS")
    partition = manifest["partitions"][0]
    expected = partition["expected_range"]
    requested = DateRange(
        date.fromisoformat(expected["start"]), date.fromisoformat(expected["end"])
    )
    rebuilt = build_ibja_daily_candidate(
        members[IBJA_PDF_MEMBER],
        requested=requested,
        created_at=datetime.fromisoformat(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
        fetched_at=(
            None
            if manifest.get("fetched_at") is None
            else datetime.fromisoformat(manifest["fetched_at"])
        ),
    )
    if rebuilt.manifest != manifest or rebuilt.members != members:
        raise BullionError("BULLION_IBJA_EVIDENCE_MISMATCH")


def read_rbi_annual_benchmarks(script: bytes, *, start: date, end: date) -> AnnualBenchmarks:
    """Extract the pinned fork's annual benchmark table from its script bytes.

    The table is the upstream retained evidence: a Python literal of
    ``(year, gold_24k_10g_inr, silver_999_1kg_inr)`` rows attributed by the
    script to RBI Mumbai annual benchmarks. Years become full-calendar-year
    observation periods; prices keep the literal's own decimal spelling
    (the audited seed stores binary64 doubles, and ``str`` reproduces their
    shortest exact round-trip). Anything else in the script, including the
    hardcoded "recent spot benchmarks", is deliberately not read.
    """
    if type(start) is not date or type(end) is not date:
        raise BullionError("BULLION_ANNUAL_INPUT")
    if (
        start.day != 1
        or start.month != 1
        or end != date(end.year, 12, 31)
        or not 0 < len(script) <= RAW_BYTES_LIMIT
    ):
        raise BullionError("BULLION_ANNUAL_WINDOW")
    try:
        tree = ast.parse(script.decode("utf-8"))
    except (UnicodeDecodeError, SyntaxError, ValueError):
        raise BullionError("BULLION_ANNUAL_PARSE") from None
    annual = _annual_table(tree)
    evidence = sha256(script).hexdigest()
    return AnnualBenchmarks(tuple(_annual_rows(annual, start=start, end=end, evidence=evidence)))


def _annual_table(tree: ast.Module) -> list[tuple[int, float, float]]:
    assignments = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id == _ANNUAL_ASSIGNMENT
    ]
    # Exactly one annual table defines the evidence; duplicates are malformed.
    if len(assignments) != 1:
        raise BullionError("BULLION_ANNUAL_TABLE")
    try:
        annual = ast.literal_eval(assignments[0])
    except (ValueError, SyntaxError, MemoryError, RecursionError):
        raise BullionError("BULLION_ANNUAL_TABLE") from None
    if type(annual) is not list or not annual:
        raise BullionError("BULLION_ANNUAL_TABLE")
    return annual


def _annual_rows(
    annual: Sequence[tuple[int, float, float]], *, start: date, end: date, evidence: str
) -> list[Document]:
    rows: list[Document] = []
    previous: int | None = None
    for entry in annual:
        if type(entry) is not tuple or len(entry) != 3:
            raise BullionError("BULLION_ANNUAL_ROW")
        year, gold, silver = entry
        if type(year) is not int:  # bool is a distinct type and fails this check.
            raise BullionError("BULLION_ANNUAL_YEAR")
        if previous is not None and year <= previous:
            raise BullionError("BULLION_ANNUAL_YEAR_ORDER")
        if not start.year <= year <= end.year:
            raise BullionError("BULLION_ANNUAL_YEAR_SCOPE")
        previous = year
        period = dict(start=f"{year:04d}-01-01", end=f"{year:04d}-12-31")
        for metal, purity, mass_unit, price in (
            ("gold", "24K", "10g", gold),
            ("silver", "999", "kg", silver),
        ):
            rows.append(
                _annual_observation(year, period, metal, purity, mass_unit, price, evidence)
            )
    return rows


def _annual_observation(
    year: int,
    period: dict[str, str],
    metal: str,
    purity: str,
    mass_unit: str,
    price: float,
    evidence: str,
) -> Document:
    if type(price) not in (int, float):  # bool is a distinct type and fails this check.
        raise BullionError("BULLION_ANNUAL_PRICE")
    if not Decimal(str(price)).is_finite() or not Decimal(str(price)) > 0:
        raise BullionError("BULLION_ANNUAL_PRICE")
    literal = str(price)
    if re.fullmatch(r"-?(?:0|[1-9][0-9]{0,37})(?:\.[0-9]{1,38})?", literal) is None:
        raise BullionError("BULLION_ANNUAL_PRICE")
    return dict(
        schema_version=1,
        **BULLION_OBSERVED_TASK.fields(),
        subject=dict(kind="series", namespace="rbi", key="mumbai_bullion_annual_average"),
        provider_key="rbi_mumbai_annual",
        observation_key=f"{metal}:{purity}:{mass_unit}",
        observed=period,
        frequency="year",
        unit="inr_per_mass",
        basis="annual_average",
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
            metal=metal,
            purity=purity,
            mass_unit=mass_unit,
            location="Mumbai",
            tax_premium_basis="unknown",
            price=literal,
        ),
    )


def build_rbi_annual_candidate(
    script: bytes,
    *,
    requested: DateRange,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    fetched_at: datetime | None = None,
    parent: Document | None = None,
    prior_rows: list[Document] | None = None,
) -> CandidatePackage:
    """Package the annual benchmarks with the pinned script as raw evidence.

    The retained member is the exact pinned-fork script text (the compiled
    table's upstream encoding); the mapping version cites the fork commit
    and blob. Corrections re-deliver only the year/metal prices that
    changed between two script documents.
    """
    from market_data.package_e import build_package_e_candidate

    kind = _package_kind(parent, prior_rows)
    benchmarks = read_rbi_annual_benchmarks(script, start=requested.start, end=requested.end)
    rows: list[Document] = list(benchmarks.rows)
    if kind == "correction" and prior_rows is not None:
        rows = select_revision_rows(prior_rows, rows, value_fields=("price",))
    return build_package_e_candidate(
        task=BULLION_OBSERVED_TASK,
        rows=rows,
        raw_members={FORK_SCRIPT_MEMBER: (script, "text/plain")},
        requested=requested,
        partition_id="rbi_mumbai_annual",
        scope="rbi_mumbai_annual_average_inr",
        source_ref=BULLION_OBSERVED_SOURCE_REF,
        mapping_version=BULLION_OBSERVED_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        kind=kind,
        parent=parent,
    )


# --- ING1.38: Yahoo futures/FX proxy inputs ------------------------------------------


@dataclass(frozen=True, slots=True)
class FuturesChart:
    symbol: str
    zone_name: str
    closes: tuple[tuple[date, datetime, str], ...]  # day, bar instant, USD close
    missing: tuple[date, ...]


def read_bullion_futures_chart(
    raw: bytes, *, metal: str, start: date, end: date, fetched_at: datetime | None = None
) -> FuturesChart:
    """Parse one bounded Yahoo daily futures chart; identity is fail-closed.

    Accepts exactly the retained ING1.01 identity: the requested metal's
    ``GC=F``/``SI=F`` symbol, ``currency="USD"``,
    ``instrumentType="FUTURE"`` and ``dataGranularity="1d"``. Null closes
    become explicit missing days; no close is forwarded, converted or
    combined here. A trailing same-day live quote appended by Yahoo on the
    final requested exchange day is ignored in favor of the completed daily
    bar; any other duplicate or ordering error fails closed.
    """
    symbol = _FUTURES_SYMBOL.get(metal) if type(metal) is str else None
    if (
        symbol is None
        or type(start) is not date
        or type(end) is not date
        or not 0 <= (end - start).days < 366
        or not 0 < len(raw) <= _PROXY_LIMIT
    ):
        raise BullionError("BULLION_FUTURES_BOUNDS")
    if fetched_at is not None and fetched_at.utcoffset() is None:
        raise BullionError("BULLION_FUTURES_FETCH_TIME")
    series, zone = _futures_series(raw, symbol)
    timestamps = series.get("timestamp")
    try:
        indicators = series["indicators"]["quote"]
        closes = indicators[0]["close"] if len(indicators) == 1 else None
    except (KeyError, IndexError, TypeError):
        raise BullionError("BULLION_FUTURES_SCHEMA") from None
    if (
        type(timestamps) is not list
        or type(closes) is not list
        or not 1 <= len(timestamps) == len(closes) <= 366
    ):
        raise BullionError("BULLION_FUTURES_SCHEMA")
    valued: list[tuple[date, datetime, str]] = []
    missing: list[date] = []
    previous: date | None = None
    last = len(timestamps) - 1
    for index, (stamp, close) in enumerate(zip(timestamps, closes, strict=True)):
        if type(stamp) is not int or not 0 <= stamp <= _TIMESTAMP_LIMIT:
            raise BullionError("BULLION_FUTURES_TIMESTAMP")
        instant = datetime.fromtimestamp(stamp, UTC)
        day = instant.astimezone(zone).date()
        if not start <= day <= end:
            raise BullionError("BULLION_FUTURES_DATE_SCOPE")
        if fetched_at is not None and instant > fetched_at:
            raise BullionError("BULLION_FUTURES_FETCH_TIME")
        if previous is not None and day <= previous:
            # Yahoo appends its live current-session quote on the same local
            # day as the final completed daily bar while that session is still
            # current. Keep the completed daily bar and ignore only that
            # trailing duplicate; any other duplicate or ordering error fails.
            if day == previous == end and index == last:
                break
            raise BullionError("BULLION_FUTURES_DATE_SCOPE")
        previous = day
        if close is None:
            missing.append(day)
            continue
        valued.append((day, instant, _wire_decimal(close, "BULLION_FUTURES_CLOSE")))
    return FuturesChart(symbol, zone.key, tuple(valued), tuple(missing))


def _futures_series(raw: bytes, symbol: str) -> tuple[Document, ZoneInfo]:
    try:
        chart = strict_json(raw, parse_float=Decimal)["chart"]
        series = chart["result"]
        if chart["error"] is not None or type(series) is not list or len(series) != 1:
            raise BullionError("BULLION_FUTURES_RESPONSE")
        data = series[0]
        meta = data["meta"]
        if (
            meta["symbol"] != symbol
            or meta["currency"] != "USD"
            or meta["instrumentType"] != "FUTURE"
            or meta["dataGranularity"] != "1d"
        ):
            raise BullionError("BULLION_FUTURES_IDENTITY")
        zone = ZoneInfo(meta["exchangeTimezoneName"])
    except (KeyError, TypeError, ZoneInfoNotFoundError):
        raise BullionError("BULLION_FUTURES_SCHEMA") from None
    return data, zone


@dataclass(frozen=True, slots=True)
class BullionProxyInputs:
    metal: str
    symbol: str
    zone_name: str
    futures_evidence: str
    fx_evidence: str
    days: tuple[tuple[date, datetime, str, str], ...]  # day, instant, USD close, INR rate
    missing: tuple[date, ...]  # Misaligned or unvalued days, never forwarded.


def project_bullion_proxy_inputs(
    futures_raw: bytes,
    fx_raw: bytes,
    *,
    metal: str,
    start: date,
    end: date,
    fetched_at: datetime | None = None,
) -> BullionProxyInputs:
    """Align one futures chart with one USD/INR chart by source day.

    Reuses the qualified ``INR=X`` reader for the FX input. A day is valued
    only when both charts carry a non-null close for that same source day;
    every other day seen in either chart becomes an explicit missing entry.
    This is the alignment the pinned fork's updater does not check.
    """
    if _FUTURES_SYMBOL.get(metal) is None:
        raise BullionError("BULLION_PROXY_METAL")
    futures = read_bullion_futures_chart(
        futures_raw, metal=metal, start=start, end=end, fetched_at=fetched_at
    )
    fx = read_inr_chart(fx_raw, symbol=_FX_SYMBOL, start=start, end=end, fetched_at=fetched_at)
    fx_rates = {row["observed"]["start"]: row["values"]["rate"] for row in fx.rows}
    fx_days = set(fx_rates) | {day.isoformat() for day in fx.missing}
    futures_map = {day: (instant, close) for day, instant, close in futures.closes}
    futures_days = set(futures_map) | set(futures.missing)
    days: list[tuple[date, datetime, str, str]] = []
    missing: list[date] = []
    for day in sorted(futures_days | {date.fromisoformat(stamp) for stamp in fx_days}):
        valued = futures_map.get(day)
        rate = fx_rates.get(day.isoformat())
        if valued is not None and rate is not None:
            days.append((day, valued[0], valued[1], rate))
        else:
            missing.append(day)
    return BullionProxyInputs(
        metal,
        futures.symbol,
        futures.zone_name,
        sha256(futures_raw).hexdigest(),
        sha256(fx_raw).hexdigest(),
        tuple(days),
        tuple(missing),
    )


def _proxy_prices(metal: str, usd_close: str, inr_rate: str) -> dict[tuple[str, str], str]:
    """The pinned fork's conversion chain in a documented decimal context.

    Same operation order and constants as ``update_commodities.py`` (divide
    by the troy ounce first, then scale and convert), computed under a
    fixed 38-digit ROUND_HALF_EVEN context instead of the fork's binary64
    arithmetic, and without the fork's 2-decimal presentation rounding.
    """
    prices: dict[tuple[str, str], Decimal] = {}
    with localcontext(_DERIVATION):
        converted = Decimal(usd_close) / TROY_OZ_TO_GRAMS
        if metal == "gold":
            base = converted * 10 * Decimal(inr_rate)
            prices[("24K", "10g")] = base
            prices[("24K", "g")] = base / 10
            twenty_two = base * 22 / 24
            prices[("22K", "10g")] = twenty_two
            prices[("22K", "g")] = twenty_two / 10
            eighteen = base * 18 / 24
            prices[("18K", "10g")] = eighteen
            prices[("18K", "g")] = eighteen / 10
        else:
            base = converted * 1000 * Decimal(inr_rate)
            prices[("999", "kg")] = base
            prices[("999", "10g")] = base / 100
            prices[("999", "g")] = base / 1000
            sterling = base * Decimal("0.925")
            prices[("925", "kg")] = sterling
            prices[("925", "10g")] = sterling / 100
            prices[("925", "g")] = sterling / 1000
    return {variant: format(price, "f") for variant, price in prices.items()}


def _proxy_rows(
    inputs: BullionProxyInputs, *, basis: str, fetched_at: str | None
) -> list[Document]:
    variants = (_FUTURES_FX_VARIANTS if basis == "futures_fx" else _PURITY_DERIVED_VARIANTS)[
        inputs.metal
    ]
    futures_id = inputs.symbol.replace("=", ":eq:")
    fx_id = _FX_SYMBOL.replace("=", ":eq:")
    rows: list[Document] = []
    for day, instant, usd_close, inr_rate in inputs.days:
        prices = _proxy_prices(inputs.metal, usd_close, inr_rate)
        for purity, mass_unit in variants:
            rows.append(
                dict(
                    schema_version=1,
                    **BULLION_PROXY_TASK.fields(),
                    subject=dict(kind="series", namespace="yahoo", key=f"{inputs.metal}_inr_proxy"),
                    provider_key=futures_id,
                    observation_key=f"{purity}:{mass_unit}",
                    observed=dict(start=day.isoformat(), end=day.isoformat()),
                    frequency="day",
                    unit="inr_per_mass",
                    basis=basis,
                    session_timezone=inputs.zone_name,
                    published_at=None,
                    fetched_at=fetched_at,
                    observed_at=_utc(instant),
                    evidence=inputs.futures_evidence,
                    revision=0,
                    revision_status="unknown",
                    data_class="proxy",
                    quality="warning",
                    values=dict(
                        metal=inputs.metal,
                        purity=purity,
                        mass_unit=mass_unit,
                        price=prices[(purity, mass_unit)],
                        methodology=BULLION_PROXY_METHODOLOGY,
                        contract_basis=BULLION_PROXY_CONTRACT_BASIS,
                        inputs=[
                            dict(
                                provider_id="yahoo",
                                series_id=futures_id,
                                observed_on=day.isoformat(),
                                evidence=inputs.futures_evidence,
                            ),
                            dict(
                                provider_id="yahoo",
                                series_id=fx_id,
                                observed_on=day.isoformat(),
                                evidence=inputs.fx_evidence,
                            ),
                        ],
                    ),
                )
            )
    return rows


def build_bullion_proxy_candidate(
    futures_raw: bytes,
    fx_raw: bytes,
    *,
    metal: str,
    basis: str,
    requested: DateRange,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    fetched_at: datetime | None = None,
    parent: Document | None = None,
    prior_rows: list[Document] | None = None,
) -> CandidatePackage:
    """Build one proxy candidate per basis from the two retained charts.

    ``basis="futures_fx"`` carries the metal's base purity at each mass unit
    straight from the futures/FX conversion; ``basis="purity_derived"``
    carries the purity-fraction variants. Both retain the exact futures and
    FX chart bytes as members, and every row cites both input digests, so
    the derivation stays bound to its retained inputs. Corrections
    re-deliver only the days whose proxy price changed.
    """
    from market_data.package_e import build_package_e_candidate

    if basis not in {"futures_fx", "purity_derived"}:
        raise BullionError("BULLION_PROXY_BASIS")
    kind = _package_kind(parent, prior_rows)
    inputs = project_bullion_proxy_inputs(
        futures_raw,
        fx_raw,
        metal=metal,
        start=requested.start,
        end=requested.end,
        fetched_at=fetched_at,
    )
    rows = _proxy_rows(
        inputs, basis=basis, fetched_at=_utc(fetched_at) if fetched_at is not None else None
    )
    if kind == "correction" and prior_rows is not None:
        rows = select_revision_rows(prior_rows, rows, value_fields=("price",))
    if not rows:
        raise BullionError("BULLION_PROXY_NO_ALIGNED_DAY")
    return build_package_e_candidate(
        task=BULLION_PROXY_TASK,
        rows=rows,
        raw_members={
            f"raw/{metal}_futures_chart.json": (futures_raw, "application/json"),
            "raw/usd_inr_chart.json": (fx_raw, "application/json"),
        },
        requested=requested,
        partition_id=f"{metal}_inr_proxy",
        scope=f"{metal}_inr_proxy_{basis}",
        source_ref=BULLION_PROXY_SOURCE_REF,
        mapping_version=BULLION_PROXY_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        kind=kind,
        parent=parent,
        missing=tuple(DateRange(day, day) for day in inputs.missing),
    )


@contextmanager
def _yfinance_chart_response(
    url: str, _headers: Mapping[str, str], timeout: float
) -> Iterator[Response]:
    """Return the same Yahoo chart JSON through the installed yfinance SDK."""
    from yfinance import Ticker
    from yfinance.exceptions import YFRateLimitError

    target = urlsplit(url)
    symbol = unquote(target.path.rsplit("/", 1)[-1])
    if target.netloc != YAHOO_CHART_HOST or symbol not in {
        *_FUTURES_SYMBOL.values(),
        _FX_SYMBOL,
    }:
        raise FetchError("UNTRUSTED_URL")
    params = dict(parse_qsl(target.query))
    timezone = ZoneInfo("Europe/London" if symbol == _FX_SYMBOL else "America/New_York")
    for boundary in ("period1", "period2"):
        midnight = datetime.fromtimestamp(int(params[boundary]), UTC).replace(tzinfo=timezone)
        # Some historical Yahoo FX responses include a bar exactly at period2.
        params[boundary] = str(int(midnight.timestamp()) - int(boundary == "period2"))
    try:
        response = Ticker(symbol)._data.get(
            f"https://query2.finance.yahoo.com/v8/finance/chart/{symbol}",
            params=params,
            timeout=timeout,
        )
    except YFRateLimitError:
        raise FetchError("UPSTREAM_STATUS", status=429) from None
    except Exception:
        raise FetchError("YFINANCE_CHART_UNAVAILABLE") from None

    class ChartResponse(io.BytesIO):
        status = response.status_code

        def getheader(self, name: str) -> str | None:
            lowered = name.lower()
            if lowered == "content-encoding":
                return None
            if lowered == "content-length":
                return str(len(response.content))
            return response.headers.get(name)

    with ChartResponse(response.content) as chart:
        yield chart


def collect_bullion_proxy_candidate(
    store: BlobStore,
    *,
    metal: str,
    basis: str,
    requested: DateRange,
    collector_commit: str,
    registry: Document,
    open_response: OpenResponse = https_response,
) -> CandidatePackage:
    """Send two bounded single requests through the Yahoo chart lane.

    One request per input chart, futures first, no retries, redirects or
    credentials; a 429 or invalid chart fails the collection. The manifest
    fetch time is the later of the two receipts, because the candidate
    exists only after both inputs are retained.
    """
    symbol = _FUTURES_SYMBOL.get(metal) if type(metal) is str else None
    if (
        symbol is None
        or basis not in {"futures_fx", "purity_derived"}
        or requested.start < date(1970, 1, 1)
        or not 0 <= (requested.end - requested.start).days < 366
        or requested.end >= datetime.now(UTC).date()
    ):
        raise BullionError("BULLION_PROXY_BOUNDS")
    period1 = int(datetime.combine(requested.start, time.min, UTC).timestamp())
    period2 = int(datetime.combine(requested.end + timedelta(days=1), time.min, UTC).timestamp())
    pace_requests = open_response is https_response
    if pace_requests:
        open_response = _yfinance_chart_response
    downloader = Downloader(store, frozenset({YAHOO_CHART_HOST}), open_response=open_response)

    def chart_url(path_symbol: str) -> str:
        return (
            f"https://{YAHOO_CHART_HOST}/v8/finance/chart/{path_symbol.replace('=', '%3D')}"
            f"?period1={period1}&period2={period2}&interval=1d"
        )

    def validate_futures(path: Path) -> None:
        read_bullion_futures_chart(
            path.read_bytes(), metal=metal, start=requested.start, end=requested.end
        )

    def validate_fx(path: Path) -> None:
        read_inr_chart(
            path.read_bytes(), symbol=_FX_SYMBOL, start=requested.start, end=requested.end
        )

    if pace_requests:
        clock.sleep(YAHOO_REQUEST_DELAY_SECONDS)
    futures_receipt = downloader.fetch(
        chart_url(symbol),
        "application/json",
        limit=_PROXY_LIMIT,
        validate=validate_futures,
        timeout=10,
        total_timeout=20,
        allow_yahoo_chart=True,
    )
    if pace_requests:
        clock.sleep(YAHOO_REQUEST_DELAY_SECONDS)
    fx_receipt = downloader.fetch(
        chart_url(_FX_SYMBOL),
        "application/json",
        limit=_PROXY_LIMIT,
        validate=validate_fx,
        timeout=10,
        total_timeout=20,
        allow_yahoo_chart=True,
    )
    fetched = max(futures_receipt.fetched_at, fx_receipt.fetched_at)
    return build_bullion_proxy_candidate(
        store.verify(futures_receipt.blob).read_bytes(),
        store.verify(fx_receipt.blob).read_bytes(),
        metal=metal,
        basis=basis,
        requested=requested,
        fetched_at=fetched,
        created_at=datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
    )
