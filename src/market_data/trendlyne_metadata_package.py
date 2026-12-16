"""Trendlyne profile, TER, and holdings candidates from scheme-page evidence."""

from __future__ import annotations

import html
import re
import time
from calendar import monthrange
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from zoneinfo import ZoneInfo

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import build_package_e_candidate
from market_data.packages import encode
from market_data.transport import (
    TRENDLYNE_TAB_QUERY_TEMPLATES,
    Downloader,
    FetchError,
    FetchReceipt,
    OpenResponse,
)

TRENDLYNE_PROFILE_TASK = TaskKey("mf_profiles", "trendlyne", "local_direct")
TRENDLYNE_TER_TASK = TaskKey("mf_ter", "trendlyne", "local_direct")
TRENDLYNE_HOLDINGS_TASK = TaskKey("mf_holdings", "trendlyne", "local_direct")
TRENDLYNE_PROFILE_SOURCE_REF = "trendlyne_scheme_profile_page"
TRENDLYNE_TER_SOURCE_REF = "trendlyne_scheme_ter_page"
TRENDLYNE_HOLDINGS_SOURCE_REF = "trendlyne_scheme_holdings_page"
TRENDLYNE_PROFILE_MAPPING_VERSION = "trendlyne_profile_snapshot_v1"
TRENDLYNE_TER_MAPPING_VERSION = "trendlyne_ter_snapshot_v1"
TRENDLYNE_HOLDINGS_MAPPING_VERSION = "trendlyne_holdings_summary_v1"
TRENDLYNE_PROJECTION_MEMBER = "raw/trendlyne_scheme_page_projection.jsonl"

_IST = ZoneInfo("Asia/Kolkata")
_AMCS_URL = "https://trendlyne.com/mutual-fund/amc/101/360-one-asset-management-limited/"
_MF_DATA_URL = "https://trendlyne.com/mutual-fund/getMFdata/"
_MAX_INDEX_BYTES = 16 * 1024**2
_MAX_PAGE_BYTES = 8 * 1024**2
_MAX_PROJECTION_BYTES = 90 * 1024**2
_MAX_AMCS = 512
_MAX_SCHEMES = 20_000
_MAX_HOLDINGS_ROWS_PER_PAGE = 10_000
# trendlyne.com/robots.txt publishes Crawl-delay: 1 for general user agents.
_REQUEST_DELAY_SECONDS = 1.0
_RETRY_LIMIT = 3
_SCHEME_CODE = re.compile(r"[0-9]{1,12}")
_SCHEME_PAGE = re.compile(r"/mutual-fund/nav/([1-9][0-9]{0,8})/([A-Za-z0-9][A-Za-z0-9_.-]{0,180})/")
_AMC_PAGE = re.compile(r"/mutual-fund/amc/([1-9][0-9]{0,8})/([A-Za-z0-9][A-Za-z0-9_.-]{0,180})/")
_AS_OF_DATE = re.compile(
    r"value\s+as\s+of\s+([0-9]{1,2}\s+[A-Za-z]{3,9},?\s+[0-9]{4})", re.IGNORECASE
)
_NUMBER = re.compile(r"(?P<number>-?(?:(?:[0-9]{1,3}(?:,[0-9]{3})+)|[0-9]+)(?:\.[0-9]+)?)(?:\s*%)?")
_MINIMUM_INR = re.compile(
    r"(?:Rs\.?|₹)?\s*(?P<number>(?:(?:[0-9]{1,3}(?:,[0-9]{3})+)|[0-9]+)(?:\.[0-9]+)?)"
    r"\s*(?:Rs\.?|INR)?",
    re.IGNORECASE,
)
_DATE_FORMATS = ("%d %b, %Y", "%d %b %Y", "%d %B, %Y", "%d %B %Y", "%b %d, %Y")
_OPINFO_PROFILE_LABELS = {
    "Manager",
    "Exit Loads",
    "Min. Initial Purchase",
}
_PAGE_FIELDS = {
    "schema_version",
    "kind",
    "source_url",
    "origin_sha256",
    "fetched_at",
    "scheme_code",
    "scheme_pk",
    "discovery_url",
    "discovery_sha256",
    "discovery_amc_id",
    "discovery_tab",
    "seed_isin",
    "mfobj",
    "opinfo",
    "holding_date",
    "holdings",
}
_AMC_INDEX_FIELDS = {
    "schema_version",
    "kind",
    "source_url",
    "origin_sha256",
    "fetched_at",
    "amcs",
}
_DISCOVERY_FIELDS = {
    "schema_version",
    "kind",
    "source_url",
    "origin_sha256",
    "fetched_at",
    "amc_id",
    "tab",
    "schemes",
    "rejected_rows",
}
_DISCOVERY_FIELDS_WITH_AMBIGUOUS = _DISCOVERY_FIELDS | {"ambiguous_rows"}
_FAILED_FIELDS = {
    "schema_version",
    "kind",
    "source_url",
    "error_code",
    "attempt_count",
    "amc_id",
    "tab",
    "scheme_code",
}
_TASKS = {
    "trendlyne_profiles": (
        TRENDLYNE_PROFILE_TASK,
        TRENDLYNE_PROFILE_SOURCE_REF,
        TRENDLYNE_PROFILE_MAPPING_VERSION,
    ),
    "trendlyne_ter": (
        TRENDLYNE_TER_TASK,
        TRENDLYNE_TER_SOURCE_REF,
        TRENDLYNE_TER_MAPPING_VERSION,
    ),
    "trendlyne_holdings": (
        TRENDLYNE_HOLDINGS_TASK,
        TRENDLYNE_HOLDINGS_SOURCE_REF,
        TRENDLYNE_HOLDINGS_MAPPING_VERSION,
    ),
}


class _TrendlyneFetchFailure(FetchError):
    def __init__(self, error: FetchError, *, attempt_count: int):
        super().__init__(str(error), status=error.status, retry_after=error.retry_after)
        self.attempt_count = attempt_count


def _stamp(value: datetime) -> str:
    if value.utcoffset() is None:
        raise CollectorError("TRENDLYNE_TIMESTAMP_REQUIRES_TIMEZONE")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _capture_day(value: datetime) -> date:
    if value.utcoffset() is None:
        raise CollectorError("TRENDLYNE_TIMESTAMP_REQUIRES_TIMEZONE")
    return value.astimezone(_IST).date()


def _sha(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _text(value: object, *, limit: int = 1000) -> str | None:
    if not isinstance(value, str):
        return None
    clean = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]*>", " ", value))).strip()
    if not clean:
        return None
    if len(clean) > limit or not clean.isprintable():
        raise CollectorError("TRENDLYNE_TEXT_FIELD_INVALID")
    return clean


def _decimal(value: object, *, allow_percent: bool = True) -> str | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, Decimal):
        number = value
    elif isinstance(value, int):
        number = Decimal(value)
    elif isinstance(value, str):
        raw = value.strip()
        match = (
            _NUMBER.fullmatch(raw)
            if allow_percent
            else re.fullmatch(r"-?(?:(?:[0-9]{1,3}(?:,[0-9]{3})+)|[0-9]+)(?:\.[0-9]+)?", raw)
        )
        if match is None:
            return None
        try:
            number = Decimal((match.group("number") if allow_percent else raw).replace(",", ""))
        except InvalidOperation:
            return None
    else:
        return None
    if not number.is_finite():
        return None
    return format(number, "f")


def _minimum(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    match = _MINIMUM_INR.fullmatch(value.strip())
    if match is None:
        return None
    try:
        number = Decimal(match.group("number").replace(",", ""))
    except InvalidOperation:
        return None
    if not number.is_finite() or number < 0:
        return None
    return format(number, "f")


def _parse_date(value: object) -> date | None:
    if not isinstance(value, str):
        return None
    cleaned = _text(value, limit=120)
    if cleaned is None:
        return None
    try:
        return date.fromisoformat(cleaned)
    except ValueError:
        pass
    for form in _DATE_FORMATS:
        try:
            return datetime.strptime(cleaned, form).date()
        except ValueError:
            continue
    return None


def _attribute(html_text: str, name: str) -> str | None:
    match = re.search(
        rf"(?<![A-Za-z0-9_-]){re.escape(name)}\s*=\s*([\"'])(.*?)\1",
        html_text,
        flags=re.DOTALL,
    )
    return None if match is None else html.unescape(match.group(2))


def _json_attribute(html_text: str, name: str, *, default: object) -> object:
    raw = _attribute(html_text, name)
    if raw is None:
        return default
    try:
        return contract.strict_json(raw, parse_float=Decimal)
    except (ValueError, RecursionError):
        raise CollectorError("TRENDLYNE_PAGE_JSON_INVALID") from None


def _source_scalar(value: object, *, limit: int = 1000) -> str | int | None:
    if type(value) is int:
        return value
    if isinstance(value, Decimal):
        return _decimal(value)
    if isinstance(value, str):
        return _text(value, limit=limit)
    return None


def _source_isin(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise CollectorError("TRENDLYNE_ISIN_INVALID")
    clean = value.strip()
    if not clean:
        return None
    try:
        contract.isin(clean)
    except (ValueError, TypeError):
        raise CollectorError("TRENDLYNE_ISIN_INVALID") from None
    return clean


def _mfobj_plan(value: Mapping[str, object]) -> str | None:
    plan = _text(value.get("plan"))
    if plan is not None:
        return plan
    plans = value.get("plans")
    pk = value.get("pk")
    if not isinstance(plans, list) or type(pk) is not int:
        return None
    matches = [
        item for item in plans if isinstance(item, Mapping) and item.get("pk") == pk
    ]
    if len(matches) != 1 or type(matches[0].get("isDirect")) is not bool:
        return None
    return "Direct" if matches[0]["isDirect"] else "Regular"


def _sanitize_mfobj(value: Mapping[str, object]) -> dict[str, object]:
    pk = value.get("pk")
    if pk is not None and type(pk) is not int:
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_ID_MISMATCH")
    scheme_code = _source_scalar(value.get("scheme_code"), limit=32)
    isin = _source_isin(value.get("isin"))
    return {
        "pk": pk,
        "scheme_code": str(scheme_code) if scheme_code is not None else None,
        "isin": isin,
        "netexpenseratio": _source_scalar(value.get("netexpenseratio")),
        "plan": _mfobj_plan(value),
        "option": _text(value.get("option")),
    }


def _sanitize_opinfo(value: object) -> list[dict[str, object]]:
    if not isinstance(value, list):
        raise CollectorError("TRENDLYNE_OPINFO_SCHEMA_INVALID")
    result: list[dict[str, object]] = []
    for section in value:
        if not isinstance(section, dict) or not isinstance(section.get("items"), list):
            raise CollectorError("TRENDLYNE_OPINFO_SCHEMA_INVALID")
        items = []
        for item in section["items"]:
            if (
                not isinstance(item, list)
                or len(item) != 2
                or not isinstance(item[0], str)
                or not item[0].strip()
            ):
                raise CollectorError("TRENDLYNE_OPINFO_SCHEMA_INVALID")
            label = _text(item[0], limit=200)
            if label in _OPINFO_PROFILE_LABELS:
                items.append([label, _source_scalar(item[1])])
        if items:
            result.append({"items": items})
    return result


def _sanitize_holdings(value: object) -> list[object]:
    if not isinstance(value, list) or len(value) > 100:
        raise CollectorError("TRENDLYNE_HOLDINGS_SCHEMA_INVALID")
    result: list[object] = []
    total_rows = 0
    for section in value:
        if not isinstance(section, list) or len(section) != 2:
            raise CollectorError("TRENDLYNE_HOLDINGS_SECTION_INVALID")
        title, table = section
        clean_title = _text(title)
        if clean_title is None or not isinstance(table, dict):
            raise CollectorError("TRENDLYNE_HOLDINGS_SECTION_INVALID")
        headers_raw = table.get("tableHeaders")
        rows_raw = table.get("tableData")
        if not isinstance(headers_raw, list) or not isinstance(rows_raw, list):
            raise CollectorError("TRENDLYNE_HOLDINGS_TABLE_INVALID")
        if not headers_raw or len(headers_raw) > 100:
            raise CollectorError("TRENDLYNE_HOLDINGS_TABLE_LIMIT")
        headers: list[dict[str, object]] = []
        for header in headers_raw:
            if not isinstance(header, dict):
                raise CollectorError("TRENDLYNE_HOLDINGS_HEADER_INVALID")
            name = _text(header.get("name"), limit=300)
            if name is None:
                raise CollectorError("TRENDLYNE_HOLDINGS_HEADER_INVALID")
            headers.append({"name": name})
        if len(rows_raw) > _MAX_HOLDINGS_ROWS_PER_PAGE:
            raise CollectorError("TRENDLYNE_HOLDINGS_ROW_LIMIT")
        total_rows += len(rows_raw)
        if total_rows > _MAX_HOLDINGS_ROWS_PER_PAGE:
            raise CollectorError("TRENDLYNE_HOLDINGS_ROW_LIMIT")
        rows: list[list[object]] = []
        for row in rows_raw:
            if not isinstance(row, list) or len(row) != len(headers):
                raise CollectorError("TRENDLYNE_HOLDING_ROW_SHAPE")
            safe_row: list[object] = []
            for cell in row:
                if isinstance(cell, dict):
                    clean_name = _text(cell.get("name"))
                    clean_isin = _source_isin(cell.get("isin"))
                    safe_cell: dict[str, object] = {}
                    if clean_name is not None:
                        safe_cell["name"] = clean_name
                    if clean_isin is not None:
                        safe_cell["isin"] = clean_isin
                    safe_row.append(safe_cell)
                else:
                    safe_row.append(_source_scalar(cell))
            rows.append(safe_row)
        result.append(
            [
                clean_title,
                {
                    "tableHeaders": headers,
                    "tableData": rows,
                },
            ]
        )
    return result


class _NextDataParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.scripts: list[tuple[dict[str, str | None], str]] = []
        self._attrs: dict[str, str | None] | None = None
        self._data: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() != "script" or self._attrs is not None:
            return
        attributes = {key.lower(): value for key, value in attrs}
        if attributes.get("id") == "__NEXT_DATA__":
            self._attrs = attributes
            self._data = []

    def handle_data(self, data: str) -> None:
        if self._attrs is not None:
            self._data.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() != "script" or self._attrs is None:
            return
        self.scripts.append((self._attrs, "".join(self._data)))
        self._attrs = None
        self._data = []


def _next_page_state(html_text: str) -> dict[str, object] | None:
    parser = _NextDataParser()
    try:
        parser.feed(html_text)
        parser.close()
    except ValueError:
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_SCHEMA") from None
    if not parser.scripts:
        return None
    if len(parser.scripts) != 1 or parser.scripts[0][0].get("type") != "application/json":
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_SCHEMA")
    text = parser.scripts[0][1]
    if not text.strip():
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_SCHEMA")
    try:
        payload = contract.strict_json(text, parse_float=Decimal)
        page = payload["props"]["pageProps"]["page"]
    except (ValueError, TypeError, KeyError, RecursionError):
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_SCHEMA") from None
    if not isinstance(payload, dict) or not isinstance(page, dict):
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_SCHEMA")
    return page


def _page_source_fields(
    html_text: str,
) -> tuple[dict[str, object], list[object], list[object], object]:
    state = _next_page_state(html_text)
    if state is not None:
        raw_mfobj = state.get("mfobj")
        raw_opinfo = state.get("opinfo")
        raw_holdings = state.get("holdings")
        raw_holding_date = state.get("holdingDate")
        if (
            not isinstance(raw_mfobj, dict)
            or not isinstance(raw_opinfo, list)
            or not isinstance(raw_holdings, list)
            or not (raw_holding_date is None or isinstance(raw_holding_date, str))
        ):
            raise CollectorError("TRENDLYNE_SCHEME_PAGE_SCHEMA")
        return raw_mfobj, raw_opinfo, raw_holdings, raw_holding_date
    raw_mfobj = _json_attribute(html_text, "data-mfobj", default=None)
    raw_opinfo = _json_attribute(html_text, "data-opinfo", default=[])
    raw_holdings = _json_attribute(html_text, "data-holdings", default=[])
    raw_holding_date = _attribute(html_text, "data-holdingdate")
    if (
        not isinstance(raw_mfobj, dict)
        or not isinstance(raw_opinfo, list)
        or not isinstance(raw_holdings, list)
    ):
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_SCHEMA")
    return raw_mfobj, raw_opinfo, raw_holdings, raw_holding_date


class _AnchorParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.links: list[tuple[str, str]] = []
        self._href: str | None = None
        self._text: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() != "a":
            return
        self._href = next((value for key, value in attrs if key.lower() == "href"), None)
        self._text = []

    def handle_data(self, data: str) -> None:
        if self._href is not None:
            self._text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() == "a" and self._href:
            self.links.append((self._href, " ".join(self._text).strip()))
            self._href = None
            self._text = []


def _parse_amcs(raw: bytes) -> list[dict[str, object]]:
    if not raw or len(raw) > _MAX_PAGE_BYTES:
        raise CollectorError("TRENDLYNE_AMC_INDEX_SIZE")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise CollectorError("TRENDLYNE_AMC_INDEX_ENCODING") from None
    parser = _AnchorParser()
    try:
        parser.feed(text)
        parser.close()
    except ValueError:
        raise CollectorError("TRENDLYNE_AMC_INDEX_INVALID") from None

    entries: dict[int, dict[str, object]] = {}
    for href, label in parser.links:
        url = urljoin("https://trendlyne.com", html.unescape(href).strip())
        parsed = urlsplit(url)
        match = _AMC_PAGE.fullmatch(parsed.path)
        if (
            parsed.scheme != "https"
            or parsed.netloc != "trendlyne.com"
            or parsed.query
            or parsed.fragment
            or match is None
        ):
            continue
        amc_id = int(match.group(1))
        entries.setdefault(
            amc_id,
            {
                "amc_id": amc_id,
                "source_url": url,
                "label": _text(label, limit=300),
            },
        )
    if not entries:
        raise CollectorError("TRENDLYNE_AMC_INDEX_EMPTY")
    if len(entries) > _MAX_AMCS:
        raise CollectorError("TRENDLYNE_AMC_COUNT_LIMIT")
    return [entries[key] for key in sorted(entries)]


def _page_url(value: object, base_url: str) -> tuple[str, int] | None:
    if not isinstance(value, str) or not value.strip() or len(value) > 2048:
        return None
    url = urljoin(base_url, html.unescape(value).strip())
    parsed = urlsplit(url)
    match = _SCHEME_PAGE.fullmatch(parsed.path)
    if (
        parsed.scheme != "https"
        or parsed.netloc != "trendlyne.com"
        or parsed.query
        or parsed.fragment
        or match is None
    ):
        return None
    return url, int(match.group(1))


def _parse_index(
    raw: bytes,
    *,
    source_url: str,
    base_url: str,
    amc_id: int,
    tab: str,
    fetched_at: datetime,
) -> tuple[dict[str, object], list[dict[str, object]], set[str]]:
    if not raw or len(raw) > _MAX_INDEX_BYTES:
        raise CollectorError("TRENDLYNE_SCHEME_INDEX_SIZE")
    try:
        payload = contract.strict_json(raw)
    except (ValueError, RecursionError):
        raise CollectorError("TRENDLYNE_SCHEME_INDEX_JSON_INVALID") from None
    body = payload.get("body") if isinstance(payload, dict) else None
    table_data = body.get("tableData") if isinstance(body, dict) else None
    if not isinstance(table_data, list) or len(table_data) > _MAX_SCHEMES:
        raise CollectorError("TRENDLYNE_SCHEME_INDEX_SCHEMA")

    seeds: dict[str, dict[str, object]] = {}
    ambiguous_codes: set[str] = set()
    rejected = 0
    for row in table_data:
        first = row[0] if isinstance(row, list) and row else None
        if not isinstance(first, dict):
            rejected += 1
            continue
        target = _page_url(first.get("url"), base_url)
        code = str(first.get("scheme_code", "")).strip()
        if target is None or not _SCHEME_CODE.fullmatch(code):
            rejected += 1
            continue
        isin = first.get("isin")
        try:
            clean_isin = _source_isin(isin)
        except CollectorError:
            rejected += 1
            continue
        url, page_pk = target
        declared_pk = first.get("pk")
        if declared_pk is not None and (type(declared_pk) is not int or declared_pk != page_pk):
            raise CollectorError("TRENDLYNE_SCHEME_INDEX_ID_MISMATCH")
        item: dict[str, object] = {
            "scheme_code": code,
            "isin": clean_isin,
            "scheme_pk": page_pk,
            "source_url": url,
        }
        if code in ambiguous_codes:
            continue
        prior = seeds.get(code)
        if prior is not None and prior != item:
            ambiguous_codes.add(code)
            seeds.pop(code, None)
            continue
        seeds[code] = item

    source_digest = sha256(raw).hexdigest()
    record = {
        "schema_version": 1,
        "kind": "discovery",
        "source_url": source_url,
        "origin_sha256": source_digest,
        "fetched_at": _stamp(fetched_at),
        "amc_id": amc_id,
        "tab": tab,
        "schemes": [seeds[key] for key in sorted(seeds)],
        "rejected_rows": rejected,
        "ambiguous_rows": len(ambiguous_codes),
    }
    return record, list(seeds.values()), ambiguous_codes


def trendlyne_page_projection(
    raw: bytes,
    *,
    source_url: str,
    seed: Mapping[str, object],
    discovery: Mapping[str, object],
    fetched_at: datetime,
) -> dict[str, object]:
    """Project only retained source fields; the original page HTML is not public."""
    if not raw or len(raw) > _MAX_PAGE_BYTES:
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_SIZE")
    try:
        html_text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_ENCODING") from None
    parsed_url = urlsplit(source_url)
    page_match = _SCHEME_PAGE.fullmatch(parsed_url.path)
    if (
        parsed_url.scheme != "https"
        or parsed_url.netloc != "trendlyne.com"
        or parsed_url.query
        or parsed_url.fragment
        or page_match is None
    ):
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_URL")

    raw_mfobj, raw_opinfo, raw_holdings, raw_holding_date = _page_source_fields(
        html_text
    )
    mfobj = _sanitize_mfobj(raw_mfobj)
    opinfo = _sanitize_opinfo(raw_opinfo)
    holdings = _sanitize_holdings(raw_holdings)
    holding_date = _text(raw_holding_date, limit=120)
    page_code = mfobj.get("scheme_code")
    seed_code = seed.get("scheme_code")
    scheme_code = str(page_code or seed_code or "").strip()
    if not _SCHEME_CODE.fullmatch(scheme_code) or (page_code and str(page_code) != scheme_code):
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_CODE")
    if seed_code is not None and str(seed_code) != scheme_code:
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_CODE_MISMATCH")
    page_pk = int(page_match.group(1))
    if mfobj.get("pk") is not None and (type(mfobj["pk"]) is not int or mfobj["pk"] != page_pk):
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_ID_MISMATCH")
    seed_pk = seed.get("scheme_pk")
    if seed_pk is not None and seed_pk != page_pk:
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_ID_MISMATCH")
    page_isin = mfobj.get("isin")
    seed_isin = seed.get("isin")
    if page_isin is not None and seed_isin is not None and page_isin != seed_isin:
        raise CollectorError("TRENDLYNE_SCHEME_PAGE_ISIN_MISMATCH")
    holding_rows = sum(
        len(section[1].get("tableData", []))
        for section in holdings
        if isinstance(section, list)
        and len(section) == 2
        and isinstance(section[1], dict)
        and isinstance(section[1].get("tableData", []), list)
    )
    if holding_rows > _MAX_HOLDINGS_ROWS_PER_PAGE:
        raise CollectorError("TRENDLYNE_HOLDINGS_ROW_LIMIT")
    page = {
        "schema_version": 1,
        "kind": "scheme_page",
        "source_url": source_url,
        "origin_sha256": sha256(raw).hexdigest(),
        "fetched_at": _stamp(fetched_at),
        "scheme_code": scheme_code,
        "scheme_pk": page_pk,
        "discovery_url": discovery["source_url"],
        "discovery_sha256": discovery["origin_sha256"],
        "discovery_amc_id": discovery["amc_id"],
        "discovery_tab": discovery["tab"],
        "seed_isin": seed_isin,
        "mfobj": mfobj,
        "opinfo": opinfo,
        "holding_date": holding_date,
        "holdings": holdings,
    }
    _validate_page_projection(page)
    return page


def _date_fields(value: object) -> bool:
    if value is None:
        return True
    return isinstance(value, str) and _parse_date(value) is not None


def _clean_projection_text(value: object, *, limit: int = 1000) -> bool:
    return isinstance(value, str) and _text(value, limit=limit) == value


def _validate_page_projection(value: object) -> dict[str, object]:
    if (
        type(value) is not dict
        or set(value) != _PAGE_FIELDS
        or type(value["schema_version"]) is not int
        or value["schema_version"] != 1
        or value["kind"] != "scheme_page"
        or not _sha(value["origin_sha256"])
        or not _sha(value["discovery_sha256"])
        or not isinstance(value["source_url"], str)
        or not isinstance(value["discovery_url"], str)
        or not isinstance(value["scheme_code"], str)
        or not _SCHEME_CODE.fullmatch(value["scheme_code"])
        or type(value["scheme_pk"]) is not int
        or value["scheme_pk"] <= 0
        or type(value["discovery_amc_id"]) is not int
        or value["discovery_amc_id"] <= 0
        or not isinstance(value["discovery_tab"], str)
        or value["discovery_tab"] not in TRENDLYNE_TAB_QUERY_TEMPLATES
        or not isinstance(value["mfobj"], dict)
        or not isinstance(value["opinfo"], list)
        or not isinstance(value["holdings"], list)
        or not _date_fields(value["holding_date"])
        or not isinstance(value["fetched_at"], str)
    ):
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    try:
        fetched_at = datetime.fromisoformat(value["fetched_at"].replace("Z", "+00:00"))
    except ValueError:
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID") from None
    if fetched_at.utcoffset() is None:
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    mfobj = value["mfobj"]
    if (
        set(mfobj) != {"pk", "scheme_code", "isin", "netexpenseratio", "plan", "option"}
        or (mfobj["pk"] is not None and type(mfobj["pk"]) is not int)
        or (
            mfobj["scheme_code"] is not None
            and (
                not isinstance(mfobj["scheme_code"], str)
                or not _SCHEME_CODE.fullmatch(mfobj["scheme_code"])
            )
        )
        or (
            mfobj["isin"] is not None
            and (not isinstance(mfobj["isin"], str) or _source_isin(mfobj["isin"]) != mfobj["isin"])
        )
        or not (
            mfobj["netexpenseratio"] is None
            or type(mfobj["netexpenseratio"]) is int
            or _clean_projection_text(mfobj["netexpenseratio"])
        )
        or any(
            field is not None and not _clean_projection_text(field)
            for field in (mfobj["plan"], mfobj["option"])
        )
    ):
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    for section in value["opinfo"]:
        if (
            type(section) is not dict
            or set(section) != {"items"}
            or not isinstance(section["items"], list)
        ):
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
        for item in section["items"]:
            if (
                not isinstance(item, list)
                or len(item) != 2
                or not isinstance(item[0], str)
                or item[0] not in _OPINFO_PROFILE_LABELS
                or not (item[1] is None or type(item[1]) is int or _clean_projection_text(item[1]))
            ):
                raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    for section in value["holdings"]:
        if (
            not isinstance(section, list)
            or len(section) != 2
            or not _clean_projection_text(section[0])
            or type(section[1]) is not dict
            or set(section[1]) != {"tableHeaders", "tableData"}
            or not isinstance(section[1]["tableHeaders"], list)
            or not isinstance(section[1]["tableData"], list)
        ):
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
        headers = section[1]["tableHeaders"]
        rows = section[1]["tableData"]
        if not headers or len(headers) > 100 or len(rows) > _MAX_HOLDINGS_ROWS_PER_PAGE:
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
        if any(
            type(header) is not dict
            or set(header) != {"name"}
            or not _clean_projection_text(header["name"], limit=300)
            for header in headers
        ):
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
        for row in rows:
            if not isinstance(row, list) or len(row) != len(headers):
                raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
            for cell in row:
                if isinstance(cell, dict):
                    if (
                        set(cell) - {"name", "isin"}
                        or ("name" in cell and not _clean_projection_text(cell["name"]))
                        or (
                            "isin" in cell
                            and (
                                not isinstance(cell["isin"], str)
                                or _source_isin(cell["isin"]) != cell["isin"]
                            )
                        )
                    ):
                        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
                elif not (cell is None or type(cell) is int or _clean_projection_text(cell)):
                    raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    parsed = urlsplit(value["source_url"])
    match = _SCHEME_PAGE.fullmatch(parsed.path)
    if (
        parsed.scheme != "https"
        or parsed.netloc != "trendlyne.com"
        or parsed.query
        or parsed.fragment
        or match is None
        or int(match.group(1)) != value["scheme_pk"]
    ):
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    discovery = urlsplit(value["discovery_url"])
    discovery_query = TRENDLYNE_TAB_QUERY_TEMPLATES[str(value["discovery_tab"])].format(
        amc_id=value["discovery_amc_id"]
    )
    if (
        discovery.scheme != "https"
        or discovery.netloc != "trendlyne.com"
        or discovery.path != "/mutual-fund/getMFdata/"
        or discovery.query != discovery_query
        or discovery.fragment
    ):
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    if value["seed_isin"] is not None:
        if (
            not isinstance(value["seed_isin"], str)
            or _source_isin(value["seed_isin"]) != value["seed_isin"]
        ):
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    raw_code = mfobj.get("scheme_code")
    if raw_code is not None and str(raw_code) != value["scheme_code"]:
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    raw_pk = mfobj.get("pk")
    if raw_pk is not None and (type(raw_pk) is not int or raw_pk != value["scheme_pk"]):
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    return value


def _validate_discovery_projection(value: object) -> dict[str, object]:
    if (
        type(value) is not dict
        or set(value) not in (_DISCOVERY_FIELDS, _DISCOVERY_FIELDS_WITH_AMBIGUOUS)
        or type(value["schema_version"]) is not int
        or value["schema_version"] != 1
        or value["kind"] != "discovery"
        or not _sha(value["origin_sha256"])
        or type(value["amc_id"]) is not int
        or value["amc_id"] <= 0
        or not isinstance(value["tab"], str)
        or value["tab"] not in TRENDLYNE_TAB_QUERY_TEMPLATES
        or not isinstance(value["source_url"], str)
        or not isinstance(value["fetched_at"], str)
        or not isinstance(value["schemes"], list)
        or len(value["schemes"]) > _MAX_SCHEMES
        or type(value["rejected_rows"]) is not int
        or not 0 <= value["rejected_rows"] <= _MAX_SCHEMES
        or type(value.get("ambiguous_rows", 0)) is not int
        or not 0 <= value.get("ambiguous_rows", 0) <= _MAX_SCHEMES
    ):
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    parsed = urlsplit(value["source_url"])
    expected_query = TRENDLYNE_TAB_QUERY_TEMPLATES[str(value["tab"])].format(amc_id=value["amc_id"])
    if (
        parsed.scheme != "https"
        or parsed.netloc != "trendlyne.com"
        or parsed.path != "/mutual-fund/getMFdata/"
        or parsed.query != expected_query
        or parsed.fragment
    ):
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    seen: set[str] = set()
    for seed in value["schemes"]:
        if (
            type(seed) is not dict
            or set(seed) != {"scheme_code", "isin", "scheme_pk", "source_url"}
            or not isinstance(seed["scheme_code"], str)
            or not _SCHEME_CODE.fullmatch(seed["scheme_code"])
            or (
                seed["isin"] is not None
                and (
                    not isinstance(seed["isin"], str) or _source_isin(seed["isin"]) != seed["isin"]
                )
            )
            or type(seed["scheme_pk"]) is not int
            or seed["scheme_pk"] <= 0
            or not isinstance(seed["source_url"], str)
            or seed["scheme_code"] in seen
        ):
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
        target = urlsplit(seed["source_url"])
        match = _SCHEME_PAGE.fullmatch(target.path)
        if (
            target.scheme != "https"
            or target.netloc != "trendlyne.com"
            or target.query
            or target.fragment
            or match is None
            or int(match.group(1)) != seed["scheme_pk"]
        ):
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
        seen.add(seed["scheme_code"])
    try:
        fetched_at = datetime.fromisoformat(value["fetched_at"].replace("Z", "+00:00"))
    except ValueError:
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID") from None
    if fetched_at.utcoffset() is None:
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    return value


def _validate_amc_index_projection(value: object) -> dict[str, object]:
    if (
        type(value) is not dict
        or set(value) != _AMC_INDEX_FIELDS
        or type(value["schema_version"]) is not int
        or value["schema_version"] != 1
        or value["kind"] != "amc_index"
        or value["source_url"] != _AMCS_URL
        or not _sha(value["origin_sha256"])
        or not isinstance(value["fetched_at"], str)
        or not isinstance(value["amcs"], list)
        or not value["amcs"]
        or len(value["amcs"]) > _MAX_AMCS
    ):
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    try:
        fetched_at = datetime.fromisoformat(value["fetched_at"].replace("Z", "+00:00"))
    except ValueError:
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID") from None
    if fetched_at.utcoffset() is None:
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    seen: set[int] = set()
    for amc in value["amcs"]:
        if (
            type(amc) is not dict
            or set(amc) != {"amc_id", "source_url", "label"}
            or type(amc["amc_id"]) is not int
            or amc["amc_id"] <= 0
            or not isinstance(amc["source_url"], str)
            or (amc["label"] is not None and not _clean_projection_text(amc["label"], limit=300))
            or amc["amc_id"] in seen
        ):
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
        parsed = urlsplit(amc["source_url"])
        match = _AMC_PAGE.fullmatch(parsed.path)
        if (
            parsed.scheme != "https"
            or parsed.netloc != "trendlyne.com"
            or parsed.query
            or parsed.fragment
            or match is None
            or int(match.group(1)) != amc["amc_id"]
        ):
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
        seen.add(amc["amc_id"])
    return value


def _verify_amc_links(
    amc_indexes: Sequence[Mapping[str, object]],
    discoveries: Sequence[Mapping[str, object]],
) -> None:
    if len(amc_indexes) != 1:
        raise CollectorError("TRENDLYNE_AMC_INDEX_EVIDENCE_INVALID")
    amcs = amc_indexes[0].get("amcs")
    if not isinstance(amcs, list):
        raise CollectorError("TRENDLYNE_AMC_INDEX_EVIDENCE_INVALID")
    amc_ids = {item["amc_id"] for item in amcs if isinstance(item, dict)}
    if any(discovery["amc_id"] not in amc_ids for discovery in discoveries):
        raise CollectorError("TRENDLYNE_AMC_INDEX_EVIDENCE_INVALID")


def _validate_failure_projection(value: object) -> dict[str, object]:
    if (
        type(value) is not dict
        or set(value) != _FAILED_FIELDS
        or type(value["schema_version"]) is not int
        or value["schema_version"] != 1
        or not isinstance(value["kind"], str)
        or value["kind"] not in {"failed_index", "failed_page"}
        or not isinstance(value["source_url"], str)
        or not isinstance(value["error_code"], str)
        or not re.fullmatch(r"[A-Z0-9_]{1,100}", value["error_code"])
        or type(value["attempt_count"]) is not int
        or not 1 <= value["attempt_count"] <= _RETRY_LIMIT
        or type(value["amc_id"]) is not int
        or value["amc_id"] <= 0
        or not isinstance(value["tab"], str)
        or value["tab"] not in TRENDLYNE_TAB_QUERY_TEMPLATES
    ):
        raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    if value["kind"] == "failed_index":
        parsed = urlsplit(value["source_url"])
        expected = TRENDLYNE_TAB_QUERY_TEMPLATES[str(value["tab"])].format(amc_id=value["amc_id"])
        if (
            parsed.scheme != "https"
            or parsed.netloc != "trendlyne.com"
            or parsed.path != "/mutual-fund/getMFdata/"
            or parsed.query != expected
            or value.get("scheme_code") is not None
        ):
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    else:
        parsed = urlsplit(value["source_url"])
        match = _SCHEME_PAGE.fullmatch(parsed.path)
        if (
            parsed.scheme != "https"
            or parsed.netloc != "trendlyne.com"
            or parsed.query
            or parsed.fragment
            or match is None
            or not isinstance(value["scheme_code"], str)
            or not _SCHEME_CODE.fullmatch(value["scheme_code"])
        ):
            raise CollectorError("TRENDLYNE_PROJECTION_INVALID")
    return value


def _decode_projection_log(raw: bytes) -> list[dict[str, object]]:
    if not raw or len(raw) > _MAX_PROJECTION_BYTES or not raw.endswith(b"\n"):
        raise CollectorError("TRENDLYNE_PROJECTION_LOG_INVALID")
    records: list[dict[str, object]] = []
    try:
        lines = raw.splitlines()
        for line in lines:
            record = contract.strict_json(line)
            if not isinstance(record, dict):
                raise CollectorError("TRENDLYNE_PROJECTION_LOG_INVALID")
            if record.get("kind") == "discovery":
                records.append(_validate_discovery_projection(record))
            elif record.get("kind") == "amc_index":
                records.append(_validate_amc_index_projection(record))
            elif record.get("kind") == "scheme_page":
                records.append(_validate_page_projection(record))
            elif record.get("kind") in {"failed_index", "failed_page"}:
                records.append(_validate_failure_projection(record))
            else:
                raise CollectorError("TRENDLYNE_PROJECTION_LOG_INVALID")
    except (ValueError, RecursionError):
        raise CollectorError("TRENDLYNE_PROJECTION_LOG_INVALID") from None
    discoveries = [record for record in records if record["kind"] == "discovery"]
    pages = [record for record in records if record["kind"] == "scheme_page"]
    if not discoveries or not pages:
        raise CollectorError("TRENDLYNE_PROJECTION_LOG_INVALID")
    _verify_amc_links(
        [record for record in records if record["kind"] == "amc_index"],
        discoveries,
    )
    _verify_discovery_links(discoveries, pages)
    return records


def _verify_discovery_links(
    discoveries: Sequence[Mapping[str, object]], pages: Sequence[Mapping[str, object]]
) -> None:
    index: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for discovery in discoveries:
        key = (str(discovery["source_url"]), str(discovery["origin_sha256"]), str(discovery["tab"]))
        if key in index:
            raise CollectorError("TRENDLYNE_PROJECTION_DUPLICATE_DISCOVERY")
        index[key] = discovery
    for page in pages:
        key = (
            str(page["discovery_url"]),
            str(page["discovery_sha256"]),
            str(page["discovery_tab"]),
        )
        linked_discovery = index.get(key)
        if linked_discovery is None or linked_discovery["amc_id"] != page["discovery_amc_id"]:
            raise CollectorError("TRENDLYNE_PROJECTION_DISCOVERY_MISMATCH")
        seeds = linked_discovery["schemes"]
        if not isinstance(seeds, list):
            raise CollectorError("TRENDLYNE_PROJECTION_DISCOVERY_MISMATCH")
        matched = [
            seed
            for seed in seeds
            if isinstance(seed, dict)
            and seed["source_url"] == page["source_url"]
            and seed["scheme_pk"] == page["scheme_pk"]
        ]
        if len(matched) != 1 or matched[0]["scheme_code"] != page["scheme_code"]:
            raise CollectorError("TRENDLYNE_PROJECTION_DISCOVERY_MISMATCH")
        seed_isin = matched[0]["isin"]
        if page["seed_isin"] != seed_isin:
            raise CollectorError("TRENDLYNE_PROJECTION_DISCOVERY_MISMATCH")


def _opinfo_values(opinfo: Sequence[object]) -> dict[str, list[object]]:
    values: dict[str, list[object]] = defaultdict(list)
    for section in opinfo:
        if not isinstance(section, dict) or not isinstance(section.get("items"), list):
            raise CollectorError("TRENDLYNE_OPINFO_SCHEMA_INVALID")
        for item in section["items"]:
            if (
                not isinstance(item, list)
                or len(item) != 2
                or not isinstance(item[0], str)
                or not item[0].strip()
            ):
                raise CollectorError("TRENDLYNE_OPINFO_SCHEMA_INVALID")
            if item[0].strip() in _OPINFO_PROFILE_LABELS:
                values[item[0].strip()].append(item[1])
    return values


def _one_text(values: Mapping[str, list[object]], label: str) -> str | None:
    items = values.get(label, [])
    return _text(items[0]) if len(items) == 1 else None


def _profile_rows(
    pages: Sequence[Mapping[str, object]], *, observed: date, evidence: str
) -> list[contract.Document]:
    rows: list[contract.Document] = []
    for page in pages:
        opinfo = page["opinfo"]
        if not isinstance(opinfo, list):
            raise CollectorError("TRENDLYNE_OPINFO_SCHEMA_INVALID")
        fields = _opinfo_values(opinfo)
        manager = _one_text(fields, "Manager")
        load_terms = _one_text(fields, "Exit Loads")
        minimum_values = fields.get("Min. Initial Purchase", [])
        minimum = _minimum(minimum_values[0]) if len(minimum_values) == 1 else None
        if manager is None and load_terms is None and minimum is None:
            continue
        fetched_at = datetime.fromisoformat(str(page["fetched_at"]).replace("Z", "+00:00"))
        rows.append(
            _row(
                task=TRENDLYNE_PROFILE_TASK,
                subject_key=str(page["scheme_code"]),
                provider_key=str(page["scheme_pk"]),
                observation_key=f"profile_{observed:%Y%m%d}",
                observed=DateRange(observed, observed),
                frequency="snapshot",
                unit="mixed_disclosure",
                basis="profile",
                values={
                    "manager": manager,
                    "manager_from": None,
                    "manager_to": None,
                    "load_terms": load_terms,
                    "minimum_inr": minimum,
                    "effective_date": None,
                },
                evidence=evidence,
                fetched_at=_stamp(fetched_at),
            )
        )
    return rows


def _ter_rows(
    pages: Sequence[Mapping[str, object]], *, observed: date, evidence: str
) -> list[contract.Document]:
    rows: list[contract.Document] = []
    for page in pages:
        mfobj = page["mfobj"]
        if not isinstance(mfobj, dict):
            raise CollectorError("TRENDLYNE_MFOBJ_SCHEMA_INVALID")
        ter = _decimal(mfobj.get("netexpenseratio"))
        plan = _text(mfobj.get("plan"))
        if ter is None or plan is None:
            continue
        fetched_at = datetime.fromisoformat(str(page["fetched_at"]).replace("Z", "+00:00"))
        rows.append(
            _row(
                task=TRENDLYNE_TER_TASK,
                subject_key=str(page["scheme_code"]),
                provider_key=str(page["scheme_pk"]),
                observation_key=f"ter_{observed:%Y%m%d}",
                observed=DateRange(observed, observed),
                frequency="snapshot",
                unit="percent",
                basis="ter",
                values={
                    "ter": ter,
                    "plan": plan,
                    "option": _text(mfobj.get("option")),
                },
                evidence=evidence,
                fetched_at=_stamp(fetched_at),
            )
        )
    return rows


def _source_month(value: date) -> DateRange:
    start = value.replace(day=1)
    end = date(value.year, value.month, monthrange(value.year, value.month)[1])
    return DateRange(start, end)


def _header_date(headers: Sequence[str]) -> date | None:
    for header in headers:
        match = _AS_OF_DATE.search(header)
        if match is not None:
            return _parse_date(match.group(1))
    return None


def _slug(value: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9]+", "_", value.strip()).strip("_").lower()
    if not slug:
        raise CollectorError("TRENDLYNE_HOLDING_SECTION_INVALID")
    return slug[:48]


def _cell_text(value: object) -> str | None:
    if isinstance(value, dict):
        return _text(value.get("name"))
    return _text(value)


def _number_from_row(
    headers: Sequence[str], row: Sequence[object], predicate: Callable[[str], bool]
) -> tuple[object, str | None]:
    matches = [index for index, header in enumerate(headers) if predicate(header.casefold())]
    if len(matches) > 1:
        raise CollectorError("TRENDLYNE_HOLDING_HEADER_AMBIGUOUS")
    if not matches:
        return None, None
    index = matches[0]
    return row[index], headers[index]


def _holding_rows(
    pages: Sequence[Mapping[str, object]], requested: DateRange, *, evidence: str
) -> tuple[list[contract.Document], dict[str, int]]:
    rows: list[contract.Document] = []
    counts = {"unreadable_rows": 0, "outside_window_rows": 0, "source_date_fallbacks": 0}
    for page in pages:
        holdings = page["holdings"]
        if not isinstance(holdings, list):
            raise CollectorError("TRENDLYNE_HOLDINGS_SCHEMA_INVALID")
        page_date = _parse_date(page["holding_date"])
        fetched_at = datetime.fromisoformat(str(page["fetched_at"]).replace("Z", "+00:00"))
        if page_date is not None and page_date > _capture_day(fetched_at):
            raise CollectorError("TRENDLYNE_HOLDING_SOURCE_DATE_IN_FUTURE")
        for section in holdings:
            if not isinstance(section, list) or len(section) != 2:
                raise CollectorError("TRENDLYNE_HOLDINGS_SECTION_INVALID")
            section_title, table = section
            title = _text(section_title)
            if title is None or not isinstance(table, dict):
                raise CollectorError("TRENDLYNE_HOLDINGS_SECTION_INVALID")
            headers_raw = table.get("tableHeaders")
            data_rows = table.get("tableData")
            if not isinstance(headers_raw, list) or not isinstance(data_rows, list):
                raise CollectorError("TRENDLYNE_HOLDINGS_TABLE_INVALID")
            headers: list[str] = []
            for header in headers_raw:
                if not isinstance(header, dict) or _text(header.get("name")) is None:
                    raise CollectorError("TRENDLYNE_HOLDINGS_HEADER_INVALID")
                headers.append(str(_text(header["name"])))
            if not headers or len(headers) > 100 or len(data_rows) > _MAX_HOLDINGS_ROWS_PER_PAGE:
                raise CollectorError("TRENDLYNE_HOLDINGS_TABLE_LIMIT")
            as_of = _header_date(headers)
            if as_of is None:
                as_of = page_date
                if as_of is not None:
                    counts["source_date_fallbacks"] += len(data_rows)
            if data_rows and as_of is None:
                raise CollectorError("TRENDLYNE_HOLDING_SOURCE_DATE_UNAVAILABLE")
            if as_of is None:
                continue
            if as_of > _capture_day(fetched_at):
                raise CollectorError("TRENDLYNE_HOLDING_SOURCE_DATE_IN_FUTURE")
            observed = _source_month(as_of)
            in_window = observed.start >= requested.start and observed.end <= requested.end
            for index, row in enumerate(data_rows):
                if not isinstance(row, list) or len(row) != len(headers):
                    raise CollectorError("TRENDLYNE_HOLDING_ROW_SHAPE")
                if not in_window:
                    counts["outside_window_rows"] += 1
                    continue
                security_name: str | None = None
                security_isin: str | None = None
                for cell in row:
                    if isinstance(cell, dict) and isinstance(cell.get("name"), str):
                        security_name = _text(cell["name"])
                        candidate_isin = cell.get("isin")
                        if isinstance(candidate_isin, str):
                            try:
                                contract.isin(candidate_isin)
                            except (ValueError, TypeError):
                                security_isin = None
                            else:
                                security_isin = candidate_isin
                        break
                if security_name is None:
                    for header, cell in zip(headers, row, strict=True):
                        if header.casefold() in {"security name", "name"}:
                            security_name = _cell_text(cell)
                            break
                if security_name is None:
                    counts["unreadable_rows"] += 1
                    continue

                value_raw, _ = _number_from_row(headers, row, lambda name: "value as of" in name)
                weight_raw, _ = _number_from_row(
                    headers,
                    row,
                    lambda name: (
                        "total holding" in name or "net assets" in name
                    )
                    and "change" not in name,
                )
                quantity_raw, _ = _number_from_row(
                    headers, row, lambda name: name.strip() == "quantity"
                )
                sector_raw, _ = _number_from_row(
                    headers, row, lambda name: name.strip() == "sector"
                )
                issuer_raw, _ = _number_from_row(
                    headers, row, lambda name: name.strip() in {"issuer", "issuer name"}
                )
                rating_raw, _ = _number_from_row(
                    headers, row, lambda name: name.strip() in {"rating", "indian credit rating"}
                )
                maturity_raw, _ = _number_from_row(
                    headers, row, lambda name: name.strip() == "maturity date"
                )
                coupon_raw, _ = _number_from_row(
                    headers, row, lambda name: name.strip() in {"coupon", "coupon rate"}
                )
                currency_raw, _ = _number_from_row(
                    headers, row, lambda name: name.strip() == "currency"
                )
                currency = _text(currency_raw, limit=3)
                if currency is not None and not re.fullmatch(r"[A-Z]{3}", currency):
                    currency = None
                rows.append(
                    _row(
                        task=TRENDLYNE_HOLDINGS_TASK,
                        subject_key=str(page["scheme_code"]),
                        provider_key=str(page["scheme_pk"]),
                        observation_key=(f"holdings_{as_of:%Y%m%d}_{_slug(title)}_{index:06d}"),
                        observed=observed,
                        frequency="month",
                        unit="mixed_disclosure",
                        basis="summary",
                        values={
                            "security_id": None,
                            "isin": security_isin,
                            "raw_name": security_name,
                            "asset_type": _slug(title),
                            "quantity": _decimal(quantity_raw, allow_percent=False),
                            "value": _decimal(value_raw, allow_percent=False),
                            "currency": currency,
                            "weight_percent": _decimal(weight_raw),
                            "sector": _cell_text(sector_raw),
                            "issuer": _cell_text(issuer_raw),
                            "rating": _cell_text(rating_raw),
                            "maturity": _as_iso_date(maturity_raw),
                            "coupon_percent": _decimal(coupon_raw),
                        },
                        evidence=evidence,
                        fetched_at=_stamp(fetched_at),
                    )
                )
    return rows, counts


def _as_iso_date(value: object) -> str | None:
    parsed = _parse_date(value)
    return parsed.isoformat() if parsed is not None else None


def _row(
    *,
    task: TaskKey,
    subject_key: str,
    provider_key: str,
    observation_key: str,
    observed: DateRange,
    frequency: str,
    unit: str,
    basis: str,
    values: dict[str, object],
    evidence: str,
    fetched_at: str,
) -> contract.Document:
    return {
        "schema_version": 1,
        **task.fields(),
        "subject": {"kind": "scheme", "namespace": "amfi", "key": subject_key},
        "provider_key": provider_key,
        "observation_key": observation_key,
        "observed": observed.fields(),
        "frequency": frequency,
        "unit": unit,
        "basis": basis,
        "session_timezone": None,
        "published_at": None,
        "fetched_at": fetched_at,
        "observed_at": None,
        "evidence": evidence,
        "revision": 0,
        "revision_status": "unknown",
        "data_class": "observed",
        "quality": "warning",
        "values": values,
    }


def _records(
    lane: str,
    pages: Sequence[Mapping[str, object]],
    requested: DateRange,
    *,
    evidence: str,
    registry: contract.Document,
) -> tuple[list[contract.Document], dict[str, int]]:
    task, _, _ = _TASKS[lane]
    if lane in {"trendlyne_profiles", "trendlyne_ter"}:
        capture_day = _capture_day(
            max(
                datetime.fromisoformat(str(page["fetched_at"]).replace("Z", "+00:00"))
                for page in pages
            )
        )
        if requested != DateRange(capture_day, capture_day):
            raise CollectorError("TRENDLYNE_CURRENT_SNAPSHOT_ONLY")
        if any(
            _capture_day(datetime.fromisoformat(str(page["fetched_at"]).replace("Z", "+00:00")))
            != capture_day
            for page in pages
        ):
            raise CollectorError("TRENDLYNE_CAPTURE_CROSSED_SOURCE_DAY")
        rows = (
            _profile_rows(pages, observed=capture_day, evidence=evidence)
            if lane == "trendlyne_profiles"
            else _ter_rows(pages, observed=capture_day, evidence=evidence)
        )
        counts = {"pages": len(pages), "rows": len(rows)}
        if lane == "trendlyne_ter":
            counts["ter_plan_unavailable"] = sum(
                1
                for page in pages
                if isinstance(page["mfobj"], dict)
                and _decimal(page["mfobj"].get("netexpenseratio")) is not None
                and _text(page["mfobj"].get("plan")) is None
            )
    else:
        rows, counts = _holding_rows(pages, requested, evidence=evidence)
        counts |= {"pages": len(pages), "rows": len(rows)}
    if not rows:
        if lane == "trendlyne_ter" and counts.get("ter_plan_unavailable", 0):
            raise CollectorError("TRENDLYNE_TER_PLAN_UNAVAILABLE")
        raise CollectorError("TRENDLYNE_NORMALIZED_ROWS_EMPTY")
    for row in rows:
        contract.observation(row, registry)
    return rows, counts


def _error(
    code: str,
    category: str,
    message: str,
    *,
    attempts: int = 1,
) -> dict[str, object]:
    return {
        "code": code,
        "category": category,
        "stage": "normalize",
        "http_code": None,
        "subprocess_code": None,
        "retryable": False,
        "message": message,
        "attempt_count": attempts,
        "sample_ref": TRENDLYNE_PROJECTION_MEMBER,
    }


def build_trendlyne_candidate(
    lane: str,
    projections: Sequence[Mapping[str, object]],
    requested: DateRange,
    *,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Build one source-specific baseline from sanitized page projections."""
    task_info = _TASKS.get(lane)
    if task_info is None:
        raise CollectorError("TRENDLYNE_LANE_NOT_ALLOWED")
    task, source_ref, mapping_version = task_info
    if (
        not projections
        or len(projections) > _MAX_SCHEMES + _MAX_AMCS * len(TRENDLYNE_TAB_QUERY_TEMPLATES) + 1
    ):
        raise CollectorError("TRENDLYNE_PAGE_COUNT")
    amc_indexes = []
    discoveries = []
    pages = []
    failures = []
    for item in projections:
        if item.get("kind") == "discovery":
            record = _validate_discovery_projection(item)
            discoveries.append(record)
        elif item.get("kind") == "amc_index":
            record = _validate_amc_index_projection(item)
            amc_indexes.append(record)
        elif item.get("kind") == "scheme_page":
            record = _validate_page_projection(item)
            pages.append(record)
        else:
            record = _validate_failure_projection(item)
            failures.append(record)
    _verify_amc_links(amc_indexes, discoveries)
    _verify_discovery_links(discoveries, pages)
    projection_bytes = b"".join(
        encode(item) + b"\n" for item in [*amc_indexes, *discoveries, *pages, *failures]
    )
    if len(projection_bytes) > _MAX_PROJECTION_BYTES:
        raise CollectorError("TRENDLYNE_PROJECTION_SIZE")
    projection_evidence = sha256(projection_bytes).hexdigest()
    rows, counts = _records(
        lane,
        pages,
        requested,
        evidence=projection_evidence,
        registry=registry,
    )
    raw_members = {TRENDLYNE_PROJECTION_MEMBER: (projection_bytes, "application/x-ndjson")}
    created = _stamp(created_at)
    capture = _stamp(fetched_at)
    candidate = build_package_e_candidate(
        task=task,
        rows=rows,
        raw_members=raw_members,
        requested=requested,
        partition_id=f"{lane}_{requested.start.isoformat()}_{requested.end.isoformat()}",
        scope=(
            "trendlyne_monthly_holdings_summary"
            if lane == "trendlyne_holdings"
            else "trendlyne_current_scheme_snapshot"
        ),
        source_ref=source_ref,
        mapping_version=mapping_version,
        fetched_at=datetime.fromisoformat(capture.replace("Z", "+00:00")),
        created_at=datetime.fromisoformat(created.replace("Z", "+00:00")),
        collector_commit=collector_commit,
        registry=registry,
    )
    errors = [
        _error(
            "TRENDLYNE_UNIVERSE_COVERAGE_UNKNOWN",
            "coverage",
            (
                "Trendlyne scheme-page inventory is partial; no expected scheme count "
                "or completeness is asserted"
            ),
        )
    ]
    rejected_index_rows = sum(
        count for item in discoveries if type(count := item.get("rejected_rows")) is int
    )
    if rejected_index_rows:
        errors.append(
            _error(
                "TRENDLYNE_INDEX_ROWS_REJECTED",
                "coverage",
                f"{rejected_index_rows} scheme-index row(s) were rejected for "
                "invalid identity or route",
            )
        )
    ambiguous_index_rows = sum(
        count for item in discoveries if type(count := item.get("ambiguous_rows", 0)) is int
    )
    if ambiguous_index_rows:
        errors.append(
            _error(
                "TRENDLYNE_AMBIGUOUS_SCHEME_CODES_SKIPPED",
                "coverage",
                f"{ambiguous_index_rows} ambiguous scheme-code group(s) were skipped "
                "rather than selecting an ambiguous identity",
            )
        )
    if lane == "trendlyne_profiles":
        errors.append(
            _error(
                "TRENDLYNE_PROFILE_EFFECTIVE_DATES_UNAVAILABLE",
                "source_quality",
                (
                    "Manager tenure and profile effective dates are not supplied by "
                    "this route and remain null"
                ),
            )
        )
    elif lane == "trendlyne_ter":
        errors.append(
            _error(
                "TRENDLYNE_TER_HISTORY_UNAVAILABLE",
                "source_quality",
                (
                    "TER is a current captured snapshot; historical revision dates are "
                    "not supplied by this route"
                ),
            )
        )
        if counts.get("ter_plan_unavailable", 0):
            errors.append(
                _error(
                    "TRENDLYNE_TER_PLAN_UNAVAILABLE",
                    "coverage",
                    (
                        f"{counts['ter_plan_unavailable']} TER page(s) omitted because "
                        "the source plan was unavailable"
                    ),
                )
            )
    else:
        errors.append(
            _error(
                "TRENDLYNE_HOLDINGS_SUMMARY_ONLY",
                "source_quality",
                (
                    "Holdings are retained at summary depth; exact source dates remain "
                    "in observation keys and raw projections"
                ),
            )
        )
    if counts.get("unreadable_rows", 0):
        errors.append(
            _error(
                "TRENDLYNE_HOLDINGS_ROWS_WITHOUT_SECURITY_NAME",
                "coverage",
                (
                    f"{counts['unreadable_rows']} holdings row(s) lacked a usable "
                    "source name and were excluded"
                ),
            )
        )
    if counts.get("outside_window_rows", 0):
        errors.append(
            _error(
                "TRENDLYNE_HOLDINGS_ROWS_OUTSIDE_REQUEST",
                "coverage",
                (
                    f"{counts['outside_window_rows']} holdings row(s) had source "
                    "periods outside the requested range"
                ),
            )
        )
    if counts.get("source_date_fallbacks", 0):
        errors.append(
            _error(
                "TRENDLYNE_HOLDINGS_PAGE_DATE_USED",
                "source_quality",
                (
                    f"{counts['source_date_fallbacks']} holding row(s) used the page-"
                    "level source date because no section date was supplied"
                ),
            )
        )

    def failed_attempts(kind: str) -> int:
        total = 0
        for failure in failures:
            count = failure.get("attempt_count")
            if failure.get("kind") == kind and type(count) is int:
                total += count
        return total

    failed_indexes = sum(1 for item in failures if item["kind"] == "failed_index")
    if failed_indexes:
        failed_index_attempts = failed_attempts("failed_index")
        errors.append(
            _error(
                "TRENDLYNE_INDEX_REQUEST_FAILURES",
                "coverage",
                f"{failed_indexes} AMC scheme-index request(s) failed in "
                f"{failed_index_attempts} attempt(s)",
                attempts=failed_index_attempts,
            )
        )
    failed_pages = sum(1 for item in failures if item["kind"] == "failed_page")
    if failed_pages:
        failed_page_attempts = failed_attempts("failed_page")
        errors.append(
            _error(
                "TRENDLYNE_SCHEME_PAGE_FAILURES",
                "coverage",
                f"{failed_pages} scheme page(s) failed in {failed_page_attempts} attempt(s) "
                "and are not represented",
                attempts=failed_page_attempts,
            )
        )
    candidate.manifest["errors"] = errors
    contract.manifest(candidate.manifest, registry)
    return candidate


def _project_log(raw_records: Sequence[Mapping[str, object]]) -> bytes:
    return b"".join(encode(item) + b"\n" for item in raw_records)


def verify_trendlyne_candidate(
    manifest: contract.Document,
    members: Mapping[str, bytes],
    registry: contract.Document,
) -> None:
    """Rebuild normalized rows from the sanitized source projection and verify origin digests."""
    source_to_lane = {source_ref: lane for lane, (_, source_ref, _) in _TASKS.items()}
    source_ref = manifest.get("source_ref")
    lane = source_to_lane.get(source_ref) if isinstance(source_ref, str) else None
    if lane is None or set(members) != {
        TRENDLYNE_PROJECTION_MEMBER,
        "normalized/observations.jsonl",
    }:
        raise CollectorError("TRENDLYNE_MEMBER_SET_INVALID")
    projections = _decode_projection_log(members[TRENDLYNE_PROJECTION_MEMBER])
    partition = manifest["partitions"][0]
    expected = partition["expected_range"]
    rebuilt = build_trendlyne_candidate(
        lane,
        projections,
        DateRange(date.fromisoformat(expected["start"]), date.fromisoformat(expected["end"])),
        fetched_at=datetime.fromisoformat(manifest["fetched_at"]),
        created_at=datetime.fromisoformat(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise CollectorError("TRENDLYNE_SOURCE_PROJECTION_MISMATCH")


def _validate_page_response(path: Path) -> None:
    raw = path.read_bytes()
    if not raw or len(raw) > _MAX_PAGE_BYTES:
        raise ValueError("TRENDLYNE_SCHEME_PAGE_SIZE")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise ValueError("TRENDLYNE_SCHEME_PAGE_ENCODING") from None
    _page_source_fields(text)


def _validate_amc_index(path: Path) -> None:
    _parse_amcs(path.read_bytes())


def _validate_json_index(path: Path) -> None:
    raw = path.read_bytes()
    payload = contract.strict_json(raw)
    body = payload.get("body") if isinstance(payload, dict) else None
    if not isinstance(body, dict) or not isinstance(body.get("tableData"), list):
        raise ValueError("TRENDLYNE_SCHEME_INDEX_SCHEMA")


def _fetch(
    downloader: Downloader,
    *,
    url: str,
    route: str,
    media: str,
    limit: int,
    validator: Callable[[Path], None],
) -> FetchReceipt:
    for attempt in range(1, _RETRY_LIMIT + 1):
        try:
            receipt = downloader.fetch(
                url,
                media,
                limit=limit,
                validate=validator,
                timeout=20,
                total_timeout=60,
                package_e_query=route,
            )
        except FetchError as exc:
            if not exc.retryable or attempt == _RETRY_LIMIT:
                raise _TrendlyneFetchFailure(exc, attempt_count=attempt) from exc
            wait = exc.retry_after if exc.retry_after is not None else 2 ** (attempt - 1)
            if wait > 30:
                failure = FetchError("TRENDLYNE_RETRY_BUDGET_EXCEEDED", status=exc.status)
                raise _TrendlyneFetchFailure(failure, attempt_count=attempt) from None
            time.sleep(max(0, wait))
        else:
            time.sleep(_REQUEST_DELAY_SECONDS)
            return receipt
    raise CollectorError("TRENDLYNE_RETRY_EXHAUSTED")


def collect_trendlyne_candidate(
    store: BlobStore,
    lane: str,
    requested: DateRange,
    *,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse,
) -> CandidatePackage:
    """Collect a bounded Trendlyne scheme-page snapshot with explicit per-page failures."""
    if lane not in _TASKS:
        raise CollectorError("TRENDLYNE_LANE_NOT_ALLOWED")
    now = datetime.now(_IST).date()
    if lane in {"trendlyne_profiles", "trendlyne_ter"} and requested != DateRange(now, now):
        raise CollectorError("TRENDLYNE_CURRENT_SNAPSHOT_ONLY")
    downloader = Downloader(
        store,
        frozenset({"trendlyne.com"}),
        open_response=open_response,
    )
    amc_receipt = _fetch(
        downloader,
        url=_AMCS_URL,
        route="trendlyne_amc_index",
        media="text/html",
        limit=_MAX_PAGE_BYTES,
        validator=_validate_amc_index,
    )
    amc_raw = store.verify(amc_receipt.blob).read_bytes()
    amcs = _parse_amcs(amc_raw)
    amc_index = {
        "schema_version": 1,
        "kind": "amc_index",
        "source_url": _AMCS_URL,
        "origin_sha256": sha256(amc_raw).hexdigest(),
        "fetched_at": _stamp(amc_receipt.fetched_at),
        "amcs": amcs,
    }
    discovery_records: list[dict[str, object]] = []
    seed_sources: dict[str, tuple[dict[str, object], dict[str, object]]] = {}
    ambiguous_codes: set[str] = set()
    failed_pages: list[dict[str, object]] = []
    stop_discovery = False
    for amc in amcs:
        amc_id_value = amc.get("amc_id")
        amc_url_value = amc.get("source_url")
        if not isinstance(amc_id_value, int) or not isinstance(amc_url_value, str):
            raise CollectorError("TRENDLYNE_AMC_INDEX_EVIDENCE_INVALID")
        amc_id, amc_url = amc_id_value, amc_url_value
        for tab, query_template in TRENDLYNE_TAB_QUERY_TEMPLATES.items():
            query = query_template.format(amc_id=amc_id)
            url = f"{_MF_DATA_URL}?{query}"
            route = f"trendlyne_mf_index_{tab.lower()}"
            try:
                receipt = _fetch(
                    downloader,
                    url=url,
                    route=route,
                    media="application/json",
                    limit=_MAX_INDEX_BYTES,
                    validator=_validate_json_index,
                )
            except _TrendlyneFetchFailure as exc:
                discovery_records.append(
                    {
                        "schema_version": 1,
                        "kind": "failed_index",
                        "source_url": url,
                        "error_code": str(exc),
                        "attempt_count": exc.attempt_count,
                        "amc_id": amc_id,
                        "tab": tab,
                        "scheme_code": None,
                    }
                )
                if exc.status in {401, 403, 429} or str(exc) == "UPSTREAM_CHALLENGE":
                    stop_discovery = True
                    break
                continue
            raw = store.verify(receipt.blob).read_bytes()
            discovery, seeds, local_ambiguities = _parse_index(
                raw,
                source_url=url,
                base_url=amc_url,
                amc_id=amc_id,
                tab=tab,
                fetched_at=receipt.fetched_at,
            )
            ambiguous_here = set(local_ambiguities)
            for code in local_ambiguities:
                ambiguous_codes.add(code)
                if seed_sources.pop(code, None) is not None:
                    for earlier in discovery_records:
                        schemes = earlier.get("schemes")
                        if isinstance(schemes, list) and any(
                            item["scheme_code"] == code for item in schemes
                        ):
                            earlier["schemes"] = [
                                item for item in schemes if item["scheme_code"] != code
                            ]
                            earlier["ambiguous_rows"] = (
                                int(earlier.get("ambiguous_rows", 0)) + 1
                            )
            for seed in seeds:
                code = str(seed["scheme_code"])
                if code in ambiguous_codes:
                    ambiguous_here.add(code)
                    continue
                prior = seed_sources.get(code)
                if prior is not None and prior[0] != seed:
                    ambiguous_codes.add(code)
                    seed_sources.pop(code, None)
                    ambiguous_here.add(code)
                    for earlier in discovery_records:
                        schemes = earlier.get("schemes")
                        if isinstance(schemes, list) and any(
                            item["scheme_code"] == code for item in schemes
                        ):
                            earlier["schemes"] = [
                                item for item in schemes if item["scheme_code"] != code
                            ]
                            earlier["ambiguous_rows"] = (
                                int(earlier.get("ambiguous_rows", 0)) + 1
                            )
                    continue
                seed_sources.setdefault(code, (seed, discovery))
            if ambiguous_here:
                discovery["schemes"] = [
                    item for item in discovery["schemes"] if item["scheme_code"] not in ambiguous_here
                ]
                discovery["ambiguous_rows"] = len(ambiguous_here)
            discovery_records.append(discovery)
            if len(seed_sources) > _MAX_SCHEMES:
                raise CollectorError("TRENDLYNE_SCHEME_COUNT_LIMIT")
        if stop_discovery:
            break

    if not seed_sources:
        if any(item.get("error_code") == "UPSTREAM_CHALLENGE" for item in discovery_records):
            raise CollectorError("TRENDLYNE_UPSTREAM_CHALLENGE")
        raise CollectorError("TRENDLYNE_SCHEME_INDEX_EMPTY")
    pages: list[dict[str, object]] = []
    for code in sorted(seed_sources, key=lambda value: (int(value), value)):
        seed, discovery = seed_sources[code]
        source_url = str(seed["source_url"])
        try:
            receipt = _fetch(
                downloader,
                url=source_url,
                route="trendlyne_scheme_page",
                media="text/html",
                limit=_MAX_PAGE_BYTES,
                validator=_validate_page_response,
            )
        except _TrendlyneFetchFailure as exc:
            failed_pages.append(
                {
                    "schema_version": 1,
                    "kind": "failed_page",
                    "scheme_code": code,
                    "source_url": source_url,
                    "error_code": str(exc),
                    "attempt_count": exc.attempt_count,
                    "amc_id": discovery["amc_id"],
                    "tab": discovery["tab"],
                }
            )
            if exc.status in {401, 403, 429} or str(exc) == "UPSTREAM_CHALLENGE":
                break
            continue
        raw = store.verify(receipt.blob).read_bytes()
        pages.append(
            trendlyne_page_projection(
                raw,
                source_url=source_url,
                seed=seed,
                discovery=discovery,
                fetched_at=receipt.fetched_at,
            )
        )

    if not pages:
        if any(item.get("error_code") == "UPSTREAM_CHALLENGE" for item in failed_pages):
            raise CollectorError("TRENDLYNE_UPSTREAM_CHALLENGE")
        raise CollectorError("TRENDLYNE_SCHEME_PAGES_EMPTY")
    projections: list[Mapping[str, object]] = [
        amc_index,
        *discovery_records,
        *pages,
        *failed_pages,
    ]
    fetched_at = max(
        [amc_receipt.fetched_at]
        + [
            datetime.fromisoformat(str(item["fetched_at"]).replace("Z", "+00:00"))
            for item in [*discovery_records, *pages]
            if isinstance(item.get("fetched_at"), str)
        ]
    )
    return build_trendlyne_candidate(
        lane,
        projections,
        requested,
        fetched_at=fetched_at,
        created_at=fetched_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def verify_trendlyne_profile_candidate(
    manifest: contract.Document, members: dict[str, bytes], registry: contract.Document
) -> None:
    verify_trendlyne_candidate(manifest, members, registry)


def verify_trendlyne_ter_candidate(
    manifest: contract.Document, members: dict[str, bytes], registry: contract.Document
) -> None:
    verify_trendlyne_candidate(manifest, members, registry)


def verify_trendlyne_holdings_candidate(
    manifest: contract.Document, members: dict[str, bytes], registry: contract.Document
) -> None:
    verify_trendlyne_candidate(manifest, members, registry)
