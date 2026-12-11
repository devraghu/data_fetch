"""AMFI benchmark declarations joined to AMFI scheme categories."""

from __future__ import annotations

import csv
import json
import math
import re
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, date, datetime
from hashlib import sha256
from io import StringIO
from pathlib import Path

from zoneinfo import ZoneInfo

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import build_package_e_candidate
from market_data.transport import Downloader, OpenResponse

AMFI_BENCHMARK_TASK = TaskKey("mf_benchmark_map", "amfi", "github")
AMFI_BENCHMARK_SOURCE_REF = "amfi_benchmark_category_join"
AMFI_BENCHMARK_MAPPING_VERSION = "amfi_benchmark_category_join_v1"
AMFI_SCHEME_DATA_MEMBER = "raw/amfi_scheme_data.csv"
AMFI_BENCHMARK_PROVENANCE_MEMBER = "raw/amfi_benchmark_join_provenance.json"
AMFI_BENCHMARK_PAGE_TABS = (
    "debtSchemes",
    "equitySchemes",
    "equitySectoral",
    "equityThematic",
    "hybridSchemes",
    "solutionOriented",
)

_SCHEME_DATA_URL = "https://portal.amfiindia.com/DownloadSchemeData_Po.aspx?mf=0"
_BENCHMARK_PAGE_URL = "https://www.amfiindia.com/otherdata/listofbenchmarkindices"
_BENCHMARK_PAGE_ROUTES = {
    "debtSchemes": "amfi_benchmark_debt",
    "equitySchemes": "amfi_benchmark_equity",
    "equitySectoral": "amfi_benchmark_equity_sectoral",
    "equityThematic": "amfi_benchmark_equity_thematic",
    "hybridSchemes": "amfi_benchmark_hybrid",
    "solutionOriented": "amfi_benchmark_solution",
}
_BENCHMARK_TAB_NAMES = {
    "debtSchemes": "Debt Schemes",
    "equitySchemes": "Equity - Schemes",
    "equitySectoral": "Equity - Sectorial",
    "equityThematic": "Equity - Thematic",
    "hybridSchemes": "Hybrid Schemes",
    "solutionOriented": "Solution Oriented",
}
_BENCHMARK_TAB_QUERIES = {
    "debtSchemes": "debt-schemes",
    "equitySchemes": "equity-schemes",
    "equitySectoral": "equity-sectorial",
    "equityThematic": "equity-thematic",
    "hybridSchemes": "hybrid-schemes",
    "solutionOriented": "solution-oriented",
}
_MAX_SCHEME_DATA_BYTES = 32 * 1024**2
_MAX_BENCHMARK_PAGE_BYTES = 8 * 1024**2
_MAX_SCHEME_ROWS = 100_000
_MAX_PAGE_CATEGORIES = 10_000
_MAX_BENCHMARKS_PER_CATEGORY = 100
_SCHEME_CODE = re.compile(r"[0-9]{1,12}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_HEADER = re.compile(r"[^a-z0-9]+")
_FLIGHT_FRAME = re.compile(r'self\.__next_f\.push\(\[\s*[0-9]+\s*,\s*("(?:\\.|[^"\\])*")\s*\]\s*\)')
_CATEGORY_ALIASES = {
    "debt": "debtschemes",
    "debtscheme": "debtschemes",
    "equity": "equityschemes",
    "equityscheme": "equityschemes",
    "hybrid": "hybridschemes",
    "hybridscheme": "hybridschemes",
    "otherscheme": "otherschemes",
    "solutionoriented": "solutionorientedschemes",
    "solutionorientedscheme": "solutionorientedschemes",
}
_IST = ZoneInfo("Asia/Kolkata")


def _stamp(value: datetime) -> str:
    if value.utcoffset() is None:
        raise CollectorError("AMFI_BENCHMARK_TIMESTAMP_REQUIRES_TIMEZONE")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _capture_day(value: datetime) -> date:
    if value.utcoffset() is None:
        raise CollectorError("AMFI_BENCHMARK_TIMESTAMP_REQUIRES_TIMEZONE")
    return value.astimezone(_IST).date()


def _clean(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and math.isnan(value):
        return ""
    return " ".join(str(value).replace("\xa0", " ").split())


def _header_key(value: object) -> str:
    return _HEADER.sub("", _clean(value).casefold())


def _category_key(value: str) -> str:
    normalized = _header_key(value)
    return _CATEGORY_ALIASES.get(normalized, normalized)


def _split_scheme_category(value: str) -> tuple[str, str]:
    parts = re.split(r"\s+-\s+", value.strip(), maxsplit=1)
    return (parts[0].strip(), parts[1].strip()) if len(parts) == 2 else (value.strip(), "")


def _parse_scheme_data(raw: bytes) -> list[tuple[str, str, str]]:
    if not raw or len(raw) > _MAX_SCHEME_DATA_BYTES:
        raise CollectorError("AMFI_BENCHMARK_SCHEME_DATA_SIZE")
    try:
        text = raw.decode("utf-8-sig")
        reader = csv.reader(StringIO(text, newline=""), strict=True)
        headers = next(reader)
    except (UnicodeDecodeError, csv.Error, StopIteration):
        raise CollectorError("AMFI_BENCHMARK_SCHEME_DATA_CSV_INVALID") from None

    positions: dict[str, int] = {}
    for index, name in enumerate(headers):
        key = _header_key(name)
        if not key or key in positions:
            raise CollectorError("AMFI_BENCHMARK_SCHEME_DATA_HEADER_INVALID")
        positions[key] = index
    code_index = positions.get("code", positions.get("schemecode"))
    category_index = positions.get("schemecategory")
    if code_index is None or category_index is None:
        raise CollectorError("AMFI_BENCHMARK_SCHEME_DATA_HEADER_MISSING")

    result: list[tuple[str, str, str]] = []
    seen: dict[str, tuple[str, str]] = {}
    try:
        for values in reader:
            if not any(_clean(value) for value in values):
                continue
            if len(values) != len(headers):
                raise CollectorError("AMFI_BENCHMARK_SCHEME_DATA_ROW_WIDTH")
            code = _clean(values[code_index])
            category = _clean(values[category_index])
            if _SCHEME_CODE.fullmatch(code) is None:
                raise CollectorError("AMFI_BENCHMARK_SCHEME_CODE_INVALID")
            main_category, subcategory = _split_scheme_category(category) if category else ("", "")
            previous = seen.get(code)
            if previous is not None:
                if previous != (main_category, subcategory):
                    raise CollectorError("AMFI_BENCHMARK_SCHEME_CATEGORY_AMBIGUOUS")
                raise CollectorError("AMFI_BENCHMARK_DUPLICATE_SCHEME_CODE")
            seen[code] = (main_category, subcategory)
            result.append((code, main_category, subcategory))
            if len(result) > _MAX_SCHEME_ROWS:
                raise CollectorError("AMFI_BENCHMARK_SCHEME_ROW_LIMIT")
    except csv.Error:
        raise CollectorError("AMFI_BENCHMARK_SCHEME_DATA_CSV_INVALID") from None

    if not result:
        raise CollectorError("AMFI_BENCHMARK_SCHEME_DATA_EMPTY")
    return result


def _benchmark_columns(columns: Sequence[object]) -> list[object]:
    accepted = []
    for column in columns:
        key = _header_key(column)
        if (
            "benchmark" in key
            or "indexname" in key
            or key in {"nseindex", "bseindex", "crisilindex"}
        ):
            accepted.append(column)
    return accepted


def _table_categories(html: str) -> list[dict[str, object]]:
    import pandas as pd

    try:
        tables = pd.read_html(StringIO(html))
    except (ValueError, ImportError):
        return []
    categories: dict[tuple[str, str], set[tuple[str, str]]] = defaultdict(set)
    for table in tables:
        columns = list(table.columns)
        category_col = next(
            (column for column in columns if _header_key(column) == "category"), None
        )
        subcategory_col = next(
            (
                column
                for column in columns
                if _header_key(column) in {"subcategory", "fundcategory"}
            ),
            None,
        )
        benchmark_cols = _benchmark_columns(columns)
        if category_col is None or subcategory_col is None or not benchmark_cols:
            continue
        for _, row in table.iterrows():
            category = _clean(row.get(category_col))
            subcategory = _clean(row.get(subcategory_col))
            benchmarks = {
                (_clean(row.get(column)), _clean(column))
                for column in benchmark_cols
                if _clean(row.get(column))
            }
            if not category and not subcategory and not benchmarks:
                continue
            if not category:
                raise CollectorError("AMFI_BENCHMARK_PAGE_CATEGORY_MISSING")
            categories[(category, subcategory)].update(benchmarks)
    return _ordered_categories(categories)


def _walk_benchmark_items(value: object) -> Iterator[dict[str, object]]:
    if isinstance(value, dict):
        if "Category" in value or "FundCategory" in value:
            yield value
            return
        for child in value.values():
            yield from _walk_benchmark_items(child)
    elif isinstance(value, list):
        for child in value:
            yield from _walk_benchmark_items(child)


def _nextjs_categories(html: str, *, tab: str) -> list[dict[str, object]]:
    categories: dict[tuple[str, str], set[tuple[str, str]]] = defaultdict(set)
    decoder = json.JSONDecoder()
    for match in _FLIGHT_FRAME.finditer(html):
        try:
            frame = json.loads(match.group(1))
        except (json.JSONDecodeError, TypeError):
            continue
        tabs_marker = re.search(r'["\']?tabsData["\']?\s*:', frame)
        if tabs_marker is not None:
            tabs_start = frame.find("{", tabs_marker.end())
            tabs_match = re.search(r'["\']?tabs["\']?\s*:', frame[: tabs_marker.start()])
            if tabs_start < 0 or tabs_match is None:
                raise CollectorError("AMFI_BENCHMARK_PAGE_TABS_INVALID")
            tabs_start = frame.find("[", tabs_match.end())
            if tabs_start < 0:
                raise CollectorError("AMFI_BENCHMARK_PAGE_TABS_INVALID")
            try:
                tabs, _ = decoder.raw_decode(frame[tabs_start:])
                tabs_data, _ = decoder.raw_decode(frame[frame.find("{", tabs_marker.end()) :])
            except json.JSONDecodeError:
                raise CollectorError("AMFI_BENCHMARK_PAGE_TABS_INVALID") from None
            if type(tabs) is not list or type(tabs_data) is not dict:
                raise CollectorError("AMFI_BENCHMARK_PAGE_TABS_INVALID")
            expected_name = _BENCHMARK_TAB_NAMES[tab]
            selected = [
                item
                for item in tabs
                if type(item) is dict and item.get("tabName") == expected_name
            ]
            if len(selected) != 1:
                raise CollectorError("AMFI_BENCHMARK_PAGE_TAB_UNAVAILABLE")
            tab_id = selected[0].get("tabId")
            if type(tab_id) is not int or tab_id < 1:
                raise CollectorError("AMFI_BENCHMARK_PAGE_TAB_UNAVAILABLE")
            items = tabs_data.get(str(tab_id))
            if type(items) is not list or not 1 <= len(items) <= _MAX_PAGE_CATEGORIES:
                raise CollectorError("AMFI_BENCHMARK_PAGE_TAB_UNAVAILABLE")
            for item in items:
                if (
                    type(item) is not dict
                    or type(item.get("Category")) is not str
                    or type(item.get("FundCategory")) is not str
                    or any(
                        item.get(key) is not None and type(item.get(key)) is not str
                        for key in ("NSEIndexName", "BSEIndex", "CRISILIndexName")
                    )
                ):
                    raise CollectorError("AMFI_BENCHMARK_PAGE_ITEM_INVALID")
                category = _clean(item.get("Category"))
                subcategory = _clean(item.get("FundCategory"))
                if not category:
                    raise CollectorError("AMFI_BENCHMARK_PAGE_CATEGORY_MISSING")
                benchmarks = set()
                for key in ("NSEIndexName", "BSEIndex", "CRISILIndexName"):
                    name = _clean(item.get(key))
                    if name:
                        benchmarks.add((name, key))
                categories[(category, subcategory)].update(benchmarks)
            return _ordered_categories(categories)

        marker = re.search(r'["\']?allBenchmarkData["\']?\s*:', frame)
        if marker is None:
            continue
        start = frame.find("{", marker.end())
        if start < 0:
            continue
        try:
            payload, _ = decoder.raw_decode(frame[start:])
        except json.JSONDecodeError:
            continue
        for item in _walk_benchmark_items(payload):
            category = _clean(item.get("Category"))
            subcategory = _clean(item.get("FundCategory"))
            if not category:
                raise CollectorError("AMFI_BENCHMARK_PAGE_CATEGORY_MISSING")
            benchmarks = set()
            for key in ("NSEIndexName", "BSEIndex", "CRISILIndexName"):
                name = _clean(item.get(key))
                if name:
                    benchmarks.add((name, key))
            categories[(category, subcategory)].update(benchmarks)
        if categories:
            break
    return _ordered_categories(categories)


def _ordered_categories(
    categories: Mapping[tuple[str, str], set[tuple[str, str]]],
) -> list[dict[str, object]]:
    return [
        {
            "category": category,
            "subcategory": subcategory,
            "benchmarks": [
                {"name": name, "source_column": source_column}
                for name, source_column in sorted(benchmarks, key=lambda item: (item[0], item[1]))
            ],
        }
        for (category, subcategory), benchmarks in sorted(
            categories.items(), key=lambda item: (_header_key(item[0][0]), _header_key(item[0][1]))
        )
    ]


def _validate_projection(value: object, *, tab: str) -> dict[str, object]:
    if (
        type(value) is not dict
        or set(value) != {"schema_version", "source", "tab", "origin_sha256", "categories"}
        or type(value["schema_version"]) is not int
        or value["schema_version"] != 1
        or value["source"] != "amfi_benchmark_category_page"
        or value["tab"] != tab
        or not isinstance(value["origin_sha256"], str)
        or _SHA256.fullmatch(value["origin_sha256"]) is None
        or not isinstance(value["categories"], list)
        or not 1 <= len(value["categories"]) <= _MAX_PAGE_CATEGORIES
    ):
        raise CollectorError("AMFI_BENCHMARK_PAGE_PROJECTION_INVALID")
    for item in value["categories"]:
        if (
            type(item) is not dict
            or set(item) != {"category", "subcategory", "benchmarks"}
            or not _projection_text(item["category"], limit=1000)
            or not _projection_text(item["subcategory"], limit=1000, allow_empty=True)
            or not isinstance(item["benchmarks"], list)
            or len(item["benchmarks"]) > _MAX_BENCHMARKS_PER_CATEGORY
        ):
            raise CollectorError("AMFI_BENCHMARK_PAGE_PROJECTION_INVALID")
        for benchmark in item["benchmarks"]:
            if (
                type(benchmark) is not dict
                or set(benchmark) != {"name", "source_column"}
                or not _projection_text(benchmark["name"], limit=1000)
                or not _projection_text(benchmark["source_column"], limit=200)
            ):
                raise CollectorError("AMFI_BENCHMARK_PAGE_PROJECTION_INVALID")
    return value


def _projection_text(value: object, *, limit: int, allow_empty: bool = False) -> bool:
    return (
        isinstance(value, str)
        and len(value) <= limit
        and (bool(value) or allow_empty)
        and value.isprintable()
    )


def benchmark_page_projection(raw: bytes, *, tab: str) -> bytes:
    """Return a deterministic, sanitized projection; never retain source HTML publicly."""
    if tab not in AMFI_BENCHMARK_PAGE_TABS:
        raise CollectorError("AMFI_BENCHMARK_TAB_NOT_ALLOWED")
    if not raw or len(raw) > _MAX_BENCHMARK_PAGE_BYTES:
        raise CollectorError("AMFI_BENCHMARK_PAGE_SIZE")
    try:
        html = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise CollectorError("AMFI_BENCHMARK_PAGE_ENCODING") from None

    categories = _table_categories(html)
    if not any(item["benchmarks"] for item in categories):
        categories = _nextjs_categories(html, tab=tab)
    if not categories:
        raise CollectorError("AMFI_BENCHMARK_PAGE_SCHEMA_UNRECOGNIZED")
    projection = {
        "schema_version": 1,
        "source": "amfi_benchmark_category_page",
        "tab": tab,
        "origin_sha256": sha256(raw).hexdigest(),
        "categories": categories,
    }
    encoded = contract.strict_json(json.dumps(projection, ensure_ascii=False))
    _validate_projection(encoded, tab=tab)
    from market_data.packages import encode

    return encode(encoded)


def _read_projection(raw: bytes, *, tab: str) -> dict[str, object]:
    if not raw or len(raw) > _MAX_BENCHMARK_PAGE_BYTES:
        raise CollectorError("AMFI_BENCHMARK_PAGE_PROJECTION_INVALID")
    try:
        value = contract.strict_json(raw)
    except (ValueError, RecursionError):
        raise CollectorError("AMFI_BENCHMARK_PAGE_PROJECTION_INVALID") from None
    return _validate_projection(value, tab=tab)


def _join_provenance(scheme_raw: bytes, projections: Mapping[str, bytes]) -> bytes:
    from market_data.packages import encode

    return encode(
        {
            "schema_version": 1,
            "mapping_version": AMFI_BENCHMARK_MAPPING_VERSION,
            "scheme_data_sha256": sha256(scheme_raw).hexdigest(),
            "benchmark_projection_sha256": {
                tab: sha256(projections[tab]).hexdigest() for tab in AMFI_BENCHMARK_PAGE_TABS
            },
        }
    )


def _records(
    scheme_raw: bytes,
    projections: Mapping[str, bytes],
    *,
    observed: DateRange,
    fetched_at: datetime,
    evidence: str,
) -> tuple[list[contract.Document], int]:
    scheme_rows = _parse_scheme_data(scheme_raw)
    declared: dict[tuple[str, str], set[str]] = defaultdict(set)
    for tab in AMFI_BENCHMARK_PAGE_TABS:
        projection = _read_projection(projections[tab], tab=tab)
        categories = projection["categories"]
        if not isinstance(categories, list):
            raise CollectorError("AMFI_BENCHMARK_PAGE_PROJECTION_INVALID")
        for category_row in categories:
            category = category_row["category"]
            subcategory = category_row["subcategory"]
            key = (_category_key(category), _header_key(subcategory))
            for item in category_row["benchmarks"]:
                declared[key].add(item["name"])

    fetched = _stamp(fetched_at)
    rows = []
    unmatched = 0
    for scheme_code, raw_category, raw_subcategory in scheme_rows:
        category_key = _category_key(raw_category)
        subcategory_key = _header_key(raw_subcategory)
        benchmark_names = sorted(
            declared.get((category_key, subcategory_key), set()),
            key=lambda item: (item.casefold(), item),
        )
        if not benchmark_names:
            unmatched += 1
            continue
        for benchmark_name in benchmark_names:
            identity = "\0".join((category_key, subcategory_key, benchmark_name.casefold())).encode(
                "utf-8"
            )
            observation_key = f"benchmark_{sha256(identity).hexdigest()[:32]}"
            rows.append(
                {
                    "schema_version": 1,
                    **AMFI_BENCHMARK_TASK.fields(),
                    "subject": {"kind": "scheme", "namespace": "amfi", "key": scheme_code},
                    "provider_key": scheme_code,
                    "observation_key": observation_key,
                    "observed": observed.fields(),
                    "frequency": "snapshot",
                    "unit": "reference",
                    "basis": "curated",
                    "session_timezone": None,
                    "published_at": None,
                    "fetched_at": fetched,
                    "observed_at": None,
                    "evidence": evidence,
                    "revision": 0,
                    "revision_status": "unknown",
                    "data_class": "derived",
                    "quality": "warning",
                    "values": {
                        "benchmark_name": benchmark_name,
                        "benchmark_id": None,
                        "benchmark_basis": "curated_category_join",
                        "effective_date": None,
                    },
                }
            )
    if not rows:
        raise CollectorError("AMFI_BENCHMARK_CATEGORY_JOIN_EMPTY")
    return rows, unmatched


def build_amfi_benchmark_map_candidate(
    scheme_raw: bytes,
    projections: Mapping[str, bytes],
    requested: DateRange,
    *,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Build a current scheme-level map; category joins are explicit and dated as snapshots."""
    capture_day = _capture_day(fetched_at)
    if requested.start != capture_day or requested.end != capture_day:
        raise CollectorError("AMFI_BENCHMARK_CURRENT_SNAPSHOT_ONLY")
    if set(projections) != set(AMFI_BENCHMARK_PAGE_TABS):
        raise CollectorError("AMFI_BENCHMARK_PAGE_SET_INCOMPLETE")
    for tab in AMFI_BENCHMARK_PAGE_TABS:
        _read_projection(projections[tab], tab=tab)
    provenance = _join_provenance(scheme_raw, projections)
    evidence = sha256(provenance).hexdigest()
    rows, unmatched = _records(
        scheme_raw,
        projections,
        observed=requested,
        fetched_at=fetched_at,
        evidence=evidence,
    )
    raw_members = {
        AMFI_SCHEME_DATA_MEMBER: (scheme_raw, "text/csv"),
        **{
            f"raw/amfi_benchmark_{tab}.json": (projections[tab], "application/json")
            for tab in AMFI_BENCHMARK_PAGE_TABS
        },
        AMFI_BENCHMARK_PROVENANCE_MEMBER: (provenance, "application/json"),
    }
    candidate = build_package_e_candidate(
        task=AMFI_BENCHMARK_TASK,
        rows=rows,
        raw_members=raw_members,
        requested=requested,
        partition_id=f"amfi_benchmark_map_{capture_day.isoformat()}",
        scope="amfi_benchmark_category_join_current",
        source_ref=AMFI_BENCHMARK_SOURCE_REF,
        mapping_version=AMFI_BENCHMARK_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )
    errors = [
        {
            "code": "AMFI_BENCHMARK_ID_EFFECTIVE_DATE_UNAVAILABLE",
            "category": "source_quality",
            "stage": "normalize",
            "http_code": None,
            "subprocess_code": None,
            "retryable": False,
            "message": (
                "The selected AMFI routes provide benchmark names and category declarations, "
                "not stable benchmark IDs or effective dates"
            ),
            "attempt_count": 1,
            "sample_ref": AMFI_BENCHMARK_PROVENANCE_MEMBER,
        }
    ]
    if unmatched:
        errors.append(
            {
                "code": "AMFI_BENCHMARK_SCHEME_CATEGORY_UNMATCHED",
                "category": "coverage",
                "stage": "normalize",
                "http_code": None,
                "subprocess_code": None,
                "retryable": False,
                "message": (
                    f"{unmatched} scheme(s) had no exact category/subcategory benchmark join; "
                    "see retained source inputs"
                ),
                "attempt_count": 1,
                "sample_ref": AMFI_SCHEME_DATA_MEMBER,
            }
        )
    candidate.manifest["errors"] = errors
    contract.manifest(candidate.manifest, registry)
    return candidate


def collect_amfi_benchmark_map(
    store: BlobStore,
    requested: DateRange,
    *,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse,
) -> CandidatePackage:
    """Fetch only the fixed AMFI CSV and six benchmark tabs for today's snapshot."""
    today = datetime.now(_IST).date()
    if requested.start != today or requested.end != today:
        raise CollectorError("AMFI_BENCHMARK_CURRENT_SNAPSHOT_ONLY")

    downloader = Downloader(
        store,
        frozenset({"portal.amfiindia.com", "www.amfiindia.com"}),
        open_response=open_response,
    )

    def validate_scheme_data(path: Path) -> None:
        _parse_scheme_data(path.read_bytes())

    scheme_receipt = downloader.fetch(
        _SCHEME_DATA_URL,
        "text/csv",
        limit=_MAX_SCHEME_DATA_BYTES,
        validate=validate_scheme_data,
        timeout=20,
        total_timeout=60,
        package_e_query="amfi_scheme_data",
    )
    scheme_raw = store.verify(scheme_receipt.blob).read_bytes()
    projections: dict[str, bytes] = {}
    fetched_at = scheme_receipt.fetched_at
    for tab in AMFI_BENCHMARK_PAGE_TABS:
        route = _BENCHMARK_PAGE_ROUTES[tab]
        url = f"{_BENCHMARK_PAGE_URL}?tab={_BENCHMARK_TAB_QUERIES[tab]}"

        def validate_page(path: Path, *, selected_tab: str = tab) -> None:
            benchmark_page_projection(path.read_bytes(), tab=selected_tab)

        receipt = downloader.fetch(
            url,
            "text/html",
            limit=_MAX_BENCHMARK_PAGE_BYTES,
            validate=validate_page,
            timeout=20,
            total_timeout=60,
            package_e_query=route,
        )
        page_raw = store.verify(receipt.blob).read_bytes()
        projections[tab] = benchmark_page_projection(page_raw, tab=tab)
        fetched_at = max(fetched_at, receipt.fetched_at)

    return build_amfi_benchmark_map_candidate(
        scheme_raw,
        projections,
        requested,
        fetched_at=fetched_at,
        created_at=fetched_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def verify_amfi_benchmark_map_candidate(
    manifest: contract.Document,
    members: dict[str, bytes],
    registry: contract.Document,
) -> None:
    """Rebuild the curated join from retained CSV and sanitized page projections."""
    partition = manifest["partitions"][0]
    expected = partition["expected_range"]
    projections = {
        tab: members[f"raw/amfi_benchmark_{tab}.json"] for tab in AMFI_BENCHMARK_PAGE_TABS
    }
    rebuilt = build_amfi_benchmark_map_candidate(
        members[AMFI_SCHEME_DATA_MEMBER],
        projections,
        DateRange(date.fromisoformat(expected["start"]), date.fromisoformat(expected["end"])),
        fetched_at=datetime.fromisoformat(manifest["fetched_at"]),
        created_at=datetime.fromisoformat(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != members:
        raise CollectorError("AMFI_BENCHMARK_RAW_MISMATCH")
