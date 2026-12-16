"""Extract compact AM mirror tables into deltas stored as gzipped JSONL.

Raw HTML/JSON/XLSX/NAVAll files are only a temporary workflow input. The data
branch receives immutable per-table delta batches under
``extracted/<table>/<YYYY>/<MM>/<batch-id>/`` with a small manifest carrying
source provenance (URLs, raw SHA-256 digests, fetch/report date). No raw bytes
or raw mirror directories are committed.
"""

from __future__ import annotations

import gzip
import io
import json
import math
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

AM_FORMAT = "am_extracted_jsonl_gz_v1"
AM_MANIFEST = "manifest.json"
AM_ROWS_FILE = "rows.jsonl.gz"
AM_TABLES = ("nav", "fund_performance", "aum", "benchmarks", "amc")
AM_MAX_ROWS = 200_000
AM_MAX_LINE = 128 * 1024
AM_MAX_FILE = 90 * 1024 * 1024
AM_MAX_UNCOMPRESSED = 512 * 1024 * 1024
AM_RIGHTS_REF = "operator_confirmed_stage1_publication_2026_11_20"
AM_KEY_FIELDS: dict[str, tuple[str, ...]] = {
    "nav": ("scheme_code", "nav_date"),
    "fund_performance": ("source_file", "scheme_key", "benchmark", "report_date"),
    "aum": ("record_type", "scheme_code", "mf_id"),
    "benchmarks": ("source", "category", "sub_category", "provider"),
    "amc": ("mf_id", "amc_name"),
}
_TABLE_ID = re.compile(r"[a-z][a-z0-9_]{0,63}")
_BATCH_ID = re.compile(r"[a-z0-9][a-z0-9_.-]{0,127}")


class AmExtractedError(ValueError):
    """Stable AM-extraction failure without echoing provider payloads."""


def _sha(raw: bytes) -> str:
    return sha256(raw).hexdigest()


def _encode(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")


def _gzip_bytes(raw: bytes) -> bytes:
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as stream:
        stream.write(raw)
    return buffer.getvalue()


def _clean_value(value: Any) -> Any:
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    if value is None:
        return None
    if isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Mapping):
        cleaned = {str(key): _clean_value(item) for key, item in value.items()}
        return {key: item for key, item in cleaned.items() if item is not None}
    if isinstance(value, (list, tuple)):
        return [_clean_value(item) for item in value if _clean_value(item) is not None]
    return str(value)


def _text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in {"nan", "none", "null", "--", "-", "—"}:
        return None
    return text


def _iso_nav_date(value: Any) -> str | None:
    text = _text(value)
    if not text:
        return None
    for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d", "%d/%m/%Y", "%d %b %Y"):
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    return text


def extract_nav_rows(text: str) -> list[dict[str, Any]]:  # noqa: C901 - dynamic NAVAll schema
    """Parse the current NAVAll CSV variants into normalized table rows."""
    import csv
    from io import StringIO

    reader = csv.reader(StringIO(text), delimiter=";", strict=True)
    rows: list[dict[str, Any]] = []
    header: list[str] | None = None
    section: str | None = None
    scheme_type: str | None = None
    category: str | None = None
    sub_category: str | None = None
    amc_name: str | None = None
    for raw in reader:
        fields = [item.strip() for item in raw]
        if not any(fields):
            continue
        if fields and fields[0].lower().startswith("scheme code"):
            header = fields
            continue
        if len(fields) == 1:
            line = fields[0]
            if line.lower().startswith("scheme code"):
                header = line.split(";")
                continue
            if "schemes" in line.lower() and "(" in line and ")" in line:
                match = re.match(r"^(.*?schemes?)\s*\((.*?)\)\s*$", line, re.I)
                if match:
                    scheme_type = match.group(1).strip()
                    block = match.group(2).strip()
                    parts = [part.strip() for part in block.split("-")]
                    category = parts[0].replace("Scheme", "").strip() or None if parts else None
                    sub_category = parts[1].strip() if len(parts) > 1 else None
                continue
            lower = line.lower()
            if lower.startswith("open ended schemes"):
                scheme_type = line
                continue
            if lower.startswith("closed ended schemes") or lower.startswith("close ended schemes"):
                scheme_type = line
                amc_name = None
                continue
            if lower.endswith("mutual fund"):
                amc_name = line
                continue
            section = line
            continue
        if header is None:
            if fields[0].lower() == "scheme code":
                header = fields
            continue
        width = len(header)
        if len(fields) < width:
            fields.extend([""] * (width - len(fields)))
        record = dict(zip(header, fields))
        scheme_code = _text(record.get("Scheme Code") or record.get("SchemeCode") or fields[0])
        if not scheme_code or not scheme_code.isdigit():
            continue
        scheme_name = _text(record.get("Scheme Name") or record.get("SchemeName") or fields[3])
        nav_date = _iso_nav_date(record.get("Date") or record.get("NAV Date") or fields[-1])
        nav = _text(record.get("Net Asset Value") or record.get("NAV"))
        if not nav_date and len(fields) >= 2:
            nav = nav or _text(fields[-2])
        isin_growth = _text(
            record.get("ISIN Div Payout/ ISIN Growth")
            or record.get("ISIN Div Payout/ISIN Growth")
            or fields[1]
        )
        isin_reinvest = _text(
            record.get("ISIN Div Reinvestment") or record.get("ISIN Div Reinvest") or fields[2]
        )
        plan = _text(record.get("Plan") or (fields[4] if width >= 8 else None))
        option = _text(record.get("Option") or (fields[5] if width >= 8 else None))
        rows.append(
            {
                "scheme_code": scheme_code,
                "isin_growth": isin_growth,
                "isin_reinvest": isin_reinvest,
                "fund_name": scheme_name,
                "plan": plan,
                "option": option,
                "nav": nav,
                "nav_date": nav_date,
                "scheme_type": scheme_type,
                "category": category,
                "sub_category": sub_category,
                "section": section,
                "amc_name": amc_name,
            }
        )
    if not rows:
        raise AmExtractedError("AM_NAV_EXTRACTION_EMPTY")
    return rows


def _row_key(table: str, row: Mapping[str, Any]) -> tuple[str, ...]:
    if table == "fund_performance":
        scheme_key = _text(row.get("scheme_code")) or _text(
            row.get("scheme_code") or row.get("schemeName")
        )
        if not scheme_key:
            scheme_key = _text(row.get("scheme_name")) or ""
        return (
            str(row.get("source_file") or ""),
            scheme_key,
            str(row.get("benchmark") or ""),
            str(row.get("report_date") or ""),
            str(row.get("navDate") or row.get("nav_date") or ""),
        )
    fields = AM_KEY_FIELDS[table]
    if table == "aum":
        return (
            str(row.get("record_type") or ""),
            str(row.get("scheme_code") or ""),
            str(row.get("mf_id") or ""),
        )
    if table == "amc":
        mf_id = _text(row.get("mf_id"))
        if mf_id:
            return (mf_id, "")
        return ("", str(row.get("amc_name") or row.get("mf_name") or row.get("name") or ""))
    return tuple(str(row.get(field) or "") for field in fields)


def _canonical_row_key(table: str, row: Mapping[str, Any]) -> tuple[str, ...]:
    return _row_key(table, row)


def _row_digest(row: Mapping[str, Any]) -> str:
    return _sha(_encode(row))


def _next_flight_payloads(html: str) -> list[str]:
    payloads: list[str] = []
    for match in re.finditer(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)', html, re.S):
        raw = match.group(1)
        try:
            payloads.append(json.loads('"' + raw.replace("\n", "\\n") + '"'))
        except json.JSONDecodeError:
            continue
    return payloads


def _find_json_arrays(text: str, marker: str) -> list[list[Any]]:  # noqa: C901
    output: list[list[Any]] = []
    search_from = 0
    while True:
        position = text.find(marker, search_from)
        if position < 0:
            return output
        search_from = position + len(marker)
        start = text.find("[", position + len(marker) - 1)
        if start < 0:
            continue
        depth = 0
        in_string = False
        escaped = False
        for index in range(start, len(text)):
            char = text[index]
            if in_string:
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == '"':
                    in_string = False
                continue
            if char == '"':
                in_string = True
            elif char == "[":
                depth += 1
            elif char == "]":
                depth -= 1
                if depth == 0:
                    try:
                        parsed = json.loads(text[start : index + 1])
                    except json.JSONDecodeError:
                        break
                    if isinstance(parsed, list):
                        output.append(parsed)
                    break


def extract_amc_rows(html: str) -> list[dict[str, Any]]:  # noqa: C901
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for payload in _next_flight_payloads(html):
        for values in _find_json_arrays(payload, '"members":'):
            for item in values:
                if not isinstance(item, dict) or "mf_id" not in item:
                    continue
                mf_id = _text(item.get("mf_id"))
                amc_name = _text(item.get("amc_name"))
                mf_name = _text(item.get("mf_name"))
                if not (mf_id or amc_name or mf_name):
                    continue
                icons = item.get("icons")
                logo_url = None
                if isinstance(icons, list) and icons and isinstance(icons[0], dict):
                    logo_url = _text(icons[0].get("url"))
                key = mf_id or amc_name or mf_name or ""
                if key in seen:
                    continue
                seen.add(key)
                rows.append(
                    {
                        "mf_id": mf_id,
                        "mf_name": mf_name,
                        "amc_name": amc_name,
                        "amc_website": _text(item.get("amc_website")),
                        "logo_url": logo_url,
                        "statement_of_information": _text(item.get("statement_of_information")),
                        "rss_latest_aum": _text(item.get("rss_latest_aum")),
                    }
                )
        if rows:
            break
    if not rows:
        # Fallback for server-rendered cards.
        try:
            from bs4 import BeautifulSoup

            soup = BeautifulSoup(html, "html.parser")
            for card in soup.select("div.MuiCard-root"):
                label = card.find("p")
                if label is None:
                    continue
                name = _text(label.get_text(" ", strip=True))
                if not name:
                    continue
                image = card.find("img")
                alt = _text(image.get("alt")) if image is not None else None
                logo = _text(image.get("src")) if image is not None else None
                if alt and alt != name:
                    continue
                if name in seen:
                    continue
                seen.add(name)
                rows.append(
                    {
                        "mf_id": None,
                        "mf_name": name,
                        "amc_name": name,
                        "amc_website": None,
                        "logo_url": logo,
                    }
                )
        except Exception:
            pass
    if not rows:
        raise AmExtractedError("AM_AMC_EXTRACTION_EMPTY")
    return sorted(
        rows,
        key=lambda item: (
            str(item.get("mf_id") or ""),
            str(item.get("amc_name") or ""),
        ),
    )


def extract_aum_rows(raw_dir: Path) -> list[dict[str, Any]]:  # noqa: C901
    """Extract scheme AUM tables when present plus AUM-page fund-house metadata."""
    rows: list[dict[str, Any]] = []
    aum_path = raw_dir / "aum_average_aum.html"
    if not aum_path.exists():
        return rows
    html = aum_path.read_text(encoding="utf-8", errors="replace")
    # Structured tables (if AMFI switches back to server rendered tables).
    try:
        from io import StringIO

        import pandas as pd

        tables = pd.read_html(StringIO(html))
    except Exception:
        tables = []
    for table in tables:
        if table.empty:
            continue
        cols = {
            str(col): re.sub(r"[^a-z0-9 ]+", " ", str(col).lower()).strip() for col in table.columns
        }

        def find_col(*needles: str, _cols: dict[str, str] = cols) -> Any:
            for col, normalized in _cols.items():
                if all(needle in normalized for needle in needles):
                    return col
            return None

        code_col = find_col("scheme", "code") or find_col("amfi", "code")
        if code_col is None:
            continue
        aum_col = find_col("average", "aum")
        dom_col = find_col("domestic", "aum")
        over_col = find_col("overseas", "aum")
        amc_col = find_col("amc") or find_col("fund", "house")
        for _, item in table.iterrows():
            code = _text(item.get(code_col))
            if not code:
                continue
            rows.append(
                {
                    "record_type": "scheme_aum",
                    "scheme_code": code,
                    "average_aum_cr": _text(item.get(aum_col)) if aum_col else None,
                    "aaum_domestic_cr": _text(item.get(dom_col)) if dom_col else None,
                    "aaum_overseas_cr": _text(item.get(over_col)) if over_col else None,
                    "amc_name": _text(item.get(amc_col)) if amc_col else None,
                }
            )
    # Next.js flight payload contains the fund-house/AUM source directory.
    for payload in _next_flight_payloads(html):
        for values in _find_json_arrays(payload, '"mutualFunds":'):
            for item in values:
                if not isinstance(item, dict):
                    continue
                mf_id = _text(item.get("mf_id"))
                if not mf_id:
                    continue
                rows.append(
                    {
                        "record_type": "amc_aum_metadata",
                        "mf_id": mf_id,
                        "mf_name": _text(item.get("mf_name")),
                        "amc_name": _text(item.get("amc_name")),
                        "amc_website": _text(item.get("amc_website")),
                        "rss_latest_aum": _text(item.get("rss_latest_aum")),
                    }
                )
            if rows:
                break
        if rows:
            break
    if not rows:
        raise AmExtractedError("AM_AUM_EXTRACTION_EMPTY")
    return rows


def _benchmark_rows_from_frame(  # noqa: C901
    frame: Any,
    *,
    source: str,
    default_category: str | None = None,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if frame is None or getattr(frame, "empty", True):
        return rows
    columns = {
        str(col): re.sub(r"[^a-z0-9 ]+", " ", str(col).lower()).strip() for col in frame.columns
    }

    def find_col(*needles: str) -> Any:
        for col, normalized in columns.items():
            if all(needle in normalized for needle in needles):
                return col
        return None

    category_col = find_col("category") if not find_col("fund", "category") else None
    sub_category_col = find_col("fund", "category") or find_col("scheme", "category")
    # "Category" and "Fund Category" both contain category; prefer generic.
    for col, normalized in columns.items():
        if normalized == "category":
            category_col = col
        elif normalized in {"fund category", "scheme category"}:
            sub_category_col = col
    if category_col is None and sub_category_col is None:
        return rows
    skip = {category_col, sub_category_col}
    for _, item in frame.iterrows():
        category = _text(item.get(category_col)) if category_col else default_category
        sub_category = _text(item.get(sub_category_col)) if sub_category_col else None
        if not sub_category:
            continue
        for col in frame.columns:
            if col in skip:
                continue
            provider = _text(columns.get(str(col), str(col))) or str(col)
            if provider in {"sr no", "tier 1 benchmark"}:
                continue
            value = _text(item.get(col))
            if not value:
                continue
            rows.append(
                {
                    "source": source,
                    "category": category,
                    "sub_category": sub_category,
                    "benchmark": value,
                    "provider": provider,
                }
            )
    return rows


def _benchmark_rows_from_html(  # noqa: C901
    html: str, *, source: str
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    try:
        from bs4 import BeautifulSoup, Tag

        soup = BeautifulSoup(html, "html.parser")
    except Exception:
        return rows
    for header in soup.find_all("div"):
        children = [child for child in header.find_all(recursive=False) if isinstance(child, Tag)]
        if len(children) < 3 or any(child.find("div") is not None for child in children):
            continue
        labels = [child.get_text(" ", strip=True) for child in children]
        if any(len(label) > 80 for label in labels):
            continue
        normalized = [re.sub(r"[^a-z0-9 ]+", " ", label.lower()).strip() for label in labels]
        if not any("fund category" in item for item in normalized) and not (
            "category" in normalized
            and any("benchmark" in item or "index" in item for item in normalized)
        ):
            continue
        parent = header.parent
        if parent is None:
            continue
        mapped: list[str] = []
        for label in labels:
            normalized_label = re.sub(r"[^a-z0-9 ]+", " ", label.lower()).strip()
            if "fund category" in normalized_label or "scheme category" in normalized_label:
                mapped.append("sub_category")
            elif normalized_label == "category":
                mapped.append("category")
            else:
                mapped.append(normalized_label)
        for sibling in parent.find_all(recursive=False):
            if sibling is header or not isinstance(sibling, Tag):
                continue
            cells = [child for child in sibling.find_all(recursive=False) if isinstance(child, Tag)]
            if len(cells) != len(labels):
                continue
            values = [child.get_text(" ", strip=True) for child in cells]
            record: dict[str, Any] = {}
            for label, mapped_label, value in zip(labels, mapped, values, strict=True):
                cleaned = _text(value)
                if cleaned is None:
                    continue
                normalized_label = re.sub(r"[^a-z0-9 ]+", " ", label.lower()).strip()
                if mapped_label in {"category", "sub_category"}:
                    record[mapped_label] = cleaned
                elif normalized_label not in {"sr no", "tier 1 benchmark"}:
                    provider = {
                        "nse index name": "NSE",
                        "bse index": "BSE",
                        "crisil index name": "CRISIL",
                        "crisil indices": "CRISIL",
                        "index": "INDEX",
                        "msci": "MSCI",
                    }.get(normalized_label, normalized_label)
                    record.setdefault("_benchmarks", []).append((provider, cleaned))
            if not record.get("sub_category") or not record.get("_benchmarks"):
                continue
            for provider, benchmark in record["_benchmarks"]:
                rows.append(
                    {
                        "source": source,
                        "category": record.get("category"),
                        "sub_category": record["sub_category"],
                        "benchmark": benchmark,
                        "provider": provider,
                    }
                )
        if rows:
            break
    return rows


def extract_benchmark_rows(raw_dir: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    xlsx_path = raw_dir / "benchmark_tier1.xlsx"
    if xlsx_path.exists():
        try:
            import pandas as pd

            sheets = pd.read_excel(xlsx_path, sheet_name=None)
            for sheet_name, frame in sheets.items():
                rows.extend(
                    _benchmark_rows_from_frame(frame, source=f"benchmark_tier1.xlsx:{sheet_name}")
                )
        except Exception:
            pass
    for path in sorted(raw_dir.glob("benchmark_*.html")):
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        rows.extend(_benchmark_rows_from_html(text, source=path.name))
    # Deduplicate exact rows and keep a deterministic order.
    unique: dict[tuple[str, ...], dict[str, Any]] = {}
    for row in rows:
        unique[_canonical_row_key("benchmarks", row)] = row
    if not unique:
        raise AmExtractedError("AM_BENCHMARK_EXTRACTION_EMPTY")
    return [unique[key] for key in sorted(unique)]


def extract_fund_performance_rows(raw_dir: Path) -> list[dict[str, Any]]:
    metadata = _load_metadata(raw_dir)
    report_date = _text(metadata.get("report_date"))
    rows: list[dict[str, Any]] = []
    data_dir = raw_dir / "fund_performance" / "data"
    for path in sorted(data_dir.glob("*.json")):
        try:
            payload = json.loads(path.read_text(encoding="utf-8", errors="replace"))
        except Exception:
            continue
        if isinstance(payload, dict):
            items = payload.get("data")
            entries = (
                [item for item in items if isinstance(item, dict)]
                if isinstance(items, list)
                else []
            )
        elif isinstance(payload, list):
            entries = [item for item in payload if isinstance(item, dict)]
        else:
            entries = []
        for item in entries:
            row = _clean_value(dict(item))
            if not isinstance(row, dict):
                continue
            row["source_file"] = path.name
            row["report_date"] = report_date
            row["scheme_key"] = (
                _text(
                    row.get("schemeCode")
                    or row.get("scheme_code")
                    or row.get("schemeName")
                    or row.get("scheme_name")
                )
                or ""
            )
            rows.append(row)
    if not rows:
        raise AmExtractedError("AM_FUND_PERFORMANCE_EXTRACTION_EMPTY")
    unique: dict[tuple[str, ...], dict[str, Any]] = {}
    for row in rows:
        unique[_canonical_row_key("fund_performance", row)] = row
    return [unique[key] for key in sorted(unique)]


def _load_metadata(raw_dir: Path) -> dict[str, Any]:
    path = raw_dir / "metadata.json"
    if not path.is_file():
        return {}
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def extract_snapshot_rows(raw_dir: Path) -> dict[str, list[dict[str, Any]]]:
    """Extract all available AM tables from a temporary raw mirror directory."""
    raw = raw_dir / "raw" if (raw_dir / "raw").is_dir() else raw_dir
    rows: dict[str, list[dict[str, Any]]] = {}
    nav_path = raw / "NAVAll.txt"
    if nav_path.exists():
        rows["nav"] = extract_nav_rows(nav_path.read_text(encoding="utf-8", errors="replace"))
    try:
        rows["fund_performance"] = extract_fund_performance_rows(raw_dir)
    except AmExtractedError:
        rows["fund_performance"] = []
    for table, function in (
        ("aum", extract_aum_rows),
        ("benchmarks", extract_benchmark_rows),
        (
            "amc",
            lambda path: extract_amc_rows(
                (path / "amc_members.html").read_text(encoding="utf-8", errors="replace")
            ),
        ),
    ):
        try:
            rows[table] = function(raw)
        except (AmExtractedError, OSError):
            continue
    return rows


def _validate_rows(lines: list[bytes], table: str, expected_count: int) -> list[dict[str, Any]]:
    if not 1 <= len(lines) <= AM_MAX_ROWS or len(lines) != expected_count:
        raise AmExtractedError("AM_ROW_COUNT_MISMATCH")
    rows: list[dict[str, Any]] = []
    for line in lines:
        if not 0 < len(line) <= AM_MAX_LINE:
            raise AmExtractedError("AM_ROW_INVALID")
        try:
            value = json.loads(line)
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise AmExtractedError("AM_ROW_INVALID") from None
        if not isinstance(value, dict):
            raise AmExtractedError("AM_ROW_INVALID")
        rows.append(value)
    return rows


def validate_am_batch(  # noqa: C901
    manifest: Any, rows_bytes: bytes
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    if not isinstance(manifest, dict):
        raise AmExtractedError("AM_MANIFEST_INVALID")
    if (
        manifest.get("schema_version") != 1
        or manifest.get("format") != AM_FORMAT
        or manifest.get("table") not in AM_TABLES
        or manifest.get("delivery_host") != "github"
        or manifest.get("classification") != "public_eligible"
    ):
        raise AmExtractedError("AM_MANIFEST_INVALID")
    table = manifest["table"]
    for key in ("batch_id", "snapshot_date", "created_at", "rights_ref"):
        if not isinstance(manifest.get(key), str) or not manifest[key]:
            raise AmExtractedError("AM_MANIFEST_INVALID")
    data = manifest.get("file")
    if not isinstance(data, dict) or data.get("path") != AM_ROWS_FILE:
        raise AmExtractedError("AM_MANIFEST_INVALID")
    if (
        not isinstance(data.get("sha256"), str)
        or len(data["sha256"]) != 64
        or type(data.get("size_bytes")) is not int
        or len(rows_bytes) != data["size_bytes"]
        or _sha(rows_bytes) != data["sha256"]
    ):
        raise AmExtractedError("AM_FILE_HASH_MISMATCH")
    if not rows_bytes.startswith(b"\x1f\x8b"):
        raise AmExtractedError("AM_GZIP_INVALID")
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(rows_bytes), mode="rb") as stream:
            raw = stream.read(int(data["uncompressed_size_bytes"]) + 1)
    except (OSError, EOFError, ValueError):
        raise AmExtractedError("AM_GZIP_INVALID") from None
    if (
        len(raw) != data["uncompressed_size_bytes"]
        or _sha(raw) != data["uncompressed_sha256"]
        or not raw.endswith(b"\n")
    ):
        raise AmExtractedError("AM_FILE_HASH_MISMATCH")
    lines = raw[:-1].split(b"\n")
    rows = _validate_rows(lines, table, int(data["row_count"]))
    if manifest.get("row_count") != len(rows):
        raise AmExtractedError("AM_ROW_COUNT_MISMATCH")
    return manifest, rows


def _table_batches(table_dir: Path) -> list[tuple[Path, dict[str, Any], list[dict[str, Any]]]]:
    if not table_dir.exists():
        return []
    output: list[tuple[Path, dict[str, Any], list[dict[str, Any]]]] = []
    for manifest_path in sorted(table_dir.rglob(AM_MANIFEST)):
        directory = manifest_path.parent
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            rows_path = directory / AM_ROWS_FILE
            if rows_path.is_symlink() or not rows_path.is_file():
                raise AmExtractedError("AM_BATCH_INVALID")
            manifest, rows = validate_am_batch(manifest, rows_path.read_bytes())
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, AmExtractedError):
            raise AmExtractedError("AM_BATCH_INVALID") from None
        output.append((directory, manifest, rows))
    output.sort(
        key=lambda item: (
            int(item[1].get("sequence", 0)),
            str(item[1].get("created_at", "")),
            str(item[1].get("batch_id", "")),
        )
    )
    return output


def load_am_extracted_root(root: Path) -> dict[str, list[dict[str, Any]]]:
    root = Path(root)
    if not root.is_dir():
        raise AmExtractedError("AM_EXTRACTED_ROOT_UNAVAILABLE")
    tables: dict[str, list[dict[str, Any]]] = {}
    for table in AM_TABLES:
        rows: list[dict[str, Any]] = []
        for _, _, batch_rows in _table_batches(root / table):
            rows.extend(batch_rows)
        tables[table] = rows
    return tables


def append_extracted_snapshot(  # noqa: C901
    raw_dir: Path,
    output_root: Path,
    *,
    snapshot_date: date | None = None,
    created_at: datetime | None = None,
) -> dict[str, dict[str, Any]]:
    """Append only new/changed rows for each table into an existing extracted tree."""
    raw_dir = Path(raw_dir)
    output_root = Path(output_root)
    metadata = _load_metadata(raw_dir)
    fetched_at = _text(metadata.get("fetched_at_utc"))
    if created_at is None:
        created_at = (
            datetime.fromisoformat(fetched_at.replace("Z", "+00:00"))
            if fetched_at
            else datetime.now(UTC)
        )
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=UTC)
    created_text = created_at.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if snapshot_date is None:
        snapshot_date = created_at.astimezone(UTC).date()
    snapshot_text = snapshot_date.isoformat()
    sources = metadata.get("sources") if isinstance(metadata.get("sources"), dict) else {}
    source_urls = sorted(
        {
            value.get("url")
            for value in sources.values()
            if isinstance(value, dict) and isinstance(value.get("url"), str)
        }
        | {
            value.get("final_url")
            for value in sources.values()
            if isinstance(value, dict) and isinstance(value.get("final_url"), str)
        }
    )
    raw_digests = {
        str(key): value.get("sha256")
        for key, value in sources.items()
        if isinstance(value, dict) and isinstance(value.get("sha256"), str)
    }
    extracted = extract_snapshot_rows(raw_dir)
    if "nav" not in extracted:
        raise AmExtractedError("AM_REQUIRED_TABLES_MISSING")
    results: dict[str, dict[str, Any]] = {}
    for table in AM_TABLES:
        candidates = extracted.get(table, [])
        existing = _table_batches(output_root / table)
        state: dict[tuple[str, ...], dict[str, Any]] = {}
        for _, _, rows in existing:
            for row in rows:
                state[_canonical_row_key(table, row)] = row
        delta: list[dict[str, Any]] = []
        seen: set[tuple[str, ...]] = set()
        for row in candidates:
            key = _canonical_row_key(table, row)
            if key in seen:
                continue
            seen.add(key)
            prior = state.get(key)
            if prior is not None and _row_digest(prior) == _row_digest(row):
                continue
            delta.append(row)
        if not delta:
            results[table] = {"state": "no_change", "rows": 0, "retrieved": len(candidates)}
            continue
        delta.sort(
            key=lambda item: (
                str(item.get("scheme_code") or ""),
                str(item.get("mf_id") or ""),
                _encode(item),
            )
        )
        lines = [_encode(row) for row in delta]
        uncompressed = b"\n".join(lines) + b"\n"
        compressed = _gzip_bytes(uncompressed)
        if len(compressed) > AM_MAX_FILE or len(uncompressed) > AM_MAX_UNCOMPRESSED:
            raise AmExtractedError("AM_SIZE_LIMIT")
        if existing:
            latest = existing[-1][1]
            kind = "delta"
            sequence = int(latest.get("sequence", 0)) + 1
            parent_id = latest["batch_id"]
            base_id = latest.get("base_id") or latest["batch_id"]
        else:
            kind = "baseline"
            sequence = 0
            parent_id = None
            base_id = None
        compressed_sha = _sha(compressed)
        batch_body = {
            "schema_version": 1,
            "format": AM_FORMAT,
            "table": table,
            "snapshot_date": snapshot_text,
            "created_at": created_text,
            "fetched_at_utc": fetched_at,
            "report_date": _text(metadata.get("report_date")),
            "kind": kind,
            "sequence": sequence,
            "parent_id": parent_id,
            "delivery_host": "github",
            "classification": "public_eligible",
            "rights_ref": AM_RIGHTS_REF,
            "source": {
                "source_ref": "arthikamf_am_mirror",
                "urls": source_urls,
                "raw_sha256": raw_digests,
            },
            "key_fields": list(AM_KEY_FIELDS[table]),
            "file": {
                "path": AM_ROWS_FILE,
                "sha256": compressed_sha,
                "size_bytes": len(compressed),
                "uncompressed_sha256": _sha(uncompressed),
                "uncompressed_size_bytes": len(uncompressed),
                "row_count": len(delta),
            },
            "row_count": len(delta),
            "retrieved_count": len(candidates),
        }
        identity = _sha(
            _encode({**batch_body, "snapshot_date": snapshot_text, "sequence": sequence})
        )
        batch_id = f"am-{table.replace('_', '-')}-{identity[:24]}"
        manifest = {**batch_body, "batch_id": batch_id, "base_id": base_id or batch_id}
        validate_am_batch(manifest, compressed)
        target = output_root.joinpath(
            table, f"{snapshot_date.year:04d}", f"{snapshot_date.month:02d}", batch_id
        )
        if target.exists():
            raise AmExtractedError("AM_BATCH_PATH_COLLISION")
        target.mkdir(parents=True)
        (target / AM_MANIFEST).write_bytes(_encode(manifest) + b"\n")
        (target / AM_ROWS_FILE).write_bytes(compressed)
        results[table] = {
            "state": "published",
            "rows": len(delta),
            "retrieved": len(candidates),
            "batch_id": batch_id,
            "path": target.as_posix(),
        }
    return results


def validate_extracted_root(root: Path) -> dict[str, int]:
    """Validate an extracted AM tree; required NAV/fund-performance tables must exist."""
    root = Path(root)
    counts: dict[str, int] = {}
    for table in AM_TABLES:
        batches = _table_batches(root / table)
        counts[table] = sum(len(rows) for _, _, rows in batches)
    if counts["nav"] <= 0:
        raise AmExtractedError("AM_NAV_TABLE_MISSING")
    if counts["fund_performance"] <= 0:
        raise AmExtractedError("AM_FUND_PERFORMANCE_TABLE_MISSING")
    return counts


__all__ = [
    "AM_FORMAT",
    "AM_ROWS_FILE",
    "AM_TABLES",
    "AmExtractedError",
    "append_extracted_snapshot",
    "extract_amc_rows",
    "extract_aum_rows",
    "extract_benchmark_rows",
    "extract_fund_performance_rows",
    "extract_nav_rows",
    "extract_snapshot_rows",
    "load_am_extracted_root",
    "validate_am_batch",
    "validate_extracted_root",
]
