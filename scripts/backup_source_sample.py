"""Retain one bounded, attributable backup sample for a fixed public source."""

import argparse
import csv
import hashlib
import io
import json
import re
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple


class Source(NamedTuple):
    provider: str
    url: str
    limit: int
    required: frozenset[str]
    identity: str
    day_field: str | None = None
    day: str | None = None


SOURCES = {
    "amfi-scheme-master": Source(
        "AMFI",
        "https://portal.amfiindia.com/DownloadSchemeData_Po.aspx?mf=0",
        4 * 1024 * 1024,
        frozenset({"amc", "code", "scheme name", "scheme type", "scheme category"}),
        "code",
    ),
    "nse-equity-master": Source(
        "NSE",
        "https://archives.nseindia.com/content/equities/EQUITY_L.csv",
        2 * 1024 * 1024,
        frozenset({"symbol", "series", "date of listing", "isin number"}),
        "symbol",
    ),
    "nse-index-close": Source(
        "NSE",
        "https://nsearchives.nseindia.com/content/indices/ind_close_all_19112026.csv",
        256 * 1024,
        frozenset({"index name", "index date", "closing index value"}),
        "index name",
        "index date",
        "19-11-2026",
    ),
    "tigzig-fpi-daily": Source(
        "Tigzig distribution of NSDL FPI Monitor",
        "https://api.tigzig.com/downloads/tremor_india_fpi_daily.csv",
        8 * 1024 * 1024,
        frozenset(
            {
                "trading_date",
                "nsdl_reporting_date",
                "more_trading_days",
                "total_net_inr_crore",
                "total_net_usd_million",
                "equity_net_inr_crore",
                "debt_net_inr_crore",
            }
        ),
        "trading_date",
    ),
}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def inspect_csv(raw: bytes, source: Source) -> int:
    if not 0 < len(raw) <= source.limit or b"\0" in raw:
        raise ValueError("CSV_OUTSIDE_SAMPLE_BOUNDS")
    reader = csv.reader(io.StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
    columns = [column.strip().lower() for column in next(reader, ())]
    if len(set(columns)) != len(columns) or not source.required <= set(columns):
        raise ValueError("CSV_HEADER_UNQUALIFIED")
    identity = columns.index(source.identity)
    date_column = columns.index(source.day_field) if source.day_field else None
    count = 0
    for row in reader:
        if not any(field.strip() for field in row):
            continue
        if len(row) != len(columns):
            raise ValueError("CSV_ROW_WIDTH")
        if not row[identity].strip():
            raise ValueError("CSV_IDENTITY_MISSING")
        if date_column is not None and row[date_column].strip() != source.day:
            raise ValueError("CSV_SESSION_MISMATCH")
        count += 1
    if not count:
        raise ValueError("CSV_EMPTY")
    return count


def fetch(source: Source) -> bytes:
    request = urllib.request.Request(
        source.url,
        headers={
            "Accept": "text/csv, text/plain, application/octet-stream",
            "Accept-Encoding": "identity",
            "User-Agent": "ArthikaMF/1.0 (bounded market report backup)",
        },
    )
    with urllib.request.build_opener(NoRedirect()).open(request, timeout=20) as response:
        if response.status != 200 or response.headers.get("Content-Encoding") not in (
            None,
            "identity",
        ):
            raise ValueError("UNEXPECTED_HTTP_RESPONSE")
        raw = response.read(source.limit + 1)
        declared = response.headers.get("Content-Length")
        if declared is not None and (
            re.fullmatch(r"[0-9]{1,10}", declared) is None or int(declared) != len(raw)
        ):
            raise ValueError("HTTP_LENGTH_MISMATCH")
    return raw


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", choices=SOURCES)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    source = SOURCES[args.source]
    raw = fetch(source)
    rows = inspect_csv(raw, source)
    report = {
        "source": args.source,
        "provider": source.provider,
        "url": source.url,
        "retrieved_at": datetime.now(timezone.utc).isoformat(),
        "bytes": len(raw),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "source_rows": rows,
        "source_session": source.day,
        "coverage": "unknown",
    }
    args.output.mkdir()
    (args.output / "report.csv").write_bytes(raw)
    receipt = json.dumps(report, sort_keys=True)
    (args.output / "receipt.json").write_text(receipt + "\n", encoding="utf-8")
    print(receipt)


if __name__ == "__main__":
    main()
