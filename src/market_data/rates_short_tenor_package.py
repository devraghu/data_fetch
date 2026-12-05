"""Measure of India snapshots of RBI Treasury-bill auction yields.

The selected files are a dated third-party compilation, not a live auction
feed. Raw CSV bytes and the observed source vintage are retained; auction
dates are events, never interpolated into a daily curve.
"""

from __future__ import annotations

import csv
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from io import StringIO
from pathlib import Path
from typing import TypedDict
from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import NORMALIZED_MEMBER, build_package_e_candidate
from market_data.packages import encode
from market_data.transport import Downloader, OpenResponse, https_response

RATES_SHORT_TASK = TaskKey("rates_short_tenor", "measure_of_india", "github")
RATES_SHORT_SOURCE_REF = "measure_of_india_rbi_tbill_auction_csv"
RATES_SHORT_MAPPING_VERSION = "measure_of_india_tbill_auction_csv_v1"
RATES_SHORT_START = date(1993, 1, 1)
RATES_SHORT_VINTAGE = date(2026, 10, 8)
RATES_SHORT_MAX_DAYS = 30
RATES_SHORT_FILE_LIMIT = 4 * 1024 * 1024
RATES_SHORT_ROW_LIMIT = 20_000
RATES_SHORT_HOST = "measure.thisindianlife.today"
RATES_SHORT_PAGE = "https://measure.thisindianlife.today/data/rates-tbill-{tenor}"
RATES_SHORT_FILE = "https://measure.thisindianlife.today/data/rates-tbill-{tenor}.csv"
RATES_SHORT_METADATA_MEMBER = "raw/source_metadata.json"
_DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]{0,15})(?:\.[0-9]{1,12})?\Z")


class _TenorDetails(TypedDict):
    report: str
    source_start: date
    series: str
    provider_key: str


_TENORS: dict[int, _TenorDetails] = {
    91: {
        "report": "307",
        "source_start": date(1993, 1, 1),
        "series": "rbi_tbill_91_auction_yield",
        "provider_key": "rbi_dbie_report_307_91_day",
    },
    182: {
        "report": "308",
        "source_start": date(2005, 4, 1),
        "series": "rbi_tbill_182_auction_yield",
        "provider_key": "rbi_dbie_report_308_182_day",
    },
    364: {
        "report": "309",
        "source_start": date(1998, 4, 1),
        "series": "rbi_tbill_364_auction_yield",
        "provider_key": "rbi_dbie_report_309_364_day",
    },
}


def default_rates_short_window(today: date) -> DateRange:
    """Collect the full dated compilation snapshot on each current-date run."""
    if type(today) is not date:
        raise ValueError("RATES_SHORT_TENOR_WINDOW")
    return DateRange(RATES_SHORT_START, today)


def _validate_window(requested: DateRange) -> None:
    if requested.start == RATES_SHORT_START:
        if requested.end < RATES_SHORT_VINTAGE:
            raise CollectorError("RATES_SHORT_TENOR_BASELINE_WINDOW")
        return
    if (
        (requested.end - requested.start).days >= RATES_SHORT_MAX_DAYS
        or requested.start < RATES_SHORT_START
    ):
        raise CollectorError("RATES_SHORT_TENOR_RECOVERY_WINDOW")


def _parse_day(value: str) -> date:
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None:
        raise CollectorError("RATES_SHORT_TENOR_DATE")
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise CollectorError("RATES_SHORT_TENOR_DATE") from None


def _decimal(value: str) -> str:
    text = value.strip()
    if not _DECIMAL.fullmatch(text):
        raise CollectorError("RATES_SHORT_TENOR_YIELD")
    try:
        amount = Decimal(text)
    except InvalidOperation:
        raise CollectorError("RATES_SHORT_TENOR_YIELD") from None
    if not amount.is_finite() or amount < 0:
        raise CollectorError("RATES_SHORT_TENOR_YIELD")
    return format(amount, "f")


def _read_csv(raw: bytes, tenor: int) -> tuple[list[tuple[date, str | None]], dict[str, object]]:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= RATES_SHORT_FILE_LIMIT or b"\0" in raw:
        raise CollectorError("RATES_SHORT_TENOR_FILE_SIZE")
    try:
        reader = csv.DictReader(StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
        headers = reader.fieldnames
        if (
            headers is None
            or len(headers) != len(set(headers))
            or len(headers) < 2
            or headers[0] != "date"
            or headers[1] != f"{tenor}-day T-bill: cut-off yield"
        ):
            raise CollectorError("RATES_SHORT_TENOR_HEADER")
        rows: list[tuple[date, str | None]] = []
        seen: set[date] = set()
        for source in reader:
            if source is None or None in source or any(value is None for value in source.values()):
                raise CollectorError("RATES_SHORT_TENOR_ROW_SHAPE")
            day = _parse_day(source["date"])
            if day in seen:
                raise CollectorError("RATES_SHORT_TENOR_DUPLICATE_AUCTION")
            seen.add(day)
            raw_yield = source[f"{tenor}-day T-bill: cut-off yield"].strip()
            yield_value = _decimal(raw_yield) if raw_yield else None
            rows.append((day, yield_value))
            if len(rows) > RATES_SHORT_ROW_LIMIT:
                raise CollectorError("RATES_SHORT_TENOR_ROW_LIMIT")
        if not rows or rows != sorted(rows, key=lambda row: row[0]):
            raise CollectorError("RATES_SHORT_TENOR_ORDER")
    except (csv.Error, UnicodeDecodeError):
        raise CollectorError("RATES_SHORT_TENOR_CSV") from None

    details = _TENORS[tenor]
    if rows[0][0] < details["source_start"]:
        raise CollectorError("RATES_SHORT_TENOR_START_DATE")
    return rows, {
        "tenor_days": tenor,
        "rbi_dbie_report": details["report"],
        "observed_start": rows[0][0].isoformat(),
        "observed_end": rows[-1][0].isoformat(),
        "source_rows": len(rows),
        "cutoff_yield_rows": sum(value is not None for _, value in rows),
        "missing_cutoff_yield_rows": sum(value is None for _, value in rows),
        "missing_cutoff_yield_dates": [
            day.isoformat() for day, value in rows if value is None
        ],
        "raw_sha256": sha256(raw).hexdigest(),
    }


def _metadata(raws: Mapping[int, bytes]) -> bytes:
    series = []
    for tenor in (91, 182, 364):
        _, info = _read_csv(raws[tenor], tenor)
        series.append(info)
    document = {
        "schema": "measure_of_india_rbi_tbill_snapshot_v1",
        "provider": "Measure of India",
        "publisher": "This Indian Life",
        "source_vintage_observed": RATES_SHORT_VINTAGE.isoformat(),
        "license": "CC BY 4.0 compilation; underlying RBI data retains RBI terms",
        "source_pages": {
            str(tenor): RATES_SHORT_PAGE.format(tenor=tenor) for tenor in (91, 182, 364)
        },
        "source_reports": {
            str(tenor): f"RBI DBIE report {_TENORS[tenor]['report']}"
            for tenor in (91, 182, 364)
        },
        "limitations": [
            "The provider page identified this snapshot as a beta compilation with "
            "vintage 2026-10-08; no live-update contract was documented.",
            "Rows are auction events. No daily yield curve or auction calendar is inferred.",
            "Blank source cut-off yields remain absent and are reported as missing dates.",
            "182-day yield convention changes from actual/364 to actual/365 on 2005-04-06.",
            "Weighted-average prices and other auction fields are retained in raw CSV only.",
        ],
        "series": series,
    }
    return encode(document)


def _stamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise CollectorError("RATES_SHORT_TENOR_TIMESTAMP")
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _convention(tenor: int, day: date) -> str:
    if tenor == 182 and day < date(2005, 4, 6):
        return "actual_364"
    return "actual_365"


def _rows(
    raws: Mapping[int, bytes],
    *,
    requested: DateRange,
    fetched_at: datetime,
) -> tuple[list[contract.Document], list[DateRange], date]:
    fetched = _stamp(fetched_at)
    output: list[contract.Document] = []
    source_ends = []
    for tenor in (91, 182, 364):
        parsed, _ = _read_csv(raws[tenor], tenor)
        source_ends.append(parsed[-1][0])
        info = _TENORS[tenor]
        evidence = sha256(raws[tenor]).hexdigest()
        for day, yield_value in parsed:
            if not requested.start <= day <= requested.end:
                continue
            if yield_value is None:
                continue
            output.append(
                {
                    "schema_version": 1,
                    **RATES_SHORT_TASK.fields(),
                    "subject": {
                        "kind": "series",
                        "namespace": "rbi",
                        "key": info["series"],
                    },
                    "provider_key": info["provider_key"],
                    "observation_key": f"tbill_{tenor}_{day:%Y%m%d}",
                    "observed": {"start": day.isoformat(), "end": day.isoformat()},
                    "frequency": "event",
                    "unit": "percent",
                    "basis": "auction_yield",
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
                        "tenor": f"tbill_{tenor}_day",
                        "convention": _convention(tenor, day),
                        "yield": yield_value,
                    },
                }
            )

    latest = max(source_ends)
    # This vintage has no documented auction-date completeness after the last
    # source row. Mark the unavailable tail without treating non-auction days
    # as missing individual observations.
    missing: list[DateRange] = []
    if latest < requested.end:
        missing.append(DateRange(max(requested.start, latest + timedelta(days=1)), requested.end))
    if not output:
        raise CollectorError("RATES_SHORT_TENOR_NO_YIELD_ROWS_IN_WINDOW")
    return output, missing, latest


def build_rates_short_tenor_candidate(
    raws: Mapping[int, bytes],
    *,
    requested: DateRange,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Build the event-grain snapshot with no calendar or yield interpolation."""
    _validate_window(requested)
    if set(raws) != {91, 182, 364}:
        raise CollectorError("RATES_SHORT_TENOR_SOURCE_SET")
    if not re.fullmatch(r"[0-9a-f]{40}", collector_commit):
        raise CollectorError("RATES_SHORT_TENOR_COLLECTOR_COMMIT")
    if created_at.tzinfo is None or created_at.utcoffset() is None or created_at < fetched_at:
        raise CollectorError("RATES_SHORT_TENOR_CREATED_AT")
    rows, missing, latest = _rows(raws, requested=requested, fetched_at=fetched_at)
    if requested.end > latest and requested.start != RATES_SHORT_START:
        raise CollectorError("RATES_SHORT_TENOR_VINTAGE_DOES_NOT_COVER_WINDOW")
    raw_members = {
        f"raw/rates_tbill_{tenor}.csv": (raws[tenor], "text/csv")
        for tenor in (91, 182, 364)
    }
    raw_members[RATES_SHORT_METADATA_MEMBER] = (_metadata(raws), "application/json")
    return build_package_e_candidate(
        task=RATES_SHORT_TASK,
        rows=rows,
        raw_members=raw_members,
        requested=requested,
        partition_id=f"measure_of_india_tbill_{requested.start:%Y%m%d}_{requested.end:%Y%m%d}",
        scope="rbi_tbill_auction_cutoff_yields_91_182_364_day",
        source_ref=RATES_SHORT_SOURCE_REF,
        mapping_version=RATES_SHORT_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=missing,
    )


def collect_rates_short_tenor_candidate(
    store: BlobStore,
    *,
    requested: DateRange,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse = https_response,
) -> CandidatePackage:
    """Fetch the three fixed CSV files once each; no provider fallback."""
    _validate_window(requested)
    downloader = Downloader(store, frozenset({RATES_SHORT_HOST}), open_response=open_response)
    raws: dict[int, bytes] = {}
    fetched: list[datetime] = []
    for tenor in (91, 182, 364):
        def validate_csv(path: Path) -> None:
            _read_csv(path.read_bytes(), tenor)

        receipt = downloader.fetch(
            RATES_SHORT_FILE.format(tenor=tenor),
            "text/csv",
            limit=RATES_SHORT_FILE_LIMIT,
            validate=validate_csv,
            timeout=10,
            total_timeout=30,
        )
        raws[tenor] = store.verify(receipt.blob).read_bytes()
        fetched.append(receipt.fetched_at)
    return build_rates_short_tenor_candidate(
        raws,
        requested=requested,
        fetched_at=max(fetched),
        created_at=datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
    )


def verify_rates_short_tenor_candidate(
    manifest: contract.Document, members: Mapping[str, bytes], registry: contract.Document
) -> None:
    """Rebuild the normalized observations and metadata from retained CSV bytes."""
    expected = {
        f"raw/rates_tbill_{tenor}.csv" for tenor in (91, 182, 364)
    } | {RATES_SHORT_METADATA_MEMBER, NORMALIZED_MEMBER}
    if set(members) != expected or manifest["fetched_at"] is None:
        raise CollectorError("RATES_SHORT_TENOR_MEMBER_SET")
    raws = {
        tenor: members[f"raw/rates_tbill_{tenor}.csv"] for tenor in (91, 182, 364)
    }
    partition = manifest["partitions"][0]
    requested = DateRange(
        date.fromisoformat(partition["expected_range"]["start"]),
        date.fromisoformat(partition["expected_range"]["end"]),
    )
    rebuilt = build_rates_short_tenor_candidate(
        raws,
        requested=requested,
        fetched_at=datetime.fromisoformat(manifest["fetched_at"].replace("Z", "+00:00")),
        created_at=datetime.fromisoformat(manifest["created_at"].replace("Z", "+00:00")),
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise CollectorError("RATES_SHORT_TENOR_EVIDENCE_MISMATCH")
