"""Current TIGZIG scheme-master snapshot, without inferred lifecycle events."""

from __future__ import annotations

import csv
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime
from hashlib import sha256
from io import StringIO
from pathlib import Path
from zoneinfo import ZoneInfo

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import NORMALIZED_MEMBER, build_package_e_candidate
from market_data.packages import encode
from market_data.transport import Downloader, OpenResponse, https_response

TIGZIG_SCHEME_MASTER_TASK = TaskKey("mf_scheme_master", "tigzig", "github")
TIGZIG_SCHEME_MASTER_SOURCE_REF = "tigzig_mf_scheme_master_latest_snapshot_csv"
TIGZIG_SCHEME_MASTER_MAPPING_VERSION = "tigzig_mf_scheme_master_csv_v3"
TIGZIG_SCHEME_MASTER_URL = "https://api.tigzig.com/mf/v1/download?format=latest"
TIGZIG_SCHEME_MASTER_HOST = "api.tigzig.com"
TIGZIG_SCHEME_MASTER_RAW_MEMBER = "raw/tigzig_mf_latest.csv"
TIGZIG_SCHEME_MASTER_METADATA_MEMBER = "raw/tigzig_source_metadata.json"
TIGZIG_SCHEME_MASTER_FILE_LIMIT = 16 * 1024 * 1024
TIGZIG_SCHEME_MASTER_ROW_LIMIT = 100_000
TIGZIG_TERMS_URL = "https://api.tigzig.com/mf/v1/terms"

_IST = ZoneInfo("Asia/Kolkata")
_SCHEME_CODE = re.compile(r"[1-9][0-9]{0,11}\Z")
_COLUMNS = (
    "scheme_code",
    "isin",
    "isin2",
    "scheme_name",
    "amc",
    "scheme_type",
    "category",
    "category_sub",
    "category_group_clean",
    "category_group",
    "scheme_plan",
    "scheme_option",
    "first_date",
    "last_date",
    "is_active",
    "is_stale",
    "txic_code",
    "aaum_cr_quarterly_avg",
    "aaum_quarter",
    "aaum_quarter_end",
    "nav_date",
    "nav",
)
_OPTIONAL_SOURCE_COLUMNS = ("source",)


def default_tigzig_scheme_master_window(today: date) -> DateRange:
    """A latest-only source can publish today's capture, not recreate old snapshots."""
    if type(today) is not date:
        raise ValueError("TIGZIG_SCHEME_MASTER_WINDOW")
    return DateRange(today, today)


def _stamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise CollectorError("TIGZIG_SCHEME_MASTER_TIMESTAMP")
    return (
        value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    )


def _capture_day(value: datetime) -> date:
    if value.tzinfo is None or value.utcoffset() is None:
        raise CollectorError("TIGZIG_SCHEME_MASTER_TIMESTAMP")
    return value.astimezone(_IST).date()


def _amc_identity(name: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", name).strip("_.-").lower()[:48] or "unknown"
    digest = sha256(name.encode("utf-8")).hexdigest()[:16]
    return f"amfi_house_{slug}_{digest}"


def _required_text(value: str, field: str) -> str:
    text = value.strip()
    try:
        contract.text(text)
    except (ValueError, TypeError):
        raise CollectorError(f"TIGZIG_SCHEME_MASTER_{field.upper()}") from None
    return text


def _optional_text(value: str) -> str | None:
    return value.strip() or None


def _optional_isin(value: str, field: str) -> str | None:
    text = value.strip()
    if not text:
        return None
    try:
        contract.isin(text)
    except (ValueError, TypeError):
        raise CollectorError(f"TIGZIG_SCHEME_MASTER_{field.upper()}") from None
    return text


def _optional_source_isin(value: str) -> str | None:
    """Keep a valid source ISIN; malformed raw values remain only in evidence."""
    text = value.strip()
    if not text:
        return None
    try:
        contract.isin(text)
    except (ValueError, TypeError):
        return None
    return text


def _mapped_isins(
    source: Mapping[str, str],
) -> tuple[str | None, str | None, str | None]:
    """Return (isin_growth, isin_reinvestment, isin_payout) for the scheme option."""
    option = source["scheme_option"].strip().casefold()
    if option not in {"growth", "idcw"}:
        return None, None, None
    primary = _optional_source_isin(source["isin"])
    reinvestment = _optional_isin(source["isin2"], "isin2")
    if option == "growth":
        return primary, reinvestment, None
    return None, reinvestment, primary


def _check_source_date(value: str, field: str) -> None:
    text = value.strip()
    if not text:
        return
    try:
        contract.day(text)
    except (ValueError, TypeError):
        raise CollectorError(f"TIGZIG_SCHEME_MASTER_{field.upper()}") from None


def _read_csv(raw: bytes) -> list[dict[str, str]]:
    if type(raw) is not bytes or not 0 < len(raw) <= TIGZIG_SCHEME_MASTER_FILE_LIMIT:
        raise CollectorError("TIGZIG_SCHEME_MASTER_FILE_SIZE")
    if b"\0" in raw:
        raise CollectorError("TIGZIG_SCHEME_MASTER_FILE_CONTENT")
    try:
        reader = csv.DictReader(
            StringIO(raw.decode("utf-8-sig"), newline=""), strict=True
        )
        fieldnames = reader.fieldnames
        if fieldnames not in (
            list(_COLUMNS),
            [*_COLUMNS, *_OPTIONAL_SOURCE_COLUMNS],
        ):
            raise CollectorError("TIGZIG_SCHEME_MASTER_HEADER")
        rows: list[dict[str, str]] = []
        seen: set[str] = set()
        for source in reader:
            if (
                source is None
                or None in source
                or any(source.get(key) is None for key in _COLUMNS)
            ):
                raise CollectorError("TIGZIG_SCHEME_MASTER_ROW_SHAPE")
            row = {key: source[key].strip() for key in _COLUMNS}
            code = row["scheme_code"]
            if not _SCHEME_CODE.fullmatch(code) or code in seen:
                raise CollectorError("TIGZIG_SCHEME_MASTER_SCHEME_CODE")
            seen.add(code)
            _required_text(row["scheme_name"], "scheme_name")
            _required_text(row["amc"], "amc")
            if row["is_active"].casefold() not in {"true", "false"}:
                raise CollectorError("TIGZIG_SCHEME_MASTER_IS_ACTIVE")
            if row["is_stale"].casefold() not in {"true", "false"}:
                raise CollectorError("TIGZIG_SCHEME_MASTER_IS_STALE")
            for field in ("first_date", "last_date", "aaum_quarter_end", "nav_date"):
                _check_source_date(row[field], field)
            # Validate mapped ISINs early only for Growth/IDCW options; Bonus/
            # Other/blank options ignore source ISIN columns. Malformed primary
            # `isin` values remain only in raw evidence and normalize as unavailable.
            _mapped_isins(row)
            rows.append(row)
            if len(rows) > TIGZIG_SCHEME_MASTER_ROW_LIMIT:
                raise CollectorError("TIGZIG_SCHEME_MASTER_ROW_LIMIT")
        if not rows:
            raise CollectorError("TIGZIG_SCHEME_MASTER_EMPTY")
        return rows
    except (csv.Error, UnicodeDecodeError):
        raise CollectorError("TIGZIG_SCHEME_MASTER_CSV") from None


def _validate_csv_file(path: Path) -> None:
    _read_csv(path.read_bytes())


def _metadata(raw: bytes, *, capture_day: date, row_count: int) -> bytes:
    return encode(
        {
            "schema": "tigzig_mf_scheme_master_snapshot_v1",
            "provider": "TIGZIG MFPro",
            "source": "AMFI",
            "source_url": TIGZIG_SCHEME_MASTER_URL,
            "terms_url": TIGZIG_TERMS_URL,
            "capture_day": capture_day.isoformat(),
            "source_build_timestamp": None,
            "source_row_count": row_count,
            "raw_sha256": sha256(raw).hexdigest(),
            "normalized_fields": [
                "scheme_code",
                "amc",
                "scheme_name",
                "category",
                "category_sub",
                "scheme_type",
                "scheme_plan",
                "scheme_option",
                "growth_option_isin_as_isin_growth",
                "idcw_option_isin_as_isin_payout",
                "isin2_as_isin_reinvestment_for_growth_idcw",
            ],
            "not_normalized": [
                "ISIN fields for Bonus/Other/blank scheme options (ignored; retained only in raw CSV)",
                "malformed source ISIN values (retained in raw CSV; malformed primary isin is unavailable)",
                "first_date and last_date (NAV-history bounds, not scheme lifecycle dates)",
                "is_active (45-day NAV-recency heuristic)",
                "is_stale",
                "nav",
                "aaum_cr_quarterly_avg",
            ],
            "limitations": [
                "The endpoint is a latest snapshot; past point-in-time scheme masters "
                "cannot be reconstructed from it.",
                "Historical/matured scheme identities are included, but no merger, closure, "
                "liquidation, AMC-transfer, or terminal-status event is inferred.",
                "The source publishes no build timestamp in this file; capture_day is the "
                "collector's Asia/Kolkata date, not a claimed source-effective date.",
                "Operator clarification: source isin is the option-dependent ISIN Div "
                "Payout/ISIN Growth column and isin2 is the ISIN Div Reinvestment column. "
                "Growth maps isin to isin_growth; IDCW maps isin to isin_payout; Growth and "
                "IDCW map isin2 to isin_reinvestment. Bonus/Other/blank options have no ISIN "
                "mapping. NAV data links by scheme_code for all schemes.",
                "The provider's terms and underlying AMFI data terms remain applicable.",
            ],
        }
    )


def _rows(
    raw: bytes, *, requested: DateRange, fetched_at: datetime
) -> list[contract.Document]:
    capture_day = _capture_day(fetched_at)
    if requested.start != requested.end or requested.start != capture_day:
        raise CollectorError("TIGZIG_SCHEME_MASTER_CURRENT_SNAPSHOT_ONLY")
    evidence = sha256(raw).hexdigest()
    fetched = _stamp(fetched_at)
    output = []
    for source in _read_csv(raw):
        code = source["scheme_code"]
        growth_isin, reinvestment_isin, payout_isin = _mapped_isins(source)
        values = {
            "scheme_code": code,
            "amc": _amc_identity(source["amc"]),
            "name": _required_text(source["scheme_name"], "scheme_name"),
            "category": _optional_text(source["category"]),
            "subcategory": _optional_text(source["category_sub"]),
            "product_type": _optional_text(source["scheme_type"]),
            "plan": _optional_text(source["scheme_plan"]),
            "option": _optional_text(source["scheme_option"]),
            "isin_growth": growth_isin,
            "isin_reinvestment": reinvestment_isin,
            "isin_payout": payout_isin,
            # first_date is the first NAV date, not an evidenced launch date.
            "launch_date": None,
            "source_status": None,
            "effective_date": None,
        }
        output.append(
            {
                "schema_version": 1,
                **TIGZIG_SCHEME_MASTER_TASK.fields(),
                "subject": {"kind": "scheme", "namespace": "amfi", "key": code},
                "provider_key": code,
                "observation_key": "scheme_master",
                "observed": {
                    "start": capture_day.isoformat(),
                    "end": capture_day.isoformat(),
                },
                "frequency": "snapshot",
                "unit": "reference",
                "basis": "scheme_master",
                "session_timezone": None,
                "published_at": None,
                "fetched_at": fetched,
                "observed_at": None,
                "evidence": evidence,
                "revision": 0,
                "revision_status": "unknown",
                "data_class": "observed",
                "quality": "warning",
                "values": values,
            }
        )
    return output


def build_tigzig_scheme_master_candidate(
    raw: bytes,
    *,
    requested: DateRange,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Build a non-terminal identity snapshot from the provider's latest master."""
    if not re.fullmatch(r"[0-9a-f]{40}", collector_commit):
        raise CollectorError("TIGZIG_SCHEME_MASTER_COLLECTOR_COMMIT")
    if (
        created_at.tzinfo is None
        or created_at.utcoffset() is None
        or fetched_at.tzinfo is None
        or fetched_at.utcoffset() is None
        or created_at < fetched_at
    ):
        raise CollectorError("TIGZIG_SCHEME_MASTER_CREATED_AT")
    normalized_rows = _rows(raw, requested=requested, fetched_at=fetched_at)
    return build_package_e_candidate(
        task=TIGZIG_SCHEME_MASTER_TASK,
        rows=normalized_rows,
        raw_members={
            TIGZIG_SCHEME_MASTER_RAW_MEMBER: (raw, "text/csv"),
            TIGZIG_SCHEME_MASTER_METADATA_MEMBER: (
                _metadata(
                    raw, capture_day=requested.start, row_count=len(normalized_rows)
                ),
                "application/json",
            ),
        },
        requested=requested,
        partition_id=f"tigzig_mf_scheme_master_{requested.start:%Y%m%d}",
        scope="mf_scheme_identity",
        source_ref=TIGZIG_SCHEME_MASTER_SOURCE_REF,
        mapping_version=TIGZIG_SCHEME_MASTER_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def collect_tigzig_scheme_master_candidate(
    store: BlobStore,
    *,
    requested: DateRange,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse = https_response,
) -> CandidatePackage:
    """Fetch the single fixed latest-snapshot CSV; no inferred historical fallback."""
    today = datetime.now(_IST).date()
    if requested != default_tigzig_scheme_master_window(today):
        raise CollectorError("TIGZIG_SCHEME_MASTER_CURRENT_SNAPSHOT_ONLY")
    downloader = Downloader(
        store, frozenset({TIGZIG_SCHEME_MASTER_HOST}), open_response=open_response
    )
    receipt = downloader.fetch(
        TIGZIG_SCHEME_MASTER_URL,
        "text/csv",
        limit=TIGZIG_SCHEME_MASTER_FILE_LIMIT,
        validate=_validate_csv_file,
        timeout=15,
        total_timeout=60,
        package_e_query="tigzig_scheme_master",
    )
    return build_tigzig_scheme_master_candidate(
        store.verify(receipt.blob).read_bytes(),
        requested=requested,
        fetched_at=receipt.fetched_at,
        created_at=datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
    )


def verify_tigzig_scheme_master_candidate(
    manifest: contract.Document,
    members: dict[str, bytes],
    registry: contract.Document,
) -> None:
    """Rebuild the master snapshot from retained raw CSV bytes."""
    expected = {
        TIGZIG_SCHEME_MASTER_RAW_MEMBER,
        TIGZIG_SCHEME_MASTER_METADATA_MEMBER,
        NORMALIZED_MEMBER,
    }
    if set(members) != expected or manifest["fetched_at"] is None:
        raise CollectorError("TIGZIG_SCHEME_MASTER_MEMBER_SET")
    partition = manifest["partitions"][0]
    requested = DateRange(
        date.fromisoformat(partition["expected_range"]["start"]),
        date.fromisoformat(partition["expected_range"]["end"]),
    )
    rebuilt = build_tigzig_scheme_master_candidate(
        members[TIGZIG_SCHEME_MASTER_RAW_MEMBER],
        requested=requested,
        fetched_at=datetime.fromisoformat(
            manifest["fetched_at"].replace("Z", "+00:00")
        ),
        created_at=datetime.fromisoformat(
            manifest["created_at"].replace("Z", "+00:00")
        ),
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != members:
        raise CollectorError("TIGZIG_SCHEME_MASTER_EVIDENCE_MISMATCH")
