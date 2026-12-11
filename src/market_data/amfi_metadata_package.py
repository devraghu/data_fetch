"""Source-verified AMFI scheme-master and quarterly AAUM candidates."""

from __future__ import annotations

import re
from calendar import monthrange
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path

from zoneinfo import ZoneInfo

from market_data import contracts_v1 as contract
from market_data.amfi_aum import parse_scheme_monthly_average
from market_data.amfi_scheme_evidence import extract_navall_schemes
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import build_package_e_candidate
from market_data.transport import Downloader, OpenResponse

AMFI_SCHEME_MASTER_TASK = TaskKey("mf_scheme_master", "amfi", "github")
AMFI_SCHEME_MASTER_SOURCE_REF = "amfi_navall_scheme_master"
AMFI_SCHEME_MASTER_MAPPING_VERSION = "amfi_scheme_master_navall_v1"
AMFI_SCHEME_MASTER_RAW_MEMBER = "raw/NAVAll.txt"

AMFI_AUM_TASK = TaskKey("mf_aum", "amfi", "github")
AMFI_AUM_SOURCE_REF = "amfi_average_aum_schemewise"
AMFI_AUM_MAPPING_VERSION = "amfi_aaum_quarter_components_v1"
AMFI_AUM_YEARS_MEMBER = "raw/average_aum_financial_years.json"
AMFI_AUM_PERIODS_MEMBER = "raw/average_aum_periods.json"
AMFI_AUM_SCHEMES_MEMBER = "raw/average_aum_schemes.json"

_NAVALL_URL = "https://portal.amfiindia.com/spages/NAVAll.txt"
_AMFI_HOST = "www.amfiindia.com"
_AMFI_AUM_URL = f"https://{_AMFI_HOST}/api/average-aum-schemewise"
_AMFI_AUM_REFERER = "https://www.amfiindia.com/aum-data/average-aum"
_MAX_NAVALL_BYTES = 32 * 1024**2
_MAX_AUM_BYTES = 16 * 1024**2
_MAX_ID = re.compile(r"[0-9]{1,12}")
_FY_LABEL = re.compile(r"\s*(?:FY\s*)?(20[0-9]{2})\s*[-–/]\s*(20[0-9]{2}|[0-9]{2})\s*", re.I)
_FY_MONTH_LABEL = re.compile(
    r"\s*April\s+(20[0-9]{2})\s*[-–/]\s*March\s+(20[0-9]{2})\s*", re.I
)
_MONTHS = {
    name: number
    for number, names in enumerate(
        (
            ("jan", "january"),
            ("feb", "february"),
            ("mar", "march"),
            ("apr", "april"),
            ("may",),
            ("jun", "june"),
            ("jul", "july"),
            ("aug", "august"),
            ("sep", "sept", "september"),
            ("oct", "october"),
            ("nov", "november"),
            ("dec", "december"),
        ),
        1,
    )
    for name in names
}
_MONTH_WORD = re.compile(r"[a-z]+", re.I)
_AUM_COMPONENTS = (
    "ExcludingFundOfFundsDomesticButIncludingFundOfFundsOverseas",
    "FundOfFundsDomestic",
)
_IST = ZoneInfo("Asia/Kolkata")


def _stamp(value: datetime) -> str:
    if value.utcoffset() is None:
        raise CollectorError("AMFI_METADATA_TIMESTAMP_REQUIRES_TIMEZONE")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _capture_day(value: datetime) -> date:
    if value.utcoffset() is None:
        raise CollectorError("AMFI_METADATA_TIMESTAMP_REQUIRES_TIMEZONE")
    return value.astimezone(_IST).date()


def _amc_identity(fund_house: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", fund_house).strip("_.-").lower()
    slug = slug[:48] or "unknown"
    digest = sha256(fund_house.encode("utf-8")).hexdigest()[:16]
    return f"amfi_house_{slug}_{digest}"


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


def build_amfi_scheme_master_candidate(
    raw: bytes,
    requested: DateRange,
    *,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Build a partial NAVAll identity snapshot; never infer effective dates."""
    snapshot_day = _capture_day(fetched_at)
    if requested.start != requested.end or requested.start != snapshot_day:
        raise CollectorError("AMFI_SCHEME_MASTER_CURRENT_SNAPSHOT_ONLY")
    result = extract_navall_schemes(raw)
    if not result.partial:
        raise CollectorError("AMFI_SCHEME_MASTER_PARTIAL_COVERAGE_REQUIRED")
    source_dates = [
        item.source_date
        for item in result.rows
        if item.source_date is not None and item.source_date <= snapshot_day
    ]
    if not source_dates:
        raise CollectorError("AMFI_SCHEME_MASTER_SOURCE_DATE_UNAVAILABLE")
    fetched = _stamp(fetched_at)
    observed = DateRange(max(source_dates), max(source_dates))
    rows = [
        _row(
            task=AMFI_SCHEME_MASTER_TASK,
            subject_key=item.scheme_code,
            provider_key=item.scheme_code,
            observation_key="scheme_master",
            observed=observed,
            frequency="snapshot",
            unit="reference",
            basis="scheme_master",
            values={
                "scheme_code": item.scheme_code,
                "amc": _amc_identity(item.fund_house),
                "name": item.name,
                "category": None,
                "subcategory": None,
                "product_type": None,
                "plan": None,
                "option": None,
                # NAVAll combines growth and payout ISIN roles; retain it only in raw.
                "isin_growth": None,
                "isin_reinvestment": item.isin_reinvestment,
                "isin_payout": None,
                "launch_date": None,
                "source_status": None,
                "effective_date": None,
            },
            evidence=item.artifact_sha256,
            fetched_at=fetched,
        )
        for item in result.rows
    ]
    candidate = build_package_e_candidate(
        task=AMFI_SCHEME_MASTER_TASK,
        rows=rows,
        raw_members={AMFI_SCHEME_MASTER_RAW_MEMBER: (raw, "text/plain")},
        requested=observed,
        partition_id="navall_scheme_snapshot",
        scope="amfi_navall_source_date",
        source_ref=AMFI_SCHEME_MASTER_SOURCE_REF,
        mapping_version=AMFI_SCHEME_MASTER_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )
    errors = []
    errors.append(
        {
            "code": "AMFI_FUND_HOUSE_ID_DERIVED",
            "category": "source_quality",
            "stage": "normalize",
            "http_code": None,
            "subprocess_code": None,
            "retryable": False,
            "message": (
                "NAVAll supplies fund-house labels, not AMC IDs; normalized amc IDs are stable "
                "hashes of exact labels, not provider-issued identifiers"
            ),
            "attempt_count": 1,
            "sample_ref": AMFI_SCHEME_MASTER_RAW_MEMBER,
        }
    )
    if result.rejected_codes:
        errors.append(
            {
                "code": "AMFI_SCHEME_MASTER_REJECTED_CODES",
                "category": "source_quality",
                "stage": "normalize",
                "http_code": None,
                "subprocess_code": None,
                "retryable": False,
                "message": (
                    f"{len(result.rejected_codes)} ambiguous or invalid scheme code(s) excluded; "
                    "see retained NAVAll bytes"
                ),
                "attempt_count": 1,
                "sample_ref": AMFI_SCHEME_MASTER_RAW_MEMBER,
            }
        )
    if any(item.isin_growth_or_payout for item in result.rows):
        errors.append(
            {
                "code": "AMFI_COMBINED_ISIN_ROLE_UNMAPPED",
                "category": "source_quality",
                "stage": "normalize",
                "http_code": None,
                "subprocess_code": None,
                "retryable": False,
                "message": (
                    "NAVAll combines growth-or-payout ISIN; the contract does not split that "
                    "role, so the exact value remains only in raw evidence"
                ),
                "attempt_count": 1,
                "sample_ref": AMFI_SCHEME_MASTER_RAW_MEMBER,
            }
        )
    candidate.manifest["errors"] = errors
    contract.manifest(candidate.manifest, registry)
    return candidate


def _json(raw: bytes, code: str) -> object:
    try:
        return contract.strict_json(raw)
    except (ValueError, RecursionError) as exc:
        raise CollectorError(code) from exc


def _id(value: object, code: str) -> str:
    if type(value) is int:
        text = str(value)
    elif isinstance(value, str):
        text = value
    else:
        raise CollectorError(code)
    if not _MAX_ID.fullmatch(text):
        raise CollectorError(code)
    return text


def _financial_year_start(value: object) -> int | None:
    if not isinstance(value, str):
        return None
    match = _FY_LABEL.fullmatch(value)
    if match is not None:
        first = int(match.group(1))
        last_text = match.group(2)
        last = (
            int(last_text)
            if len(last_text) == 4
            else (first // 100) * 100 + int(last_text)
        )
    else:
        match = _FY_MONTH_LABEL.fullmatch(value)
        if match is None:
            return None
        first, last = (int(part) for part in match.groups())
    if last != first + 1:
        return None
    return first


def _quarter_months(requested: DateRange) -> tuple[int, ...]:
    if (
        requested.start.day != 1
        or requested.start.month not in {1, 4, 7, 10}
        or requested.end
        != date(
            requested.start.year,
            requested.start.month + 2 if requested.start.month <= 10 else 12,
            monthrange(
                requested.start.year,
                requested.start.month + 2 if requested.start.month <= 10 else 12,
            )[1],
        )
    ):
        raise CollectorError("AMFI_AUM_FULL_QUARTER_REQUIRED")
    return tuple(range(requested.start.month, requested.start.month + 3))


def _period_months(value: object) -> set[int]:
    if not isinstance(value, str):
        return set()
    return {
        _MONTHS[token.lower()] for token in _MONTH_WORD.findall(value) if token.lower() in _MONTHS
    }


def _resolve_financial_year_id(
    years_raw: bytes,
    requested: DateRange,
    *,
    financial_year_id: str | None = None,
) -> str:
    _quarter_months(requested)
    financial_year_start = (
        requested.start.year if requested.start.month >= 4 else requested.start.year - 1
    )
    years_payload = _json(years_raw, "INVALID_AMFI_AUM_YEARS_JSON")
    if not isinstance(years_payload, dict) or not isinstance(years_payload.get("data"), list):
        raise CollectorError("INVALID_AMFI_AUM_YEARS")
    year_matches = []
    seen_year_ids: set[str] = set()
    for item in years_payload["data"]:
        if not isinstance(item, dict):
            raise CollectorError("INVALID_AMFI_AUM_YEAR")
        identifier = _id(item.get("id"), "INVALID_AMFI_AUM_YEAR_ID")
        label = item.get("financial_year")
        if not isinstance(label, str) or not label:
            raise CollectorError("INVALID_AMFI_AUM_FINANCIAL_YEAR_LABEL")
        if identifier in seen_year_ids:
            raise CollectorError("DUPLICATE_AMFI_AUM_YEAR_ID")
        seen_year_ids.add(identifier)
        if _financial_year_start(label) == financial_year_start:
            year_matches.append(identifier)
    if len(year_matches) != 1 or (
        financial_year_id is not None and financial_year_id != year_matches[0]
    ):
        raise CollectorError("AMFI_AUM_FINANCIAL_YEAR_UNAVAILABLE_OR_AMBIGUOUS")
    return year_matches[0]


def _resolve_period_id(
    periods_raw: bytes,
    requested: DateRange,
    *,
    period_id: str | None = None,
) -> str:
    quarter = set(_quarter_months(requested))
    periods_payload = _json(periods_raw, "INVALID_AMFI_AUM_PERIODS_JSON")
    period_data = periods_payload.get("data") if isinstance(periods_payload, dict) else None
    period_rows = period_data.get("periods") if isinstance(period_data, dict) else None
    if not isinstance(period_rows, list):
        raise CollectorError("INVALID_AMFI_AUM_PERIODS")
    period_matches = []
    seen_period_ids: set[str] = set()
    start_month, end_month = requested.start.month, requested.start.month + 2
    for item in period_rows:
        if not isinstance(item, dict):
            raise CollectorError("INVALID_AMFI_AUM_PERIOD")
        identifier = _id(item.get("id"), "INVALID_AMFI_AUM_PERIOD_ID")
        label = item.get("period")
        if not isinstance(label, str) or not label:
            raise CollectorError("INVALID_AMFI_AUM_PERIOD_LABEL")
        if identifier in seen_period_ids:
            raise CollectorError("DUPLICATE_AMFI_AUM_PERIOD_ID")
        seen_period_ids.add(identifier)
        months = _period_months(label)
        if start_month in months and end_month in months and months <= quarter:
            period_matches.append(identifier)
    if len(period_matches) != 1 or (period_id is not None and period_id != period_matches[0]):
        raise CollectorError("AMFI_AUM_PERIOD_UNAVAILABLE_OR_AMBIGUOUS")
    return period_matches[0]


def _resolve_aum_ids(
    years_raw: bytes,
    periods_raw: bytes,
    requested: DateRange,
    *,
    financial_year_id: str | None = None,
    period_id: str | None = None,
) -> tuple[str, str]:
    year_id = _resolve_financial_year_id(years_raw, requested, financial_year_id=financial_year_id)
    selected_period_id = _resolve_period_id(periods_raw, requested, period_id=period_id)
    return year_id, selected_period_id


def _aum_rows(
    schemes_raw: bytes,
    requested: DateRange,
    *,
    fetched_at: datetime,
) -> list[contract.Document]:
    parsed = parse_scheme_monthly_average(schemes_raw, period_start=requested.start)
    fetched = _stamp(fetched_at)
    rows = []
    for item in parsed:
        for scope, amount in (
            (_AUM_COMPONENTS[0], item.excluding_domestic_fof_crore),
            (_AUM_COMPONENTS[1], item.domestic_fof_crore),
        ):
            if amount is None:
                continue
            rows.append(
                _row(
                    task=AMFI_AUM_TASK,
                    subject_key=item.scheme_code,
                    provider_key=item.scheme_code,
                    observation_key=scope,
                    observed=requested,
                    frequency="quarter",
                    unit="inr_crore",
                    basis="aaum",
                    values={"amount": format(amount, "f"), "scope": scope},
                    evidence=item.evidence,
                    fetched_at=fetched,
                )
            )
    if not rows:
        raise CollectorError("NO_AMFI_AUM_OBSERVATIONS")
    return rows


def build_amfi_aum_candidate(
    years_raw: bytes,
    periods_raw: bytes,
    schemes_raw: bytes,
    requested: DateRange,
    *,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
    financial_year_id: str | None = None,
    period_id: str | None = None,
) -> CandidatePackage:
    """Build one source-labeled quarter; retain components separately."""
    year_id, selected_period_id = _resolve_aum_ids(
        years_raw,
        periods_raw,
        requested,
        financial_year_id=financial_year_id,
        period_id=period_id,
    )
    rows = _aum_rows(schemes_raw, requested, fetched_at=fetched_at)
    candidate = build_package_e_candidate(
        task=AMFI_AUM_TASK,
        rows=rows,
        raw_members={
            AMFI_AUM_YEARS_MEMBER: (years_raw, "application/json"),
            AMFI_AUM_PERIODS_MEMBER: (periods_raw, "application/json"),
            AMFI_AUM_SCHEMES_MEMBER: (schemes_raw, "application/json"),
        },
        requested=requested,
        partition_id=f"amfi_aaum_{requested.start.isoformat()}",
        scope=f"amfi_mf0_fy_{year_id}_period_{selected_period_id}",
        source_ref=AMFI_AUM_SOURCE_REF,
        mapping_version=AMFI_AUM_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )
    return candidate


def _validate_years(path: Path) -> None:
    raw = path.read_bytes()
    payload = _json(raw, "INVALID_AMFI_AUM_YEARS_JSON")
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise CollectorError("INVALID_AMFI_AUM_YEARS")


def _validate_periods(path: Path) -> None:
    raw = path.read_bytes()
    payload = _json(raw, "INVALID_AMFI_AUM_PERIODS_JSON")
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or not isinstance(data.get("periods"), list):
        raise CollectorError("INVALID_AMFI_AUM_PERIODS")


def _validate_schemes(path: Path, period_start: date) -> None:
    parse_scheme_monthly_average(path.read_bytes(), period_start=period_start)


def _fetch_json(
    store: BlobStore,
    *,
    url: str,
    route: str,
    validator,
    open_response: OpenResponse,
):
    return Downloader(store, frozenset({_AMFI_HOST}), open_response=open_response).fetch(
        url,
        "application/json",
        limit=_MAX_AUM_BYTES,
        validate=validator,
        timeout=20,
        total_timeout=60,
        package_e_query=route,
    )


def collect_amfi_scheme_master(
    store: BlobStore,
    requested: DateRange,
    *,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse,
) -> CandidatePackage:
    """Fetch one current NAVAll snapshot; historical master recovery is unavailable."""
    today = datetime.now(_IST).date()
    if requested.start != requested.end or requested.start != today:
        raise CollectorError("AMFI_SCHEME_MASTER_CURRENT_SNAPSHOT_ONLY")

    def validate(path: Path) -> None:
        extract_navall_schemes(path.read_bytes())

    receipt = Downloader(
        store,
        frozenset({"portal.amfiindia.com"}),
        open_response=open_response,
    ).fetch(
        _NAVALL_URL,
        "text/plain",
        limit=_MAX_NAVALL_BYTES,
        validate=validate,
        timeout=20,
        total_timeout=60,
    )
    raw = store.verify(receipt.blob).read_bytes()
    return build_amfi_scheme_master_candidate(
        raw,
        requested,
        fetched_at=receipt.fetched_at,
        created_at=receipt.fetched_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def collect_amfi_aum(
    store: BlobStore,
    requested: DateRange,
    *,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse,
) -> CandidatePackage:
    """Resolve and fetch exactly the requested AMFI quarter with bounded requests."""
    _quarter_months(requested)
    years_url = f"{_AMFI_AUM_URL}?strType=Categorywise&MF_ID=0"
    years = _fetch_json(
        store,
        url=years_url,
        route="amfi_aum_years",
        validator=_validate_years,
        open_response=open_response,
    )
    years_raw = store.verify(years.blob).read_bytes()
    year_id = _resolve_financial_year_id(years_raw, requested)
    periods_url = f"{_AMFI_AUM_URL}?fyId={year_id}&strType=Categorywise&MF_ID=0"
    periods = _fetch_json(
        store,
        url=periods_url,
        route="amfi_aum_periods",
        validator=_validate_periods,
        open_response=open_response,
    )
    periods_raw = store.verify(periods.blob).read_bytes()
    period_id = _resolve_period_id(periods_raw, requested)
    schemes_url = (
        f"{_AMFI_AUM_URL}?strType=Categorywise&fyId={year_id}" f"&periodId={period_id}&MF_ID=0"
    )
    schemes = _fetch_json(
        store,
        url=schemes_url,
        route="amfi_aum_schemes",
        validator=lambda path: _validate_schemes(path, requested.start),
        open_response=open_response,
    )
    schemes_raw = store.verify(schemes.blob).read_bytes()
    return build_amfi_aum_candidate(
        years_raw,
        periods_raw,
        schemes_raw,
        requested,
        fetched_at=schemes.fetched_at,
        created_at=schemes.fetched_at,
        collector_commit=collector_commit,
        registry=registry,
        financial_year_id=year_id,
        period_id=period_id,
    )


def verify_amfi_scheme_master_candidate(
    manifest: contract.Document,
    members: dict[str, bytes],
    registry: contract.Document,
) -> None:
    fetched = datetime.fromisoformat(manifest["fetched_at"])
    created = datetime.fromisoformat(manifest["created_at"])
    capture_day = _capture_day(fetched)
    rebuilt = build_amfi_scheme_master_candidate(
        members[AMFI_SCHEME_MASTER_RAW_MEMBER],
        DateRange(capture_day, capture_day),
        fetched_at=fetched,
        created_at=created,
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != members:
        raise CollectorError("AMFI_SCHEME_MASTER_RAW_MISMATCH")


def verify_amfi_aum_candidate(
    manifest: contract.Document,
    members: dict[str, bytes],
    registry: contract.Document,
) -> None:
    part = manifest["partitions"][0]
    expected = part["expected_range"]
    match = re.fullmatch(r"amfi_mf0_fy_([0-9]{1,12})_period_([0-9]{1,12})", part["scope"])
    if match is None or manifest["fetched_at"] is None:
        raise CollectorError("AMFI_AUM_REQUEST_SCOPE_MISSING")
    rebuilt = build_amfi_aum_candidate(
        members[AMFI_AUM_YEARS_MEMBER],
        members[AMFI_AUM_PERIODS_MEMBER],
        members[AMFI_AUM_SCHEMES_MEMBER],
        DateRange(date.fromisoformat(expected["start"]), date.fromisoformat(expected["end"])),
        fetched_at=datetime.fromisoformat(manifest["fetched_at"]),
        created_at=datetime.fromisoformat(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
        financial_year_id=match.group(1),
        period_id=match.group(2),
    )
    if rebuilt.manifest != manifest or rebuilt.members != members:
        raise CollectorError("AMFI_AUM_RAW_MISMATCH")
