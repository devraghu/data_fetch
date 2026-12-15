"""Private Package E collection/staging primitives used by the manual runner."""

import time as clock
from calendar import monthrange
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import TypedDict

from zoneinfo import ZoneInfo

from market_data.amfi_benchmark_package import (
    AMFI_BENCHMARK_SOURCE_REF,
    collect_amfi_benchmark_map,
    verify_amfi_benchmark_map_candidate,
)
from market_data.amfi_metadata_package import (
    AMFI_AUM_SOURCE_REF,
    AMFI_SCHEME_MASTER_SOURCE_REF,
    collect_amfi_aum,
    collect_amfi_scheme_master,
    verify_amfi_aum_candidate,
    verify_amfi_scheme_master_candidate,
)
from market_data.mf_scheme_identity_package import (
    TIGZIG_SCHEME_MASTER_SOURCE_REF,
    collect_tigzig_scheme_master_candidate,
    default_tigzig_scheme_master_window,
    verify_tigzig_scheme_master_candidate,
)
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.contracts_v1 import Document
from market_data.corporate_actions_package import (
    BSE_CORPORATE_ACTIONS_SOURCE_REF,
    NSE_CORPORATE_ACTIONS_SOURCE_REF,
    collect_corporate_actions_candidate,
    default_corporate_actions_window,
    verify_corporate_actions_candidate,
)
from market_data.equity_eod_package import (
    BSE_EQUITY_EOD_SOURCE_REF,
    NSE_EQUITY_EOD_SOURCE_REF,
    collect_equity_eod_candidate,
    verify_equity_eod_candidate,
)
from market_data.index_price_package import (
    NSE_INDEX_PRICE_SOURCE_REF,
    collect_nse_index_candidate,
    default_nse_index_window,
    verify_nse_index_candidate,
)
from market_data.index_tri_package import (
    NIFTY_TRI_SOURCE_REF,
    collect_nifty_tri_candidate,
    default_nifty_tri_window,
    verify_nifty_tri_candidate,
)
from market_data.nse_equity_master_package import (
    NSE_EQUITY_MASTER_SOURCE_REF,
    collect_nse_equity_master_candidate,
    verify_nse_equity_master_candidate,
)
from market_data.package_e import (
    PackageEError,
    build_nse_participant_oi_package,
    verify_nse_participant_oi_package,
    verify_package_e_candidate,
)
from market_data.package_e_bullion import (
    BULLION_PROXY_SOURCE_REF,
    build_bullion_proxy_candidate,
    build_ibja_daily_candidate,
    collect_bullion_proxy_candidate,
    fetch_ibja_daily_candidate,
    verify_ibja_daily_candidate,
)
from market_data.package_e_collect import (
    OiRepair,
    SgbQuoteRepair,
    fetch_participant_oi,
    repair_participant_oi,
    repair_sgb_quotes,
)
from market_data.package_e_institutional import (
    FII_DII_BACKFILL_MAX_DAYS,
    FII_DII_SOURCE_REF,
    GROWW_CASH_BYTES_LIMIT,
    GROWW_CASH_HOST,
    GROWW_CASH_MEMBER,
    GROWW_CASH_SOURCE,
    GROWW_CASH_URL,
    NSDL_FPI_SOURCE_REF,
    TIGZIG_FPI_BACKFILL_MAX_DAYS,
    TIGZIG_FPI_DAILY_SOURCE_REF,
    build_fii_dii_cash_candidate,
    build_fpi_monthly_seed_candidate,
    build_groww_cash_candidate,
    build_nsdl_fpi_candidate,
    build_tigzig_fpi_daily_candidate,
    build_tigzig_fpi_daily_updates,
    fetch_fii_dii_cash_report,
    fetch_tigzig_fpi_daily,
    verify_fii_dii_cash_package,
    verify_nsdl_fpi_candidate,
    verify_tigzig_fpi_daily_candidate,
)
from market_data.package_e_macro import (
    CPI_SOURCE_REF,
    FRED_CPI_HISTORY_START,
    FRED_CPI_MAX_MONTHS,
    IN10Y_SOURCE_REF,
    MOSPI_CPI_RAW_MEMBER,
    MOSPI_CPI_SOURCE_REF,
    RBI_NOTICE_RAW_MEMBER,
    RBI_NOTICE_SOURCE_REF,
    CpiSeriesIdentity,
    build_fred_cpi_candidate,
    build_in10y_candidate,
    build_mospi_cpi_sample_candidate,
    build_rbi_policy_notice_candidate,
)
from market_data.package_e_oecd import (
    OECD_MEMBER,
    OECD_PATH,
    OECD_SOURCE,
    build_oecd_cpi_candidate,
    validate_oecd_window,
)
from market_data.package_e_rbi_macro import (
    FX_MEMBER,
    FX_SOURCE,
    HANDBOOK_HISTORY_START,
    HANDBOOK_MEMBER,
    HANDBOOK_SOURCE,
    RbiHandbookNoChanges,
    build_handbook_candidate,
    build_reference_fx_candidate,
    collect_policy_index,
    collect_reference_fx_candidate,
    discover_policy_notices,
)
from market_data.package_e_sgb import (
    ICICI_SGB_HOST,
    ICICI_SGB_LISTING,
    ICICI_SGB_MEMBER,
    ICICI_SGB_SOURCE,
    NSE_SGB_UDIFF_START,
    RBI_SGB_EVENT_SOURCE_REF,
    RBI_SGB_INDEX_BYTES_LIMIT,
    RBI_SGB_MASTER_SOURCE_REF,
    RBI_SGB_NOTIFICATION_BYTES_LIMIT,
    RBI_SGB_PR_BYTES_LIMIT,
    build_icici_sgb_candidate,
    build_rbi_sgb_event_candidate,
    build_rbi_sgb_notification_candidate,
    build_sgb_cashflow_seed_candidate,
    build_sgb_master_seed_candidate,
    build_sgb_quotes_candidate,
    icici_sgb_issue_url,
    icici_sgb_listing_url,
    nse_udiff_csv_member,
    parse_rbi_sgb_index,
    verify_rbi_sgb_event_candidate,
    verify_rbi_sgb_notification_candidate,
    verify_sgb_quotes_package,
)
from market_data.package_e_yahoo_fx import (
    PAIR_SOURCE_REF as YAHOO_FX_PAIR_SOURCE_REF,
    SOURCE_REF as YAHOO_FX_SOURCE_REF,
    build_inr_candidate,
    collect_inr_candidate,
    collect_yfinance_inr_candidate,
    inr_symbol,
)
from market_data.packages import encode, retain_members
from market_data.repair import Calendar
from market_data.sgb_cashflow_package import (
    SGB_CASHFLOW_SEED_SOURCE_REF,
    collect_sgb_cashflow_seed_candidate,
    default_sgb_cashflow_seed_window,
    verify_sgb_cashflow_seed_candidate,
)
from market_data.sgb_master_package import (
    RBI_SGB_MASTER_SOURCE_REF as RBI_SGB_MASTER_PROJECTION_SOURCE_REF,
)
from market_data.sgb_master_package import (
    collect_rbi_sgb_master_candidate,
    default_rbi_sgb_master_window,
    verify_rbi_sgb_master_candidate,
)
from market_data.rates_short_tenor_package import (
    RATES_SHORT_SOURCE_REF,
    collect_rates_short_tenor_candidate,
    default_rates_short_window,
    verify_rates_short_tenor_candidate,
)
from market_data.equity_lifecycle_package import (
    EQUITY_LIFECYCLE_SOURCE_REF,
    collect_equity_lifecycle_candidate,
    default_equity_lifecycle_window,
    verify_equity_lifecycle_candidate,
)
from market_data.transport import (
    INVESTING_PAGE_HEADERS,
    Downloader,
    FetchError,
    OpenPostResponse,
    OpenResponse,
    fred_cpi_response,
    https_post_response,
    https_response,
    investing_history_response,
    investing_page_response,
    trendlyne_response,
)
from market_data.trendlyne_metadata_package import (
    TRENDLYNE_HOLDINGS_SOURCE_REF,
    TRENDLYNE_PROFILE_SOURCE_REF,
    TRENDLYNE_TER_SOURCE_REF,
    collect_trendlyne_candidate,
    verify_trendlyne_holdings_candidate,
    verify_trendlyne_profile_candidate,
    verify_trendlyne_ter_candidate,
)

FRED_CPI_ID = "INDCPIALLMINMEI"
HANDBOOK_LANES = {"rbi_handbook_policy", "rbi_handbook_reserve_ratio"}
NSE_OI_BACKFILL_MAX_DAYS = 30
SOURCE_REQUEST_DELAY_SECONDS = 2.0


def pace_source_request() -> None:
    """Sleep once before one provider request for paced macro/page lanes."""
    clock.sleep(SOURCE_REQUEST_DELAY_SECONDS)


# FRED series metadata: OECD Main Economic Indicators, EXPENDITURE=_T, REF_AREA=IND.
FRED_CPI_IDENTITY = CpiSeriesIdentity("total_all_items", "india", "2015", "not_seasonally_adjusted")
SEED_BUILDERS = {
    "fpi_seed": build_fpi_monthly_seed_candidate,
    "sgb_master_seed": build_sgb_master_seed_candidate,
    "sgb_cashflow_seed": build_sgb_cashflow_seed_candidate,
}
_NATIVE_VERIFIERS: dict[str, Callable[[Document, dict[str, bytes], Document], None]] = {
    TIGZIG_SCHEME_MASTER_SOURCE_REF: verify_tigzig_scheme_master_candidate,
    RATES_SHORT_SOURCE_REF: verify_rates_short_tenor_candidate,
    EQUITY_LIFECYCLE_SOURCE_REF: verify_equity_lifecycle_candidate,
    RBI_SGB_MASTER_PROJECTION_SOURCE_REF: verify_rbi_sgb_master_candidate,
    SGB_CASHFLOW_SEED_SOURCE_REF: verify_sgb_cashflow_seed_candidate,
    NIFTY_TRI_SOURCE_REF: verify_nifty_tri_candidate,
    NSE_INDEX_PRICE_SOURCE_REF: verify_nse_index_candidate,
    NSE_CORPORATE_ACTIONS_SOURCE_REF: verify_corporate_actions_candidate,
    BSE_CORPORATE_ACTIONS_SOURCE_REF: verify_corporate_actions_candidate,
    NSE_EQUITY_EOD_SOURCE_REF: verify_equity_eod_candidate,
    BSE_EQUITY_EOD_SOURCE_REF: verify_equity_eod_candidate,
    NSE_EQUITY_MASTER_SOURCE_REF: lambda doc,
    artifacts,
    registry: verify_nse_equity_master_candidate(doc, artifacts, registry),
    AMFI_BENCHMARK_SOURCE_REF: verify_amfi_benchmark_map_candidate,
    AMFI_AUM_SOURCE_REF: verify_amfi_aum_candidate,
    AMFI_SCHEME_MASTER_SOURCE_REF: verify_amfi_scheme_master_candidate,
    TRENDLYNE_PROFILE_SOURCE_REF: verify_trendlyne_profile_candidate,
    TRENDLYNE_TER_SOURCE_REF: verify_trendlyne_ter_candidate,
    TRENDLYNE_HOLDINGS_SOURCE_REF: verify_trendlyne_holdings_candidate,
    FII_DII_SOURCE_REF: verify_fii_dii_cash_package,
    TIGZIG_FPI_DAILY_SOURCE_REF: verify_tigzig_fpi_daily_candidate,
    NSDL_FPI_SOURCE_REF: verify_nsdl_fpi_candidate,
    RBI_SGB_EVENT_SOURCE_REF: verify_rbi_sgb_event_candidate,
    RBI_SGB_MASTER_SOURCE_REF: verify_rbi_sgb_notification_candidate,
    "ibja_daily_report": verify_ibja_daily_candidate,
}
DOCUMENT_LANES = {"nsdl_fpi", "rbi_sgb_event", "rbi_policy_notice", "rbi_sgb_notification"}
BULLION_PROXY_LANES = {
    f"{metal}_{suffix}": (metal, basis)
    for metal in ("gold", "silver")
    for suffix, basis in (("futures_proxy", "futures_fx"), ("purity_proxy", "purity_derived"))
}


class _BuildMeta(TypedDict):
    created_at: datetime
    collector_commit: str
    registry: Document


class _WindowBuildMeta(_BuildMeta):
    requested: DateRange
    fetched_at: datetime | None


@dataclass(frozen=True, slots=True)
class OiWindowCollection:
    """Stageable daily OI candidates plus explicit acquisition/package gaps."""

    repair: OiRepair
    candidates: tuple[CandidatePackage, ...]
    rejected: tuple[tuple[date, str, str], ...]


@dataclass(frozen=True, slots=True)
class SgbQuoteWindowCollection:
    """Stageable daily SGB candidates plus explicit acquisition/build gaps."""

    repair: SgbQuoteRepair
    candidates: tuple[CandidatePackage, ...]
    rejected: tuple[tuple[date, str, str], ...]


def rolling_recovery_window(end: date | None = None, *, days: int = 30) -> DateRange:
    """Return a bounded trailing calendar window for scheduled recovery overlap."""
    if type(days) is not int or not 1 <= days <= 60:
        raise ValueError("PACKAGE_E_RECOVERY_WINDOW")
    end = datetime.now(UTC).date() if end is None else end
    if type(end) is not date:
        raise ValueError("PACKAGE_E_RECOVERY_WINDOW")
    return DateRange(end - timedelta(days=days - 1), end)


_ROLLING_LANES = (
    {
        "nse_cash_flows",
        "groww_cash_flows",
        "tigzig_fpi_daily",
        "ibja_daily",
        "investing_10y",
        "investing_10y_page",
        "rbi_reference_fx",
        "usd_inr",
        "eur_inr",
        "gbp_inr",
        "jpy_inr",
        "rbi_policy_index",
    }
    | BULLION_PROXY_LANES.keys()
)


def default_collection_window(
    lane: str, today: date, *, now: datetime | None = None
) -> DateRange:
    """Choose current snapshots or bounded recent windows for daily collection."""
    yesterday = today - timedelta(days=1)
    if type(today) is not date or (
        now is not None and (not isinstance(now, datetime) or now.utcoffset() is None)
    ):
        raise ValueError("PACKAGE_E_COLLECTION_TIME")
    if lane in {"nse_equity_eod", "bse_equity_eod", "nse_sgb_quotes"}:
        session = today
        if session.weekday() >= 5:
            while session.weekday() >= 5:
                session -= timedelta(days=1)
        elif now is not None and now.astimezone(ZoneInfo("Asia/Kolkata")).time() < time(16, 0):
            session -= timedelta(days=1)
            while session.weekday() >= 5:
                session -= timedelta(days=1)
        return DateRange(session, session)
    if lane in {
        "nse_equity_master",
        "amfi_scheme_master",
        "amfi_benchmark_map",
        "trendlyne_profiles",
        "trendlyne_ter",
    }:
        return DateRange(today, today)
    if lane == "nse_participant_oi":
        session = yesterday
        while session.weekday() >= 5:
            session -= timedelta(days=1)
        return DateRange(session, session)
    if lane in {"nse_corporate_actions", "bse_corporate_actions"}:
        return default_corporate_actions_window(today)
    if lane in {"nse_index_price", "nse_index_volatility"}:
        return default_nse_index_window(today)
    if lane in {"nifty50_gross_tri", "nifty50_net_tri"}:
        return default_nifty_tri_window(today)
    if lane == "rbi_sgb_master":
        return default_rbi_sgb_master_window(today)
    if lane == "sgb_cashflow_seed":
        return default_sgb_cashflow_seed_window()
    if lane == "rates_short_tenor":
        return default_rates_short_window(today)
    if lane == "tigzig_scheme_master":
        return default_tigzig_scheme_master_window(today)
    if lane == "equity_lifecycle_events":
        return default_equity_lifecycle_window(today)
    if lane == "nsdl_fpi":
        return DateRange(date(today.year, 1, 1), today)
    if lane == "trendlyne_holdings":
        month_index = today.year * 12 + today.month - 1 - 11
        year, month = divmod(month_index, 12)
        return DateRange(date(year, month + 1, 1), today)
    if lane == "amfi_aum":
        current_quarter_month = ((today.month - 1) // 3) * 3 + 1
        last_day = date(today.year, current_quarter_month, 1) - timedelta(days=1)
        last_quarter_month = ((last_day.month - 1) // 3) * 3 + 1
        return DateRange(
            date(last_day.year, last_quarter_month, 1),
            last_day,
        )
    if lane in {"rbi_policy_notice", "rbi_sgb_event"}:
        return rolling_recovery_window(today)
    if lane in HANDBOOK_LANES:
        return DateRange(HANDBOOK_HISTORY_START, today)
    if lane in {"nse_cash_flows", "groww_cash_flows", "tigzig_fpi_daily"}:
        return rolling_recovery_window(today)
    if lane in _ROLLING_LANES:
        yahoo_lanes = {
            "usd_inr",
            "eur_inr",
            "gbp_inr",
            "jpy_inr",
            *BULLION_PROXY_LANES,
        }
        return rolling_recovery_window(yesterday, days=60 if lane in yahoo_lanes else 30)
    last_month = today.replace(day=1) - timedelta(days=1)
    if lane == "fred_cpi":
        # The fixed OECD/FRED series publishes revisions as a full monthly
        # history and may lag the current calendar; request the bounded full
        # history so stale trailing months stay explicit missing periods.
        return DateRange(FRED_CPI_HISTORY_START, last_month)
    if lane == "mospi_cpi":
        return DateRange(last_month.replace(day=1), last_month)
    if lane == "oecd_cpi":
        preceding_month = last_month.replace(day=1) - timedelta(days=1)
        return DateRange(preceding_month.replace(day=1), last_month)
    raise ValueError("PACKAGE_E_WINDOW_REQUIRED")


def collect_participant_oi_window(
    store: BlobStore,
    *,
    calendar: Calendar,
    now: datetime,
    retained_days: set[date],
    collector_commit: str,
    registry: Document,
    window: DateRange | None = None,
    batch: int = 10,
    manual: bool = False,
    after: date | None = None,
    open_response: OpenResponse = https_response,
) -> OiWindowCollection:
    """Collect bounded scheduled gaps/overlap or an operator-selected history range.

    The provider is queried once per calendar-approved report date. Failed,
    unknown, and source-rejected dates remain explicit; only independently
    verified daily candidates are returned for staging.
    """
    if now.utcoffset() is None:
        raise ValueError("NSE_OI_RECOVERY_TIME")
    window = rolling_recovery_window(now.astimezone(UTC).date()) if window is None else window
    if (window.end - window.start).days >= NSE_OI_BACKFILL_MAX_DAYS:
        raise ValueError("NSE_OI_RECOVERY_WINDOW")
    repair = repair_participant_oi(
        store,
        calendar,
        window,
        now,
        retained_days,
        batch=batch,
        open_response=open_response,
        manual=manual,
        after=after,
    )
    candidates = []
    rejected = []
    for day, receipt in repair.retained:
        try:
            candidate = build_retained_candidate(
                store.verify(receipt.blob).read_bytes(),
                lane="nse_participant_oi",
                window=DateRange(day, day),
                fetched_at=receipt.fetched_at,
                collector_commit=collector_commit,
                registry=registry,
            )
        except ValueError as error:
            rejected.append((day, str(error), receipt.blob.sha256))
            continue
        candidates.append(candidate)
    return OiWindowCollection(repair, tuple(candidates), tuple(rejected))


def collect_sgb_quote_window(
    store: BlobStore,
    *,
    calendar: Calendar,
    now: datetime,
    retained_days: set[date],
    collector_commit: str,
    registry: Document,
    window: DateRange,
    batch: int = 5,
    manual: bool = False,
    after: date | None = None,
    open_response: OpenResponse = https_response,
) -> SgbQuoteWindowCollection:
    """Collect dated NSE SGB archive candidates for gaps and overlap.

    Every date is independently fetched and packaged. A failed day, a date
    outside demonstrated archive coverage, or a rejected report is returned
    as a gap; no adjacent session or quote is carried forward. Pass only
    importer-accepted dates in ``retained_days`` so a failed daily import is
    retried rather than mistaken for completed ingestion.
    """
    if now.utcoffset() is None:
        raise ValueError("NSE_SGB_RECOVERY_TIME")
    if (window.end - window.start).days >= 30:
        raise ValueError("NSE_SGB_RECOVERY_WINDOW")
    repair = repair_sgb_quotes(
        store,
        calendar,
        window,
        now,
        retained_days,
        batch=batch,
        open_response=open_response,
        manual=manual,
        after=after,
    )
    candidates: list[CandidatePackage] = []
    rejected: list[tuple[date, str, str]] = []
    for day, receipt in repair.retained:
        try:
            candidate = build_retained_candidate(
                store.verify(receipt.blob).read_bytes(),
                lane="nse_sgb_quotes",
                window=DateRange(day, day),
                fetched_at=receipt.fetched_at,
                collector_commit=collector_commit,
                registry=registry,
            )
        except ValueError as error:
            rejected.append((day, str(error), receipt.blob.sha256))
            continue
        candidates.append(candidate)
    return SgbQuoteWindowCollection(repair, tuple(candidates), tuple(rejected))


def verify_manual_native(doc: Document, artifacts: dict[str, bytes], registry: Document) -> None:
    """Rebuild source-derived values; do not trust a normalized payload alone."""
    source = doc["source_ref"]
    if doc["kind"] != "baseline":
        raise ValueError("PACKAGE_E_MANUAL_NATIVE_BASELINE_REQUIRED")
    if source in _NATIVE_VERIFIERS:
        _NATIVE_VERIFIERS[source](doc, artifacts, registry)
        return
    if source in {
        "nse_cm_udiff_bhavcopy_csv",
        "nse_cm_legacy_sgb_bhavcopy_csv",
    }:
        verify_sgb_quotes_package(doc, artifacts, registry)
        return
    if source == "nsccl_fao_participant_oi_csv":
        verify_nse_participant_oi_package(doc, artifacts, registry)
        return
    part = doc["partitions"][0]
    range_ = part["expected_range"]
    context: _WindowBuildMeta = dict(
        requested=DateRange(date.fromisoformat(range_["start"]), date.fromisoformat(range_["end"])),
        created_at=datetime.fromisoformat(doc["created_at"]),
        fetched_at=datetime.fromisoformat(doc["fetched_at"]) if doc["fetched_at"] else None,
        collector_commit=doc["collector_commit"],
        registry=registry,
    )
    try:
        if source == RBI_NOTICE_SOURCE_REF:
            rebuilt = build_rbi_policy_notice_candidate(
                artifacts[RBI_NOTICE_RAW_MEMBER],
                created_at=context["created_at"],
                fetched_at=context["fetched_at"],
                collector_commit=context["collector_commit"],
                registry=registry,
                archive_identity=doc["mapping_version"] == "rbi_policy_notice_archive_v2",
            )
        elif source == GROWW_CASH_SOURCE:
            if context["fetched_at"] is None:
                raise ValueError("PACKAGE_E_FETCH_TIME_REQUIRED")
            rebuilt = build_groww_cash_candidate(
                artifacts[GROWW_CASH_MEMBER],
                requested=context["requested"],
                fetched_at=context["fetched_at"],
                created_at=context["created_at"],
                collector_commit=context["collector_commit"],
                registry=registry,
            )
        elif source == ICICI_SGB_SOURCE:
            rebuilt = build_icici_sgb_candidate(
                artifacts[ICICI_SGB_MEMBER],
                created_at=context["created_at"],
                fetched_at=context["fetched_at"],
                collector_commit=context["collector_commit"],
                registry=registry,
            )
        elif source == HANDBOOK_SOURCE:
            rebuilt = build_handbook_candidate(
                artifacts[HANDBOOK_MEMBER], basis=doc["basis"], **context
            )
        elif source == FX_SOURCE:
            rebuilt = build_reference_fx_candidate(artifacts[FX_MEMBER], **context)
        elif source == OECD_SOURCE:
            rebuilt = build_oecd_cpi_candidate(artifacts[OECD_MEMBER], **context)
        elif source == IN10Y_SOURCE_REF:
            from market_data.package_e_macro import IN10Y_ARCHIVE_MAPPING_VERSION, IN10Y_RAW_MEMBER

            rebuilt = build_in10y_candidate(
                artifacts[IN10Y_RAW_MEMBER],
                archive_identity=doc["mapping_version"] == IN10Y_ARCHIVE_MAPPING_VERSION,
                **context,
            )
        elif source == CPI_SOURCE_REF:
            rebuilt = build_fred_cpi_candidate(
                artifacts["raw/fred_cpi.csv"],
                series_id=FRED_CPI_ID,
                identity=FRED_CPI_IDENTITY,
                **context,
            )
        elif source == MOSPI_CPI_SOURCE_REF:
            rebuilt = build_mospi_cpi_sample_candidate(
                artifacts[MOSPI_CPI_RAW_MEMBER],
                month=context["requested"].start,
                created_at=context["created_at"],
                fetched_at=context["fetched_at"],
                collector_commit=context["collector_commit"],
                registry=registry,
            )
        elif source == "investing_in10y_historical_page":
            from market_data.package_e_investing_page import (
                RAW_MEMBER,
                build_investing_page_projection_candidate,
            )

            rebuilt = build_investing_page_projection_candidate(
                artifacts[RAW_MEMBER],
                requested=context["requested"],
                created_at=context["created_at"],
                fetched_at=context["fetched_at"],
                collector_commit=context["collector_commit"],
                registry=registry,
            )
        elif source == BULLION_PROXY_SOURCE_REF:
            metal = part["scope"].split("_", 1)[0]
            rebuilt = build_bullion_proxy_candidate(
                artifacts[f"raw/{metal}_futures_chart.json"],
                artifacts["raw/usd_inr_chart.json"],
                metal=metal,
                basis=doc["basis"],
                **context,
            )
        elif source in {YAHOO_FX_SOURCE_REF, YAHOO_FX_PAIR_SOURCE_REF}:
            scope = str(part["scope"])
            pair = scope.removesuffix("_per_1")
            member = next(
                (
                    name
                    for name in (
                        f"raw/{pair}_yfinance_history.json",
                        f"raw/{pair}_chart.json",
                    )
                    if name in artifacts
                ),
                None,
            )
            if member is None:
                raise ValueError("PACKAGE_E_NATIVE_MEMBER_SCOPE")
            rebuilt = build_inr_candidate(
                artifacts[member],
                symbol=inr_symbol(scope),
                **context,
            )
        else:
            raise ValueError("PACKAGE_E_UNKNOWN_NATIVE_SOURCE")
    except KeyError:
        raise ValueError("PACKAGE_E_NATIVE_MEMBER_SCOPE") from None
    if rebuilt.manifest != doc or rebuilt.members != artifacts:
        raise ValueError("PACKAGE_E_MANUAL_NATIVE_RAW_MISMATCH")


def stage_candidate(store: BlobStore, candidate: CandidatePackage, registry: Document) -> str:
    """Return an immutable pin only after every member is verified and retained."""
    verify_package_e_candidate(candidate.manifest, candidate.members, registry)
    payload = encode(candidate.manifest)
    if len(payload) > 64 * 1024:
        raise ValueError("PACKAGE_E_MANIFEST_LIMIT")
    retain_members(store, candidate.manifest, candidate.members)
    return store.put((payload,)).sha256


class RetainedSourceError(ValueError):
    """Schema or accounting rejection for a retained immutable source artifact."""

    def __init__(self, error: ValueError, digest: str):
        super().__init__(str(error))
        self.digest = digest


def collect_candidate(
    store: BlobStore,
    *,
    lane: str,
    window: DateRange | None = None,
    collector_commit: str,
    registry: Document,
    document_id: int | None = None,
    open_response: OpenResponse = https_response,
    open_post_response: OpenPostResponse = https_post_response,
) -> CandidatePackage:
    """Dispatch named lanes only; no user-controlled URL or provider fallback."""
    if window is None:
        today = (
            datetime.now(ZoneInfo("Asia/Kolkata")).date()
            if lane
            in {
                "amfi_scheme_master",
                "tigzig_scheme_master",
                "amfi_aum",
                "amfi_benchmark_map",
                "trendlyne_profiles",
                "trendlyne_ter",
                "trendlyne_holdings",
                "nse_equity_master",
                "nse_equity_eod",
                "bse_equity_eod",
                "nse_corporate_actions",
                "bse_corporate_actions",
                "nse_index_price",
                "nse_index_volatility",
                "nifty50_gross_tri",
                "nifty50_net_tri",
                "nse_sgb_quotes",
                "nse_participant_oi",
                "nsdl_fpi",
                "rbi_sgb_master",
                "rates_short_tenor",
                "equity_lifecycle_events",
            }
            else datetime.now(UTC).date()
        )
        window = default_collection_window(lane, today)
    if lane == "rbi_sgb_notification":
        raise ValueError("RBI_SGB_USE_NOTIFICATION_COLLECTION_API")
    if lane in DOCUMENT_LANES:
        return _collect_document(
            store, lane, window, document_id, collector_commit, registry, open_response
        )
    if document_id is not None:
        raise ValueError("PACKAGE_E_DOCUMENT_ID_SCOPE")
    if lane == "amfi_scheme_master":
        return collect_amfi_scheme_master(
            store,
            window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane == "tigzig_scheme_master":
        return collect_tigzig_scheme_master_candidate(
            store,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane == "nse_equity_master":
        return collect_nse_equity_master_candidate(
            store,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane in {"nse_equity_eod", "bse_equity_eod"}:
        return collect_equity_eod_candidate(
            store,
            exchange="NSE" if lane == "nse_equity_eod" else "BSE",
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane in {"nse_corporate_actions", "bse_corporate_actions"}:
        return collect_corporate_actions_candidate(
            store,
            exchange="NSE" if lane == "nse_corporate_actions" else "BSE",
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane in {"nse_index_price", "nse_index_volatility"}:
        return collect_nse_index_candidate(
            store,
            requested=window,
            basis="price" if lane == "nse_index_price" else "volatility",
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane in {"nifty50_gross_tri", "nifty50_net_tri"}:
        return collect_nifty_tri_candidate(
            store,
            requested=window,
            basis="gross_tr" if lane == "nifty50_gross_tri" else "net_tr",
            collector_commit=collector_commit,
            registry=registry,
            open_post_response=open_post_response,
        )
    if lane == "rbi_sgb_master":
        return collect_rbi_sgb_master_candidate(
            store,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane == "sgb_cashflow_seed":
        return collect_sgb_cashflow_seed_candidate(
            store,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane == "rates_short_tenor":
        return collect_rates_short_tenor_candidate(
            store,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane == "equity_lifecycle_events":
        return collect_equity_lifecycle_candidate(
            store,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane == "amfi_aum":
        return collect_amfi_aum(
            store,
            window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane == "amfi_benchmark_map":
        return collect_amfi_benchmark_map(
            store,
            window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane in {"trendlyne_profiles", "trendlyne_ter", "trendlyne_holdings"}:
        transport = trendlyne_response if open_response is https_response else open_response
        return collect_trendlyne_candidate(
            store,
            lane,
            window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=transport,
        )
    if lane == "nse_sgb_quotes":
        if window.start != window.end:
            raise ValueError("NSE_SGB_SINGLE_SESSION_REQUIRED")
        now = datetime.now(UTC)
        result = collect_sgb_quote_window(
            store,
            calendar=Calendar(
                TaskKey("sgb_quotes", "nse", "local_direct"),
                "nse_sgb_udiff_calendar_v1",
                {window.start: now},
                0,
            ),
            now=now,
            retained_days=set(),
            collector_commit=collector_commit,
            registry=registry,
            window=window,
            batch=1,
            manual=True,
            open_response=open_response,
        )
        if result.candidates:
            return result.candidates[0]
        issues = result.repair.failed or result.rejected
        reason = issues[0][1] if issues else "SGB_NO_CANDIDATE"
        raise PackageEError(reason)
    if lane == "nse_participant_oi":
        return _collect_oi(store, window, collector_commit, registry, open_response)
    if lane == "rbi_reference_fx":
        return collect_reference_fx_candidate(
            store,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
            open_post_response=open_post_response,
        )
    if lane in {"usd_inr", "eur_inr", "gbp_inr", "jpy_inr"}:
        if open_response is https_response:
            return collect_yfinance_inr_candidate(
                lane=lane,
                requested=window,
                collector_commit=collector_commit,
                registry=registry,
            )
        return collect_inr_candidate(
            store,
            symbol=inr_symbol(f"{lane}_per_1"),
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane == "nse_cash_flows":
        if not 0 <= (window.end - window.start).days < FII_DII_BACKFILL_MAX_DAYS:
            raise ValueError("NSE_FII_DII_WINDOW")
        receipt = fetch_fii_dii_cash_report(store, open_response=open_response)
        return build_fii_dii_cash_candidate(
            store.verify(receipt.blob).read_bytes(),
            requested=window,
            fetched_at=receipt.fetched_at,
            created_at=datetime.now(UTC),
            collector_commit=collector_commit,
            registry=registry,
        )
    if lane == "tigzig_fpi_daily":
        if (window.end - window.start).days >= TIGZIG_FPI_BACKFILL_MAX_DAYS:
            raise PackageEError("TIGZIG_FPI_DAILY_BACKFILL_WINDOW")
        receipt = fetch_tigzig_fpi_daily(store, open_response=open_response)
        return build_tigzig_fpi_daily_candidate(
            store.verify(receipt.blob).read_bytes(),
            requested=window,
            fetched_at=receipt.fetched_at,
            created_at=datetime.now(UTC),
            collector_commit=collector_commit,
            registry=registry,
        )
    if lane == "ibja_daily":
        return fetch_ibja_daily_candidate(
            store,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane == "groww_cash_flows":
        if (window.end - window.start).days >= FII_DII_BACKFILL_MAX_DAYS:
            raise ValueError("GROWW_CASH_WINDOW")
        receipt = Downloader(
            store, frozenset({GROWW_CASH_HOST}), open_response=open_response
        ).fetch(
            GROWW_CASH_URL,
            "text/html",
            limit=GROWW_CASH_BYTES_LIMIT,
            validate=lambda path: None,
            timeout=10,
            total_timeout=20,
        )
        return build_groww_cash_candidate(
            store.verify(receipt.blob).read_bytes(),
            requested=window,
            fetched_at=receipt.fetched_at,
            created_at=datetime.now(UTC),
            collector_commit=collector_commit,
            registry=registry,
        )
    if lane in BULLION_PROXY_LANES:
        metal, basis = BULLION_PROXY_LANES[lane]
        return collect_bullion_proxy_candidate(
            store,
            metal=metal,
            basis=basis,
            requested=window,
            collector_commit=collector_commit,
            registry=registry,
            open_response=open_response,
        )
    if lane in {"fred_cpi", "investing_10y", "oecd_cpi"} | HANDBOOK_LANES:
        return _collect_macro(store, lane, window, collector_commit, registry, open_response)
    if lane == "investing_10y_page":
        return _collect_investing_page(window, collector_commit, registry, open_response)
    if lane == "mospi_cpi":
        return _collect_mospi_cpi(store, window, collector_commit, registry, open_response)
    raise ValueError("PACKAGE_E_UNKNOWN_LANE")


def _collect_investing_page(
    window: DateRange,
    commit: str,
    registry: Document,
    open_response: OpenResponse,
) -> CandidatePackage:
    """Fetch token-bearing HTML into bounded memory and retain projection only."""
    from market_data.package_e_investing_page import (
        CANONICAL_HREF,
        PAGE_BYTES_LIMIT,
        build_investing_page_candidate,
    )

    today = datetime.now(UTC).date()
    if (
        not 0 <= (window.end - window.start).days < 30
        or window.start < today - timedelta(days=30)
        or window.end >= today
    ):
        raise ValueError("INVESTING_PAGE_WINDOW")
    if open_response is https_response:
        pace_source_request()
        transport = investing_page_response
    else:
        transport = open_response
    headers = dict(INVESTING_PAGE_HEADERS)
    chunks = bytearray()
    with transport(CANONICAL_HREF, headers, 30) as response:
        if response.status != 200:
            raise FetchError("UPSTREAM_STATUS", status=response.status)
        media = response.getheader("Content-Type")
        if not media or media.split(";", 1)[0].strip().lower() != "text/html":
            raise FetchError("UNEXPECTED_CONTENT_TYPE")
        declared_size = response.getheader("Content-Length")
        if declared_size is not None:
            try:
                if int(declared_size) > PAGE_BYTES_LIMIT:
                    raise FetchError("ARTIFACT_TOO_LARGE")
            except ValueError:
                raise FetchError("INVALID_CONTENT_LENGTH") from None
        while True:
            chunk = response.read1(min(64 * 1024, PAGE_BYTES_LIMIT + 1 - len(chunks)))
            if not chunk:
                break
            if not isinstance(chunk, bytes):
                raise FetchError("INVALID_RESPONSE_BODY")
            chunks.extend(chunk)
            if len(chunks) > PAGE_BYTES_LIMIT:
                raise FetchError("ARTIFACT_TOO_LARGE")
    raw_page = bytes(chunks)
    return build_investing_page_candidate(
        raw_page,
        requested=window,
        fetched_at=datetime.now(UTC),
        created_at=datetime.now(UTC),
        collector_commit=commit,
        registry=registry,
    )


def _collect_mospi_cpi(
    store: BlobStore,
    month_window: DateRange,
    commit: str,
    registry: Document,
    open_response: OpenResponse,
) -> CandidatePackage:
    from urllib.parse import urlencode

    from market_data.package_e_macro import read_mospi_cpi_sample

    if (
        month_window.start.day != 1
        or (month_window.start.year, month_window.start.month)
        != (month_window.end.year, month_window.end.month)
        or month_window.end.day != monthrange(month_window.end.year, month_window.end.month)[1]
        or month_window.start > datetime.now(UTC).date().replace(day=1)
    ):
        raise ValueError("MOSPI_CPI_WINDOW")
    host = "api.mospi.gov.in"
    params = urlencode(
        dict(
            base_year="2024",
            limit="10",
            month_code=str(month_window.start.month),
            sector_code="3",
            series="Current",
            state_code="1",
            year=str(month_window.start.year),
        )
    )
    url = f"https://{host}/api/cpi/getCPIData?{params}"

    def validate(path: Path) -> None:
        read_mospi_cpi_sample(path.read_bytes(), month=month_window.start)

    receipt = Downloader(store, frozenset({host}), open_response=open_response).fetch(
        url,
        "application/json",
        limit=64 * 1024,
        validate=validate,
        timeout=10,
        total_timeout=20,
        package_e_query="mospi_cpi",
    )
    raw = store.verify(receipt.blob).read_bytes()
    return build_mospi_cpi_sample_candidate(
        raw,
        month=month_window.start,
        fetched_at=receipt.fetched_at,
        created_at=datetime.now(UTC),
        collector_commit=commit,
        registry=registry,
    )


def collect_rbi_sgb_notifications(
    store: BlobStore,
    *,
    requested: DateRange | None = None,
    collector_commit: str,
    registry: Document,
    open_response: OpenResponse = https_response,
) -> tuple[CandidatePackage, ...]:
    """Discover and collect RBI SGB notifications published in a bounded window.

    The date range refers to RBI index publication dates, not tranche issue
    dates. Re-running the same range after an import failure deterministically
    returns the same source observations while the index retains those entries.
    """
    requested = rolling_recovery_window() if requested is None else requested
    if (
        type(requested) is not DateRange
        or requested.start > requested.end
        or (requested.end - requested.start).days >= 30
    ):
        raise ValueError("RBI_SGB_NOTIFICATION_WINDOW")
    host = "www.rbi.org.in"
    downloader = Downloader(store, frozenset({host}), open_response=open_response)
    index_receipt = downloader.fetch(
        f"https://{host}/scripts/bs_swarnabharat.aspx",
        "text/html",
        limit=RBI_SGB_INDEX_BYTES_LIMIT,
        validate=lambda _path: None,
        timeout=10,
        total_timeout=15,
    )
    index_raw = store.verify(index_receipt.blob).read_bytes()
    entries = parse_rbi_sgb_index(index_raw)
    sgb_notifications = tuple(
        entry
        for entry in entries
        if entry.kind == "notification"
        and entry.document_id is not None
        and "sovereign gold bond" in entry.title.casefold()
    )
    if any(entry.published is None for entry in sgb_notifications):
        raise ValueError("RBI_SGB_NOTIFICATION_INDEX_DATE_UNKNOWN")
    selected = tuple(
        entry
        for entry in sgb_notifications
        if entry.published is not None and requested.start <= entry.published <= requested.end
    )
    candidates: list[CandidatePackage] = []
    for entry in selected:
        # Construct the target from a validated numeric identifier. Do not
        # follow an arbitrary href from the retained HTML.
        document_id = entry.document_id
        if document_id is None or not document_id.isdecimal() or len(document_id) > 8:
            raise ValueError("RBI_SGB_NOTIFICATION_DOCUMENT_ID")
        detail_receipt = downloader.fetch(
            f"https://{host}/Scripts/NotificationUser.aspx?Id={document_id}",
            "text/html",
            limit=RBI_SGB_NOTIFICATION_BYTES_LIMIT,
            validate=lambda _path: None,
            timeout=10,
            total_timeout=15,
            package_e_query="rbi_sgb_notification",
        )
        raw = store.verify(detail_receipt.blob).read_bytes()
        try:
            candidates.append(
                build_rbi_sgb_notification_candidate(
                    raw,
                    document_id=document_id,
                    raw_member=f"raw/rbi_sgb_notification_{document_id}.html",
                    index_raw=index_raw,
                    fetched_at=detail_receipt.fetched_at,
                    created_at=datetime.now(UTC),
                    collector_commit=collector_commit,
                    registry=registry,
                )
            )
        except ValueError as error:
            raise RetainedSourceError(error, detail_receipt.blob.sha256) from None
    return tuple(candidates)


def collect_rbi_policy_notices(
    store: BlobStore,
    *,
    requested: DateRange,
    collector_commit: str,
    registry: Document,
    open_response: OpenResponse = https_response,
    open_post_response: OpenPostResponse = https_post_response,
) -> tuple[tuple[CandidatePackage, ...], tuple[date, ...]]:
    """Discover dated RBI notices and return successful packages independently."""
    receipts = collect_policy_index(
        store, requested, open_response=open_response, open_post_response=open_post_response
    )
    notices: dict[date, int] = {}
    for receipt in receipts:
        for day, document_id in discover_policy_notices(
            store.verify(receipt.blob).read_bytes(), requested
        ).items():
            if notices.setdefault(day, document_id) != document_id:
                raise ValueError("RBI_POLICY_INDEX_AMBIGUOUS")
    if len(notices) > 5:
        raise ValueError("RBI_POLICY_INDEX_LIMIT")
    candidates = []
    missing = []
    for day, document_id in sorted(notices.items()):
        try:
            candidates.append(
                _collect_document(
                    store,
                    "rbi_policy_notice",
                    DateRange(day, day),
                    document_id,
                    collector_commit,
                    registry,
                    open_response,
                    archive_policy_identity=True,
                )
            )
        except (FetchError, ValueError) as error:
            missing.append(day)
            if isinstance(error, FetchError) and (
                error.status in {401, 403, 429} or error.retry_after is not None
            ):
                missing.extend(later for later in sorted(notices) if later > day)
                break
    return tuple(candidates), tuple(missing)


def collect_rbi_sgb_events(
    store: BlobStore,
    *,
    requested: DateRange,
    collector_commit: str,
    registry: Document,
    open_response: OpenResponse = https_response,
) -> tuple[tuple[CandidatePackage, ...], tuple[date, ...]]:
    """Discover RBI SGB redemption press releases in a bounded index window.

    Index publication dates select candidate links only; each candidate's
    observation date is parsed from its own retained press release rather than
    synthesized from the index. A matched release that cannot be fetched or
    validated is returned in the explicit missing-date list, never dropped.
    """
    if (
        type(requested) is not DateRange
        or requested.start > requested.end
        or (requested.end - requested.start).days >= 30
    ):
        raise ValueError("RBI_SGB_EVENT_WINDOW")
    host = "www.rbi.org.in"
    downloader = Downloader(store, frozenset({host}), open_response=open_response)
    index_receipt = downloader.fetch(
        f"https://{host}/scripts/bs_swarnabharat.aspx",
        "text/html",
        limit=RBI_SGB_INDEX_BYTES_LIMIT,
        validate=lambda _path: None,
        timeout=10,
        total_timeout=15,
    )
    entries = parse_rbi_sgb_index(store.verify(index_receipt.blob).read_bytes())
    redemption = tuple(
        entry
        for entry in entries
        if entry.kind == "press_release"
        and entry.document_id is not None
        and "sovereign gold bond" in entry.title.casefold()
        and "redemption" in entry.title.casefold()
    )
    if any(entry.published is None for entry in redemption):
        raise ValueError("RBI_SGB_EVENT_INDEX_DATE_UNKNOWN")
    selected = tuple(
        entry
        for entry in redemption
        if entry.published is not None and requested.start <= entry.published <= requested.end
    )
    document_ids = [entry.document_id for entry in selected]
    if len(document_ids) != len(set(document_ids)):
        raise ValueError("RBI_SGB_EVENT_INDEX_AMBIGUOUS")
    candidates: list[CandidatePackage] = []
    missing: list[date] = []
    for entry in selected:
        document_id = entry.document_id
        if (
            document_id is None
            or not document_id.isdecimal()
            or not 1 <= int(document_id) <= 99_999_999
        ):
            raise ValueError("RBI_SGB_EVENT_DOCUMENT_ID")
        try:
            receipt = downloader.fetch(
                f"https://{host}/Scripts/BS_PressReleaseDisplay.aspx?prid={int(document_id)}",
                "text/html",
                limit=RBI_SGB_PR_BYTES_LIMIT,
                validate=lambda _path: None,
                timeout=10,
                total_timeout=15,
                package_e_query="rbi_notice",
            )
            candidates.append(
                build_rbi_sgb_event_candidate(
                    store.verify(receipt.blob).read_bytes(),
                    raw_member="raw/rbi_sgb_event.html",
                    evidence_media="text/html",
                    fetched_at=receipt.fetched_at,
                    created_at=datetime.now(UTC),
                    collector_commit=collector_commit,
                    registry=registry,
                )
            )
        except (FetchError, ValueError) as error:
            if entry.published is not None:
                missing.append(entry.published)
            if isinstance(error, FetchError) and (
                error.status in {401, 403, 429} or error.retry_after is not None
            ):
                missing.extend(
                    later.published
                    for later in selected
                    if entry.published is not None
                    and later.published is not None
                    and later.published > entry.published
                )
                break
    return tuple(candidates), tuple(sorted(set(missing)))


def collect_icici_sgb_terms(
    store: BlobStore,
    *,
    isin: str,
    collector_commit: str,
    registry: Document,
    open_response: OpenResponse = https_response,
) -> CandidatePackage:
    """Refresh one explicit ISIN from the broker's public HTML listing."""
    downloader = Downloader(store, frozenset({ICICI_SGB_HOST}), open_response=open_response)
    listing = downloader.fetch(
        ICICI_SGB_LISTING,
        "text/html",
        limit=1024 * 1024,
        validate=lambda path: None,
        timeout=10,
        total_timeout=20,
    )
    url = icici_sgb_listing_url(store.verify(listing.blob).read_bytes(), isin)

    def validate(path: Path) -> None:
        canonical = icici_sgb_issue_url(path.read_bytes())
        if canonical.rsplit("/", 1)[-1] != isin.lower():
            raise ValueError("ICICI_SGB_CANONICAL_URL")

    receipt = downloader.fetch(
        url,
        "text/html",
        limit=RBI_SGB_NOTIFICATION_BYTES_LIMIT,
        validate=validate,
        timeout=10,
        total_timeout=20,
    )
    return build_icici_sgb_candidate(
        store.verify(receipt.blob).read_bytes(),
        created_at=datetime.now(UTC),
        fetched_at=receipt.fetched_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def collect_tigzig_fpi_daily_updates(
    store: BlobStore,
    *,
    requested: DateRange | None = None,
    parent: Document,
    prior_rows: Sequence[Document],
    collector_commit: str,
    registry: Document,
    open_response: OpenResponse = https_response,
) -> tuple[CandidatePackage, ...]:
    """Fetch the full snapshot and build only parent-linked changes in a <=30-day window."""
    requested = rolling_recovery_window() if requested is None else requested
    if (
        type(requested) is not DateRange
        or requested.start > requested.end
        or (requested.end - requested.start).days >= TIGZIG_FPI_BACKFILL_MAX_DAYS
    ):
        raise PackageEError("TIGZIG_FPI_DAILY_BACKFILL_WINDOW")
    receipt = fetch_tigzig_fpi_daily(store, open_response=open_response)
    return build_tigzig_fpi_daily_updates(
        store.verify(receipt.blob).read_bytes(),
        requested=requested,
        parent=parent,
        prior_rows=prior_rows,
        fetched_at=receipt.fetched_at,
        created_at=datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
    )


def _collect_oi(
    store: BlobStore,
    window: DateRange,
    commit: str,
    registry: Document,
    open_response: OpenResponse,
) -> CandidatePackage:
    if (
        window.start != window.end
        or window.end >= datetime.now(ZoneInfo("Asia/Kolkata")).date()
    ):
        raise ValueError("NSE_OI_WINDOW")
    # Preserve the original CSV even if its accounting prevents staging.
    receipt = fetch_participant_oi(
        store, window.start, open_response=open_response, validate_report=False
    )
    try:
        return build_retained_candidate(
            store.verify(receipt.blob).read_bytes(),
            lane="nse_participant_oi",
            window=window,
            fetched_at=receipt.fetched_at,
            collector_commit=commit,
            registry=registry,
        )
    except ValueError as error:
        raise RetainedSourceError(error, receipt.blob.sha256) from None


def build_retained_candidate(
    raw: bytes,
    *,
    lane: str,
    collector_commit: str,
    registry: Document,
    window: DateRange | None = None,
    fetched_at: datetime | None = None,
    document_id: str | None = None,
    sgb_series: frozenset[str] = frozenset(),
    sgb_symbol_prefixes: frozenset[str] = frozenset(),
    fx_evidence: bytes | None = None,
) -> CandidatePackage:
    """Project a reviewed-format local file without a provider or database request."""
    common: _BuildMeta = dict(
        created_at=datetime.now(UTC), collector_commit=collector_commit, registry=registry
    )
    if fx_evidence is not None and lane not in BULLION_PROXY_LANES:
        raise ValueError("PACKAGE_E_FX_EVIDENCE_SCOPE")
    if lane in {"nse_sgb_quotes", "bse_sgb_quotes"}:
        return _build_sgb_quotes(
            raw, lane, window, fetched_at, sgb_series, sgb_symbol_prefixes, common
        )
    if sgb_series or sgb_symbol_prefixes:
        raise ValueError("PACKAGE_E_SGB_QUOTE_SCOPE")
    if lane in SEED_BUILDERS:
        if (window, fetched_at) != (None, None):
            raise ValueError("PACKAGE_E_SEED_SCOPE")
        return SEED_BUILDERS[lane](raw, **common)
    if lane == "icici_sgb_terms":
        if window is not None or document_id is not None:
            raise ValueError("ICICI_SGB_SCOPE")
        return build_icici_sgb_candidate(raw, fetched_at=fetched_at, **common)
    if lane in DOCUMENT_LANES:
        return _build_document(raw, lane, window, fetched_at, common, document_id)
    if window is None:
        raise ValueError("PACKAGE_E_WINDOW_REQUIRED")
    return _build_window(raw, lane, window, fetched_at, fx_evidence, common)


def _build_document(
    raw: bytes,
    lane: str,
    window: DateRange | None,
    fetched_at: datetime | None,
    common: _BuildMeta,
    document_id: str | None = None,
    *,
    archive_policy_identity: bool = False,
) -> CandidatePackage:
    if lane == "rbi_policy_notice":
        candidate = build_rbi_policy_notice_candidate(
            raw, fetched_at=fetched_at, archive_identity=archive_policy_identity, **common
        )
    elif lane == "rbi_sgb_notification":
        if document_id is None or window is not None:
            raise ValueError("RBI_SGB_NOTIFICATION_DOCUMENT_SCOPE")
        candidate = build_rbi_sgb_notification_candidate(
            raw,
            document_id=document_id,
            raw_member=f"raw/rbi_sgb_notification_{document_id}.html",
            fetched_at=fetched_at,
            **common,
        )
    else:
        builder = (
            build_rbi_sgb_event_candidate if lane == "rbi_sgb_event" else build_nsdl_fpi_candidate
        )
        candidate = builder(
            raw,
            raw_member=f"raw/{lane}.html",
            evidence_media="text/html",
            fetched_at=fetched_at,
            **common,
        )
    if window is not None:
        expected = candidate.manifest["partitions"][0]["expected_range"]
        actual_start = date.fromisoformat(expected["start"])
        actual_end = date.fromisoformat(expected["end"])
        if lane == "nsdl_fpi":
            partial_month_end = (
                actual_end
                == date(
                    window.end.year,
                    window.end.month,
                    monthrange(window.end.year, window.end.month)[1],
                )
                and actual_end > window.end
            )
            if (
                actual_start != window.start
                or (actual_end > window.end and not partial_month_end)
                or window.start.year != window.end.year
            ):
                raise ValueError("PACKAGE_E_DOCUMENT_WINDOW")
        elif expected != window.fields():
            raise ValueError("PACKAGE_E_DOCUMENT_WINDOW")
    return candidate


def _build_window(
    raw: bytes,
    lane: str,
    window: DateRange,
    fetched_at: datetime | None,
    fx_evidence: bytes | None,
    common: _BuildMeta,
) -> CandidatePackage:
    if lane in BULLION_PROXY_LANES:
        if fx_evidence is None:
            raise ValueError("PACKAGE_E_FX_EVIDENCE_REQUIRED")
        metal, basis = BULLION_PROXY_LANES[lane]
        return build_bullion_proxy_candidate(
            raw,
            fx_evidence,
            metal=metal,
            basis=basis,
            requested=window,
            fetched_at=fetched_at,
            **common,
        )
    if lane == "ibja_daily":
        return build_ibja_daily_candidate(raw, requested=window, fetched_at=fetched_at, **common)
    if lane == "groww_cash_flows":
        if fetched_at is None:
            raise ValueError("PACKAGE_E_FETCH_TIME_REQUIRED")
        return build_groww_cash_candidate(raw, requested=window, fetched_at=fetched_at, **common)
    if lane in {"nse_participant_oi", "nse_cash_flows"}:
        if fetched_at is None:
            raise ValueError("PACKAGE_E_FETCH_TIME_REQUIRED")
        if lane == "nse_participant_oi":
            if window.start != window.end:
                raise ValueError("NSE_OI_WINDOW")
            return build_nse_participant_oi_package(
                raw,
                day=window.start,
                fetched_at=fetched_at,
                **common,
            )
        return build_fii_dii_cash_candidate(raw, requested=window, fetched_at=fetched_at, **common)
    if lane in {"usd_inr", "eur_inr", "gbp_inr", "jpy_inr"}:
        return build_inr_candidate(
            raw,
            symbol=inr_symbol(f"{lane}_per_1"),
            requested=window,
            fetched_at=fetched_at,
            **common,
        )
    if lane == "investing_10y":
        return build_in10y_candidate(raw, requested=window, fetched_at=fetched_at, **common)
    if lane in HANDBOOK_LANES:
        return build_handbook_candidate(
            raw,
            basis=lane.removeprefix("rbi_handbook_"),
            requested=window,
            fetched_at=fetched_at,
            **common,
        )
    if lane == "rbi_reference_fx":
        return build_reference_fx_candidate(raw, requested=window, fetched_at=fetched_at, **common)
    if lane == "oecd_cpi":
        return build_oecd_cpi_candidate(raw, requested=window, fetched_at=fetched_at, **common)
    if lane == "fred_cpi":
        return build_fred_cpi_candidate(
            raw,
            series_id=FRED_CPI_ID,
            identity=FRED_CPI_IDENTITY,
            requested=window,
            fetched_at=fetched_at,
            **common,
        )
    if lane in {"mospi_cpi", "mospi_cpi_sample"}:
        if (
            window.start.day != 1
            or window.end.day != monthrange(window.end.year, window.end.month)[1]
        ):
            raise ValueError("CPI_WINDOW")
        if (window.start.year, window.start.month) != (window.end.year, window.end.month):
            raise ValueError("CPI_WINDOW")
        return build_mospi_cpi_sample_candidate(
            raw, month=window.start, fetched_at=fetched_at, **common
        )
    raise ValueError("PACKAGE_E_UNKNOWN_RETAINED_LANE")


def _build_sgb_quotes(
    raw: bytes,
    lane: str,
    window: DateRange | None,
    fetched_at: datetime | None,
    sgb_series: frozenset[str],
    sgb_symbol_prefixes: frozenset[str],
    common: _BuildMeta,
) -> CandidatePackage:
    if window is None or window.start != window.end:
        raise ValueError("PACKAGE_E_SGB_QUOTE_SCOPE")
    exchange = lane.split("_", 1)[0].upper()
    source_archive = raw if exchange == "NSE" and raw.startswith(b"PK\x03\x04") else None
    return build_sgb_quotes_candidate(
        nse_udiff_csv_member(source_archive) if source_archive is not None else raw,
        exchange=exchange,
        sgb_series=sgb_series or frozenset({"GB" if exchange == "NSE" else "G"}),
        requested=window,
        fetched_at=fetched_at,
        sgb_symbol_prefixes=sgb_symbol_prefixes
        or (frozenset({"SGB"}) if exchange == "BSE" else None),
        source_archive=source_archive,
        legacy=exchange == "NSE" and window.start < NSE_SGB_UDIFF_START,
        **common,
    )


def _collect_document(
    store: BlobStore,
    lane: str,
    window: DateRange,
    document_id: int | None,
    commit: str,
    registry: Document,
    open_response: OpenResponse,
    *,
    archive_policy_identity: bool = False,
) -> CandidatePackage:
    if lane == "nsdl_fpi":
        year = datetime.now(ZoneInfo("Asia/Kolkata")).year
        if document_id is not None or not date(year, 1, 1) <= window.start <= window.end <= date(
            year, 12, 31
        ):
            raise ValueError("PACKAGE_E_DOCUMENT_SCOPE")
        host, path, transfer = "fpi.nsdl.co.in", "/Reports/Yearwise.aspx?RptType=6", lane
    else:
        if document_id is None or not 1 <= document_id <= 99_999_999 or window.start != window.end:
            raise ValueError("PACKAGE_E_DOCUMENT_SCOPE")
        host, transfer = "www.rbi.org.in", "rbi_notice"
        path = f"/Scripts/BS_PressReleaseDisplay.aspx?prid={document_id}"
    receipt = Downloader(store, frozenset({host}), open_response=open_response).fetch(
        f"https://{host}{path}",
        "text/html",
        limit=256 * 1024,
        validate=lambda path: None,
        timeout=10,
        total_timeout=15,
        package_e_query=transfer,
    )
    try:
        return _build_document(
            store.verify(receipt.blob).read_bytes(),
            lane,
            window,
            receipt.fetched_at,
            dict(created_at=datetime.now(UTC), collector_commit=commit, registry=registry),
            archive_policy_identity=archive_policy_identity,
        )
    except ValueError as error:
        raise RetainedSourceError(error, receipt.blob.sha256) from None


def _collect_macro(
    store: BlobStore,
    lane: str,
    window: DateRange,
    commit: str,
    registry: Document,
    open_response: OpenResponse,
) -> CandidatePackage:
    transfer = lane
    if lane == "fred_cpi":
        months = (window.end.year - window.start.year) * 12 + window.end.month - window.start.month
        latest_complete_month = (
            datetime.now(ZoneInfo("Asia/Kolkata")).date().replace(day=1) - timedelta(days=1)
        )
        if (
            months < 0
            or months >= FRED_CPI_MAX_MONTHS
            or window.start < FRED_CPI_HISTORY_START
            or window.end > latest_complete_month
            or window.start.day != 1
            or window.end.day != monthrange(window.end.year, window.end.month)[1]
        ):
            raise ValueError("CPI_WINDOW")
        host = "fred.stlouisfed.org"
        url = f"https://{host}/graph/fredgraph.csv?id={FRED_CPI_ID}&cosd={window.start}&coed={window.end}"
        media, size = "text/csv", 64 * 1024
        if open_response is https_response:
            pace_source_request()
            open_response = fred_cpi_response
    elif lane == "oecd_cpi":
        validate_oecd_window(window)
        host = "sdmx.oecd.org"
        url = (
            f"https://{host}{OECD_PATH}"
            f"?startPeriod={window.start:%Y-%m}&endPeriod={window.end:%Y-%m}"
        )
        media, size = "text/csv", 64 * 1024
    elif lane in HANDBOOK_LANES:
        host = "www.rbi.org.in"
        url = f"https://{host}/scripts/PublicationsView.aspx?id=23865"
        media, size = "text/html", 512 * 1024
        transfer = "rbi_handbook"
    else:
        if not 0 <= (window.end - window.start).days < 366:
            raise ValueError("PACKAGE_E_MACRO_WINDOW")
        host = "api.investing.com"
        url = (
            f"https://{host}/api/financialdata/historical/24014"
            f"?start-date={window.start}&end-date={window.end}&time-frame=Daily&add-missing-rows=false"
        )
        media, size = "application/json", 512 * 1024
        if open_response is https_response:
            open_response = investing_history_response
    receipt = Downloader(store, frozenset({host}), open_response=open_response).fetch(
        url,
        media,
        limit=size,
        validate=lambda path: None,
        timeout=10,
        total_timeout=15,
        package_e_query=transfer,
    )
    raw = store.verify(receipt.blob).read_bytes()
    try:
        return build_retained_candidate(
            raw,
            lane=lane,
            window=window,
            collector_commit=commit,
            registry=registry,
            fetched_at=receipt.fetched_at,
        )
    except RbiHandbookNoChanges:
        raise
    except ValueError as error:
        raise RetainedSourceError(error, receipt.blob.sha256) from None
