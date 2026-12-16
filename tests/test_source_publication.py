from __future__ import annotations

import csv
import gzip
import io
import json
import subprocess
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import pytest
from market_data.amfi_benchmark_package import (
    AMFI_BENCHMARK_PAGE_TABS,
    AMFI_BENCHMARK_PROVENANCE_MEMBER,
    AMFI_SCHEME_DATA_MEMBER,
    _BENCHMARK_TAB_QUERIES,
    benchmark_page_projection,
    build_amfi_benchmark_map_candidate,
    verify_amfi_benchmark_map_candidate,
)
from market_data.amfi_metadata_package import (
    build_amfi_aum_candidate,
    build_amfi_scheme_master_candidate,
    verify_amfi_aum_candidate,
    verify_amfi_scheme_master_candidate,
)
from market_data.amfi_nav_package import build_amfi_nav_baseline
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, load_registry
from market_data.corporate_actions_package import (
    BSE_CORPORATE_ACTIONS_RAW_MEMBER,
    BSE_CORPORATE_ACTIONS_REQUEST_MEMBER,
    BSE_CORPORATE_ACTIONS_SOURCE_REF,
    NSE_CORPORATE_ACTIONS_RAW_MEMBER,
    NSE_CORPORATE_ACTIONS_SOURCE_REF,
    verify_corporate_actions_candidate,
)
from market_data.index_price_package import (
    NSE_INDEX_PRICE_SOURCE_REF,
    parse_nse_index_report,
    verify_nse_index_candidate,
)
from market_data.index_tri_package import (
    NIFTY_TRI_SOURCE_REF,
    parse_nifty_tri_form,
    verify_nifty_tri_candidate,
)
from market_data.equity_lifecycle_package import (
    build_equity_lifecycle_candidate,
    default_equity_lifecycle_window,
    verify_equity_lifecycle_candidate,
)
from market_data.nse_equity_master_package import (
    NSE_EQUITY_MASTER_URL,
    collect_nse_equity_master_candidate,
    verify_nse_equity_master_candidate,
)
from market_data.rates_short_tenor_package import (
    RATES_SHORT_METADATA_MEMBER,
    build_rates_short_tenor_candidate,
    default_rates_short_window,
    verify_rates_short_tenor_candidate,
)
from market_data.mf_scheme_identity_package import (
    TIGZIG_SCHEME_MASTER_METADATA_MEMBER,
    TIGZIG_SCHEME_MASTER_RAW_MEMBER,
    TIGZIG_SCHEME_MASTER_URL,
    build_tigzig_scheme_master_candidate,
    default_tigzig_scheme_master_window,
    verify_tigzig_scheme_master_candidate,
)
from market_data.package_e import (
    NORMALIZED_MEMBER,
    NSE_OI_HEADER,
    PackageEError,
    build_nse_participant_oi_package,
    rows_from_jsonl,
    verify_nse_participant_oi_package,
)
from market_data.package_e_institutional import FII_DII_URL, build_groww_cash_candidate
from market_data.package_e_bullion import read_ibja_daily_text
from market_data.package_e_sgb import parse_rbi_sgb_notification
from market_data.package_e_run import build_retained_candidate, collect_candidate
from market_data.packages import encode
from market_data.sgb_cashflow_package import (
    SGB_CASHFLOW_SEED_COMMIT,
    SGB_CASHFLOW_SEED_END,
    SGB_CASHFLOW_SEED_PIN_MEMBER,
    SGB_CASHFLOW_SEED_RAW_MEMBER,
    SGB_CASHFLOW_SEED_SOURCE_REF,
    SGB_CASHFLOW_SEED_START,
    _git_blob_sha1,
    verify_sgb_cashflow_seed_candidate,
)
from market_data.sgb_master_package import (
    RBI_SGB_MASTER_BASELINE_START,
    verify_rbi_sgb_master_candidate,
)
from market_data.sgb_master_package import (
    RBI_SGB_MASTER_SOURCE_REF as RBI_SGB_MASTER_PROJECTION_SOURCE_REF,
)
from market_data.source_publication import (
    PUBLIC_HTML_EVIDENCE_LANES,
    SOURCE_GRANTS,
    SOURCE_LANES,
    SourcePublicationError,
    collect_source,
    collector_commit,
    default_source_window,
    public_candidate,
    publish_snapshot,
    validate_data_checkout,
)
from market_data.transport import (
    CHROME_BROWSER_USER_AGENT,
    FRED_CPI_HEADERS,
    INVESTING_PAGE_HEADERS,
    TRENDLYNE_TAB_QUERY_TEMPLATES,
    Downloader,
    FetchError,
    _trusted_host,
    fred_cpi_response,
    investing_page_response,
    trendlyne_response,
)
from market_data.trendlyne_metadata_package import (
    TRENDLYNE_PROJECTION_MEMBER,
    _parse_index,
    build_trendlyne_candidate,
    trendlyne_page_projection,
    verify_trendlyne_holdings_candidate,
    verify_trendlyne_profile_candidate,
    verify_trendlyne_ter_candidate,
)
from zoneinfo import ZoneInfo

REGISTRY = load_registry()
RAW_AMFI = (
    b"Open-ended schemes (sample)\n"
    b"Test Mutual Fund\n"
    b"Scheme Code;ISINDivPayout/ISINGrowth;ISINDivReinvestment;"
    b"SchemeName;Net Asset Value;Date\n"
    b"1001;;;Synthetic Scheme;10.5;03-Dec-2026\n"
)
OBSERVATION_DAY = date(2026, 12, 3)
BENCHMARK_DAY = date(2026, 12, 4)
RAW_SCHEME_DATA = (
    b"AMC,Code,Scheme Name,Scheme Type,Scheme Category,Scheme NAV Name\n"
    b"Example AMC,1001,Large Fund,Open Ended,Equity Scheme - Large Cap Fund,"
    b'"Large Fund - Direct Growth"\n'
    b"Example AMC,1002,Debt Fund,Open Ended,Debt Scheme - Banking & PSU Fund,"
    b'"Debt Fund - Direct Growth"\n'
    b"Example AMC,1003,Other Fund,Open Ended,Equity Scheme - Unmapped Fund,"
    b'"Other Fund - Direct Growth"\n'
)
BENCHMARK_HTML = b"""<!doctype html>
<table>
<thead><tr><th>Category</th><th>Sub-Category</th><th>Benchmark Index</th></tr></thead>
<tbody>
<tr><td>Equity Schemes</td><td>Large Cap Fund</td><td>Nifty 100</td></tr>
<tr><td>Equity Schemes</td><td>Large Cap Fund</td><td>BSE 100</td></tr>
<tr><td>Debt Schemes</td><td>Banking &amp; PSU Fund</td>
<td>CRISIL Composite Bond Fund Index</td></tr>
</tbody></table>"""
TRENDLYNE_AMC_URL = "https://trendlyne.com/mutual-fund/amc/101/360-one-asset-management-limited/"
TRENDLYNE_SCHEME_URL = "https://trendlyne.com/mutual-fund/nav/1234/sample-scheme/"
TRENDLYNE_FETCHED_AT = datetime(2026, 12, 4, 6, tzinfo=UTC)
NSE_EQUITY_MASTER_CSV = (
    b"SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,"
    b"ISIN NUMBER,FACE VALUE\n"
    b"M&M,MAHINDRA AND MAHINDRA LTD,EQ,01-Jan-2001,5,1,,5\n"
    b"TESTCO,TEST COMPANY LIMITED,BE,02-Feb-2002,10,1,,10\n"
)


def trendlyne_page_html() -> bytes:
    mfobj = {
        "pk": 1234,
        "scheme_code": "1001",
        "netexpenseratio": "0.75",
        "plan": "Direct",
        "option": None,
        "internal_debug": "not-public",
    }
    opinfo = [
        {
            "items": [
                ["Exit Loads", "1% if redeemed within one year"],
                ["Min. Initial Purchase", "₹5,000"],
                ["Internal debug", "not-public"],
            ]
        }
    ]
    holdings = [
        [
            "Equity",
            {
                "tableHeaders": [
                    {"name": "Value as of 30 Nov, 2026"},
                    {"name": "% of Net Assets"},
                    {"name": "Security Name"},
                ],
                "tableData": [
                    ["1,234.50", "2.5", {"name": "Example Company", "security_pk": 9981}]
                ],
            },
        ]
    ]
    return (
        "<!doctype html><html><body><div "
        f"data-mfobj='{json.dumps(mfobj)}' "
        f"data-opinfo='{json.dumps(opinfo)}' "
        f"data-holdings='{json.dumps(holdings)}' "
        'data-holdingdate="30 Nov, 2026"></div></body></html>'
    ).encode()


def trendlyne_projections() -> list[dict[str, object]]:
    tab = "Equity"
    discovery_url = "https://trendlyne.com/mutual-fund/getMFdata/?" + TRENDLYNE_TAB_QUERY_TEMPLATES[
        tab
    ].format(amc_id=101)
    seed = {
        "scheme_code": "1001",
        "isin": None,
        "scheme_pk": 1234,
        "source_url": TRENDLYNE_SCHEME_URL,
    }
    discovery = {
        "schema_version": 1,
        "kind": "discovery",
        "source_url": discovery_url,
        "origin_sha256": "b" * 64,
        "fetched_at": TRENDLYNE_FETCHED_AT.isoformat().replace("+00:00", "Z"),
        "amc_id": 101,
        "tab": tab,
        "schemes": [seed],
        "rejected_rows": 0,
    }
    page = trendlyne_page_projection(
        trendlyne_page_html(),
        source_url=TRENDLYNE_SCHEME_URL,
        seed=seed,
        discovery=discovery,
        fetched_at=TRENDLYNE_FETCHED_AT,
    )
    amc_index = {
        "schema_version": 1,
        "kind": "amc_index",
        "source_url": TRENDLYNE_AMC_URL,
        "origin_sha256": "a" * 64,
        "fetched_at": TRENDLYNE_FETCHED_AT.isoformat().replace("+00:00", "Z"),
        "amcs": [
            {
                "amc_id": 101,
                "source_url": TRENDLYNE_AMC_URL,
                "label": "360 One Asset Management",
            }
        ],
    }
    return [amc_index, discovery, page]


def build_test_trendlyne_candidate(
    lane: str,
    requested: DateRange,
    projections: list[dict[str, object]] | None = None,
) -> CandidatePackage:
    return build_trendlyne_candidate(
        lane,
        projections or trendlyne_projections(),
        requested,
        fetched_at=TRENDLYNE_FETCHED_AT,
        created_at=TRENDLYNE_FETCHED_AT,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )


def candidate(*, timestamp_day: int = 4) -> CandidatePackage:
    timestamp = datetime(2026, 12, timestamp_day, tzinfo=UTC)
    return build_amfi_nav_baseline(
        RAW_AMFI,
        DateRange(OBSERVATION_DAY, OBSERVATION_DAY),
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )


def benchmark_projections() -> dict[str, bytes]:
    return {
        tab: benchmark_page_projection(BENCHMARK_HTML, tab=tab) for tab in AMFI_BENCHMARK_PAGE_TABS
    }


def benchmark_candidate(*, fetched_at: datetime | None = None) -> CandidatePackage:
    fetched_at = fetched_at or datetime(2026, 12, 4, 4, tzinfo=UTC)
    return build_amfi_benchmark_map_candidate(
        RAW_SCHEME_DATA,
        benchmark_projections(),
        DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
        fetched_at=fetched_at,
        created_at=fetched_at,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )


def git(path: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(path), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def init_data_checkout(tmp_path: Path) -> Path:
    remote = tmp_path / "origin.git"
    seed = tmp_path / "seed"
    checkout = tmp_path / "data"
    subprocess.run(
        ["git", "init", "--bare", "--initial-branch=data", str(remote)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "init", "--initial-branch=data", str(seed)],
        check=True,
        capture_output=True,
    )
    git(seed, "config", "user.name", "test")
    git(seed, "config", "user.email", "test@example.invalid")
    (seed / "README.txt").write_text("data branch\n", encoding="utf-8")
    git(seed, "add", "README.txt")
    git(seed, "commit", "-m", "Initialize data branch")
    git(seed, "remote", "add", "origin", str(remote))
    git(seed, "push", "-u", "origin", "data")
    subprocess.run(
        ["git", "clone", "--branch", "data", str(remote), str(checkout)],
        check=True,
        capture_output=True,
    )
    git(checkout, "config", "user.name", "test")
    git(checkout, "config", "user.email", "test@example.invalid")
    return checkout


def test_source_lane_allowlist_and_grants_are_fixed() -> None:
    assert len(SOURCE_LANES) == 46
    assert len(SOURCE_GRANTS) == 30
    assert SOURCE_LANES["amfi_scheme_master"].task.acquisition_route == "github"
    assert SOURCE_LANES["tigzig_scheme_master"].task.fields() == {
        "dataset_id": "mf_scheme_master",
        "provider_id": "tigzig",
        "acquisition_route": "github",
    }
    assert SOURCE_LANES["amfi_aum"].task.acquisition_route == "github"
    assert SOURCE_LANES["amfi_benchmark_map"].task.acquisition_route == "github"
    for lane in (
        "trendlyne_profiles",
        "trendlyne_ter",
        "trendlyne_holdings",
        "investing_10y_page",
    ):
        assert SOURCE_LANES[lane].task.acquisition_route == "local_direct"
        assert SOURCE_LANES[lane].local_only is True
        assert not any(
            grant.task == SOURCE_LANES[lane].task
            and grant.source_ref in SOURCE_LANES[lane].source_refs
            for grant in SOURCE_GRANTS
        )
    assert SOURCE_LANES["nse_equity_master"].task.acquisition_route == "github"
    for lane, provider in (
        ("nse_equity_eod", "nse"),
        ("bse_equity_eod", "bse"),
        ("nse_sgb_quotes", "nse"),
    ):
        assert SOURCE_LANES[lane].task.fields()["provider_id"] == provider
        assert SOURCE_LANES[lane].task.acquisition_route == "local_direct"
        assert SOURCE_LANES[lane].local_only is True
        assert all(
            grant.task != SOURCE_LANES[lane].task
            for grant in SOURCE_GRANTS
        )
    assert SOURCE_LANES["nse_corporate_actions"].task.fields() == {
        "dataset_id": "corporate_actions",
        "provider_id": "nse",
        "acquisition_route": "github",
    }
    assert SOURCE_LANES["bse_corporate_actions"].task.fields() == {
        "dataset_id": "corporate_actions",
        "provider_id": "bse",
        "acquisition_route": "local_direct",
    }
    assert SOURCE_LANES["bse_corporate_actions"].local_only is True
    assert all(
        grant.task != SOURCE_LANES["bse_corporate_actions"].task
        for grant in SOURCE_GRANTS
    )
    for lane in ("nse_index_price", "nse_index_volatility"):
        assert SOURCE_LANES[lane].task.fields() == {
            "dataset_id": "index_price",
            "provider_id": "nse",
            "acquisition_route": "github",
        }
        assert SOURCE_LANES[lane].source_refs == frozenset({NSE_INDEX_PRICE_SOURCE_REF})
    for lane in ("nifty50_gross_tri", "nifty50_net_tri"):
        assert SOURCE_LANES[lane].task.fields() == {
            "dataset_id": "index_tri",
            "provider_id": "nifty_indices",
            "acquisition_route": "github",
        }
        assert SOURCE_LANES[lane].source_refs == frozenset({NIFTY_TRI_SOURCE_REF})
    assert SOURCE_LANES["rbi_sgb_master"].task.fields() == {
        "dataset_id": "sgb_master",
        "provider_id": "rbi",
        "acquisition_route": "github",
    }
    assert SOURCE_LANES["rbi_sgb_master"].source_refs == frozenset(
        {RBI_SGB_MASTER_PROJECTION_SOURCE_REF}
    )
    assert SOURCE_LANES["sgb_cashflow_seed"].task.fields() == {
        "dataset_id": "sgb_cashflows",
        "provider_id": "indian_market_historical_data",
        "acquisition_route": "github",
    }
    assert REGISTRY["dataset_fields"]["corporate_actions"][1:4] == [
        "event",
        "corporate_action",
        "mixed_disclosure",
    ]
    with pytest.raises(SourcePublicationError, match="SOURCE_LANE_NOT_ALLOWED"):
        default_source_window("arbitrary_url")


def test_amfi_aum_default_window_is_latest_completed_quarter() -> None:
    assert default_source_window("amfi_aum", date(2026, 12, 4)) == DateRange(
        date(2026, 7, 1), date(2026, 9, 30)
    )


def test_amfi_benchmark_default_window_is_current_snapshot() -> None:
    assert default_source_window("amfi_benchmark_map", BENCHMARK_DAY) == DateRange(
        BENCHMARK_DAY, BENCHMARK_DAY
    )


def _tigzig_scheme_master_fixture() -> bytes:
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(
        (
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
    )
    writer.writerow(
        (
            "1001",
            "",
            "",
            "Current Scheme",
            "Example AMC",
            "Open Ended Schemes",
            "Equity Scheme",
            "Large Cap Fund",
            "equity",
            "Equity Schemes",
            "Direct",
            "Growth",
            "2020-01-03",
            "2026-12-04",
            "true",
            "false",
            "txic-1001",
            "123.45",
            "2026-Q3",
            "2026-09-30",
            "2026-12-04",
            "12.34",
        )
    )
    writer.writerow(
        (
            "1002",
            "",
            "",
            "Historical Scheme",
            "Example AMC",
            "Open Ended Schemes",
            "Debt Scheme",
            "Income Fund",
            "debt",
            "Debt Schemes",
            "Regular",
            "Growth",
            "2005-04-01",
            "2016-08-15",
            "false",
            "false",
            "txic-1002",
            "",
            "",
            "",
            "2016-08-15",
            "10.10",
        )
    )
    return output.getvalue().encode()


def test_tigzig_master_is_identity_only_and_rebuilds_from_csv() -> None:
    raw = _tigzig_scheme_master_fixture()
    timestamp = datetime(2026, 12, 5, tzinfo=ZoneInfo("Asia/Kolkata"))
    requested = default_tigzig_scheme_master_window(date(2026, 12, 5))
    candidate = build_tigzig_scheme_master_candidate(
        raw,
        requested=requested,
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )

    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert len(rows) == 2
    assert all(row["dataset_id"] == "mf_scheme_master" for row in rows)
    assert all(row["subject"]["namespace"] == "amfi" for row in rows)
    historical = next(row for row in rows if row["provider_key"] == "1002")
    assert historical["values"]["name"] == "Historical Scheme"
    assert historical["values"]["source_status"] is None
    assert historical["values"]["effective_date"] is None
    assert historical["values"]["launch_date"] is None
    assert historical["values"]["isin_growth"] is None
    metadata = json.loads(candidate.members[TIGZIG_SCHEME_MASTER_METADATA_MEMBER])
    assert "is_active (45-day NAV-recency heuristic)" in metadata["not_normalized"]
    assert any("no merger" in item for item in metadata["limitations"])
    verify_tigzig_scheme_master_candidate(candidate.manifest, candidate.members, REGISTRY)
    public = public_candidate(candidate, lane="tigzig_scheme_master", registry=REGISTRY)
    assert public.manifest["classification"] == "public_eligible"

    tampered = dict(candidate.members)
    tampered[TIGZIG_SCHEME_MASTER_RAW_MEMBER] = raw.replace(
        b"Historical Scheme", b"Renamed Scheme"
    )
    with pytest.raises(CollectorError, match="TIGZIG_SCHEME_MASTER_EVIDENCE_MISMATCH"):
        verify_tigzig_scheme_master_candidate(candidate.manifest, tampered, REGISTRY)


def test_tigzig_master_maps_isins_by_option_and_ignores_other_options() -> None:
    from market_data import contracts_v1 as contract

    def valid_isin(prefix: str) -> str:
        for digit in "0123456789":
            value = prefix + digit
            try:
                contract.isin(value)
            except ValueError:
                continue
            return value
        raise AssertionError("no valid ISIN check digit")

    growth_isin = valid_isin("INE002A0101")
    growth_reinvest = valid_isin("INE002A0102")
    payout_isin = valid_isin("INE002A0103")
    payout_reinvest = valid_isin("INE002A0104")
    idcw_only = valid_isin("INE002A0105")
    growth_only_reinvest = valid_isin("INE002A0106")
    bonus_isin = valid_isin("INE002A0107")
    other_isin = valid_isin("INE002A0108")
    blank_isin = valid_isin("INE002A0109")
    rows = list(csv.reader(io.StringIO(_tigzig_scheme_master_fixture().decode())))
    header = rows[0]
    template = rows[1]
    index = {name: header.index(name) for name in ("scheme_code", "scheme_name", "scheme_option", "isin", "isin2")}

    def add(code: str, name: str, option: str, primary: str, second: str) -> None:
        row = list(template)
        row[index["scheme_code"]] = code
        row[index["scheme_name"]] = name
        row[index["scheme_option"]] = option
        row[index["isin"]] = primary
        row[index["isin2"]] = second
        rows.append(row)

    add("1003", "Growth Scheme", "Growth", growth_isin, growth_reinvest)
    add("1004", "IDCW Scheme", "IDCW", payout_isin, payout_reinvest)
    add("1005", "IDCW Only Scheme", "IDCW", idcw_only, "")
    add("1006", "Growth Reinvestment Only", "Growth", "", growth_only_reinvest)
    add("1007", "Bonus Scheme", "Bonus", bonus_isin, bonus_isin)
    add("1008", "Other Scheme", "Other", other_isin, "NOTAPP")
    add("1009", "Blank Option Scheme", " ", blank_isin, blank_isin)
    add("1010", "Malformed Growth Primary", "Growth", "NOTAPP", growth_reinvest)
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerows(rows)
    timestamp = datetime(2026, 12, 5, tzinfo=ZoneInfo("Asia/Kolkata"))
    candidate = build_tigzig_scheme_master_candidate(
        output.getvalue().encode(),
        requested=default_tigzig_scheme_master_window(date(2026, 12, 5)),
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    by_code = {
        item["provider_key"]: item["values"]
        for item in rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    }

    def isins(code: str) -> tuple[str | None, str | None, str | None]:
        values = by_code[code]
        return (
            values["isin_growth"],
            values["isin_reinvestment"],
            values["isin_payout"],
        )

    assert isins("1003") == (growth_isin, growth_reinvest, None)
    assert isins("1004") == (None, payout_reinvest, payout_isin)
    assert isins("1005") == (None, None, idcw_only)
    assert isins("1006") == (None, growth_only_reinvest, None)
    for code in ("1007", "1008", "1009"):
        assert isins(code) == (None, None, None)
    assert isins("1010") == (None, growth_reinvest, None)
    verify_tigzig_scheme_master_candidate(candidate.manifest, candidate.members, REGISTRY)


def test_tigzig_master_still_rejects_malformed_reinvestment_isin() -> None:
    rows = list(csv.reader(io.StringIO(_tigzig_scheme_master_fixture().decode())))
    rows[1][rows[0].index("isin2")] = "NOTAPP"
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerows(rows)
    timestamp = datetime(2026, 12, 5, tzinfo=ZoneInfo("Asia/Kolkata"))
    with pytest.raises(CollectorError, match="TIGZIG_SCHEME_MASTER_ISIN2"):
        build_tigzig_scheme_master_candidate(
            output.getvalue().encode(),
            requested=default_tigzig_scheme_master_window(date(2026, 12, 5)),
            fetched_at=timestamp,
            created_at=timestamp,
            collector_commit="b" * 40,
            registry=REGISTRY,
        )


def test_tigzig_master_accepts_extra_trailing_source_column() -> None:
    lines = _tigzig_scheme_master_fixture().decode().splitlines()
    raw = ("\n".join([lines[0] + ",source", *(line + ",latest" for line in lines[1:])]) + "\n").encode()
    timestamp = datetime(2026, 12, 5, tzinfo=ZoneInfo("Asia/Kolkata"))
    candidate = build_tigzig_scheme_master_candidate(
        raw,
        requested=default_tigzig_scheme_master_window(date(2026, 12, 5)),
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    verify_tigzig_scheme_master_candidate(candidate.manifest, candidate.members, REGISTRY)
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert len(rows) == 2
    assert all("source" not in row["values"] for row in rows)


def test_tigzig_master_is_current_snapshot_only_and_collector_dispatches(
    tmp_path: Path,
) -> None:
    assert default_source_window("tigzig_scheme_master", date(2026, 12, 5)) == DateRange(
        date(2026, 12, 5), date(2026, 12, 5)
    )
    raw = _tigzig_scheme_master_fixture()

    class FixtureResponse:
        status = 200

        def __init__(self) -> None:
            self.content = raw

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return "text/csv"
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int):
            content, self.content = self.content[:size], self.content[size:]
            return content

        def close(self):
            return None

    calls = []

    def open_fixture(url: str, _headers, _timeout):
        calls.append(url)
        return FixtureResponse()

    today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
    candidate = collect_candidate(
        BlobStore(tmp_path / "cache"),
        lane="tigzig_scheme_master",
        window=DateRange(today, today),
        collector_commit="b" * 40,
        registry=REGISTRY,
        open_response=open_fixture,
    )
    assert calls == [TIGZIG_SCHEME_MASTER_URL]
    verify_tigzig_scheme_master_candidate(candidate.manifest, candidate.members, REGISTRY)
    with pytest.raises(CollectorError, match="TIGZIG_SCHEME_MASTER_CURRENT_SNAPSHOT_ONLY"):
        collect_candidate(
            BlobStore(tmp_path / "out-of-range-cache"),
            lane="tigzig_scheme_master",
            window=DateRange(today - timedelta(days=1), today),
            collector_commit="b" * 40,
            registry=REGISTRY,
            open_response=lambda *_args: pytest.fail("invalid range must fail before network I/O"),
        )

    fetched = datetime(2026, 12, 5, tzinfo=ZoneInfo("Asia/Kolkata"))
    with pytest.raises(CollectorError, match="TIGZIG_SCHEME_MASTER_CURRENT_SNAPSHOT_ONLY"):
        build_tigzig_scheme_master_candidate(
            raw,
            requested=DateRange(date(2026, 12, 4), date(2026, 12, 5)),
            fetched_at=fetched,
            created_at=fetched,
            collector_commit="b" * 40,
            registry=REGISTRY,
        )


def test_trendlyne_default_windows_are_current_or_bounded_monthly_overlap() -> None:
    today = date(2026, 12, 4)
    assert default_source_window("trendlyne_profiles", today) == DateRange(today, today)
    assert default_source_window("trendlyne_ter", today) == DateRange(today, today)
    assert default_source_window("trendlyne_holdings", today) == DateRange(date(2026, 1, 1), today)


def test_nse_equity_master_default_window_is_current_snapshot() -> None:
    today = date(2026, 12, 4)
    assert default_source_window("nse_equity_master", today) == DateRange(today, today)


def test_nse_sgb_quotes_default_window_is_one_local_session() -> None:
    from market_data.package_e_run import default_collection_window

    today = date(2026, 12, 4)
    assert default_source_window("nse_sgb_quotes", today) == DateRange(today, today)
    assert default_collection_window("nse_sgb_quotes", today) == DateRange(today, today)
    assert default_source_window("nse_participant_oi", today) == DateRange(
        date(2026, 12, 3), date(2026, 12, 3)
    )
    assert default_source_window("nse_participant_oi", date(2026, 12, 7)) == DateRange(
        date(2026, 12, 4), date(2026, 12, 4)
    )


def test_equity_eod_windows_avoid_requesting_the_incomplete_current_session() -> None:
    from market_data.package_e_run import default_collection_window

    today = date(2026, 12, 4)  # Friday
    before_close = datetime(2026, 12, 4, 9, 0, tzinfo=UTC)  # 14:30 IST
    after_close = datetime(2026, 12, 4, 11, 0, tzinfo=UTC)  # 16:30 IST
    for lane in ("nse_equity_eod", "bse_equity_eod", "nse_sgb_quotes"):
        assert default_collection_window(lane, today, now=before_close) == DateRange(
            date(2026, 12, 3), date(2026, 12, 3)
        )
        assert default_collection_window(lane, today, now=after_close) == DateRange(today, today)
        assert default_collection_window(lane, date(2026, 12, 6)) == DateRange(
            date(2026, 12, 4), date(2026, 12, 4)
        )


def test_nsdl_fpi_and_fred_cpi_have_automated_current_windows() -> None:
    today = date(2026, 12, 4)
    assert not SOURCE_LANES["nsdl_fpi"].document_id_required
    assert default_source_window("nsdl_fpi", today) == DateRange(date(2026, 1, 1), today)
    assert default_source_window("fred_cpi", today) == DateRange(
        date(1957, 1, 1), date(2026, 11, 30)
    )


def test_nsdl_candidate_accepts_partial_current_month_in_calendar_year() -> None:
    raw = b"""<html><body>
<table><tr><td>FPI Net Investment Details (Calendar Year)</td><td>
Year: <select name="listYear"><option selected="selected">2026</option></select>
</td></tr></table>
<table>
<tr><td>&nbsp;</td><td><b>Monthly FPI Net Investments (Calendar Year - 2026)</b></td>
<td>Currency: INR</td></tr>
<tr><td>Calendar Year</td><td>INR Crores</td></tr>
<tr><td>Equity</td><td>Debt</td><td>Hybrid</td><td>Mutual Funds</td>
<td>Alternative Investment Funds(AIFs)</td><td>Total</td></tr>
<tr><td>Equity</td><td>Debt-General Limit</td><td>Debt-VRR</td><td>Debt-FAR</td>
<td>Hybrid</td><td>Equity</td><td>Debt</td><td>Hybrid</td><td>Solution Oriented</td>
<td>Other</td><td>AIF</td></tr>
<tr><td>January</td><td>-1000</td><td>100</td><td>20</td><td>30</td><td>5</td>
<td>10</td><td>4</td><td>2</td><td>1</td><td>0</td><td>3</td><td>-825</td></tr>
<tr><td>February</td><td>2000</td><td>-50</td><td>-20</td><td>10</td><td>0</td>
<td>5</td><td>3</td><td>1</td><td>0</td><td>2</td><td>1</td><td>1952</td></tr>
<tr><td>March **</td><td>500</td><td>25</td><td>5</td><td>5</td><td>0</td>
<td>2</td><td>1</td><td>0</td><td>0</td><td>1</td><td>0</td><td>539</td></tr>
<tr><td>Total - 2026</td><td>1500</td><td>75</td><td>5</td><td>45</td><td>5</td>
<td>17</td><td>8</td><td>3</td><td>1</td><td>3</td><td>4</td><td>1666</td></tr>
<tr><td colspan="11">** up to 20 Mar 2026</td></tr>
</table></body></html>"""
    window = DateRange(date(2026, 1, 1), date(2026, 3, 20))
    candidate = build_retained_candidate(
        raw,
        lane="nsdl_fpi",
        window=window,
        fetched_at=datetime(2026, 3, 21, tzinfo=UTC),
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    expected = candidate.manifest["partitions"][0]["expected_range"]
    assert expected == {"start": "2026-01-01", "end": "2026-03-31"}
    public = public_candidate(candidate, lane="nsdl_fpi", registry=REGISTRY)
    assert public.manifest["classification"] == "public_eligible"
    assert any(
        item["content_type"] == "text/html" for item in public.manifest["members"]
    )

    other_source = json.loads(encode(candidate.manifest))
    other_source["source_ref"] = "nsdl_other_html"
    with pytest.raises(SourcePublicationError, match="PUBLICATION_GRANT_REQUIRED"):
        public_candidate(
            CandidatePackage(other_source, dict(candidate.members)),
            lane="nsdl_fpi",
            registry=REGISTRY,
        )


def test_yahoo_backed_lanes_use_bounded_60_day_recovery_windows() -> None:
    from market_data.package_e_run import default_collection_window

    expected = DateRange(date(2024, 1, 1), date(2024, 2, 29))
    for lane in (
        "usd_inr",
        "eur_inr",
        "gbp_inr",
        "jpy_inr",
        "gold_futures_proxy",
        "silver_futures_proxy",
        "gold_purity_proxy",
        "silver_purity_proxy",
    ):
        assert default_collection_window(lane, date(2024, 3, 1)) == expected


def test_yahoo_pacing_floor_is_two_seconds(monkeypatch: pytest.MonkeyPatch) -> None:
    from market_data import package_e_yahoo_fx as fx

    sleeps: list[float] = []
    monkeypatch.setattr(fx.clock, "sleep", lambda seconds: sleeps.append(seconds))
    fx.pace_yahoo_request()
    assert sleeps == [2.0]
    assert fx.YAHOO_REQUEST_DELAY_SECONDS == 2.0


def test_yfinance_bullion_chart_strips_compressed_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    import yfinance
    from market_data import package_e_bullion as bullion

    payload = b'{"chart":{}}'

    class Response:
        status_code = 200
        headers = {
            "Content-Type": "application/json;charset=utf-8",
            "Content-Encoding": "gzip",
            "Content-Length": "9999",
        }
        content = payload

    class Data:
        def get(self, *_args, **_kwargs):
            return Response()

    monkeypatch.setattr(
        yfinance, "Ticker", lambda _symbol: SimpleNamespace(_data=Data())
    )
    url = (
        "https://query1.finance.yahoo.com/v8/finance/chart/GC%3DF"
        "?period1=1706745600&period2=1706918400&interval=1d"
    )
    with bullion._yfinance_chart_response(url, {}, 5) as response:
        assert response.getheader("Content-Encoding") is None
        assert response.getheader("Content-Length") == str(len(payload))
        assert response.read1(100) == payload


def test_yfinance_fx_symbols_build_verified_public_candidates() -> None:
    from market_data.package_e_yahoo_fx import (
        YFINANCE_SYMBOLS,
        build_yfinance_inr_candidate,
    )

    assert YFINANCE_SYMBOLS == {
        "usd_inr": "USDINR=X",
        "eur_inr": "EURINR=X",
        "jpy_inr": "JPYINR=X",
        "gbp_inr": "GBPINR=X",
    }
    requested = DateRange(BENCHMARK_DAY, BENCHMARK_DAY)
    fetched = datetime(2026, 12, 5, 6, tzinfo=UTC)
    raw = encode(
        {
            "schema_version": 1,
            "provider": "yfinance",
            "symbol": "USDINR=X",
            "reported_symbol": "INR=X",
            "currency": "INR",
            "instrument_type": "CURRENCY",
            "data_granularity": "1d",
            "exchange_timezone": "Europe/London",
            "requested": requested.fields(),
            "fetched_at": fetched.isoformat().replace("+00:00", "Z"),
            "rows": [
                {
                    "timestamp": "2026-12-04T00:00:00+00:00",
                    "day": "2026-12-04",
                    "open": "92.0",
                    "high": "93.0",
                    "low": "91.0",
                    "close": "92.746002",
                    "adj_close": "92.746002",
                    "volume": "0",
                }
            ],
        }
    )
    candidate = build_yfinance_inr_candidate(
        raw,
        symbol="USDINR=X",
        requested=requested,
        fetched_at=fetched,
        created_at=fetched,
        collector_commit="a" * 40,
        registry=REGISTRY,
    )
    assert set(candidate.members) == {
        "raw/usd_inr_yfinance_history.json",
        NORMALIZED_MEMBER,
    }
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert len(rows) == 1
    assert rows[0]["subject"] == {
        "kind": "series",
        "namespace": "yahoo",
        "key": "usd_inr_per_1",
    }
    assert rows[0]["values"] == {
        "base": "USD",
        "quote": "INR",
        "base_quantity": "1",
        "rate": "92.746002",
    }
    public = public_candidate(candidate, lane="usd_inr", registry=REGISTRY)
    assert public.manifest["classification"] == "public_eligible"
    assert public.manifest["partitions"][0]["observed_count"] == 1


def test_yfinance_fx_collection_sleeps_two_seconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pandas as pd
    import yfinance as yf
    from market_data import package_e_yahoo_fx as fx

    requested = DateRange(BENCHMARK_DAY, BENCHMARK_DAY)
    index = pd.DatetimeIndex([pd.Timestamp("2026-12-04", tz="Europe/London")])
    frame = pd.DataFrame(
        [
            {
                "Open": 100.0,
                "High": 101.0,
                "Low": 99.0,
                "Close": 100.5,
                "Adj Close": 100.5,
                "Volume": 0,
            }
        ],
        index=index,
    )

    class FakeTicker:
        history_metadata = {
            "symbol": "EURINR=X",
            "currency": "INR",
            "instrumentType": "CURRENCY",
            "dataGranularity": "1d",
            "exchangeTimezoneName": "Europe/London",
        }

        def __init__(self, symbol: str):
            assert symbol == "EURINR=X"

        def history(self, **kwargs):
            assert kwargs == {
                "start": "2026-12-04",
                "end": "2026-12-05",
                "interval": "1d",
                "auto_adjust": False,
                "actions": False,
                "timeout": 20,
            }
            return frame

    sleeps: list[float] = []
    monkeypatch.setattr(yf, "Ticker", FakeTicker)
    monkeypatch.setattr(fx.clock, "sleep", lambda seconds: sleeps.append(seconds))
    candidate = fx.collect_yfinance_inr_candidate(
        lane="eur_inr",
        requested=requested,
        collector_commit="a" * 40,
        registry=REGISTRY,
    )
    assert sleeps == [2.0]
    assert candidate.manifest["partitions"][0]["observed_count"] == 1


def test_yfinance_fx_accepts_daily_rows_with_legacy_granularity_label() -> None:
    import pandas as pd
    from market_data import package_e_yahoo_fx as fx

    requested = DateRange(BENCHMARK_DAY, BENCHMARK_DAY)
    frame = pd.DataFrame(
        [
            {
                "Open": 100.0,
                "High": 101.0,
                "Low": 99.0,
                "Close": 100.5,
                "Adj Close": 100.5,
                "Volume": 0,
            }
        ],
        index=pd.DatetimeIndex([pd.Timestamp("2026-12-04", tz="Europe/London")]),
    )
    metadata = {
        "symbol": "EURINR=X",
        "currency": "INR",
        "instrumentType": "CURRENCY",
        "exchangeTimezoneName": "Europe/London",
    }
    fetched = datetime(2026, 12, 5, tzinfo=UTC)
    raw = fx._yfinance_evidence(
        frame, metadata | {"dataGranularity": "1h"}, "EURINR=X", requested, fetched
    )
    assert json.loads(raw)["rows"][0]["day"] == BENCHMARK_DAY.isoformat()
    with pytest.raises(ValueError, match="YAHOO_FX_IDENTITY"):
        fx._yfinance_evidence(
            frame, metadata | {"dataGranularity": "1mo"}, "EURINR=X", requested, fetched
        )


def test_usd_inr_chart_accepts_synonymous_yahoo_symbol_metadata() -> None:
    from market_data import package_e_yahoo_fx as fx

    timestamp = int(datetime(2026, 12, 4, tzinfo=UTC).timestamp())
    raw = encode(
        {
            "chart": {
                "error": None,
                "result": [
                    {
                        "meta": {
                            "symbol": "USDINR=X",
                            "currency": "INR",
                            "instrumentType": "CURRENCY",
                            "dataGranularity": "1d",
                            "exchangeTimezoneName": "Europe/London",
                        },
                        "timestamp": [timestamp],
                        "indicators": {"quote": [{"close": [92.75]}]},
                    }
                ],
            }
        }
    )
    chart = fx.read_usd_inr_chart(raw, start=BENCHMARK_DAY, end=BENCHMARK_DAY)
    assert len(chart.rows) == 1
    assert chart.rows[0]["values"]["rate"] == "92.75"


def test_fx_default_collection_routes_to_yfinance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from market_data import package_e_run

    seen: dict[str, object] = {}
    monkeypatch.setattr(
        package_e_run,
        "collect_yfinance_inr_candidate",
        lambda **kwargs: seen.update(kwargs) or None,
    )
    collect_candidate(
        BlobStore(tmp_path),
        lane="eur_inr",
        window=DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
        collector_commit="a" * 40,
        registry=REGISTRY,
    )
    assert seen["lane"] == "eur_inr"
    assert seen["requested"] == DateRange(BENCHMARK_DAY, BENCHMARK_DAY)


def test_corporate_action_defaults_are_current_date_anchored_and_bounded() -> None:
    today = date(2026, 12, 4)
    window = DateRange(today - timedelta(days=29), today)
    assert default_source_window("nse_corporate_actions", today) == window
    assert default_source_window("bse_corporate_actions", today) == window
    from market_data.package_e_run import default_collection_window

    assert default_collection_window("nse_corporate_actions", today) == window
    assert default_collection_window("bse_corporate_actions", today) == window


def test_nse_index_defaults_are_current_date_anchored_and_bounded() -> None:
    today = date(2026, 12, 4)
    window = DateRange(today - timedelta(days=29), today)
    for lane in ("nse_index_price", "nse_index_volatility"):
        assert default_source_window(lane, today) == window
    from market_data.package_e_run import default_collection_window

    assert default_collection_window("nse_index_price", today) == window
    assert default_collection_window("nse_index_volatility", today) == window


def test_nifty_tri_defaults_are_current_date_anchored_and_bounded() -> None:
    today = date(2026, 12, 4)
    window = DateRange(today - timedelta(days=29), today)
    for lane in ("nifty50_gross_tri", "nifty50_net_tri"):
        assert default_source_window(lane, today) == window
    from market_data.package_e_run import default_collection_window

    assert default_collection_window("nifty50_gross_tri", today) == window
    assert default_collection_window("nifty50_net_tri", today) == window


def test_rbi_sgb_master_default_window_is_bounded_full_history() -> None:
    from market_data.package_e_run import default_collection_window
    from zoneinfo import ZoneInfo

    today = date(2026, 12, 4)
    window = DateRange(RBI_SGB_MASTER_BASELINE_START, today)
    assert default_source_window("rbi_sgb_master", today) == window
    assert default_collection_window("rbi_sgb_master", today) == window
    assert window.start == date(2015, 1, 1)
    assert datetime.now(ZoneInfo("Asia/Kolkata")).date() >= today


def _nse_index_report(day: date, *names: str) -> bytes:
    import csv
    from io import StringIO

    header = (
        "Index Name",
        "Index Date",
        "Open Index Value",
        "High Index Value",
        "Low Index Value",
        "Closing Index Value",
        "Points Change",
        "Change(%)",
        "Volume",
        "Turnover (Rs. Cr.)",
        "P/E",
        "P/B",
        "Div Yield",
    )
    output = StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(header)
    for name in names:
        close = "13500.25" if name == "Nifty 50" else "14.75"
        writer.writerow(
            (
                name,
                day.strftime("%d-%m-%Y"),
                close,
                close,
                close,
                close,
                "0",
                "0",
                "123",
                "",
                "",
                "",
                "",
            )
        )
    return output.getvalue().encode()


def _index_response_fixtures(fixtures: dict[str, bytes], calls: list[str]):
    class FixtureResponse:
        status = 200

        def __init__(self, content: bytes):
            self.content = content
            self.remaining = content

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return "text/csv; charset=utf-8"
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int):
            content, self.remaining = self.remaining[:size], self.remaining[size:]
            return content

        def close(self):
            return None

    def open_fixture(url: str, _headers, _timeout):
        calls.append(url)
        return FixtureResponse(fixtures[url])

    return open_fixture


def test_nse_index_parser_rejects_header_and_session_mismatch() -> None:
    day = date(2026, 12, 4)
    raw = _nse_index_report(day, "Nifty 50")
    with pytest.raises(CollectorError, match="NSE_INDEX_REPORT_SCHEMA"):
        parse_nse_index_report(b"Index Name,wrong\n", day=day)
    with pytest.raises(CollectorError, match="NSE_INDEX_REPORT_ROW"):
        parse_nse_index_report(raw.replace(b"04-12-2026", b"03-12-2026"), day=day)


def test_nse_index_lanes_split_vix_and_price_and_keep_missing_dates(
    tmp_path: Path,
) -> None:
    from market_data.package_e_run import collect_candidate

    requested = DateRange(date(2026, 12, 3), date(2026, 12, 5))
    urls = {
        day: ("https://nsearchives.nseindia.com/content/indices/" f"ind_close_all_{day:%d%m%Y}.csv")
        for day in (
            requested.start,
            requested.start + timedelta(days=1),
            requested.end,
        )
    }
    fixtures = {
        urls[requested.start]: _nse_index_report(
            requested.start, "Nifty 50", "India VIX", "Unmapped Synthetic Index"
        ),
        urls[requested.start + timedelta(days=1)]: _nse_index_report(requested.start, "Nifty 50"),
        urls[requested.end]: _nse_index_report(requested.end, "Nifty 50", "India VIX"),
    }
    # One report has an internally mismatched date and therefore becomes explicit
    # missing coverage; the other two remain independently verifiable.
    fixtures[urls[requested.start + timedelta(days=1)]] = fixtures[
        urls[requested.start + timedelta(days=1)]
    ].replace(b"04-12-2026", b"03-12-2026")
    calls: list[str] = []
    price = collect_candidate(
        BlobStore(tmp_path / "price-cache"),
        lane="nse_index_price",
        window=requested,
        collector_commit="c" * 40,
        registry=REGISTRY,
        open_response=_index_response_fixtures(fixtures, calls),
    )
    price_rows = rows_from_jsonl(price.members[NORMALIZED_MEMBER])
    assert price.manifest["source_ref"] == NSE_INDEX_PRICE_SOURCE_REF
    assert price.manifest["basis"] == "price"
    assert {row["subject"]["key"] for row in price_rows} == {"NIFTY_50"}
    assert len(price_rows) == 2
    assert price.manifest["partitions"][0]["missing"] == [
        {"start": "2026-12-04", "end": "2026-12-04"}
    ]
    assert any("1 report rows" in item["message"] for item in price.manifest["errors"])
    assert len(calls) == 3
    verify_nse_index_candidate(price.manifest, price.members, REGISTRY)

    vix = collect_candidate(
        BlobStore(tmp_path / "vix-cache"),
        lane="nse_index_volatility",
        window=DateRange(requested.start, requested.start),
        collector_commit="c" * 40,
        registry=REGISTRY,
        open_response=_index_response_fixtures(
            {urls[requested.start]: fixtures[urls[requested.start]]}, []
        ),
    )
    vix_rows = rows_from_jsonl(vix.members[NORMALIZED_MEMBER])
    assert vix.manifest["basis"] == "volatility"
    assert len(vix_rows) == 1
    assert vix_rows[0]["subject"]["key"] == "INDIA_VIX"
    assert vix_rows[0]["values"]["close"] == "14.75"

    raw_path = next(path for path in price.members if path.startswith("raw/nse/"))
    tampered = dict(price.members)
    tampered[raw_path] = tampered[raw_path].replace(b"13500.25", b"13501.25")
    with pytest.raises(CollectorError, match="NSE_INDEX_PROJECTION_MISMATCH"):
        verify_nse_index_candidate(price.manifest, tampered, REGISTRY)


def test_nse_index_window_is_capped_before_network_io(tmp_path: Path) -> None:
    from market_data.package_e_run import collect_candidate

    with pytest.raises(CollectorError, match="NSE_INDEX_WINDOW"):
        collect_candidate(
            BlobStore(tmp_path / "cache"),
            lane="nse_index_price",
            window=DateRange(date(2026, 11, 1), date(2026, 12, 1)),
            collector_commit="c" * 40,
            registry=REGISTRY,
            open_response=lambda *_args: pytest.fail("invalid range must fail before network I/O"),
        )


def _nifty_tri_report(*rows: tuple[str, str, str, str, str]) -> bytes:
    return encode(
        [
            {
                "Index Name": index,
                "Date": day,
                "TotalReturnsIndex": total,
                "NTR_Value": net,
                "RequestNumber": request_number,
            }
            for index, day, total, net, request_number in rows
        ]
    )


def _nifty_tri_response(raw: bytes, calls: list[tuple[str, str]]):
    class FixtureResponse:
        status = 200

        def __init__(self):
            self.remaining = raw

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return "text/html; charset=utf-8"
            if name == "Content-Length":
                return str(len(raw))
            return None

        def read1(self, size: int):
            chunk, self.remaining = self.remaining[:size], self.remaining[size:]
            return chunk

        def close(self):
            return None

    def open_fixture(url: str, _headers, _timeout, body: str):
        calls.append((url, body))
        return FixtureResponse()

    return open_fixture


def test_nifty_tri_form_emits_gross_and_net_separately_and_verifies(
    tmp_path: Path,
) -> None:
    from market_data.package_e_run import collect_candidate

    requested = DateRange(date(2026, 12, 3), date(2026, 12, 5))
    raw = _nifty_tri_report(
        ("NIFTY 50", "03 Dec 2026", "38800.65", "33675.08", "17"),
        ("NIFTY 50", "05 Dec 2026", "39000.10", "33810.20", "22"),
    )
    calls: list[tuple[str, str]] = []
    gross = collect_candidate(
        BlobStore(tmp_path / "gross-cache"),
        lane="nifty50_gross_tri",
        window=requested,
        collector_commit="c" * 40,
        registry=REGISTRY,
        open_post_response=_nifty_tri_response(raw, calls),
    )
    gross_rows = rows_from_jsonl(gross.members[NORMALIZED_MEMBER])
    assert gross.manifest["source_ref"] == NIFTY_TRI_SOURCE_REF
    assert gross.manifest["basis"] == "gross_tr"
    assert [row["values"]["close"] for row in gross_rows] == ["38800.65", "39000.10"]
    assert gross.manifest["partitions"][0]["missing"] == [
        {"start": "2026-12-04", "end": "2026-12-04"}
    ]
    assert len(calls) == 1
    assert calls[0][0] == "https://www.niftyindices.com/BackPage/getTotalReturnIndexString"
    assert json.loads(calls[0][1]) == {
        "cinfo": (
            "{'name':'NIFTY 50','startDate':'03-Dec-2026','endDate':'05-Dec-2026',"
            "'indexName':'NIFTY 50'}"
        )
    }
    verify_nifty_tri_candidate(gross.manifest, gross.members, REGISTRY)
    public = public_candidate(gross, lane="nifty50_gross_tri", registry=REGISTRY)
    assert public.manifest["delivery_host"] == "github"
    verify_nifty_tri_candidate(public.manifest, public.members, REGISTRY)

    net = collect_candidate(
        BlobStore(tmp_path / "net-cache"),
        lane="nifty50_net_tri",
        window=requested,
        collector_commit="c" * 40,
        registry=REGISTRY,
        open_post_response=_nifty_tri_response(raw, []),
    )
    net_rows = rows_from_jsonl(net.members[NORMALIZED_MEMBER])
    assert net.manifest["basis"] == "net_tr"
    assert [row["values"]["close"] for row in net_rows] == ["33675.08", "33810.20"]

    raw_path = next(path for path in gross.members if path.startswith("raw/nifty_indices/"))
    tampered = dict(gross.members)
    tampered[raw_path] = tampered[raw_path].replace(b"38800.65", b"38801.65")
    with pytest.raises(CollectorError, match="NIFTY_TRI_PROJECTION_MISMATCH"):
        verify_nifty_tri_candidate(gross.manifest, tampered, REGISTRY)


def test_nifty_tri_parser_rejects_bad_scope_and_levels() -> None:
    requested = DateRange(date(2026, 12, 3), date(2026, 12, 5))
    with pytest.raises(CollectorError, match="NIFTY_TRI_INDEX_MISMATCH"):
        parse_nifty_tri_form(
            _nifty_tri_report(("NIFTY BANK", "03 Dec 2026", "38800.65", "33675.08", "1")),
            requested=requested,
        )
    with pytest.raises(CollectorError, match="NIFTY_TRI_LEVEL_INVALID"):
        parse_nifty_tri_form(
            _nifty_tri_report(("NIFTY 50", "03 Dec 2026", "0", "33675.08", "1")),
            requested=requested,
        )


def test_nifty_tri_window_is_capped_before_network_io(tmp_path: Path) -> None:
    from market_data.package_e_run import collect_candidate

    with pytest.raises(CollectorError, match="NIFTY_TRI_WINDOW"):
        collect_candidate(
            BlobStore(tmp_path / "cache"),
            lane="nifty50_gross_tri",
            window=DateRange(date(2026, 11, 1), date(2026, 12, 1)),
            collector_commit="c" * 40,
            registry=REGISTRY,
            open_post_response=lambda *_args: pytest.fail(
                "invalid range must fail before network I/O"
            ),
        )


def _rbi_sgb_response_fixtures(fixtures: dict[str, bytes], calls: list[str]):
    class FixtureResponse:
        status = 200

        def __init__(self, content: bytes):
            self.content = content
            self.remaining = content

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return "text/html; charset=utf-8"
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int):
            chunk, self.remaining = self.remaining[:size], self.remaining[size:]
            return chunk

        def close(self):
            return None

    def open_fixture(url: str, _headers, _timeout):
        calls.append(url)
        return FixtureResponse(fixtures[url])

    return open_fixture


def test_rbi_sgb_master_publishes_sanitized_rbi_notification_projections(
    tmp_path: Path,
) -> None:
    from market_data.package_e_run import collect_candidate
    from zoneinfo import ZoneInfo

    index_url = "https://www.rbi.org.in/scripts/bs_swarnabharat.aspx"
    notification_url = "https://www.rbi.org.in/Scripts/NotificationUser.aspx?Id=1234"
    index_raw = (
        b"<html><body><table><tr><td>Sovereign Gold Bond Scheme</td></tr>"
        b"<tr><td><a href='https://rbi.org.in/Scripts/NotificationUser.aspx?Id=1234&amp;Mode=0'>"
        b"Jan 01, 2024 Sovereign Gold Bond Scheme 2023-24 Series III</a></td></tr>"
        b"<tr><td><a href='https://www.rbi.org.in/Scripts/NotificationUser.aspx?Id=1235'>"
        b"Jan 01, 2016 Sovereign Gold Bonds 2016-17 Operational Guidelines</a></td></tr>"
        b"<tr><td><a href='https://www.rbi.org.in/Scripts/NotificationUser.aspx?Id=1236'>"
        b"Jan 01, 2015 Sovereign Gold Bonds, 2015-16</a></td></tr>"
        b"</table></body></html>"
    )
    notification_raw = (
        b"<html><body><table>"
        b"<tr><th>S. No.</th><th>Tranche</th><th>Subscription Period</th>"
        b"<th>Date of Issuance</th></tr>"
        b"<tr><td>1</td><td>2023-24 Series III</td><td>Dec 18-22, 2023</td>"
        b"<td>December 28, 2023</td></tr>"
        b"<tr><td>2.</td><td>2020-21 Series V</td><td>August 3-7, 2020</td>"
        b"<td>Aug 11, 2020</td></tr>"
        b"</table></body></html>"
    )
    excluded_url = "https://www.rbi.org.in/Scripts/NotificationUser.aspx?Id=1235"
    unresolved_url = "https://www.rbi.org.in/Scripts/NotificationUser.aspx?Id=1236"
    excluded_raw = b"<html><body><p>Operational guidelines for the scheme.</p></body></html>"
    unresolved_raw = (
        b"<html><body><p>It has been decided to shift the issue date from "
        b"November 26, 2015 to November 30, 2015.</p>"
        b"<table><tr><th>S. No.</th><th>Tranche</th><th>Subscription Period</th>"
        b"<th>Date of Issuance</th></tr><tr><td>1</td><td>2015-16 Series I</td>"
        b"<td>November 5-20, 2015</td><td>November 30, 2015</td></tr></table>"
        b"</body></html>"
    )
    fixtures = {
        index_url: index_raw,
        notification_url: notification_raw,
        excluded_url: excluded_raw,
        unresolved_url: unresolved_raw,
    }
    calls: list[str] = []
    today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
    candidate = collect_candidate(
        BlobStore(tmp_path / "rbi-sgb-cache"),
        lane="rbi_sgb_master",
        window=DateRange(RBI_SGB_MASTER_BASELINE_START, today),
        collector_commit="c" * 40,
        registry=REGISTRY,
        open_response=_rbi_sgb_response_fixtures(fixtures, calls),
    )
    assert calls == [index_url, notification_url, excluded_url, unresolved_url]
    assert candidate.manifest["source_ref"] == RBI_SGB_MASTER_PROJECTION_SOURCE_REF
    assert candidate.manifest["dataset_id"] == "sgb_master"
    assert all(member["content_type"] != "text/html" for member in candidate.manifest["members"])
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert len(rows) == 2
    by_date = {row["values"]["issue_date"]: row for row in rows}
    assert by_date["2023-12-28"]["values"]["isin"] is None
    assert by_date["2023-12-28"]["values"]["coupon_percent"] is None
    assert "subscription_period=Dec 18-22, 2023" in by_date["2023-12-28"]["values"]["terms"]
    assert "tranche=2020-21 Series V" in by_date["2020-08-11"]["values"]["terms"]
    assert "subscription_period=August 3-7, 2020" in by_date["2020-08-11"]["values"]["terms"]
    assert all("source page SHA-256" not in row["values"]["terms"] for row in rows)

    index_projection = json.loads(candidate.members["raw/rbi_sgb_notification_index.json"])
    assert [entry["document_id"] for entry in index_projection["entries"]] == [
        "1234",
        "1235",
        "1236",
    ]
    raw_path = "raw/rbi_sgb_notification_1234.json"
    page_projection = json.loads(candidate.members[raw_path])
    assert page_projection["source"]["source_sha256"] == sha256(notification_raw).hexdigest()
    assert page_projection["disposition"] == "issuance"
    excluded_projection = json.loads(candidate.members["raw/rbi_sgb_notification_1235.json"])
    assert excluded_projection["disposition"] == "excluded"
    unresolved_projection = json.loads(candidate.members["raw/rbi_sgb_notification_1236.json"])
    assert unresolved_projection["disposition"] == "unresolved"
    assert unresolved_projection["diagnostic_code"] == "RBI_SGB_NOTIFICATION_AMENDMENT"
    assert {item["code"] for item in candidate.manifest["errors"]} == {
        "RBI_SGB_NOTICE_EXCLUDED",
        "RBI_SGB_NOTICE_UNRESOLVED",
    }

    verify_rbi_sgb_master_candidate(candidate.manifest, candidate.members, REGISTRY)
    public = public_candidate(candidate, lane="rbi_sgb_master", registry=REGISTRY)
    assert public.manifest["delivery_host"] == "github"
    verify_rbi_sgb_master_candidate(public.manifest, public.members, REGISTRY)

    tampered = dict(candidate.members)
    changed_projection = json.loads(tampered[raw_path])
    changed_projection["tranches"][0]["label"] = "2023-24 Series IV"
    tampered[raw_path] = json.dumps(
        changed_projection, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode()
    with pytest.raises(CollectorError, match="RBI_SGB_MASTER_PROJECTION_MISMATCH"):
        verify_rbi_sgb_master_candidate(candidate.manifest, tampered, REGISTRY)


def test_rbi_sgb_master_explicit_recovery_window_is_capped_before_io(
    tmp_path: Path,
) -> None:
    from market_data.package_e_run import collect_candidate

    with pytest.raises(CollectorError, match="RBI_SGB_MASTER_RECOVERY_WINDOW"):
        collect_candidate(
            BlobStore(tmp_path / "cache"),
            lane="rbi_sgb_master",
            window=DateRange(date(2026, 11, 1), date(2026, 12, 1)),
            collector_commit="c" * 40,
            registry=REGISTRY,
            open_response=lambda *_args: pytest.fail(
                "overlong recovery must fail before network I/O"
            ),
        )


def _sgb_cashflow_seed_fixture() -> tuple[bytes, str]:
    from market_data import contracts_v1 as contract

    isin_prefix = "IN002023001"
    isin = next(
        candidate
        for check in "0123456789"
        if (candidate := isin_prefix + check) and _valid_isin(candidate, contract)
    )
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(
        ("Symbol", "Tranche", "ISIN", "Payment_Date", "Payment_Type", "Amount_Per_Gram")
    )
    writer.writerow(("SGB2023-24III", "2023-24 Series III", isin, "2024-06-30", "COUPON", "25.00"))
    writer.writerow(
        ("SGB2023-24III", "2023-24 Series III", isin, "2031-12-30", "REDEMPTION", "1000")
    )
    return output.getvalue().encode(), isin


def _valid_isin(value: str, contract) -> bool:
    try:
        contract.isin(value)
    except ValueError:
        return False
    return True


def test_sgb_cashflow_seed_lane_publishes_pinned_derived_rows_with_caveats(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from market_data import sgb_cashflow_package as package
    from market_data.package_e_run import collect_candidate

    raw, isin = _sgb_cashflow_seed_fixture()
    start, end = date(2024, 6, 30), date(2031, 12, 30)
    monkeypatch.setattr(package, "SGB_CASHFLOW_SEED_SIZE", len(raw))
    monkeypatch.setattr(package, "SGB_CASHFLOW_SEED_SHA256", sha256(raw).hexdigest())
    monkeypatch.setattr(package, "SGB_CASHFLOW_SEED_GIT_BLOB", _git_blob_sha1(raw))
    monkeypatch.setattr(package, "SGB_CASHFLOW_SEED_ROW_COUNT", 2)
    monkeypatch.setattr(package, "SGB_CASHFLOW_SEED_START", start)
    monkeypatch.setattr(package, "SGB_CASHFLOW_SEED_END", end)

    class FixtureResponse:
        status = 200

        def __init__(self) -> None:
            self.remaining = raw

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return "text/plain; charset=utf-8"
            if name == "Content-Length":
                return str(len(raw))
            return None

        def read1(self, size: int):
            chunk, self.remaining = self.remaining[:size], self.remaining[size:]
            return chunk

        def close(self) -> None:
            return None

    calls: list[str] = []

    def open_fixture(url: str, _headers, _timeout):
        calls.append(url)
        return FixtureResponse()

    candidate = collect_candidate(
        BlobStore(tmp_path / "sgb-cashflow-cache"),
        lane="sgb_cashflow_seed",
        window=DateRange(start, end),
        collector_commit="c" * 40,
        registry=REGISTRY,
        open_response=open_fixture,
    )
    assert len(calls) == 1
    assert candidate.manifest["source_ref"] == SGB_CASHFLOW_SEED_SOURCE_REF
    assert candidate.manifest["provider_id"] == "indian_market_historical_data"
    assert candidate.manifest["unit"] == "inr_per_gram"
    assert SGB_CASHFLOW_SEED_PIN_MEMBER in candidate.members
    pin = json.loads(candidate.members[SGB_CASHFLOW_SEED_PIN_MEMBER])
    assert pin["commit"] == SGB_CASHFLOW_SEED_COMMIT
    assert pin["sha256"] == sha256(raw).hexdigest()
    assert candidate.members[SGB_CASHFLOW_SEED_RAW_MEMBER] == raw

    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert len(rows) == 2
    assert all(row["subject"]["key"] == isin for row in rows)
    assert all(row["basis"] == "scheduled" for row in rows)
    assert all(row["data_class"] == "derived" for row in rows)
    assert all(row["quality"] == "warning" for row in rows)
    assert all(row["unit"] == "inr_per_gram" for row in rows)
    assert {row["values"]["cashflow_type"] for row in rows} == {"coupon", "redemption"}
    assert all(row["values"]["methodology"] for row in rows)

    verify_sgb_cashflow_seed_candidate(candidate.manifest, candidate.members, REGISTRY)
    public = public_candidate(candidate, lane="sgb_cashflow_seed", registry=REGISTRY)
    assert public.manifest["delivery_host"] == "github"
    verify_sgb_cashflow_seed_candidate(public.manifest, public.members, REGISTRY)

    single_day = collect_candidate(
        BlobStore(tmp_path / "sgb-cashflow-single-day-cache"),
        lane="sgb_cashflow_seed",
        window=DateRange(start, start),
        collector_commit="c" * 40,
        registry=REGISTRY,
        open_response=open_fixture,
    )
    single_day_rows = rows_from_jsonl(single_day.members[NORMALIZED_MEMBER])
    assert len(single_day_rows) == 1
    assert single_day_rows[0]["values"]["cashflow_type"] == "coupon"

    with pytest.raises(CollectorError, match="SGB_CASHFLOW_SEED_NO_ROWS_IN_WINDOW"):
        package.build_sgb_cashflow_seed_candidate(
            raw,
            requested=DateRange(date(2026, 1, 1), date(2026, 1, 30)),
            fetched_at=datetime(2026, 12, 5, tzinfo=UTC),
            created_at=datetime(2026, 12, 5, tzinfo=UTC),
            collector_commit="c" * 40,
            registry=REGISTRY,
        )

    tampered = dict(public.members)
    changed = rows_from_jsonl(tampered[NORMALIZED_MEMBER])
    changed[0]["values"]["amount"] = "999"
    tampered[NORMALIZED_MEMBER] = b"".join(encode(row) + b"\n" for row in changed)
    with pytest.raises(CollectorError, match="SGB_CASHFLOW_SEED_PROJECTION_MISMATCH"):
        verify_sgb_cashflow_seed_candidate(public.manifest, tampered, REGISTRY)


def test_sgb_cashflow_seed_operator_window_is_bounded_before_io(tmp_path: Path) -> None:
    from market_data.package_e_run import collect_candidate, default_collection_window

    assert default_collection_window("sgb_cashflow_seed", date(2026, 12, 5)) == DateRange(
        SGB_CASHFLOW_SEED_START, SGB_CASHFLOW_SEED_END
    )
    assert SGB_CASHFLOW_SEED_START == date(2016, 5, 30)
    assert SGB_CASHFLOW_SEED_END == date(2032, 2, 21)
    with pytest.raises(CollectorError, match="SGB_CASHFLOW_SEED_RECOVERY_WINDOW"):
        collect_candidate(
            BlobStore(tmp_path / "cache"),
            lane="sgb_cashflow_seed",
            window=DateRange(date(2026, 1, 1), date(2026, 1, 31)),
            collector_commit="c" * 40,
            registry=REGISTRY,
            open_response=lambda *_args: pytest.fail("reject long range before network I/O"),
        )


def _action_response_fixtures(fixtures: dict[str, bytes], calls: list[str]):
    class FixtureResponse:
        status = 200

        def __init__(self, content: bytes):
            self.content = content
            self.remaining = content

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return "application/json; charset=utf-8"
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int):
            content, self.remaining = self.remaining[:size], self.remaining[size:]
            return content

        def close(self):
            return None

    def open_fixture(url: str, _headers, _timeout):
        calls.append(url)
        return FixtureResponse(fixtures[url])

    return open_fixture


def test_nse_corporate_actions_keep_same_date_events_and_unknown_revision_status(
    tmp_path: Path,
) -> None:
    from market_data.package_e_run import collect_candidate

    requested = DateRange(date(2026, 12, 10), date(2026, 12, 12))
    url = (
        "https://www.nseindia.in/api/corporates-corporateActions?index=equities"
        "&from_date=10-12-2026&to_date=12-12-2026"
    )
    raw = encode(
        [
            {
                "symbol": "M&M",
                "comp": "Mahindra and Mahindra Limited",
                "isin": "INE234A01025",
                "series": "EQ",
                "exDate": "10-Dec-2026",
                "recDate": "11-Dec-2026",
                "subject": "Interim Dividend - Rs 10.00 Per Share",
            },
            {
                "symbol": "M&M",
                "isin": "INE234A01025",
                "series": "EQ",
                "exDate": "10-Dec-2026",
                "recDate": "11-Dec-2026",
                "subject": "Bonus issue in the ratio of 1:2",
            },
            {
                "symbol": "M&M",
                "isin": "INE234A01025",
                "series": "EQ",
                "exDate": "10-Dec-2026",
                "recDate": "11-Dec-2026",
                "subject": "Bonus issue in either ratio 1:2 or 2:5",
            },
            {
                "symbol": "M&M",
                "isin": "INE234A01025",
                "series": "EQ",
                "exDate": "12-Dec-2026",
                "recDate": "",
                "subject": "Cancelled dividend; rescheduled to 12-Dec-2026",
            },
        ]
    )
    calls: list[str] = []
    candidate = collect_candidate(
        BlobStore(tmp_path / "cache"),
        lane="nse_corporate_actions",
        window=requested,
        collector_commit="c" * 40,
        registry=REGISTRY,
        open_response=_action_response_fixtures({url: raw}, calls),
    )
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert calls == [url]
    assert len(rows) == 4
    assert len({row["observation_key"] for row in rows}) == 4
    dividend = next(row for row in rows if row["values"]["event_type"] == "dividend")
    bonus = next(
        row for row in rows if row["values"]["purpose"] == "Bonus issue in the ratio of 1:2"
    )
    ambiguous = next(row for row in rows if "either ratio" in row["values"]["purpose"])
    cancelled = next(row for row in rows if "Cancelled" in row["values"]["purpose"])
    assert dividend["values"]["amount"] == "10.00"
    assert dividend["values"]["currency"] == "INR"
    assert bonus["values"]["ratio"] == {"new": "1", "old": "2"}
    assert ambiguous["values"]["ratio"] is None
    assert cancelled["values"]["event_status"] == "unknown"
    assert all(row["revision"] == 0 and row["revision_status"] == "unknown" for row in rows)
    assert all(row["values"]["announced_on"] is None for row in rows)
    assert candidate.manifest["source_ref"] == NSE_CORPORATE_ACTIONS_SOURCE_REF
    assert candidate.members[NSE_CORPORATE_ACTIONS_RAW_MEMBER] == raw
    public = public_candidate(candidate, lane="nse_corporate_actions", registry=REGISTRY)
    verify_corporate_actions_candidate(public.manifest, public.members, REGISTRY)
    assert public.manifest["provider_id"] == "nse"

    tampered = dict(candidate.members)
    tampered[NORMALIZED_MEMBER] = tampered[NORMALIZED_MEMBER].replace(
        b"event_status", b"event_statux", 1
    )
    with pytest.raises(SourcePublicationError, match="SOURCE_EVIDENCE_VERIFICATION_FAILED"):
        public_candidate(
            CandidatePackage(candidate.manifest, tampered),
            lane="nse_corporate_actions",
            registry=REGISTRY,
        )


def test_bse_corporate_actions_keep_forthcoming_rows_outside_query_window(
    tmp_path: Path,
) -> None:
    from market_data.package_e_run import collect_candidate

    requested = DateRange(date(2026, 11, 16), date(2026, 11, 19))
    url = (
        "https://api.bseindia.com/BseIndiaAPI/api/DefaultData/w?"
        "ddlcategorys=E&ddlindustrys=&segment=0&strSearch=D"
        "&Fdate=20261116&TDate=20261119"
    )
    raw = encode(
        [
            {
                "scrip_code": 544448,
                "short_name": "SYNTHA",
                "Ex_date": "23 Nov 2026",
                "Purpose": "Interim Dividend - Rs. - 0.0200",
                "RD_Date": "23 Nov 2026",
                "BCRD_FROM": "",
                "BCRD_TO": "",
                "ND_START_DATE": "23 Nov 2026",
                "ND_END_DATE": "23 Nov 2026",
                "payment_date": "",
                "exdate": "20261123",
                "long_name": "Synthetic A Ltd",
            },
            {
                "scrip_code": "500002",
                "short_name": "SYNTHB",
                "Ex_date": "10 Dec 2026",
                "Purpose": "Bonus issue in ratio 1:1",
                "RD_Date": "10 Dec 2026",
                "payment_date": "",
                "exdate": "20261210",
            },
        ]
    )
    calls: list[str] = []
    candidate = collect_candidate(
        BlobStore(tmp_path / "cache"),
        lane="bse_corporate_actions",
        window=requested,
        collector_commit="c" * 40,
        registry=REGISTRY,
        open_response=_action_response_fixtures({url: raw}, calls),
    )
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    partition = candidate.manifest["partitions"][0]
    assert calls == [url]
    assert len(rows) == 2
    assert {row["values"]["ex_date"] for row in rows} == {
        "2026-11-23",
        "2026-12-10",
    }
    assert partition["expected_range"] == {
        "start": "2026-11-16",
        "end": "2026-12-10",
    }
    assert partition["missing"] == [{"start": "2026-11-16", "end": "2026-11-19"}]
    assert partition["state"] == "partial"
    assert all(row["values"]["event_status"] == "unknown" for row in rows)
    assert all(row["values"]["payment_date"] is None for row in rows)
    assert rows[0]["values"]["amount"] is None
    assert candidate.manifest["source_ref"] == BSE_CORPORATE_ACTIONS_SOURCE_REF
    request_member = candidate.members[BSE_CORPORATE_ACTIONS_REQUEST_MEMBER]
    assert json.loads(request_member)["query_window"] == requested.fields()
    assert candidate.members[BSE_CORPORATE_ACTIONS_RAW_MEMBER] == raw
    verify_corporate_actions_candidate(candidate.manifest, candidate.members, REGISTRY)
    assert candidate.manifest["acquisition_route"] == "local_direct"
    assert candidate.manifest["delivery_host"] == "local"
    assert candidate.manifest["classification"] == "private_market"
    with pytest.raises(SourcePublicationError, match="SOURCE_LANE_LOCAL_ONLY"):
        public_candidate(candidate, lane="bse_corporate_actions", registry=REGISTRY)


@pytest.mark.parametrize(
    ("lane", "window", "url", "bad_body"),
    [
        (
            "nse_corporate_actions",
            DateRange(date(2026, 12, 4), date(2026, 12, 4)),
            "https://www.nseindia.in/api/corporates-corporateActions?index=equities"
            "&from_date=04-12-2026&to_date=04-12-2026",
            b"[]",
        ),
        (
            "nse_corporate_actions",
            DateRange(date(2026, 12, 4), date(2026, 12, 4)),
            "https://www.nseindia.in/api/corporates-corporateActions?index=equities"
            "&from_date=04-12-2026&to_date=04-12-2026",
            b"{bad json",
        ),
        (
            "bse_corporate_actions",
            DateRange(date(2026, 12, 4), date(2026, 12, 4)),
            "https://api.bseindia.com/BseIndiaAPI/api/DefaultData/w?"
            "ddlcategorys=E&ddlindustrys=&segment=0&strSearch=D"
            "&Fdate=20261204&TDate=20261204",
            b"[]",
        ),
        (
            "bse_corporate_actions",
            DateRange(date(2026, 12, 4), date(2026, 12, 4)),
            "https://api.bseindia.com/BseIndiaAPI/api/DefaultData/w?"
            "ddlcategorys=E&ddlindustrys=&segment=0&strSearch=D"
            "&Fdate=20261204&TDate=20261204",
            b"{bad json",
        ),
    ],
)
def test_corporate_action_empty_or_malformed_json_is_rejected(
    tmp_path: Path, lane: str, window: DateRange, url: str, bad_body: bytes
) -> None:
    from market_data.package_e_run import collect_candidate

    with pytest.raises(FetchError, match="INVALID_RESPONSE"):
        collect_candidate(
            BlobStore(tmp_path / lane),
            lane=lane,
            window=window,
            collector_commit="c" * 40,
            registry=REGISTRY,
            open_response=_action_response_fixtures({url: bad_body}, []),
        )


@pytest.mark.parametrize("lane", ["nse_corporate_actions", "bse_corporate_actions"])
def test_corporate_action_operator_window_is_limited_to_30_calendar_days(
    tmp_path: Path, lane: str
) -> None:
    from market_data.package_e_run import collect_candidate

    start = date(2026, 11, 1)
    with pytest.raises(CollectorError, match="CORPORATE_ACTIONS_RECOVERY_WINDOW"):
        collect_candidate(
            BlobStore(tmp_path / lane),
            lane=lane,
            window=DateRange(start, start + timedelta(days=30)),
            collector_commit="c" * 40,
            registry=REGISTRY,
            open_response=lambda *_args: pytest.fail("invalid range must fail before network I/O"),
        )


def test_nse_equity_master_collector_rebuilds_verbatim_symbols_from_csv(
    tmp_path: Path,
) -> None:
    class FixtureResponse:
        status = 200

        def __init__(self) -> None:
            self.content = NSE_EQUITY_MASTER_CSV

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return "text/csv; charset=utf-8"
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int):
            content, self.content = self.content[:size], self.content[size:]
            return content

        def close(self):
            return None

    calls: list[str] = []

    def open_fixture(url: str, _headers, _timeout):
        calls.append(url)
        return FixtureResponse()

    today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
    candidate = collect_candidate(
        BlobStore(tmp_path / "cache"),
        lane="nse_equity_master",
        window=DateRange(today, today),
        collector_commit="c" * 40,
        registry=REGISTRY,
        open_response=open_fixture,
    )
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert calls == [NSE_EQUITY_MASTER_URL]
    assert {row["values"]["symbol"] for row in rows} == {"M&M", "TESTCO"}
    assert all(row["values"]["effective_from"] is None for row in rows)
    assert REGISTRY["dataset_fields"]["equity_master"][-1].find("symbol:text") >= 0
    verify_nse_equity_master_candidate(candidate.manifest, candidate.members, REGISTRY)
    public = public_candidate(candidate, lane="nse_equity_master", registry=REGISTRY)
    assert public.manifest["classification"] == "public_eligible"

    tampered = dict(candidate.members)
    tampered[NORMALIZED_MEMBER] = tampered[NORMALIZED_MEMBER].replace(b"M&M", b"OTHER")
    with pytest.raises(SourcePublicationError, match="SOURCE_EVIDENCE_VERIFICATION_FAILED"):
        public_candidate(
            CandidatePackage(candidate.manifest, tampered),
            lane="nse_equity_master",
            registry=REGISTRY,
        )


def test_nse_equity_master_rejects_bad_schema_duplicates_and_history(tmp_path: Path) -> None:
    def open_unexpected(*_args):
        pytest.fail("unavailable historical requests must fail before network acquisition")

    today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
    with pytest.raises(CollectorError, match="NSE_EQUITY_MASTER_CURRENT_SNAPSHOT_ONLY"):
        collect_nse_equity_master_candidate(
            BlobStore(tmp_path / "cache"),
            requested=DateRange(today - timedelta(days=1), today - timedelta(days=1)),
            collector_commit="c" * 40,
            registry=REGISTRY,
            open_response=open_unexpected,
        )
    from market_data.nse_equity_master_package import parse_nse_equity_master

    with pytest.raises(CollectorError, match="NSE_EQUITY_MASTER_SCHEMA_MISMATCH"):
        parse_nse_equity_master(b"SYMBOL,OTHER\nABC,Company\n")
    with pytest.raises(CollectorError, match="NSE_EQUITY_MASTER_DUPLICATE_LISTING"):
        parse_nse_equity_master(
            NSE_EQUITY_MASTER_CSV + NSE_EQUITY_MASTER_CSV.splitlines()[1] + b"\n"
        )


def test_trendlyne_profile_and_ter_rows_keep_unknown_fields_null() -> None:
    profiles = build_test_trendlyne_candidate(
        "trendlyne_profiles",
        DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
    )
    profile_rows = rows_from_jsonl(profiles.members[NORMALIZED_MEMBER])
    assert len(profile_rows) == 1
    assert profile_rows[0]["values"] == {
        "manager": None,
        "manager_from": None,
        "manager_to": None,
        "load_terms": "1% if redeemed within one year",
        "minimum_inr": "5000",
        "effective_date": None,
    }
    verify_trendlyne_profile_candidate(profiles.manifest, profiles.members, REGISTRY)
    ter = build_test_trendlyne_candidate(
        "trendlyne_ter",
        DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
    )
    for candidate, lane in (
        (profiles, "trendlyne_profiles"),
        (ter, "trendlyne_ter"),
    ):
        assert candidate.manifest["acquisition_route"] == "local_direct"
        assert candidate.manifest["delivery_host"] == "local"
        assert candidate.manifest["classification"] == "private_market"
        with pytest.raises(SourcePublicationError, match="SOURCE_LANE_LOCAL_ONLY"):
            public_candidate(candidate, lane=lane, registry=REGISTRY)

    ter_rows = rows_from_jsonl(ter.members[NORMALIZED_MEMBER])
    assert len(ter_rows) == 1
    assert ter_rows[0]["values"] == {"ter": "0.75", "plan": "Direct", "option": None}
    verify_trendlyne_ter_candidate(ter.manifest, ter.members, REGISTRY)
    assert all(member["content_type"] != "text/html" for member in ter.manifest["members"])


def test_trendlyne_page_projection_drops_unapproved_nested_fields() -> None:
    page = trendlyne_projections()[2]
    assert set(page["mfobj"]) == {
        "pk",
        "scheme_code",
        "isin",
        "netexpenseratio",
        "plan",
        "option",
    }
    assert page["opinfo"] == [
        {
            "items": [
                ["Exit Loads", "1% if redeemed within one year"],
                ["Min. Initial Purchase", "₹5,000"],
            ]
        }
    ]
    assert page["holdings"][0][1]["tableData"][0][2] == {"name": "Example Company"}
    assert b"not-public" not in encode(page)
    assert b"security_pk" not in encode(page)


def test_trendlyne_next_data_page_layout_projects_live_shape() -> None:
    projections = trendlyne_projections()
    discovery = next(item for item in projections if item["kind"] == "discovery")
    page_payload = {
        "mfobj": {
            "pk": 1234,
            "scheme_code": "1001",
            "isin": "INF846K01859",
            "netexpenseratio": "0.75",
            "plans": [
                {"pk": 1234, "isDirect": True},
                {"pk": 1235, "isDirect": False},
            ],
            "internal_debug": "not-public",
        },
        "holdingDate": "30 Nov, 2026",
        "opinfo": [
            {
                "items": [
                    ["Manager", "Example Manager"],
                    ["Exit Loads", "1% if redeemed within one year"],
                    ["Min. Initial Purchase", "₹5,000"],
                    ["Internal debug", "not-public"],
                ]
            }
        ],
        "holdings": [
            [
                "Equity",
                {
                    "tableHeaders": [
                        {"name": "Value as of 30 Nov, 2026"},
                        {"name": "% of Net Assets"},
                        {"name": "Security Name"},
                    ],
                    "tableData": [
                        [
                            "1,234.50",
                            "2.5",
                            {"name": "Example Company", "security_pk": 9981},
                        ]
                    ],
                },
            ]
        ],
    }
    raw = (
        "<!doctype html><html><body>"
        '<script id="__NEXT_DATA__" type="application/json">'
        + json.dumps({"props": {"pageProps": {"page": page_payload}}})
        + "</script></body></html>"
    ).encode()
    page = trendlyne_page_projection(
        raw,
        source_url=TRENDLYNE_SCHEME_URL,
        seed=discovery["schemes"][0],
        discovery=discovery,
        fetched_at=TRENDLYNE_FETCHED_AT,
    )
    assert page["mfobj"] == {
        "pk": 1234,
        "scheme_code": "1001",
        "isin": "INF846K01859",
        "netexpenseratio": "0.75",
        "plan": "Direct",
        "option": None,
    }
    assert page["holding_date"] == "30 Nov, 2026"
    assert page["opinfo"] == [
        {
            "items": [
                ["Manager", "Example Manager"],
                ["Exit Loads", "1% if redeemed within one year"],
                ["Min. Initial Purchase", "₹5,000"],
            ]
        }
    ]
    assert b"not-public" not in encode(page)
    assert b"security_pk" not in encode(page)


def test_trendlyne_ter_without_a_plan_is_not_normalized() -> None:
    projections = trendlyne_projections()
    page = next(item for item in projections if item["kind"] == "scheme_page")
    page["mfobj"]["plan"] = None
    with pytest.raises(CollectorError, match="TRENDLYNE_TER_PLAN_UNAVAILABLE"):
        build_test_trendlyne_candidate(
            "trendlyne_ter",
            DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
            projections,
        )


def test_trendlyne_holdings_use_source_month_and_summary_basis() -> None:
    requested = DateRange(date(2026, 11, 1), date(2026, 11, 30))
    candidate = build_test_trendlyne_candidate("trendlyne_holdings", requested)
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert len(rows) == 1
    assert rows[0]["observed"] == {"start": "2026-11-01", "end": "2026-11-30"}
    assert rows[0]["basis"] == "summary"
    assert rows[0]["values"]["value"] == "1234.50"
    assert rows[0]["values"]["weight_percent"] == "2.5"
    assert rows[0]["values"]["isin"] is None
    verify_trendlyne_holdings_candidate(candidate.manifest, candidate.members, REGISTRY)
    assert candidate.manifest["acquisition_route"] == "local_direct"
    assert candidate.manifest["delivery_host"] == "local"
    assert candidate.manifest["classification"] == "private_market"
    with pytest.raises(SourcePublicationError, match="SOURCE_LANE_LOCAL_ONLY"):
        public_candidate(candidate, lane="trendlyne_holdings", registry=REGISTRY)
    assert all(member["content_type"] != "text/html" for member in candidate.manifest["members"])


def test_trendlyne_holdings_weight_ignores_month_change_percent_header() -> None:
    projections = trendlyne_projections()
    page = next(item for item in projections if item["kind"] == "scheme_page")
    table = page["holdings"][0][1]
    table["tableHeaders"] = [
        {"name": "Value as of 30 Nov, 2026"},
        {"name": "% of Total Holding"},
        {"name": "Security Name"},
        {"name": "Month Change in Shares %"},
    ]
    table["tableData"] = [["1,234.50", "2.5", {"name": "Example Company"}, "1.0"]]
    candidate = build_test_trendlyne_candidate(
        "trendlyne_holdings",
        DateRange(date(2026, 11, 1), date(2026, 11, 30)),
        projections,
    )
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert len(rows) == 1
    assert rows[0]["values"]["value"] == "1234.50"
    assert rows[0]["values"]["weight_percent"] == "2.5"


def test_trendlyne_holdings_page_date_fallback_is_reported() -> None:
    projections = trendlyne_projections()
    page = next(item for item in projections if item["kind"] == "scheme_page")
    page["holdings"][0][1]["tableHeaders"][0]["name"] = "Reported value"
    candidate = build_test_trendlyne_candidate(
        "trendlyne_holdings",
        DateRange(date(2026, 11, 1), date(2026, 11, 30)),
        projections,
    )
    assert any(
        error["code"] == "TRENDLYNE_HOLDINGS_PAGE_DATE_USED"
        for error in candidate.manifest["errors"]
    )
    verify_trendlyne_holdings_candidate(candidate.manifest, candidate.members, REGISTRY)


def test_trendlyne_verifier_rebuilds_normalized_projection_and_rejects_tampering() -> None:
    candidate = build_test_trendlyne_candidate(
        "trendlyne_ter",
        DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
    )
    verify_trendlyne_ter_candidate(candidate.manifest, candidate.members, REGISTRY)
    members = dict(candidate.members)
    projections = [json.loads(line) for line in members[TRENDLYNE_PROJECTION_MEMBER].splitlines()]
    page = next(item for item in projections if item["kind"] == "scheme_page")
    page["mfobj"]["netexpenseratio"] = "0.80"
    members[TRENDLYNE_PROJECTION_MEMBER] = b"".join(encode(item) + b"\n" for item in projections)
    with pytest.raises(CollectorError, match="TRENDLYNE_SOURCE_PROJECTION_MISMATCH"):
        verify_trendlyne_ter_candidate(candidate.manifest, members, REGISTRY)


def test_trendlyne_index_and_page_failures_remain_explicit() -> None:
    projections = trendlyne_projections()
    discovery_url = str(projections[1]["source_url"])
    failed_index_url = (
        "https://trendlyne.com/mutual-fund/getMFdata/?"
        + TRENDLYNE_TAB_QUERY_TEMPLATES["Debt"].format(amc_id=101)
    )
    projections.extend(
        [
            {
                "schema_version": 1,
                "kind": "failed_index",
                "source_url": failed_index_url,
                "error_code": "UPSTREAM_UNAVAILABLE",
                "attempt_count": 3,
                "amc_id": 101,
                "tab": "Debt",
                "scheme_code": None,
            },
            {
                "schema_version": 1,
                "kind": "failed_page",
                "source_url": TRENDLYNE_SCHEME_URL.replace("1234", "5678"),
                "error_code": "NOT_FOUND",
                "attempt_count": 1,
                "amc_id": 101,
                "tab": "Equity",
                "scheme_code": "1002",
            },
        ]
    )
    assert discovery_url.endswith(TRENDLYNE_TAB_QUERY_TEMPLATES["Equity"].format(amc_id=101))
    candidate = build_test_trendlyne_candidate(
        "trendlyne_profiles",
        DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
        projections,
    )
    errors = {item["code"]: item for item in candidate.manifest["errors"]}
    assert errors["TRENDLYNE_INDEX_REQUEST_FAILURES"]["attempt_count"] == 3
    assert errors["TRENDLYNE_SCHEME_PAGE_FAILURES"]["attempt_count"] == 1
    verify_trendlyne_profile_candidate(candidate.manifest, candidate.members, REGISTRY)


def test_amfi_scheme_master_uses_latest_explicit_source_date() -> None:
    raw = (
        b"Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;"
        b"Scheme Name;Net Asset Value;Date\n"
        b"Open Ended Schemes(Debt Scheme)\nExample Mutual Fund\n"
        b"101;;;Income Scheme;10.5;02-Dec-2026\n"
        b"202;;;Other Scheme;11.25;03-Dec-2026\n"
    )
    timestamp = datetime(2026, 12, 4, tzinfo=UTC)
    candidate = build_amfi_scheme_master_candidate(
        raw,
        DateRange(date(2026, 12, 4), date(2026, 12, 4)),
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )

    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert {row["observed"]["start"] for row in rows} == {"2026-12-03"}
    assert candidate.manifest["partitions"][0]["expected_range"] == {
        "start": "2026-12-03",
        "end": "2026-12-03",
    }
    verify_amfi_scheme_master_candidate(candidate.manifest, candidate.members, REGISTRY)
    assert (
        public_candidate(candidate, lane="amfi_scheme_master", registry=REGISTRY).manifest[
            "classification"
        ]
        == "public_eligible"
    )


def test_amfi_scheme_master_requires_a_source_date_not_after_capture() -> None:
    raw = (
        b"Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;"
        b"Scheme Name;Net Asset Value;Date\n"
        b"Open Ended Schemes(Debt Scheme)\nExample Mutual Fund\n"
        b"101;;;Income Scheme;10.5;05-Dec-2026\n"
    )
    timestamp = datetime(2026, 12, 4, tzinfo=UTC)
    with pytest.raises(CollectorError, match="SOURCE_DATE_UNAVAILABLE"):
        build_amfi_scheme_master_candidate(
            raw,
            DateRange(date(2026, 12, 4), date(2026, 12, 4)),
            fetched_at=timestamp,
            created_at=timestamp,
            collector_commit="b" * 40,
            registry=REGISTRY,
        )


def test_amfi_benchmark_category_join_preserves_all_declared_names() -> None:
    candidate = benchmark_candidate()
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert {(row["subject"]["key"], row["values"]["benchmark_name"]) for row in rows} == {
        ("1001", "Nifty 100"),
        ("1001", "BSE 100"),
        ("1002", "CRISIL Composite Bond Fund Index"),
    }
    assert all(row["values"]["benchmark_id"] is None for row in rows)
    assert all(row["values"]["effective_date"] is None for row in rows)
    assert all(row["values"]["benchmark_basis"] == "curated_category_join" for row in rows)
    assert candidate.manifest["basis"] == "curated"
    assert candidate.manifest["partitions"][0]["state"] == "partial"
    assert any(
        error["code"] == "AMFI_BENCHMARK_SCHEME_CATEGORY_UNMATCHED"
        for error in candidate.manifest["errors"]
    )
    assert candidate.members[AMFI_SCHEME_DATA_MEMBER] == RAW_SCHEME_DATA
    assert AMFI_BENCHMARK_PROVENANCE_MEMBER in candidate.members
    assert all(member["content_type"] != "text/html" for member in candidate.manifest["members"])
    verify_amfi_benchmark_map_candidate(candidate.manifest, candidate.members, REGISTRY)
    public = public_candidate(candidate, lane="amfi_benchmark_map", registry=REGISTRY)
    assert public.manifest["dataset_id"] == "mf_benchmark_map"
    assert public.manifest["provider_id"] == "amfi"
    assert public.manifest["acquisition_route"] == "github"


def test_amfi_benchmark_short_category_labels_join_scheme_category_names() -> None:
    html = b"""
    <table>
      <thead><tr><th>Category</th><th>Sub-Category</th><th>Benchmark Index</th></tr></thead>
      <tbody>
        <tr><td>Equity</td><td>Large Cap Fund</td><td>Nifty 100</td></tr>
        <tr><td>Debt</td><td>Banking &amp; PSU Fund</td><td>CRISIL Banking &amp; PSU Index</td></tr>
      </tbody>
    </table>
    """
    projections = {
        tab: benchmark_page_projection(html, tab=tab) for tab in AMFI_BENCHMARK_PAGE_TABS
    }
    timestamp = datetime(2026, 12, 4, 4, tzinfo=UTC)

    candidate = build_amfi_benchmark_map_candidate(
        RAW_SCHEME_DATA,
        projections,
        DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )

    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert {(row["subject"]["key"], row["values"]["benchmark_name"]) for row in rows} == {
        ("1001", "Nifty 100"),
        ("1002", "CRISIL Banking & PSU Index"),
    }


def test_amfi_benchmark_nextjs_projection_preserves_declared_indexes() -> None:
    payload = {
        "allBenchmarkData": {
            "equity": [
                {
                    "Category": "Equity Schemes",
                    "FundCategory": "Large Cap Fund",
                    "NSEIndexName": "Nifty 100",
                    "BSEIndex": "BSE 100",
                    "CRISILIndexName": "CRISIL Large Cap Index",
                }
            ]
        }
    }
    frame = json.dumps(payload)
    html = f"<script>self.__next_f.push([1,{json.dumps(frame)}])</script>".encode()
    projection = json.loads(benchmark_page_projection(html, tab="equitySchemes"))
    assert projection["categories"] == [
        {
            "category": "Equity Schemes",
            "subcategory": "Large Cap Fund",
            "benchmarks": [
                {"name": "BSE 100", "source_column": "BSEIndex"},
                {"name": "CRISIL Large Cap Index", "source_column": "CRISILIndexName"},
                {"name": "Nifty 100", "source_column": "NSEIndexName"},
            ],
        }
    ]


def test_amfi_benchmark_rsc_projection_selects_the_requested_tab() -> None:
    payload = {
        "tabs": [
            {"tabName": "Debt Schemes", "tabId": 1},
            {"tabName": "Debt - Sectoral", "tabId": 2},
            {"tabName": "Equity - Schemes", "tabId": 3},
        ],
        "tabsData": {
            "1": [
                {
                    "Category": "Debt",
                    "FundCategory": "Overnight Fund",
                    "NSEIndexName": "NIFTY 1D Rate Index",
                }
            ],
            "2": [
                {
                    "Category": "Debt",
                    "FundCategory": "Financial Services",
                    "NSEIndexName": "NIFTY Financial Services Debt Index",
                }
            ],
            "3": [
                {
                    "Category": "Equity",
                    "FundCategory": "Large Cap Fund",
                    "BSEIndex": "BSE 100",
                }
            ],
        },
    }
    frame = json.dumps(payload)
    html = f"<script>self.__next_f.push([1,{json.dumps(frame)}])</script>".encode()

    projection = json.loads(benchmark_page_projection(html, tab="equitySchemes"))

    assert projection["categories"] == [
        {
            "category": "Equity",
            "subcategory": "Large Cap Fund",
            "benchmarks": [{"name": "BSE 100", "source_column": "BSEIndex"}],
        }
    ]


def test_amfi_benchmark_missing_scheme_category_is_reported() -> None:
    raw = (
        b"AMC,Code,Scheme Name,Scheme Type,Scheme Category\n"
        b"Example AMC,1001,Large Fund,Open Ended,Equity Scheme - Large Cap Fund\n"
        b"Example AMC,1002,Unknown Fund,Open Ended,\n"
    )
    candidate = build_amfi_benchmark_map_candidate(
        raw,
        benchmark_projections(),
        DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
        fetched_at=datetime(2026, 12, 4, 4, tzinfo=UTC),
        created_at=datetime(2026, 12, 4, 4, tzinfo=UTC),
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert {row["subject"]["key"] for row in rows} == {"1001"}
    unmatched = next(
        error
        for error in candidate.manifest["errors"]
        if error["code"] == "AMFI_BENCHMARK_SCHEME_CATEGORY_UNMATCHED"
    )
    assert "1 scheme(s)" in unmatched["message"]


def test_amfi_benchmark_ambiguous_scheme_category_is_rejected() -> None:
    raw = (
        b"AMC,Code,Scheme Name,Scheme Type,Scheme Category\n"
        b"Example AMC,1001,One Fund,Open Ended,Equity Scheme - Large Cap Fund\n"
        b"Example AMC,1001,One Fund,Open Ended,Debt Scheme - Banking & PSU Fund\n"
    )
    with pytest.raises(CollectorError, match="AMFI_BENCHMARK_SCHEME_CATEGORY_AMBIGUOUS"):
        build_amfi_benchmark_map_candidate(
            raw,
            benchmark_projections(),
            DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
            fetched_at=datetime(2026, 12, 4, 4, tzinfo=UTC),
            created_at=datetime(2026, 12, 4, 4, tzinfo=UTC),
            collector_commit="b" * 40,
            registry=REGISTRY,
        )


def test_amfi_benchmark_source_projection_tampering_is_rejected() -> None:
    original = benchmark_candidate()
    members = dict(original.members)
    path = "raw/amfi_benchmark_equitySchemes.json"
    projection = json.loads(members[path])
    projection["categories"][0]["benchmarks"][0]["name"] = "Tampered Index"
    members[path] = encode(projection)
    with pytest.raises(CollectorError, match="AMFI_BENCHMARK_RAW_MISMATCH"):
        verify_amfi_benchmark_map_candidate(original.manifest, members, REGISTRY)


def test_amfi_benchmark_snapshot_identity_ignores_fetch_timestamps() -> None:
    first = public_candidate(benchmark_candidate(), lane="amfi_benchmark_map", registry=REGISTRY)
    later = public_candidate(
        benchmark_candidate(fetched_at=datetime(2026, 12, 4, 8, tzinfo=UTC)),
        lane="amfi_benchmark_map",
        registry=REGISTRY,
    )
    assert first.manifest["snapshot_id"] == later.manifest["snapshot_id"]
    assert first.manifest["created_at"] != later.manifest["created_at"]
    assert first.manifest["fetched_at"] != later.manifest["fetched_at"]


def test_amfi_benchmark_transport_allows_only_fixed_routes() -> None:
    hosts = frozenset({"portal.amfiindia.com", "www.amfiindia.com"})
    assert (
        _trusted_host(
            "https://portal.amfiindia.com/DownloadSchemeData_Po.aspx?mf=0",
            hosts,
            package_e_query="amfi_scheme_data",
        )
        == "portal.amfiindia.com"
    )
    with pytest.raises(FetchError, match="UNTRUSTED_URL"):
        _trusted_host(
            "https://portal.amfiindia.com/DownloadSchemeData_Po.aspx?mf=1",
            hosts,
            package_e_query="amfi_scheme_data",
        )
    with pytest.raises(FetchError, match="UNTRUSTED_URL"):
        _trusted_host(
            "https://www.amfiindia.com/otherdata/listofbenchmarkindices?tab=unknown",
            hosts,
            package_e_query="amfi_benchmark_equity",
        )


def test_trendlyne_transport_allows_only_fixed_dynamic_routes() -> None:
    hosts = frozenset({"trendlyne.com"})
    equity_query = TRENDLYNE_TAB_QUERY_TEMPLATES["Equity"].format(amc_id=101)
    equity_url = f"https://trendlyne.com/mutual-fund/getMFdata/?{equity_query}"
    assert (
        _trusted_host(
            equity_url,
            hosts,
            package_e_query="trendlyne_mf_index_equity",
        )
        == "trendlyne.com"
    )
    assert (
        _trusted_host(
            TRENDLYNE_SCHEME_URL,
            hosts,
            package_e_query="trendlyne_scheme_page",
        )
        == "trendlyne.com"
    )
    assert (
        _trusted_host(
            TRENDLYNE_AMC_URL,
            hosts,
            package_e_query="trendlyne_amc_index",
        )
        == "trendlyne.com"
    )
    for url, route in [
        (
            equity_url.replace("amc=101", "amc=0"),
            "trendlyne_mf_index_equity",
        ),
        (
            equity_url.replace("category=Multi+%26+Flexi-Cap", "category=Injected"),
            "trendlyne_mf_index_equity",
        ),
        (
            "https://trendlyne.com/mutual-fund/nav/0/sample-scheme/",
            "trendlyne_scheme_page",
        ),
        (
            "https://trendlyne.com/mutual-fund/amc/102/other-amc/",
            "trendlyne_amc_index",
        ),
    ]:
        with pytest.raises(FetchError, match="UNTRUSTED_URL"):
            _trusted_host(url, hosts, package_e_query=route)


def test_trendlyne_transport_uses_chrome_profile_without_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from curl_cffi import requests

    calls: dict[str, object] = {}

    class Response:
        status_code = 200
        headers = {}

        def iter_content(self, **_kwargs):
            return iter((b"public-page",))

        def close(self):
            return None

    def fake_get(url: str, **kwargs):
        calls["url"] = url
        calls.update(kwargs)
        return Response()

    monkeypatch.setattr(requests, "get", fake_get)
    with trendlyne_response(TRENDLYNE_SCHEME_URL, {"Accept": "text/html"}, 5) as response:
        assert response.read1(64) == b"public-page"

    assert calls["url"] == TRENDLYNE_SCHEME_URL
    assert calls["impersonate"] == "chrome"
    assert calls["allow_redirects"] is False
    headers = calls["headers"]
    assert headers["Accept"] == "text/html"
    assert headers["Referer"] == "https://trendlyne.com/"
    assert not {"Cookie", "Authorization", "Proxy-Authorization"} & set(headers)
    with pytest.raises(FetchError, match="UNTRUSTED_URL"):
        with trendlyne_response("https://example.test/mutual-fund/nav/1/x/", {}, 5):
            pass


def test_trendlyne_waf_challenge_is_not_retried_as_success(tmp_path: Path) -> None:
    class Challenge:
        status = 405

        def getheader(self, name: str):
            return "captcha" if name.lower() == "x-amzn-waf-action" else None

        def read1(self, _size: int):
            return b""

        def close(self):
            return None

    def open_challenge(*_args, **_kwargs):
        from contextlib import contextmanager

        @contextmanager
        def opened():
            yield Challenge()

        return opened()

    downloader = Downloader(
        BlobStore(tmp_path),
        frozenset({"trendlyne.com"}),
        open_response=open_challenge,
    )
    with pytest.raises(FetchError, match="UPSTREAM_CHALLENGE") as error:
        downloader.fetch(
            TRENDLYNE_SCHEME_URL,
            "text/html",
            limit=1024,
            validate=lambda _path: None,
            package_e_query="trendlyne_scheme_page",
        )
    assert error.value.status == 405
    assert not error.value.retryable


def test_trendlyne_collection_uses_default_chrome_transport(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from market_data import package_e_run

    sentinel = lambda *_args, **_kwargs: None
    seen: dict[str, object] = {}
    monkeypatch.setattr(package_e_run, "trendlyne_response", sentinel)

    def collect(_store, _lane, _window, **kwargs):
        seen.update(kwargs)
        return None

    monkeypatch.setattr(package_e_run, "collect_trendlyne_candidate", collect)
    window = DateRange(date(2026, 12, 14), date(2026, 12, 14))
    collect_candidate(
        BlobStore(tmp_path),
        lane="trendlyne_profiles",
        window=window,
        collector_commit="a" * 40,
        registry=REGISTRY,
    )
    assert seen["open_response"] is sentinel
    custom = lambda *_args, **_kwargs: None
    collect_candidate(
        BlobStore(tmp_path),
        lane="trendlyne_profiles",
        window=window,
        collector_commit="a" * 40,
        registry=REGISTRY,
        open_response=custom,
    )
    assert seen["open_response"] is custom


def test_workflow_schedule_is_lane_specific_and_excludes_local_only_lanes() -> None:
    import re

    from market_data.source_schedule import (
        WORKFLOW_LANE_SCHEDULES,
        workflow_crons,
        workflow_matrix,
    )
    from market_data.source_publication import SOURCE_LANES

    workflow = (
        Path(__file__).resolve().parents[1] / ".github/workflows/market-data-current.yml"
    ).read_text(encoding="utf-8")
    publishable = {lane for lane, spec in SOURCE_LANES.items() if not spec.local_only}
    local_only = {lane for lane, spec in SOURCE_LANES.items() if spec.local_only}
    assert set(WORKFLOW_LANE_SCHEDULES) == publishable
    assert not (set(WORKFLOW_LANE_SCHEDULES) & local_only)
    for lane in local_only:
        assert lane not in workflow
    for lane, schedule in WORKFLOW_LANE_SCHEDULES.items():
        assert schedule["cadence"] in {"daily", "weekly", "monthly"}
        assert re.fullmatch(r"\S+ \S+ \S+ \S+ \S+", schedule["cron"])
    crons = workflow_crons()
    assert len(crons) == len(set(crons))
    assert len(crons) > 2
    scheduled = re.findall(r'^    - cron: "([^"]+)"$', workflow, flags=re.MULTILINE)
    assert scheduled == crons
    assert "strategy:  # edited" not in workflow
    assert "max-parallel: 1" in workflow
    assert "workflow_matrix(" in workflow
    assert "fromJSON(needs.plan.outputs.matrix)" in workflow
    assert "--confirm-publication" in workflow and "--data-repo ../data-repo" in workflow
    for lane in (
        "sgb_cashflow_seed",
        "equity_lifecycle_events",
        "rbi_policy_notice",
        "rbi_sgb_event",
        "rbi_handbook_policy",
        "rbi_handbook_reserve_ratio",
    ):
        assert lane in WORKFLOW_LANE_SCHEDULES

    manual = workflow_matrix("workflow_dispatch")
    assert {row["lane"] for row in manual["include"]} == publishable
    assert len(manual["include"]) == len(publishable)
    for cron in crons:
        selected = workflow_matrix("schedule", cron)
        assert selected["include"] == [
            {"lane": lane}
            for lane, schedule in WORKFLOW_LANE_SCHEDULES.items()
            if schedule["cron"] == cron
        ]
        assert selected["include"]
    assert workflow_matrix("schedule", "1 1 1 1 1") == {"include": []}
    assert workflow_matrix("push", "") == {"include": []}


def test_am_mirror_workflow_publishes_extracted_batches_only() -> None:
    root = Path(__file__).resolve().parents[1]
    workflow = (root / ".github/workflows/arthikamf-am-mirror.yml").read_text(
        encoding="utf-8"
    )
    assert "scripts/am_extract.py" in workflow
    assert "scripts/am_validate.py" in workflow
    assert "--output .am-raw/latest --raw-only" in workflow
    assert "publish/arthikamf/am/extracted" in workflow
    assert (
        "cp -R data-branch/arthikamf/am/extracted/. publish/arthikamf/am/extracted/"
        in workflow
    )
    assert "publish_data_branch.py" in workflow
    assert "--target arthikamf/am" in workflow
    assert "latest/raw" not in workflow
    assert "archive" not in workflow
    assert "CUTOFF_DATE" not in workflow
    assert "7 days ago" not in workflow


def test_cli_stages_local_only_trendlyne_without_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from market_data import cli

    candidate = build_test_trendlyne_candidate(
        "trendlyne_profiles",
        DateRange(BENCHMARK_DAY, BENCHMARK_DAY),
    )
    monkeypatch.setattr(cli, "collect_source", lambda *_args, **_kwargs: candidate)
    monkeypatch.setattr(cli, "collector_commit", lambda: "b" * 40)
    monkeypatch.setattr(cli, "load_registry", lambda: REGISTRY)
    output = tmp_path / "trendlyne-local"
    status = cli.source(
        [
            "--lane",
            "trendlyne_profiles",
            "--start",
            "2026-12-04",
            "--end",
            "2026-12-04",
            "--output-dir",
            str(output),
        ]
    )
    assert status == 0
    result = json.loads(capsys.readouterr().out)
    assert result["state"] == "prepared"
    assert result["rights_ref"] == "private_review_only"
    manifest = json.loads((output / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["acquisition_route"] == "local_direct"
    assert manifest["delivery_host"] == "local"
    assert manifest["classification"] == "private_market"

    status = cli.source(
        [
            "--lane",
            "trendlyne_profiles",
            "--start",
            "2026-12-04",
            "--end",
            "2026-12-04",
            "--confirm-publication",
            "--data-repo",
            str(tmp_path),
        ]
    )
    assert status == 2
    result = json.loads(capsys.readouterr().out)
    assert (result["state"], result["stage"], result["code"]) == (
        "blocked",
        "request",
        "SOURCE_LANE_LOCAL_ONLY",
    )


def test_nse_equity_master_transport_allows_only_the_fixed_csv() -> None:
    hosts = frozenset({"archives.nseindia.com"})
    assert (
        _trusted_host(
            NSE_EQUITY_MASTER_URL,
            hosts,
            package_e_query="nse_equity_master",
        )
        == "archives.nseindia.com"
    )
    with pytest.raises(FetchError, match="UNTRUSTED_URL"):
        _trusted_host(
            NSE_EQUITY_MASTER_URL + "?download=other",
            hosts,
            package_e_query="nse_equity_master",
        )


def test_fii_dii_transport_allows_only_the_current_nse_in_json_route() -> None:
    hosts = frozenset({"www.nseindia.in"})
    assert (
        _trusted_host(
            FII_DII_URL,
            hosts,
            package_e_query="nse_fiidii_cash",
        )
        == "www.nseindia.in"
    )
    for url in (
        FII_DII_URL + "?other=1",
        FII_DII_URL.replace("www.nseindia.in", "www.nseindia.com"),
    ):
        with pytest.raises(FetchError, match="UNTRUSTED_URL"):
            _trusted_host(url, hosts, package_e_query="nse_fiidii_cash")


def test_trendlyne_collector_runs_on_offline_fixtures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class FixtureResponse:
        status = 200

        def __init__(self, content: bytes, content_type: str):
            self.content = content
            self.content_type = content_type

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return self.content_type
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int):
            content, self.content = self.content[:size], self.content[size:]
            return content

        def close(self):
            return None

    stable_url = "https://trendlyne.com/mutual-fund/nav/1235/stable-scheme/"
    stable_page = trendlyne_page_html().replace(b'"pk": 1234', b'"pk": 1235').replace(
        b'"scheme_code": "1001"', b'"scheme_code": "1002"'
    )
    fixtures = {
        TRENDLYNE_AMC_URL: (
            (
                b"<!doctype html><html><body>"
                b"<a href='/mutual-fund/amc/101/360-one-asset-management-limited/'>"
                b"360 One Asset Management</a></body></html>"
            ),
            "text/html",
        ),
        stable_url: (stable_page, "text/html"),
    }
    for index, (_tab, query_template) in enumerate(TRENDLYNE_TAB_QUERY_TEMPLATES.items()):
        url = "https://trendlyne.com/mutual-fund/getMFdata/?" + query_template.format(amc_id=101)
        ambiguous_seed = (
            {
                "url": "/mutual-fund/nav/5678/ambiguous-scheme/",
                "scheme_code": "1001",
                "isin": None,
                "pk": 5678,
            }
            if index == 1
            else {
                "url": "/mutual-fund/nav/1234/sample-scheme/",
                "scheme_code": "1001",
                "isin": None,
                "pk": 1234,
            }
        )
        scheme_listing = json.dumps(
            {
                "body": {
                    "tableData": [
                        [ambiguous_seed],
                        [
                            {
                                "url": "/mutual-fund/nav/1235/stable-scheme/",
                                "scheme_code": "1002",
                                "isin": None,
                                "pk": 1235,
                            }
                        ],
                    ]
                }
            }
        ).encode()
        fixtures[url] = (scheme_listing, "application/json")
    calls = []

    def open_fixture(url: str, _headers, _timeout):
        calls.append(url)
        content, media = fixtures[url]
        return FixtureResponse(content, media)

    monkeypatch.setattr("market_data.trendlyne_metadata_package.time.sleep", lambda _seconds: None)
    today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
    candidate = collect_candidate(
        BlobStore(tmp_path / "cache"),
        lane="trendlyne_profiles",
        window=DateRange(today, today),
        collector_commit="b" * 40,
        registry=REGISTRY,
        open_response=open_fixture,
    )
    assert set(calls) == set(fixtures)
    assert len(calls) == len(TRENDLYNE_TAB_QUERY_TEMPLATES) + 2
    assert candidate.manifest["acquisition_route"] == "local_direct"
    assert candidate.manifest["delivery_host"] == "local"
    assert candidate.manifest["classification"] == "private_market"
    verify_trendlyne_profile_candidate(candidate.manifest, candidate.members, REGISTRY)
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert len(rows) == 1 and rows[0]["subject"]["key"] == "1002"
    assert any(
        error["code"] == "TRENDLYNE_AMBIGUOUS_SCHEME_CODES_SKIPPED"
        for error in candidate.manifest["errors"]
    )
    assert "https://trendlyne.com/mutual-fund/nav/5678/ambiguous-scheme/" not in calls


def test_trendlyne_index_skips_conflicting_scheme_codes_within_one_index() -> None:
    raw = json.dumps(
        {
            "body": {
                "tableData": [
                    [
                        {
                            "url": "/mutual-fund/nav/1234/first-scheme/",
                            "scheme_code": "1001",
                            "isin": None,
                            "pk": 1234,
                        }
                    ],
                    [
                        {
                            "url": "/mutual-fund/nav/5678/conflicting-scheme/",
                            "scheme_code": "1001",
                            "isin": None,
                            "pk": 5678,
                        }
                    ],
                    [
                        {
                            "url": "/mutual-fund/nav/1235/stable-scheme/",
                            "scheme_code": "1002",
                            "isin": None,
                            "pk": 1235,
                        }
                    ],
                ]
            }
        }
    ).encode()
    discovery, seeds, ambiguous = _parse_index(
        raw,
        source_url="https://trendlyne.com/mutual-fund/getMFdata/?amc=101",
        base_url="https://trendlyne.com/mutual-fund/amc/101/example/",
        amc_id=101,
        tab="ALL",
        fetched_at=datetime(2026, 12, 11, tzinfo=UTC),
    )
    assert ambiguous == {"1001"}
    assert [item["scheme_code"] for item in seeds] == ["1002"]
    assert discovery["ambiguous_rows"] == 1
    assert [item["scheme_code"] for item in discovery["schemes"]] == ["1002"]


def test_amfi_benchmark_collector_uses_only_fixed_offline_fixtures(tmp_path: Path) -> None:
    class FixtureResponse:
        status = 200

        def __init__(self, content: bytes, content_type: str):
            self.content = content
            self.content_type = content_type

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return self.content_type
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int):
            content, self.content = self.content[:size], self.content[size:]
            return content

        def close(self):
            return None

    scheme_url = "https://portal.amfiindia.com/DownloadSchemeData_Po.aspx?mf=0"
    pages = {
        f"https://www.amfiindia.com/otherdata/listofbenchmarkindices?tab={_BENCHMARK_TAB_QUERIES[tab]}": (
            BENCHMARK_HTML,
            "text/html",
        )
        for tab in AMFI_BENCHMARK_PAGE_TABS
    }
    fixtures = {scheme_url: (RAW_SCHEME_DATA, "text/csv"), **pages}
    calls = []

    def open_fixture(url: str, _headers, _timeout):
        calls.append(url)
        content, media = fixtures[url]
        return FixtureResponse(content, media)

    ist_today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
    candidate = collect_candidate(
        BlobStore(tmp_path / "cache"),
        lane="amfi_benchmark_map",
        window=DateRange(ist_today, ist_today),
        collector_commit="b" * 40,
        registry=REGISTRY,
        open_response=open_fixture,
    )
    assert set(calls) == set(fixtures)
    assert len(calls) == 1 + len(AMFI_BENCHMARK_PAGE_TABS)
    verify_amfi_benchmark_map_candidate(candidate.manifest, candidate.members, REGISTRY)


@pytest.mark.parametrize("financial_year", ["2026-27", "April 2026 - March 2027"])
def test_amfi_aum_candidate_preserves_quarterly_components(financial_year: str) -> None:
    years = json.dumps({"data": [{"id": 26, "financial_year": financial_year}]}).encode()
    periods = b'{"data":{"periods":[{"id":3,"period":"Jul-Sep"}]}}'
    schemes = (
        b'{"data":[{"schemes":[{"AMFI_Code":101,"AverageAumForTheMonth":'
        b'{"ExcludingFundOfFundsDomesticButIncludingFundOfFundsOverseas":"123.45",'
        b'"FundOfFundsDomestic":"6.7"}}]}]}'
    )
    requested = DateRange(date(2026, 7, 1), date(2026, 9, 30))
    timestamp = datetime(2026, 12, 4, tzinfo=UTC)
    candidate = build_amfi_aum_candidate(
        years,
        periods,
        schemes,
        requested,
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )

    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert {row["values"]["amount"] for row in rows} == {"123.45", "6.7"}
    assert {row["frequency"] for row in rows} == {"quarter"}
    verify_amfi_aum_candidate(candidate.manifest, candidate.members, REGISTRY)
    assert (
        public_candidate(candidate, lane="amfi_aum", registry=REGISTRY).manifest["classification"]
        == "public_eligible"
    )


def test_rbi_sgb_notification_parses_only_explicit_prose_issue_facts() -> None:
    raw = (
        b"<html><body>"
        b"<h1>Sovereign Gold Bonds, 2015-16</h1>"
        b"<p>to issue Sovereign Gold Bonds, 2015 (the Bonds) with effect from "
        b"November 05, 2015 "
        b"to November 20, 2015.</p>"
        b"<p>3. Date of Issue: Date of issuance shall be November 26, 2015.</p>"
        b"</body></html>"
    )

    tranches = parse_rbi_sgb_notification(raw)

    assert [(item.label, item.issue_date, item.subscription_period) for item in tranches] == [
        (
            "Sovereign Gold Bonds, 2015-16",
            date(2015, 11, 26),
            "November 05, 2015 to November 20, 2015",
        )
    ]


def test_rbi_sgb_notification_rejects_ambiguous_prose_labels() -> None:
    raw = (
        b"<html><body>"
        b"<p>Sovereign Gold Bonds, 2015-16</p>"
        b"<p>Sovereign Gold Bonds, 2017-18</p>"
        b"<p>with effect from November 05, 2015 to November 20, 2015</p>"
        b"<p>Date of issuance shall be November 26, 2015</p>"
        b"</body></html>"
    )

    with pytest.raises(PackageEError, match="RBI_SGB_NOTIFICATION_EMPTY"):
        parse_rbi_sgb_notification(raw)


def test_ibja_layout_parser_handles_repositioned_columns_and_missing_markers() -> None:
    extracted_text = b"""\
Opening & Closing Rates for Gold and Silver
(All rates in INR)
Gold 999 Gold 999 Gold 995 Gold 995 Gold 916 Gold 916 Gold 750 Gold 750 Gold 585 Gold 585 Silver 999 Silver 999
(AM Price) (PM Price) (AM Price) (PM Price) (AM Price) (PM Price) (AM Price) (PM Price) (AM Price) (PM Price) (AM Price) (PM Price)
10 Gms 10 Gms 10 Gms 10 Gms 10 Gms 10 Gms 10 Gms 10 Gms 10 Gms 10 Gms 1 Kg 1 Kg
11-Dec-26    125145     127241      124644    126732      114633    116553      93859      95431    73210     74436     148788       152967
10-Dec-26    129224     -           128707    -           118369    118308      96918      96868    75596     75557     156600       157405
"""

    report = read_ibja_daily_text(
        extracted_text,
        pdf_evidence=b"%PDF-test",
        start=date(2026, 12, 10),
        end=date(2026, 12, 11),
    )

    assert len(report.rows) == 22
    assert len(report.missing_cells) == 2


def test_collector_commit_requires_a_clean_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkout = init_data_checkout(tmp_path)
    monkeypatch.chdir(checkout)
    assert collector_commit() == git(checkout, "rev-parse", "HEAD")

    (checkout / "uncommitted.txt").write_text("not committed\n", encoding="utf-8")
    with pytest.raises(SourcePublicationError, match="COLLECTOR_CHECKOUT_DIRTY"):
        collector_commit()


@pytest.mark.parametrize("lane", ["rbi_sgb_event", "rbi_policy_notice"])
def test_document_lanes_require_an_explicit_source_id(
    tmp_path: Path, lane: str
) -> None:
    with pytest.raises(SourcePublicationError, match="SOURCE_DOCUMENT_ID_REQUIRED"):
        collect_source(
            BlobStore(tmp_path / "cache"),
            lane=lane,
            window=DateRange(OBSERVATION_DAY, OBSERVATION_DAY),
            collector_commit="b" * 40,
            registry=REGISTRY,
        )


def test_snapshot_identity_ignores_fetch_and_creation_timestamps() -> None:
    first = public_candidate(candidate(timestamp_day=4), lane="amfi_nav", registry=REGISTRY)
    later = public_candidate(candidate(timestamp_day=5), lane="amfi_nav", registry=REGISTRY)

    assert first.manifest["snapshot_id"] == later.manifest["snapshot_id"]
    assert first.manifest["created_at"] != later.manifest["created_at"]
    assert first.manifest["fetched_at"] != later.manifest["fetched_at"]


def test_public_candidate_rejects_ungranted_task_and_html() -> None:
    assert PUBLIC_HTML_EVIDENCE_LANES == frozenset(
        {
            "groww_cash_flows",
            "nsdl_fpi",
            "rbi_handbook_policy",
            "rbi_handbook_reserve_ratio",
            "rbi_policy_notice",
            "rbi_reference_fx",
            "rbi_sgb_event",
        }
    )
    original = candidate()
    wrong_task = json.loads(encode(original.manifest))
    wrong_task["provider_id"] = "unlisted-provider"
    with pytest.raises(SourcePublicationError, match="PUBLICATION_GRANT_REQUIRED"):
        public_candidate(
            CandidatePackage(wrong_task, dict(original.members)),
            lane="amfi_nav",
            registry=REGISTRY,
        )

    html_manifest = json.loads(encode(original.manifest))
    html_manifest["members"].append({"content_type": "text/html"})
    with pytest.raises(SourcePublicationError, match="RAW_HTML_NOT_PUBLIC_ELIGIBLE"):
        public_candidate(
            CandidatePackage(html_manifest, dict(original.members)),
            lane="amfi_nav",
            registry=REGISTRY,
        )


def test_only_operator_approved_html_evidence_lanes_publish():
    fetched = datetime(2026, 12, 4, 12, tzinfo=UTC)
    groww_raw = (
        b'<script id="__NEXT_DATA__" type="application/json">'
        b'{"props":{"pageProps":{"initialData":[{"date":"2026-12-04",'
        b'"fii":{"grossBuy":"10","grossSell":"6","netBuySell":"4"},'
        b'"dii":{"grossBuy":"5","grossSell":"8","netBuySell":"-3"}}]}}}'
        b"</script>"
    )
    day = date(2026, 12, 4)
    groww = build_groww_cash_candidate(
        groww_raw,
        requested=DateRange(day, day),
        fetched_at=fetched,
        created_at=fetched,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    assert (
        public_candidate(groww, lane="groww_cash_flows", registry=REGISTRY).manifest[
            "classification"
        ]
        == "public_eligible"
    )

    rbi_raw = (
        "<table><tr><td>Date</td><td>USD (INR / 1 USD)</td><td>GBP (INR / 1 GBP)</td>"
        "<td>EUR (INR / 1 EUR)</td><td>JPY (INR / 100 JPY)</td></tr>"
        "<tr><td>04/12/2026</td><td>90.00</td><td></td><td></td><td></td></tr></table>"
    ).encode()
    rbi = build_retained_candidate(
        rbi_raw,
        lane="rbi_reference_fx",
        window=DateRange(day, day),
        fetched_at=fetched,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    assert (
        public_candidate(rbi, lane="rbi_reference_fx", registry=REGISTRY).manifest[
            "classification"
        ]
        == "public_eligible"
    )


def test_participant_oi_one_contract_drift_has_one_warning_group_and_larger_drift_fails():
    day = date(2026, 11, 19)
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(NSE_OI_HEADER)
    counts = ["0"] * (len(NSE_OI_HEADER) - 1)
    counts[0] = "1"
    counts[-2] = "2"
    writer.writerow(["FII", *counts])
    raw = (
        b"Participant wise Open Interest (no. of contracts) in Equity Derivatives as on Nov 19\n"
        b' 2026""\n'
        + output.getvalue().encode()
    )
    fetched = datetime(2026, 11, 20, tzinfo=UTC)
    candidate = build_nse_participant_oi_package(
        raw,
        day=day,
        fetched_at=fetched,
        created_at=fetched,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    assert candidate.manifest["errors"][0]["code"] == "PACKAGE_E_OI_TOTAL_DRIFT"
    assert candidate.manifest["errors"][0]["message"].startswith(
        "1 participant-OI group(s)"
    )
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert rows and all(row["quality"] == "warning" for row in rows)
    verify_nse_participant_oi_package(candidate.manifest, candidate.members, REGISTRY)

    too_much_drift = counts.copy()
    too_much_drift[-2] = "3"
    invalid_output = io.StringIO(newline="")
    invalid_writer = csv.writer(invalid_output, lineterminator="\n")
    invalid_writer.writerow(NSE_OI_HEADER)
    invalid_writer.writerow(["FII", *too_much_drift])
    invalid_raw = raw.split(b"Client Type", 1)[0] + invalid_output.getvalue().encode()
    with pytest.raises(ValueError, match="NSE_OI_TOTAL"):
        build_nse_participant_oi_package(
            invalid_raw,
            day=day,
            fetched_at=fetched,
            created_at=fetched,
            collector_commit="b" * 40,
            registry=REGISTRY,
        )


def test_participant_oi_aggregate_one_contract_drift_is_warning_but_larger_fails() -> None:
    day = date(2026, 11, 19)
    participant_counts = ["0"] * (len(NSE_OI_HEADER) - 1)
    aggregate_counts = participant_counts.copy()
    aggregate_counts[0] = "1"
    aggregate_counts[-2] = "1"

    def report(aggregate_values: list[str]) -> bytes:
        output = io.StringIO(newline="")
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(NSE_OI_HEADER)
        writer.writerow(["FII", *participant_counts])
        writer.writerow(["Total", *aggregate_values])
        return (
            b"Participant wise Open Interest (no. of contracts) in Equity Derivatives as on Nov 19\n"
            b' 2026""\n'
            + output.getvalue().encode()
        )

    fetched = datetime(2026, 11, 20, tzinfo=UTC)
    candidate = build_nse_participant_oi_package(
        report(aggregate_counts),
        day=day,
        fetched_at=fetched,
        created_at=fetched,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    assert len(candidate.manifest["errors"]) == 1
    assert candidate.manifest["errors"][0]["code"] == "PACKAGE_E_OI_TOTAL_DRIFT"
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert rows and all(row["quality"] == "warning" for row in rows)
    verify_nse_participant_oi_package(candidate.manifest, candidate.members, REGISTRY)

    invalid_aggregate = aggregate_counts.copy()
    invalid_aggregate[0] = "2"
    invalid_aggregate[-2] = "2"
    with pytest.raises(ValueError, match="NSE_OI_AGGREGATE"):
        build_nse_participant_oi_package(
            report(invalid_aggregate),
            day=day,
            fetched_at=fetched,
            created_at=fetched,
            collector_commit="b" * 40,
            registry=REGISTRY,
        )


def test_rbi_handbook_window_with_only_no_change_cells_is_unchanged():
    from market_data.package_e_rbi_macro import RbiHandbookNoChanges

    header = [
        ["(Per cent)"],
        [
            "Effective Date",
            "Bank Rate",
            "Fix Range LAF Rates",
            "Standing Deposit Facility Rate",
            "Marginal Standing Facility Rate",
            "Cash Reserve Ratio",
            "Statutory Liquidity Ratio",
        ],
        ["Repo", "Reverse Repo"],
        [str(index) for index in range(1, 9)],
    ]

    def table(rows):
        return "<table>" + "".join(
            "<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>"
            for row in rows
        ) + "</table>"

    raw = (
        table([*header, ["05-12-2025", "-", "-", "-", "-", "-", "-", "-"]])
        + table([*header, ["Notes : 1. - : Indicates no change."]])
    ).encode()
    with pytest.raises(RbiHandbookNoChanges, match="RBI_HANDBOOK_NO_CHANGES"):
        build_retained_candidate(
            raw,
            lane="rbi_handbook_policy",
            window=DateRange(date(2025, 12, 1), date(2025, 12, 31)),
            fetched_at=datetime(2025, 12, 6, tzinfo=UTC),
            collector_commit="b" * 40,
            registry=REGISTRY,
        )


def test_cli_maps_rbi_handbook_no_changes_to_unchanged(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from market_data import cli
    from market_data.package_e_rbi_macro import RbiHandbookNoChanges

    def no_changes(*_args, **_kwargs):
        raise RbiHandbookNoChanges

    monkeypatch.setattr(cli, "collect_source", no_changes)
    monkeypatch.setattr(cli, "collector_commit", lambda: "b" * 40)
    status = cli.source(
        ["--lane", "rbi_handbook_policy", "--start", "2026-12-01", "--end", "2026-12-04"]
    )
    assert status == 0
    result = json.loads(capsys.readouterr().out)
    assert (result["state"], result["stage"], result["code"]) == (
        "unchanged",
        "collect",
        "NO_SOURCE_CHANGES",
    )


def test_rbi_handbook_no_change_survives_collection_wrapper(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from market_data.package_e_rbi_macro import RbiHandbookNoChanges
    from market_data.package_e_run import _collect_macro

    class FixtureResponse:
        status = 200

        def __init__(self) -> None:
            self.content = b"<html>unchanged source fixture</html>"
            self.remaining = self.content

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return "text/html; charset=utf-8"
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int) -> bytes:
            chunk, self.remaining = self.remaining[:size], self.remaining[size:]
            return chunk

        def close(self) -> None:
            return None

    def no_changes(*_args, **_kwargs):
        raise RbiHandbookNoChanges

    monkeypatch.setattr("market_data.package_e_run.build_retained_candidate", no_changes)
    with pytest.raises(RbiHandbookNoChanges, match="RBI_HANDBOOK_NO_CHANGES"):
        _collect_macro(
            BlobStore(tmp_path / "cache"),
            "rbi_handbook_policy",
            DateRange(date(2026, 11, 1), date(2026, 11, 30)),
            "b" * 40,
            REGISTRY,
            lambda *_args, **_kwargs: FixtureResponse(),
        )


def test_fred_cpi_collection_accepts_latest_complete_calendar_month(
    tmp_path: Path,
) -> None:
    from calendar import monthrange

    from market_data.package_e_run import collect_candidate

    today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
    end = today.replace(day=1) - timedelta(days=1)
    start = end.replace(day=1)
    current_month_end = date(today.year, today.month, monthrange(today.year, today.month)[1])

    class FixtureResponse:
        status = 200

        def __init__(self) -> None:
            self.content = (
                "observation_date,INDCPIALLMINMEI\n"
                f"{start.isoformat()},278.1\n"
            ).encode()
            self.remaining = self.content

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return "text/csv; charset=utf-8"
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int) -> bytes:
            chunk, self.remaining = self.remaining[:size], self.remaining[size:]
            return chunk

        def close(self) -> None:
            return None

    candidate = collect_candidate(
        BlobStore(tmp_path / "fred-cache"),
        lane="fred_cpi",
        window=DateRange(start, end),
        collector_commit="b" * 40,
        registry=REGISTRY,
        open_response=lambda *_args, **_kwargs: FixtureResponse(),
    )
    assert candidate.manifest["partitions"][0]["expected_range"] == {
        "start": start.isoformat(),
        "end": end.isoformat(),
    }
    with pytest.raises(ValueError, match="CPI_WINDOW"):
        collect_candidate(
            BlobStore(tmp_path / "fred-future-cache"),
            lane="fred_cpi",
            window=DateRange(today.replace(day=1), current_month_end),
            collector_commit="b" * 40,
            registry=REGISTRY,
            open_response=lambda *_args, **_kwargs: pytest.fail(
                "the incomplete current month must fail before transport"
            ),
        )


def test_fred_cpi_transport_uses_chrome_profile_with_browser_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from curl_cffi import requests

    calls: dict[str, object] = {}

    class Response:
        status_code = 200
        headers = {}

        def iter_content(self, **_kwargs):
            return iter((b"observation_date,INDCPIALLMINMEI\n2025-03-01,210.0\n",))

        def close(self):
            return None

    def fake_get(url: str, **kwargs):
        calls["url"] = url
        calls.update(kwargs)
        return Response()

    url = (
        "https://fred.stlouisfed.org/graph/fredgraph.csv?"
        "id=INDCPIALLMINMEI&cosd=2025-03-01&coed=2025-03-31"
    )
    monkeypatch.setattr(requests, "get", fake_get)
    with fred_cpi_response(
        url, {"Accept": "text/csv", "Accept-Encoding": "identity"}, 5
    ) as response:
        assert response.read1(256).startswith(b"observation_date")

    assert calls["url"] == url
    assert calls["impersonate"] == "chrome"
    assert calls["allow_redirects"] is False
    headers = calls["headers"]
    assert headers["Accept-Encoding"] == "identity"
    for key, value in FRED_CPI_HEADERS.items():
        assert headers[key] == value
    assert headers["User-Agent"] == CHROME_BROWSER_USER_AGENT
    assert not {"Cookie", "Authorization", "Proxy-Authorization"} & set(headers)
    with pytest.raises(FetchError, match="UNTRUSTED_URL"):
        with fred_cpi_response("https://example.test/graph/fredgraph.csv", {}, 5):
            pass


def test_fred_cpi_collection_accepts_application_csv_and_paces_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    from market_data import package_e_run

    sleeps: list[float] = []
    calls: list[tuple[str, object, float]] = []

    class FixtureResponse:
        status = 200

        def __init__(self) -> None:
            self.content = (
                b"observation_date,INDCPIALLMINMEI\n2025-03-01,210.0\n"
            )
            self.remaining = self.content

        def getheader(self, name: str):
            if name == "Content-Type":
                return "application/csv"
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int) -> bytes:
            chunk, self.remaining = self.remaining[:size], self.remaining[size:]
            return chunk

    @contextmanager
    def opened(url: str, headers, timeout: float):
        calls.append((url, headers, timeout))
        yield FixtureResponse()

    monkeypatch.setattr(package_e_run.clock, "sleep", lambda seconds: sleeps.append(seconds))
    monkeypatch.setattr(package_e_run, "fred_cpi_response", opened)
    candidate = collect_candidate(
        BlobStore(tmp_path / "fred-paced"),
        lane="fred_cpi",
        window=DateRange(date(2025, 3, 1), date(2025, 3, 31)),
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    assert sleeps == [2.0]
    assert package_e_run.SOURCE_REQUEST_DELAY_SECONDS == 2.0
    assert len(calls) == 1 and calls[0][0].startswith(
        "https://fred.stlouisfed.org/graph/fredgraph.csv?"
    )
    assert calls[0][1]["Accept-Encoding"] == "identity"
    assert candidate.manifest["partitions"][0]["observed_count"] == 1


def test_investing_page_transport_uses_browser_navigation_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from curl_cffi import requests

    calls: dict[str, object] = {}

    class Response:
        status_code = 200
        headers = {}

        def iter_content(self, **_kwargs):
            return iter((b"<html>page</html>",))

        def close(self):
            return None

    def fake_get(url: str, **kwargs):
        calls["url"] = url
        calls.update(kwargs)
        return Response()

    monkeypatch.setattr(requests, "get", fake_get)
    with investing_page_response(
        "https://www.investing.com/rates-bonds/india-10-year-bond-yield-historical-data",
        {"Accept": "text/html"},
        5,
    ) as response:
        assert response.read1(64) == b"<html>page</html>"

    assert calls["impersonate"] == "chrome"
    assert calls["allow_redirects"] is False
    headers = calls["headers"]
    for key, value in INVESTING_PAGE_HEADERS.items():
        assert headers[key] == value
    assert headers["User-Agent"] == CHROME_BROWSER_USER_AGENT
    assert not {"Cookie", "Authorization", "Proxy-Authorization"} & set(headers)


def test_investing_page_collection_paces_and_uses_browser_transport(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    from market_data import package_e_run

    day = datetime.now(UTC).date() - timedelta(days=2)
    payload = {
        "props": {
            "pageProps": {
                "state": {
                    "historicalDataStore": {
                        "historicalData": {
                            "data": [
                                {
                                    "rowDateTimestamp": f"{day.isoformat()}T00:00:00Z",
                                    "last_openRaw": "7.2000",
                                    "last_maxRaw": "7.4000",
                                    "last_minRaw": "7.1000",
                                    "last_closeRaw": "7.3000",
                                    "change_precentRaw": "-0.2000",
                                }
                            ]
                        }
                    }
                }
            }
        }
    }
    raw = (
        '<html><head><link rel="canonical" '
        'href="https://www.investing.com/rates-bonds/'
        'india-10-year-bond-yield-historical-data"></head><body>'
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(payload)}</script>'
        "</body></html>"
    ).encode()

    class FixtureResponse:
        status = 200

        def __init__(self) -> None:
            self.remaining = raw

        def getheader(self, name: str):
            if name == "Content-Type":
                return "text/html; charset=utf-8"
            if name == "Content-Length":
                return str(len(raw))
            return None

        def read1(self, size: int) -> bytes:
            chunk, self.remaining = self.remaining[:size], self.remaining[size:]
            return chunk

    sleeps: list[float] = []
    calls: list[tuple[str, object, float]] = []

    @contextmanager
    def opened(url: str, headers, timeout: float):
        calls.append((url, headers, timeout))
        yield FixtureResponse()

    monkeypatch.setattr(package_e_run.clock, "sleep", lambda seconds: sleeps.append(seconds))
    monkeypatch.setattr(package_e_run, "investing_page_response", opened)
    candidate = collect_candidate(
        BlobStore(tmp_path / "investing-paced"),
        lane="investing_10y_page",
        window=DateRange(day, day),
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    assert sleeps == [2.0]
    assert len(calls) == 1
    assert calls[0][0] == (
        "https://www.investing.com/rates-bonds/india-10-year-bond-yield-historical-data"
    )
    for key, value in INVESTING_PAGE_HEADERS.items():
        assert calls[0][1][key] == value
    assert calls[0][1]["User-Agent"] == CHROME_BROWSER_USER_AGENT
    assert candidate.manifest["partitions"][0]["observed_count"] == 1


def test_cli_preserves_stable_collection_error_code(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from market_data import cli

    def known_failure(*_args, **_kwargs):
        raise ValueError("NSE_OI_TOTAL: one-contract drift exceeds tolerance")

    monkeypatch.setattr(cli, "collect_source", known_failure)
    monkeypatch.setattr(cli, "collector_commit", lambda: "b" * 40)
    status = cli.source(
        ["--lane", "amfi_nav", "--start", "2026-12-01", "--end", "2026-12-04"]
    )
    assert status == 1
    result = json.loads(capsys.readouterr().out)
    assert (result["state"], result["stage"], result["code"]) == (
        "failed",
        "fetch",
        "NSE_OI_TOTAL",
    )


@pytest.mark.parametrize("checkout_state", ["dirty", "wrong-branch", "untrusted-origin"])
def test_data_checkout_rejects_untrusted_or_dirty_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, checkout_state: str
) -> None:
    checkout = init_data_checkout(tmp_path)
    if checkout_state == "dirty":
        monkeypatch.setattr("market_data.source_publication._repository_is_trusted", lambda _: True)
        (checkout / "unexpected.txt").write_text("dirty\n", encoding="utf-8")
    elif checkout_state == "wrong-branch":
        monkeypatch.setattr("market_data.source_publication._repository_is_trusted", lambda _: True)
        git(checkout, "switch", "-c", "not-data")

    with pytest.raises(SourcePublicationError, match="UNTRUSTED_OR_DIRTY_DATA_CHECKOUT"):
        validate_data_checkout(checkout)


def test_publish_is_immutable_reuses_timestamps_and_reads_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Publication resolves the trusted collector checkout from the working
    # directory; the installed-wheel CI job starts pytest in a temporary dir.
    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    checkout = init_data_checkout(tmp_path)
    monkeypatch.setattr("market_data.source_publication._repository_is_trusted", lambda _: True)
    first = public_candidate(candidate(timestamp_day=4), lane="amfi_nav", registry=REGISTRY)
    second = public_candidate(candidate(timestamp_day=5), lane="amfi_nav", registry=REGISTRY)

    first_path, first_commit, first_state = publish_snapshot(
        first, repo=checkout, registry=REGISTRY, lane="amfi_nav"
    )
    snapshot_path = first_path.relative_to(checkout).as_posix()
    assert first_state == "published"
    assert snapshot_path.startswith(
        "datasets/mf_nav/amfi/github/amfi_navall/amfi_nav/2026/12/extracted-"
    )
    assert git(checkout, "rev-parse", "HEAD") == first_commit
    stored_manifest = json.loads(git(checkout, "show", f"HEAD:{snapshot_path}/manifest.json"))
    assert stored_manifest["format"] == "extracted_jsonl_gz_v1"
    assert stored_manifest["fetched_at"] == first.manifest["fetched_at"]
    assert stored_manifest["provenance"]["raw_retained"] is False
    committed = git(checkout, "ls-tree", "-r", "--name-only", "HEAD").splitlines()
    assert sorted(committed) == sorted(
        [
            "README.txt",
            f"{snapshot_path}/manifest.json",
            f"{snapshot_path}/observations.jsonl.gz",
        ]
    )
    payload = subprocess.run(
        ["git", "-C", str(checkout), "show", f"HEAD:{snapshot_path}/observations.jsonl.gz"],
        check=True,
        capture_output=True,
    ).stdout
    assert gzip.decompress(payload).count(b"\n") == stored_manifest["row_count"]

    _, second_commit, second_state = publish_snapshot(
        second, repo=checkout, registry=REGISTRY, lane="amfi_nav"
    )
    assert second_state == "no_change"
    assert second_commit == first_commit
    assert git(checkout, "rev-parse", "HEAD") == first_commit


def _rates_short_fixture() -> dict[int, bytes]:
    starts = {91: date(1993, 1, 1), 182: date(2005, 4, 1), 364: date(1998, 4, 1)}
    result = {}
    for tenor, first_day in starts.items():
        output = io.StringIO(newline="")
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(("date", f"{tenor}-day T-bill: cut-off yield"))
        writer.writerow((first_day.isoformat(), "5.0"))
        if tenor == 182:
            writer.writerow(("2005-04-05", "6.0"))
        writer.writerow(("2026-09-10", "7.1"))
        writer.writerow(("2026-09-20", ""))
        writer.writerow(("2026-09-25", "7.2"))
        result[tenor] = output.getvalue().encode()
    return result


def test_rates_short_tenor_rebuilds_raw_event_yields_and_reports_snapshot_tail() -> None:
    raws = _rates_short_fixture()
    timestamp = datetime(2026, 12, 4, tzinfo=UTC)
    requested = default_rates_short_window(date(2026, 12, 5))
    candidate = build_rates_short_tenor_candidate(
        raws,
        requested=requested,
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert len(rows) == 10
    assert all(row["frequency"] == "event" and row["unit"] == "percent" for row in rows)
    assert all(row["basis"] == "auction_yield" for row in rows)
    assert not any(row["observed"]["start"] == "2026-09-20" for row in rows)
    assert candidate.manifest["partitions"][0]["missing"] == [
        {"start": "2026-09-26", "end": "2026-12-05"}
    ]
    metadata = json.loads(candidate.members[RATES_SHORT_METADATA_MEMBER])
    assert metadata["source_vintage_observed"] == "2026-10-08"
    verify_rates_short_tenor_candidate(candidate.manifest, candidate.members, REGISTRY)
    assert (
        public_candidate(candidate, lane="rates_short_tenor", registry=REGISTRY).manifest[
            "classification"
        ]
        == "public_eligible"
    )

    tampered = dict(candidate.members)
    tampered["raw/rates_tbill_91.csv"] = raws[91].replace(b"7.2", b"7.3")
    with pytest.raises(CollectorError, match="RATES_SHORT_TENOR_EVIDENCE_MISMATCH"):
        verify_rates_short_tenor_candidate(candidate.manifest, tampered, REGISTRY)


def test_rates_short_tenor_window_convention_empty_and_limits() -> None:
    raws = _rates_short_fixture()
    timestamp = datetime(2026, 12, 4, tzinfo=UTC)
    assert default_rates_short_window(date(2026, 12, 5)) == DateRange(
        date(1993, 1, 1), date(2026, 12, 5)
    )
    with pytest.raises(CollectorError, match="RATES_SHORT_TENOR_RECOVERY_WINDOW"):
        build_rates_short_tenor_candidate(
            raws,
            requested=DateRange(date(2026, 8, 31), date(2026, 9, 30)),
            fetched_at=timestamp,
            created_at=timestamp,
            collector_commit="b" * 40,
            registry=REGISTRY,
        )
    with pytest.raises(CollectorError, match="RATES_SHORT_TENOR_NO_YIELD_ROWS_IN_WINDOW"):
        build_rates_short_tenor_candidate(
            raws,
            requested=DateRange(date(2026, 8, 1), date(2026, 8, 5)),
            fetched_at=timestamp,
            created_at=timestamp,
            collector_commit="b" * 40,
            registry=REGISTRY,
        )
    candidate = build_rates_short_tenor_candidate(
        raws,
        requested=DateRange(date(2005, 4, 5), date(2005, 4, 5)),
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert [(row["values"]["tenor"], row["values"]["convention"]) for row in rows] == [
        ("tbill_182_day", "actual_364")
    ]


def _equity_lifecycle_fixture() -> tuple[dict[str, bytes], dict[str, bytes]]:
    event = {
        "event_id": "event-2026-11-25-a",
        "type": "listing",
        "subtype": "suspension",
        "effective_from": "2026-11-25",
        "isin_at_event": "INE234A01025",
        "confidence": 0.96,
        "flags": [],
        "sources": ["exchange_notice"],
        "detail": "Trading suspended",
    }
    month = {
        "key": "2026-11",
        "field": "ex",
        "count": 1,
        "asOf": "2026-12-01",
        "events": [
            {
                "id": event["event_id"],
                "t": "listing",
                "st": "suspension",
                "slug": "fixture-issuer",
                "ex": "2026-11-25",
            }
        ],
    }
    company = {
        "issuer": {"slug": "fixture-issuer", "issuer_id": "issuer-123"},
        "events": [event],
    }
    return (
        {"2026-11": json.dumps(month, separators=(",", ":")).encode()},
        {"fixture-issuer": json.dumps(company, separators=(",", ":")).encode()},
    )


def test_equity_lifecycle_treats_null_subtype_as_unspecified() -> None:
    from market_data.equity_lifecycle_package import _type

    assert _type({"type": "bonus", "subtype": None}) == ("bonus", "")
    assert _type({"t": "listing", "st": None}) == ("listing", "")
    with pytest.raises(ValueError, match="EQUITY_LIFECYCLE_EVENT_TYPE"):
        _type({"type": None, "subtype": "bonus"})
    with pytest.raises(ValueError, match="EQUITY_LIFECYCLE_EVENT_TYPE"):
        _type({"type": "bonus", "subtype": 7})


def test_equity_lifecycle_rebuilds_dated_transitions_and_rejects_tampering() -> None:
    month_payloads, company_payloads = _equity_lifecycle_fixture()
    timestamp = datetime(2026, 12, 4, tzinfo=UTC)
    requested = DateRange(date(2026, 11, 20), date(2026, 11, 30))
    candidate = build_equity_lifecycle_candidate(
        month_payloads,
        company_payloads,
        requested=requested,
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    rows = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])
    assert len(rows) == 1
    event = rows[0]["values"]["event"]
    assert (event["status"], event["basis"], event["confidence"]) == (
        "suspended",
        "confirmed",
        "high",
    )
    assert event["effective_from"] == "2026-11-25"
    assert event["terminal"]["outcome"] == "terminal_outcome_unknown"
    verify_equity_lifecycle_candidate(candidate.manifest, candidate.members, REGISTRY)
    assert (
        public_candidate(candidate, lane="equity_lifecycle_events", registry=REGISTRY).manifest[
            "classification"
        ]
        == "public_eligible"
    )

    tampered = dict(candidate.members)
    company_path = "raw/stocks_events/company_fixture-issuer.json"
    tampered[company_path] = company_payloads["fixture-issuer"].replace(
        b"Trading suspended", b"Trading resumed"
    )
    with pytest.raises(CollectorError, match="EQUITY_LIFECYCLE_EVIDENCE_MISMATCH"):
        verify_equity_lifecycle_candidate(candidate.manifest, tampered, REGISTRY)


def test_equity_lifecycle_bounds_empty_windows_and_indexed_date_fallback() -> None:
    month_payloads, company_payloads = _equity_lifecycle_fixture()
    timestamp = datetime(2026, 12, 4, tzinfo=UTC)
    assert default_equity_lifecycle_window(date(2026, 12, 5)) == DateRange(
        date(2026, 11, 6), date(2026, 12, 5)
    )
    with pytest.raises(CollectorError, match="EQUITY_LIFECYCLE_RECOVERY_WINDOW"):
        build_equity_lifecycle_candidate(
            month_payloads,
            company_payloads,
            requested=DateRange(date(2026, 11, 1), date(2026, 12, 1)),
            fetched_at=timestamp,
            created_at=timestamp,
            collector_commit="b" * 40,
            registry=REGISTRY,
        )

    no_event = json.loads(month_payloads["2026-11"])
    no_event["events"][0]["ex"] = "2026-10-25"
    outside_payload = {"2026-11": json.dumps(no_event).encode()}
    with pytest.raises(CollectorError, match="EQUITY_LIFECYCLE_NO_EVENTS_IN_WINDOW"):
        build_equity_lifecycle_candidate(
            outside_payload,
            {},
            requested=DateRange(date(2026, 11, 20), date(2026, 11, 30)),
            fetched_at=timestamp,
            created_at=timestamp,
            collector_commit="b" * 40,
            registry=REGISTRY,
        )

    company = json.loads(company_payloads["fixture-issuer"])
    del company["events"][0]["effective_from"]
    company_payloads = {"fixture-issuer": json.dumps(company).encode()}
    candidate = build_equity_lifecycle_candidate(
        month_payloads,
        company_payloads,
        requested=DateRange(date(2026, 11, 20), date(2026, 11, 30)),
        fetched_at=timestamp,
        created_at=timestamp,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    row = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])[0]
    assert row["values"]["event"]["effective_from"] == "2026-11-25"


def _single_response_transport(
    body: bytes,
    content_type: str,
    calls: list[tuple[str, dict[str, str]]],
    *,
    status: int = 200,
):
    class FixtureResponse:
        def __init__(self) -> None:
            self.status = status
            self.body = body
            self.content = body

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            if name == "Content-Type":
                return content_type
            if name == "Content-Length":
                return str(len(self.content))
            return None

        def read1(self, size: int) -> bytes:
            chunk, self.body = self.body[:size], self.body[size:]
            return chunk

        def close(self) -> None:
            return None

    def open_fixture(url: str, headers, _timeout):
        calls.append((url, dict(headers)))
        return FixtureResponse()

    return open_fixture


def test_mospi_cpi_requests_official_minimum_page_and_parses_general_row(
    tmp_path: Path,
) -> None:
    from market_data.package_e_macro import MOSPI_CPI_SOURCE_REF

    index = "110.06"
    payload = {
        "data": [
            {
                "base_year": "2024",
                "series": "Current",
                "year": "2026",
                "month": "October",
                "state": "All India",
                "sector": "Combined",
                "division": "CPI (General)",
                "group": None,
                "class": None,
                "sub_class": None,
                "item": None,
                "code": None,
                "index": index,
                "inflation": "6.09",
                "imputation": None,
            },
            {
                "base_year": "2024",
                "series": "Current",
                "year": "2026",
                "month": "October",
                "state": "All India",
                "sector": "Combined",
                "division": "Food and beverages",
                "group": None,
                "class": None,
                "sub_class": None,
                "item": None,
                "code": "01",
                "index": "112.78",
                "inflation": None,
                "imputation": None,
            },
        ],
        "meta_data": {"total": 2},
        "msg": "Data fetched successfully",
        "statusCode": True,
    }
    calls: list[tuple[str, dict[str, str]]] = []
    transport = _single_response_transport(
        json.dumps(payload).encode(),
        "application/json; charset=utf-8",
        calls,
    )
    candidate = collect_candidate(
        BlobStore(tmp_path),
        lane="mospi_cpi",
        window=DateRange(date(2026, 10, 1), date(2026, 10, 31)),
        collector_commit="b" * 40,
        registry=REGISTRY,
        open_response=transport,
    )
    assert len(calls) == 1
    url, headers = calls[0]
    assert url == (
        "https://api.mospi.gov.in/api/cpi/getCPIData?"
        "base_year=2024&limit=10&month_code=10&sector_code=3"
        "&series=Current&state_code=1&year=2026"
    )
    assert headers.get("Accept") == "application/json"
    assert _trusted_host(
        url, frozenset({"api.mospi.gov.in"}), package_e_query="mospi_cpi"
    ) == "api.mospi.gov.in"
    with pytest.raises(FetchError, match="UNTRUSTED_URL"):
        _trusted_host(
            url.replace("limit=10", "limit=1"),
            frozenset({"api.mospi.gov.in"}),
            package_e_query="mospi_cpi",
        )
    assert candidate.manifest["source_ref"] == MOSPI_CPI_SOURCE_REF
    assert candidate.manifest["provider_id"] == "mospi"
    assert candidate.manifest["partitions"][0]["observed_count"] == 1
    row = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])[0]
    assert row["observed"] == {"start": "2026-10-01", "end": "2026-10-31"}
    assert row["values"]["value"] == index


def test_bse_equity_eod_normalizes_octet_stream_udiff_bhavcopy(tmp_path: Path) -> None:
    from market_data.equity_eod_package import (
        BSE_EQUITY_EOD_SOURCE_REF,
        _UDIFF_HEADER,
    )

    day = date(2026, 12, 3)
    row = {name: "" for name in _UDIFF_HEADER}
    row.update(
        TradDt=day.isoformat(),
        BizDt=day.strftime("%d-%b-%Y").upper(),
        Sgmt="CM",
        Src="BSE",
        FinInstrmTp="STK",
        FinInstrmId="500002",
        ISIN="INE000A01001",
        TckrSymb="TEST",
        SctySrs="EQ",
        OpnPric="100.00",
        HghPric="105.00",
        LwPric="99.00",
        ClsPric="103.50",
        TtlTradgVol="1200",
    )
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(_UDIFF_HEADER)
    writer.writerow(row[name] for name in _UDIFF_HEADER)
    calls: list[tuple[str, dict[str, str]]] = []
    transport = _single_response_transport(
        output.getvalue().encode(),
        "application/octet-stream",
        calls,
    )
    candidate = collect_candidate(
        BlobStore(tmp_path),
        lane="bse_equity_eod",
        window=DateRange(day, day),
        collector_commit="b" * 40,
        registry=REGISTRY,
        open_response=transport,
    )
    assert len(calls) == 1
    assert calls[0][0] == (
        "https://www.bseindia.com/download/BhavCopy/Equity/"
        "BhavCopy_BSE_CM_0_0_0_20261203_F_0000.CSV"
    )
    assert candidate.manifest["source_ref"] == BSE_EQUITY_EOD_SOURCE_REF
    assert candidate.manifest["provider_id"] == "bse"
    assert candidate.manifest["partitions"][0]["observed_count"] == 1
    normalized = rows_from_jsonl(candidate.members[NORMALIZED_MEMBER])[0]
    assert normalized["provider_id"] == "bse"
    assert normalized["values"]["exchange"] == "BSE"
    assert normalized["values"]["close"] == "103.50"


def test_bse_equity_eod_retries_transient_404_then_accepts_valid_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from market_data.equity_eod_package import _UDIFF_HEADER

    monkeypatch.setattr(
        "market_data.equity_eod_package._BSE_REPORT_RETRY_DELAY_SECONDS", 0.0
    )
    day = date(2026, 12, 14)
    row = {name: "" for name in _UDIFF_HEADER}
    row.update(
        TradDt=day.isoformat(),
        BizDt=day.strftime("%d-%b-%Y").upper(),
        Sgmt="CM",
        Src="BSE",
        FinInstrmTp="STK",
        FinInstrmId="500002",
        ISIN="INE000A01001",
        TckrSymb="TEST",
        SctySrs="EQ",
        OpnPric="100.00",
        HghPric="105.00",
        LwPric="99.00",
        ClsPric="103.50",
        TtlTradgVol="1200",
    )
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(_UDIFF_HEADER)
    writer.writerow(row[name] for name in _UDIFF_HEADER)
    calls: list[tuple[str, dict[str, str]]] = []
    valid = _single_response_transport(
        output.getvalue().encode(), "application/octet-stream", calls
    )
    transient = _single_response_transport(b"not found", "text/html", calls, status=404)
    attempts = 0

    def transport(url: str, headers, timeout: float):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return transient(url, headers, timeout)
        return valid(url, headers, timeout)

    candidate = collect_candidate(
        BlobStore(tmp_path),
        lane="bse_equity_eod",
        window=DateRange(day, day),
        collector_commit="b" * 40,
        registry=REGISTRY,
        open_response=transport,
    )
    assert len(calls) == 2
    assert candidate.manifest["partitions"][0]["observed_count"] == 1


@pytest.mark.parametrize(
    ("status", "content_type", "body"),
    [
        (200, "text/html; charset=utf-8", b"<!DOCTYPE html><html><body>non-session</body></html>"),
        (404, "text/html; charset=utf-8", b"not found"),
    ],
)
def test_bse_equity_eod_keeps_non_session_html_explicitly_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int, content_type: str, body: bytes
) -> None:
    monkeypatch.setattr(
        "market_data.equity_eod_package._BSE_REPORT_RETRY_DELAY_SECONDS", 0.0
    )
    day = date(2026, 12, 12)
    calls: list[tuple[str, dict[str, str]]] = []
    with pytest.raises(CollectorError, match="EQUITY_EOD_NO_USABLE_REPORTS"):
        collect_candidate(
            BlobStore(tmp_path),
            lane="bse_equity_eod",
            window=DateRange(day, day),
            collector_commit="b" * 40,
            registry=REGISTRY,
            open_response=_single_response_transport(
                body, content_type, calls, status=status
            ),
        )
    assert len(calls) == 3
    assert any(f"{day:%Y%m%d}" in url for url, _headers in calls)



def test_participant_oi_uses_ist_date_boundary_for_previous_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import market_data.package_e_run as package_e_run

    class FixedDateTime:
        @staticmethod
        def now(tz):
            return datetime(2026, 11, 19, 21, 28, tzinfo=UTC).astimezone(tz)

    monkeypatch.setattr(package_e_run, "datetime", FixedDateTime)
    monkeypatch.setattr("market_data.transport.datetime", FixedDateTime)
    raw = (
        Path(__file__).resolve().parent / "fixtures" / "nse-participant-oi-19112026-v1.csv"
    ).read_bytes()
    calls: list[tuple[str, dict[str, str]]] = []
    day = date(2026, 11, 19)
    candidate = collect_candidate(
        BlobStore(tmp_path),
        lane="nse_participant_oi",
        window=DateRange(day, day),
        collector_commit="b" * 40,
        registry=REGISTRY,
        open_response=_single_response_transport(raw, "text/csv; charset=utf-8", calls),
    )
    assert len(calls) == 1
    assert calls[0][0].endswith("fao_participant_oi_19112026.csv")
    assert candidate.manifest["partitions"][0]["expected_range"] == {
        "start": day.isoformat(),
        "end": day.isoformat(),
    }
    with pytest.raises(ValueError, match="NSE_OI_WINDOW"):
        collect_candidate(
            BlobStore(tmp_path / "current"),
            lane="nse_participant_oi",
            window=DateRange(date(2026, 11, 20), date(2026, 11, 20)),
            collector_commit="b" * 40,
            registry=REGISTRY,
            open_response=lambda *_args: pytest.fail("rejected IST current date must not fetch"),
        )


def _handbook_fixture_raw() -> bytes:
    header = [
        ["(Per cent)"],
        [
            "Effective Date",
            "Bank Rate",
            "Fix Range LAF Rates",
            "Standing Deposit Facility Rate",
            "Marginal Standing Facility Rate",
            "Cash Reserve Ratio",
            "Statutory Liquidity Ratio",
        ],
        ["Repo", "Reverse Repo"],
        [str(index) for index in range(1, 9)],
    ]

    def table(rows):
        return "<table>" + "".join(
            "<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>"
            for row in rows
        ) + "</table>"

    return (
        table(
            [
                *header,
                ["26-04-2008", "-", "-", "-", "-", "-", "7.75", "-"],
                ["(Continued)"],
            ]
        )
        + table(
            [
                *header,
                ["05-12-2025", "5.50", "5.25", "-", "5.00", "5.50", "-", "-"],
                ["Notes : 1. - : Indicates no change."],
            ]
        )
    ).encode()


def _policy_notice_fixture() -> bytes:
    body = (
        "The MPC voted unanimously to increase the policy repo rate under the"
        " liquidity adjustment facility (LAF) by 25 bps to 6.25 per cent."
        " Consequently, the standing deposit facility (SDF) rate stands"
        " adjusted at 6.00 per cent and the marginal standing facility (MSF)"
        " rate and the Bank Rate at 6.50 per cent. For Press Release:"
        " 2025-2026/1234 the stance remains accommodative."
    )
    date_line = "Date : Mar 07, 2025"
    notice = (
        "<tr><td>( 411 kb )</td></tr>"
        f'<tr><td class="tableheader"><b>{date_line}</b></td></tr>'
        "<tr><td>Statement, March 7, 2025</td></tr>"
        f'<tr class="tablecontent1"><td><p>{body}</p></td></tr>'
        f"<tr><td><p>{body}</p></td></tr>"
    )
    return (
        "<!DOCTYPE html><html><head><title>Press Releases</title></head><body>"
        "<h1>Press Releases</h1><h2>2025</h2>"
        f'<table class="otherbg"><tr><td>{date_line}</td></tr></table>'
        f'<table class="tablebg">{notice}</table>'
        "</body></html>"
    ).encode()


def test_policy_handbook_and_sgb_event_html_are_publicly_granted() -> None:
    fetched = datetime(2026, 12, 4, 12, tzinfo=UTC)
    policy = build_retained_candidate(
        _handbook_fixture_raw(),
        lane="rbi_handbook_policy",
        window=DateRange(date(2008, 4, 1), date(2025, 12, 31)),
        fetched_at=fetched,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    assert (
        public_candidate(policy, lane="rbi_handbook_policy", registry=REGISTRY).manifest[
            "classification"
        ]
        == "public_eligible"
    )
    reserve = build_retained_candidate(
        _handbook_fixture_raw(),
        lane="rbi_handbook_reserve_ratio",
        window=DateRange(date(2008, 4, 1), date(2025, 12, 31)),
        fetched_at=fetched,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    assert (
        public_candidate(reserve, lane="rbi_handbook_reserve_ratio", registry=REGISTRY).manifest[
            "classification"
        ]
        == "public_eligible"
    )
    notice = build_retained_candidate(
        _policy_notice_fixture(),
        lane="rbi_policy_notice",
        window=None,
        fetched_at=fetched,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    assert (
        public_candidate(notice, lane="rbi_policy_notice", registry=REGISTRY).manifest[
            "classification"
        ]
        == "public_eligible"
    )
    event_raw = (
        Path(__file__).parent / "fixtures" / "rbi-sgb-final-redemption-v1.html"
    ).read_bytes()
    event = build_retained_candidate(
        event_raw,
        lane="rbi_sgb_event",
        window=None,
        fetched_at=fetched,
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    public = public_candidate(event, lane="rbi_sgb_event", registry=REGISTRY)
    assert public.manifest["classification"] == "public_eligible"
    assert any(item["content_type"] == "text/html" for item in public.manifest["members"])


def test_default_windows_cover_handbook_history_and_document_discovery() -> None:
    today = date(2026, 12, 15)
    assert default_source_window("rbi_handbook_policy", today) == DateRange(
        date(2008, 4, 1), today
    )
    assert default_source_window("rbi_handbook_reserve_ratio", today) == DateRange(
        date(2008, 4, 1), today
    )
    for lane in ("rbi_policy_notice", "rbi_sgb_event"):
        assert default_source_window(lane, today) == DateRange(
            date(2026, 11, 16), today
        )


def test_publication_skips_semantically_unchanged_snapshot_with_new_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    checkout = init_data_checkout(tmp_path)
    monkeypatch.setattr("market_data.source_publication._repository_is_trusted", lambda _: True)
    raw = _handbook_fixture_raw()
    first_private = build_retained_candidate(
        raw,
        lane="rbi_handbook_policy",
        window=DateRange(date(2008, 4, 1), date(2025, 12, 31)),
        fetched_at=datetime(2026, 12, 4, 12, tzinfo=UTC),
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    second_private = build_retained_candidate(
        raw,
        lane="rbi_handbook_policy",
        window=DateRange(date(2008, 4, 1), date(2026, 12, 15)),
        fetched_at=datetime(2026, 12, 5, 12, tzinfo=UTC),
        collector_commit="c" * 40,
        registry=REGISTRY,
    )
    first = public_candidate(first_private, lane="rbi_handbook_policy", registry=REGISTRY)
    second = public_candidate(second_private, lane="rbi_handbook_policy", registry=REGISTRY)
    assert first.manifest["snapshot_id"] != second.manifest["snapshot_id"]
    first_path, first_commit, first_state = publish_snapshot(
        first, repo=checkout, registry=REGISTRY
    )
    assert first_state == "published"
    second_path, second_commit, second_state = publish_snapshot(
        second, repo=checkout, registry=REGISTRY
    )
    assert second_state == "no_change"
    assert second_commit == first_commit
    assert second_path.name == first_path.name
    assert second_path.name.startswith("extracted-")
    assert git(checkout, "rev-parse", "HEAD") == first_commit


def test_rbi_sgb_event_document_discovery_uses_press_release_body_date(  # noqa: C901
    tmp_path,
) -> None:
    from market_data.package_e_run import collect_rbi_sgb_events

    fixtures = Path(__file__).parent / "fixtures"
    index = (fixtures / "rbi-sgb-index-v1.html").read_bytes()
    press_release = (fixtures / "rbi-sgb-final-redemption-v1.html").read_bytes()
    requested_urls = []

    class Response:
        status = 200

        def __init__(self, raw: bytes):
            self.raw = raw
            self.read = False

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def getheader(self, name: str):
            return {"Content-Type": "text/html; charset=utf-8"}.get(name)

        def read1(self, _size: int):
            if self.read:
                return b""
            self.read = True
            return self.raw

        def close(self):
            return None

    def transport(url: str, _headers, _timeout):
        requested_urls.append(url)
        if "bs_swarnabharat" in url:
            return Response(index)
        if "prid=63964" in url:
            return Response(press_release)
        return Response(b"<html><body>unsupported release shape</body></html>")

    candidates, missing = collect_rbi_sgb_events(
        BlobStore(tmp_path / "cache"),
        requested=DateRange(date(2026, 10, 27), date(2026, 11, 12)),
        collector_commit="b" * 40,
        registry=REGISTRY,
        open_response=transport,
    )
    assert len(candidates) == 1
    assert candidates[0].manifest["partitions"][0]["observed_range"] == {
        "start": "2029-02-10",
        "end": "2029-02-10",
    }
    assert missing == (date(2026, 10, 27),)
    assert requested_urls == [
        "https://www.rbi.org.in/scripts/bs_swarnabharat.aspx",
        "https://www.rbi.org.in/Scripts/BS_PressReleaseDisplay.aspx?prid=63872",
        "https://www.rbi.org.in/Scripts/BS_PressReleaseDisplay.aspx?prid=63964",
    ]


def test_cli_document_discovery_reports_missing_documents_and_no_changes(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path
) -> None:
    from market_data import cli

    notice = build_retained_candidate(
        _policy_notice_fixture(),
        lane="rbi_policy_notice",
        window=None,
        fetched_at=datetime(2026, 12, 4, 12, tzinfo=UTC),
        collector_commit="b" * 40,
        registry=REGISTRY,
    )
    monkeypatch.setattr(cli, "collector_commit", lambda: "b" * 40)
    monkeypatch.setattr(cli, "load_registry", lambda: REGISTRY)
    monkeypatch.setattr(
        cli,
        "collect_source_documents",
        lambda *_args, **_kwargs: ((notice,), (date(2026, 11, 4),)),
    )
    status = cli.source(
        [
            "--lane",
            "rbi_policy_notice",
            "--start",
            "2026-11-01",
            "--end",
            "2026-11-30",
        ]
    )
    assert status == 1
    result = json.loads(capsys.readouterr().out)
    assert result["mode"] == "discover"
    assert result["state"] == "failed"
    assert result["code"] == "SOURCE_DOCUMENTS_INCOMPLETE"
    assert result["missing_dates"] == ["2026-11-04"]
    assert result["collected"] == 1

    monkeypatch.setattr(
        cli,
        "collect_source_documents",
        lambda *_args, **_kwargs: ((), ()),
    )
    status = cli.source(
        [
            "--lane",
            "rbi_sgb_event",
            "--start",
            "2026-11-01",
            "--end",
            "2026-11-30",
        ]
    )
    assert status == 0
    result = json.loads(capsys.readouterr().out)
    assert (result["state"], result["code"]) == ("no_change", "NO_SOURCE_CHANGES")
    assert result["documents"] == []
