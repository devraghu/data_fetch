import base64
import csv
import gzip
import hashlib
import json
import urllib.error
from pathlib import Path
from runpy import run_path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/backup_yahoo_equity.py"
DEFINITIONS = run_path(str(SCRIPT))
CollectionError = DEFINITIONS["CollectionError"]
parse_master = DEFINITIONS["parse_master"]
select_tickers = DEFINITIONS["select_tickers"]
parse_chart_response = DEFINITIONS["parse_chart_response"]
collect = DEFINITIONS["collect"]
create_synthetic_package = DEFINITIONS["create_synthetic_package"]
source_master_url = DEFINITIONS["source_master_url"]
parse_dates = DEFINITIONS["parse_dates"]
fetch_yahoo_chart = DEFINITIONS["fetch_yahoo_chart"]


def test_nse_master_preserves_listing_identity_fields():
    raw = (
        b"SYMBOL,NAME OF COMPANY,SERIES,ISIN NUMBER,DATE OF LISTING\n"
        b"RELIANCE,Reliance Industries Ltd,EQ,INE002A01018,29-Nov-1995\n"
        b"M&M, Mahindra and Mahindra Ltd ,BE,INE101A01026,01-Jan-1996\n"
    )
    rows = parse_master(raw, "NSE")
    assert [
        (row.symbol, row.company_name, row.series, row.isin, row.listing_date, row.yahoo_ticker)
        for row in rows
    ] == [
        ("RELIANCE", "Reliance Industries Ltd", "EQ", "INE002A01018", "29-Nov-1995", "RELIANCE.NS"),
        ("M&M", "Mahindra and Mahindra Ltd", "BE", "INE101A01026", "01-Jan-1996", "M&M.NS"),
    ]


def test_bse_security_list_maps_code_and_preserves_source_fields(tmp_path, monkeypatch):
    raw = (
        b"Security Code,Issuer Name,Security Id,Security Name,Status,Group,Face Value,"
        b"ISIN No,Instrument\n"
        b"500325,Reliance Industries Ltd,RELIANCE,Reliance Industries Ltd,Active,A ,10.00,"
        b"INE002A01018,Equity,,,,,\n"
    )
    rows = parse_master(raw, "BSE")
    assert rows[0].symbol == "500325"
    assert rows[0].yahoo_ticker == "RELIANCE.BO"
    assert rows[0].company_name == "Reliance Industries Ltd"
    assert rows[0].series == "A"
    assert rows[0].isin == "INE002A01018"
    assert rows[0].listing_date == ""
    assert rows[0].source_fields["Security Id"] == "RELIANCE"
    assert rows[0].source_fields["Group"] == "A"
    path = tmp_path / "Equity.csv"
    path.write_bytes(raw)
    read_export = DEFINITIONS["read_bse_master_export"]
    assert read_export("BSE", "500325", path) == raw
    read_runner_export = DEFINITIONS["read_bse_runner_export"]
    monkeypatch.setenv("BSE_EXPORT_BASE64", base64.b64encode(raw).decode("ascii"))
    monkeypatch.setenv("BSE_EXPORT_SHA256", hashlib.sha256(raw).hexdigest())
    assert read_runner_export("BSE", "500325") == raw
    monkeypatch.setenv("BSE_EXPORT_SHA256", "0" * 64)
    with pytest.raises(CollectionError, match="BSE_EXPORT_HASH_MISMATCH"):
        read_runner_export("BSE", "500325")
    with pytest.raises(CollectionError, match="BSE_EXPORT_CODE_MISMATCH"):
        read_export("BSE", "500001", path)
    path.write_bytes(raw.replace(b"Active", b"Suspended"))
    with pytest.raises(CollectionError, match="BSE_EXPORT_SCOPE_MISMATCH"):
        read_export("BSE", "500325", path)


def test_bse_security_code_missing_is_retained_as_unmapped():
    raw = (
        b"Security Code,Issuer Name,Security Id,Security Name,Status,Group,Face Value,"
        b"ISIN No,Instrument\n"
        b",Reliance Industries Ltd,RELIANCE,Reliance Industries Ltd,Active,A ,10.00,"
        b"INE002A01018,Equity,,,,,\n"
    )
    row = parse_master(raw, "BSE")[0]
    assert row.symbol == ""
    assert row.yahoo_ticker == ""
    assert row.mapping_reason == "MASTER_SYMBOL_MISSING"


def test_unqualified_or_ambiguous_masters_fail_closed():
    with pytest.raises(CollectionError, match="MASTER_HEADER_UNQUALIFIED"):
        parse_master(b"Symbol,Name\nRELIANCE,Reliance\n", "NSE")
    with pytest.raises(CollectionError, match="MASTER_COLUMN_AMBIGUOUS"):
        parse_master(
            b"SYMBOL,NAME OF COMPANY,SERIES,ISIN NUMBER,DATE OF LISTING,LISTING DATE\n"
            b"X,X Ltd,EQ,INE000A01000,01-Jan-2000,01-Jan-2000\n",
            "NSE",
        )


def test_symbol_selection_requires_exact_master_membership():
    rows = parse_master(
        b"SYMBOL,NAME OF COMPANY,SERIES,ISIN NUMBER,DATE OF LISTING\n"
        b"RELIANCE,Reliance Industries Ltd,EQ,INE002A01018,29-Nov-1995\n",
        "NSE",
    )
    assert select_tickers(rows, "reliance") == (["RELIANCE.NS"], ["RELIANCE"])
    with pytest.raises(CollectionError, match="SYMBOL_NOT_IN_MASTER"):
        select_tickers(rows, "NOT_A_LISTING")


def test_chart_parser_keeps_adjusted_close_dividend_and_split_separate():
    raw = DEFINITIONS["_synthetic_chart"]()
    rows, missing_adjusted = parse_chart_response(
        raw,
        "RELIANCE.NS",
        DEFINITIONS["date"](2024, 10, 23),
        DEFINITIONS["date"](2024, 10, 29),
        hashlib.sha256(raw).hexdigest(),
    )
    assert missing_adjusted == 0
    assert rows[0]["close"] == 101
    assert rows[0]["adj_close"] == 100
    assert rows[0]["currency"] == "INR"
    assert rows[2]["dividend_amount"] == 2.0
    assert rows[3]["split_numerator"] == 2
    assert rows[3]["split_denominator"] == 1
    assert rows[0]["price_basis"] == "provider_reported"


def test_missing_adjusted_close_is_partial_not_replaced():
    raw = json.dumps(
        {
            "chart": {
                "result": [
                    {
                        "meta": {
                            "currency": "INR",
                            "symbol": "RELIANCE.BO",
                            "exchangeName": "BSE",
                        },
                        "timestamp": [
                            int(
                                DEFINITIONS["datetime"](
                                    2024,
                                    10,
                                    23,
                                    tzinfo=DEFINITIONS["MARKET_TZ"],
                                ).timestamp()
                            )
                        ],
                        "indicators": {
                            "quote": [
                                {
                                    "open": [100],
                                    "high": [101],
                                    "low": [99],
                                    "close": [100],
                                    "volume": [10],
                                }
                            ]
                        },
                        "events": {},
                    }
                ],
                "error": None,
            }
        }
    ).encode()
    rows, missing = parse_chart_response(
        raw,
        "RELIANCE.BO",
        DEFINITIONS["date"](2024, 10, 23),
        DEFINITIONS["date"](2024, 10, 24),
        "hash",
    )
    assert missing == 1
    assert rows[0]["adj_close"] is None
    with pytest.raises(CollectionError, match="YAHOO_LISTING_MISMATCH"):
        parse_chart_response(
            raw,
            "500325.BO",
            DEFINITIONS["date"](2024, 10, 23),
            DEFINITIONS["date"](2024, 10, 24),
            "hash",
        )


def test_dates_and_bse_master_source_are_explicitly_bounded():
    start, end = parse_dates("2026-11-01", "2026-11-30")
    assert (end - start).days == 29
    with pytest.raises(CollectionError, match="DATE_WINDOW_OUTSIDE_BOUNDS"):
        parse_dates("2026-10-01", "2026-11-01")
    with pytest.raises(CollectionError, match="DATE_FORMAT_INVALID"):
        parse_dates("20261101", "20261130")
    assert source_master_url("BSE") == (
        "https://api.bseindia.com/BseIndiaAPI/api/LitsOfScripCSVDownload/w"
        "?Group=&Scripcode=&segment=Equity&status="
    )
    assert source_master_url("NSE").endswith("/EQUITY_L.csv")
    assert "Scripcode=500325&" in source_master_url("BSE", "500325")
    assert source_master_url("BSE", "500325,500001") == source_master_url("BSE")


def test_collection_writes_hash_manifest_and_original_yahoo_responses(tmp_path):
    raw_master = (
        b"SYMBOL,NAME OF COMPANY,SERIES,ISIN NUMBER,DATE OF LISTING\n"
        b"FIXTURE,Fixture Industries Ltd,EQ,INE000A01000,01-Jan-2000\n"
    )
    raw_chart = DEFINITIONS["_synthetic_chart"]()
    output = tmp_path / "package"
    receipt = collect(
        exchange="NSE",
        raw_master=raw_master,
        master_url="https://archives.nseindia.com/content/equities/EQUITY_L.csv",
        start=DEFINITIONS["date"](2024, 10, 23),
        end=DEFINITIONS["date"](2024, 10, 29),
        output=output,
        chart_fetcher=lambda _ticker, _start, _end: raw_chart,
        sleeper=lambda _seconds: None,
    )
    assert receipt["outcome"] == "success"
    assert receipt["coverage"] == "unknown"
    assert receipt["master_snapshot_label"] == "source_date_unreported"
    with (output / "universe.csv").open(newline="", encoding="utf-8") as stream:
        universe = next(csv.DictReader(stream))
    assert universe["symbol"] == "FIXTURE"
    assert universe["company_name"] == "Fixture Industries Ltd"
    assert universe["series"] == "EQ"
    assert universe["isin"] == "INE000A01000"
    with (output / "yahoo_eod.csv").open(newline="", encoding="utf-8") as stream:
        prices = list(csv.DictReader(stream))
    assert len(prices) == 4
    assert prices[-1]["split_numerator"] == "2"
    with gzip.open(output / "yahoo_chart_raw.jsonl.gz", "rt", encoding="utf-8") as stream:
        raw_record = json.loads(next(stream))
    assert base64_decode(raw_record["response_base64"]) == raw_chart
    assert raw_record["sha256"] == hashlib.sha256(raw_chart).hexdigest()
    assert (
        receipt["artifacts"]["NSE_EQUITY_MASTER.csv"]["sha256"]
        == hashlib.sha256(raw_master).hexdigest()
    )
    assert (output / "SHA256SUMS").exists()


def test_synthetic_package_works_for_both_exchange_masters(tmp_path):
    for exchange in ("NSE", "BSE"):
        receipt = create_synthetic_package(tmp_path / exchange, exchange)
        assert receipt["outcome"] == "success"
        assert receipt["observation_rows"] == 4
        assert (tmp_path / exchange / "receipt.json").exists()
        if exchange == "BSE":
            assert receipt["master_snapshot_label"] == "undated_filtered_export"


def test_yahoo_429_honors_bounded_retry_after_then_stops():
    class RateLimitedOpener:
        calls = 0

        def open(self, request, timeout):
            self.calls += 1
            raise urllib.error.HTTPError(
                request.full_url,
                429,
                "Too Many Requests",
                {"Retry-After": "3"},
                None,
            )

    opener = RateLimitedOpener()
    sleeps = []
    with pytest.raises(CollectionError, match="YAHOO_HTTP_429"):
        fetch_yahoo_chart(
            "RELIANCE.NS",
            DEFINITIONS["date"](2024, 10, 23),
            DEFINITIONS["date"](2024, 10, 24),
            opener=opener,
            sleeper=sleeps.append,
        )
    assert opener.calls == 3
    assert sleeps == [3, 3]


def test_rate_limit_circuit_breaker_records_unattempted_tickers(tmp_path):
    raw_master = (
        b"SYMBOL,NAME OF COMPANY,SERIES,ISIN NUMBER,DATE OF LISTING\n"
        b"AAA,A Ltd,EQ,INE000A01000,01-Jan-2000\n"
        b"BBB,B Ltd,EQ,INE000A01001,01-Jan-2000\n"
    )

    def rate_limited(_ticker, _start, _end):
        raise CollectionError("YAHOO_HTTP_429")

    output = tmp_path / "rate-limit"
    receipt = collect(
        exchange="NSE",
        raw_master=raw_master,
        master_url="https://archives.nseindia.com/content/equities/EQUITY_L.csv",
        start=DEFINITIONS["date"](2024, 10, 23),
        end=DEFINITIONS["date"](2024, 10, 24),
        output=output,
        chart_fetcher=rate_limited,
        sleeper=lambda _seconds: None,
    )
    assert receipt["outcome"] == "partial"
    assert receipt["attempted_tickers"] == 1
    assert receipt["failed_tickers"] == 1
    assert receipt["not_attempted_tickers"] == 1
    with (output / "ticker_outcomes.csv").open(newline="", encoding="utf-8") as stream:
        outcomes = list(csv.DictReader(stream))
    assert [item["state"] for item in outcomes] == ["failed", "not_attempted"]


def base64_decode(value: str) -> bytes:
    import base64

    return base64.b64decode(value, validate=True)
