from __future__ import annotations

import gzip
import json
from datetime import date
from pathlib import Path

import pytest
from am_downloader import extracted as am_extracted


def _raw_snapshot(root: Path, *, nav_value: str = "10.5") -> Path:
    raw = root / "raw"
    raw.mkdir(parents=True)
    (root / "metadata.json").write_text(
        json.dumps(
            {
                "fetched_at_utc": "2026-12-15T10:59:28+00:00",
                "report_date": "14-Dec-2026",
                "sources": {
                    "navall": {
                        "url": "https://www.amfiindia.com/spages/NAVAll.txt",
                        "sha256": "a" * 64,
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    (raw / "NAVAll.txt").write_text(
        "Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;Scheme Name;"
        "Plan;Option;Net Asset Value;Date\n"
        "Open Ended Schemes(Equity Scheme - Large Cap Fund)\n"
        "Axis Mutual Fund\n"
        f"1001;;;Large Fund;Direct Plan;Growth;{nav_value};14-Dec-2026\n",
        encoding="utf-8",
    )
    (raw / "aum_average_aum.html").write_text(
        "<html><body><table>"
        "<tr><th>Scheme Code</th><th>Average AUM</th><th>AMC Name</th></tr>"
        "<tr><td>1001</td><td>123.4</td><td>Axis Mutual Fund</td></tr>"
        "</table></body></html>",
        encoding="utf-8",
    )
    (raw / "benchmark_default.html").write_text(
        "<html><body>"
        '<div class="header"><div>Sr no</div><div>Category</div>'
        "<div>Fund Category</div><div>NSE Index Name</div><div>BSE Index</div></div>"
        '<div class="row"><div>1</div><div>Equity</div><div>Large Cap Fund</div>'
        "<div>NIFTY 100</div><div>BSE 100</div></div>"
        "</body></html>",
        encoding="utf-8",
    )
    (raw / "amc_members.html").write_text(
        "<html><body><div class=\"MuiCard-root\">"
        '<img alt="Axis Mutual Fund" src="/logo.png" /><p>Axis Mutual Fund</p>'
        "</div></body></html>",
        encoding="utf-8",
    )
    data = root / "fund_performance" / "data"
    data.mkdir(parents=True)
    (data / "maturity_1_category_1_subcategory_1_mfid_0.json").write_text(
        json.dumps(
            {
                "validationStatus": "SUCCESS",
                "data": [
                    {
                        "schemeName": "Large Fund",
                        "benchmark": "NIFTY 100",
                        "navDate": "14-Dec-2026",
                        "return1YearDirect": 1.5,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return root


def test_extracted_am_snapshot_writes_only_gzip_deltas(tmp_path: Path) -> None:
    raw = _raw_snapshot(tmp_path / "raw-snapshot")
    out = tmp_path / "extracted"
    first = am_extracted.append_extracted_snapshot(
        raw, out, snapshot_date=date(2026, 12, 15)
    )
    assert all(item["state"] == "published" for item in first.values())
    counts = am_extracted.validate_extracted_root(out)
    assert counts["nav"] == 1
    assert counts["fund_performance"] == 1
    assert counts["aum"] == 1
    assert counts["benchmarks"] == 2
    assert counts["amc"] == 1
    files = sorted(path.relative_to(out).as_posix() for path in out.rglob("*") if path.is_file())
    assert all(name.endswith(("manifest.json", "rows.jsonl.gz")) for name in files)
    assert not any(
        name.endswith((".html", ".txt", ".csv", ".xlsx", ".json"))
        and "manifest" not in name
        for name in files
    )
    nav_manifest_path = next((out / "nav").rglob("manifest.json"))
    manifest = json.loads(nav_manifest_path.read_text(encoding="utf-8"))
    assert manifest["kind"] == "baseline"
    payload = gzip.decompress((nav_manifest_path.parent / "rows.jsonl.gz").read_bytes())
    row = json.loads(payload)
    assert row["scheme_code"] == "1001"
    assert row["nav_date"] == "2026-12-14"
    assert row["nav"] == "10.5"

    # Same snapshot next day: all tables unchanged -> no new batch/files.
    before = files
    second = am_extracted.append_extracted_snapshot(
        raw, out, snapshot_date=date(2026, 12, 16)
    )
    assert all(item["state"] == "no_change" for item in second.values())
    after = sorted(path.relative_to(out).as_posix() for path in out.rglob("*") if path.is_file())
    assert after == before

    # Changed NAV value plus new date emits only the changed/new NAV rows.
    raw2 = _raw_snapshot(tmp_path / "raw-snapshot-2", nav_value="11.25")
    nav_path = raw2 / "raw" / "NAVAll.txt"
    nav_path.write_text(
        nav_path.read_text(encoding="utf-8")
        + "1002;;;New Fund;Direct Plan;Growth;20.0;14-Dec-2026\n",
        encoding="utf-8",
    )
    third = am_extracted.append_extracted_snapshot(
        raw2, out, snapshot_date=date(2026, 12, 16)
    )
    assert third["nav"]["state"] == "published"
    assert third["nav"]["rows"] == 2
    assert third["fund_performance"]["state"] == "no_change"
    assert third["aum"]["state"] == "no_change"
    assert third["benchmarks"]["state"] == "no_change"
    tables = am_extracted.load_am_extracted_root(out)
    nav_rows = tables["nav"]
    assert len(nav_rows) == 3
    assert {row["scheme_code"] for row in nav_rows} == {"1001", "1001", "1002"}


def test_extracted_am_validation_rejects_tampered_batch(tmp_path: Path) -> None:
    raw = _raw_snapshot(tmp_path / "raw-snapshot")
    out = tmp_path / "extracted"
    am_extracted.append_extracted_snapshot(raw, out, snapshot_date=date(2026, 12, 15))
    manifest_path = next(
        (out / "fund_performance").rglob("manifest.json")
    )
    payload = manifest_path.parent / "rows.jsonl.gz"
    payload.write_bytes(payload.read_bytes() + b"tamper")
    with pytest.raises(am_extracted.AmExtractedError, match="AM_BATCH_INVALID"):
        am_extracted.validate_extracted_root(out)
