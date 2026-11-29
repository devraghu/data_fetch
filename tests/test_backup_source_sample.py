import json
from io import BytesIO
from pathlib import Path
from runpy import run_path
from zipfile import ZipFile

import pytest

DEFINITIONS = run_path(str(Path(__file__).resolve().parents[1] / "scripts/backup_source_sample.py"))
SOURCES = DEFINITIONS["SOURCES"]
inspect_csv = DEFINITIONS["inspect_csv"]
inspect_sample = DEFINITIONS["inspect_sample"]
fetch = DEFINITIONS["fetch"]


@pytest.mark.parametrize(
    "lane", sorted(key for key, source in SOURCES.items() if source.format == "csv")
)
def test_fixed_source_contract(lane):
    source = SOURCES[lane]
    fields = sorted(source.required)
    values = [source.day if field == source.day_field else "synthetic" for field in fields]
    header = ",".join(fields)
    raw = f"{header}\n{','.join(values)}\n".encode()
    assert inspect_csv(raw, source) == 1

    with pytest.raises(ValueError, match="CSV_HEADER_UNQUALIFIED"):
        inspect_csv(b"<html>Not a report</html>", source)
    with pytest.raises(ValueError, match="CSV_ROW_WIDTH"):
        inspect_csv(raw.rstrip(b"\n") + b",unexpected\n", source)
    with pytest.raises(ValueError, match="CSV_OUTSIDE_SAMPLE_BOUNDS"):
        inspect_csv(raw + b"\0", source)


def test_dated_index_report_cannot_satisfy_a_different_session():
    with pytest.raises(ValueError, match="CSV_SESSION_MISMATCH"):
        inspect_csv(
            b"Index Name,Index Date,Closing Index Value\nNifty 50,20-11-2026,100\n",
            SOURCES["nse-index-close"],
        )


@pytest.mark.parametrize(
    "lane", sorted(key for key, source in SOURCES.items() if source.format == "json")
)
def test_json_sources_require_the_documented_envelope_and_fields(lane):
    source = SOURCES[lane]
    row = {column: "synthetic" for column in source.required}
    if source.day_field:
        row[source.day_field] = source.day
    assert inspect_sample(json.dumps([row]).encode(), source) == 1
    with pytest.raises(ValueError, match="JSON_RECORDS_MISSING"):
        inspect_sample(json.dumps(row).encode(), source)
    del row[source.identity]
    with pytest.raises(ValueError, match="JSON_RECORD_SHAPE"):
        inspect_sample(json.dumps([row]).encode(), source)


def test_amfi_workbook_requires_the_xlsx_container():
    source = SOURCES["amfi-benchmark-tiers"]
    data = BytesIO()
    with ZipFile(data, "w") as workbook:
        workbook.writestr("[Content_Types].xml", "")
        workbook.writestr("xl/workbook.xml", "")
    assert inspect_sample(data.getvalue(), source) is None


def test_nse_actions_sample_fetch_uses_fixed_browser_headers(monkeypatch):
    source = SOURCES["nse-corporate-actions"]
    raw = b"[]"

    class Opener:
        def open(self, request, timeout):
            headers = {key.lower(): value for key, value in request.header_items()}
            assert headers["accept-encoding"] == "identity"
            assert headers["referer"] == "https://www.nseindia.in/"
            assert headers["user-agent"].startswith("Mozilla/5.0 ")
            assert timeout == 20
            response = BytesIO(raw)
            response.status = 200
            response.headers = {}
            return response

    monkeypatch.setattr("urllib.request.build_opener", lambda *_args: Opener())
    assert fetch(source) == raw
