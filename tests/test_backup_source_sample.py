from pathlib import Path
from runpy import run_path

import pytest

DEFINITIONS = run_path(str(Path(__file__).resolve().parents[1] / "scripts/backup_source_sample.py"))
SOURCES = DEFINITIONS["SOURCES"]
inspect_csv = DEFINITIONS["inspect_csv"]


@pytest.mark.parametrize("lane", sorted(SOURCES))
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
