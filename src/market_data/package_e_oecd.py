"""Exact OECD India all-items CPI series, preserving native SDMX CSV bytes."""

import csv
import io
import re
from calendar import monthrange
from datetime import datetime
from hashlib import sha256

from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.contracts_v1 import Document
from market_data.package_e import build_package_e_candidate
from market_data.package_e_macro import CpiSeriesIdentity, _cpi_rows, select_revision_rows

OECD_TASK = TaskKey("cpi", "oecd", "local_direct")
OECD_SOURCE = "oecd_india_cpi_sdmx_csv"
OECD_MEMBER = "raw/oecd_india_cpi.csv"
OECD_PATH = (
    "/public/rest/v1/data/OECD.SDD.TPS,DSD_PRICES@DF_PRICES_ALL,1.0/" "IND.M.N.CPI.IX._T.N._Z"
)
_SERIES = "IND.M.N.CPI.IX._T.N._Z"
_IDENTITY = CpiSeriesIdentity("total_all_items", "india", "2015", "not_seasonally_adjusted")
_DIMENSIONS = dict(
    DATAFLOW="OECD.SDD.TPS:DSD_PRICES@DF_PRICES_ALL(1.0)",
    REF_AREA="IND",
    FREQ="M",
    METHODOLOGY="N",
    MEASURE="CPI",
    UNIT_MEASURE="IX",
    EXPENDITURE="_T",
    ADJUSTMENT="N",
    TRANSFORMATION="_Z",
    BASE_PER="2015",
)
_COLUMNS = set(_DIMENSIONS) | {
    "TIME_PERIOD",
    "OBS_VALUE",
    "OBS_STATUS",
    "UNIT_MULT",
    "DURABILITY",
    "DECIMALS",
}


def validate_oecd_window(window: DateRange) -> None:
    start, end = window.start, window.end
    months = (end.year - start.year) * 12 + end.month - start.month
    if not 0 <= months < 34 or start.day != 1 or end.day != monthrange(end.year, end.month)[1]:
        raise ValueError("OECD_CPI_WINDOW")


def build_oecd_cpi_candidate(
    raw: bytes,
    *,
    requested: DateRange,
    created_at: datetime,
    fetched_at: datetime | None,
    collector_commit: str,
    registry: Document,
    parent: Document | None = None,
    prior_rows: list[Document] | None = None,
) -> CandidatePackage:
    validate_oecd_window(requested)
    if not 0 < len(raw) <= 64 * 1024:
        raise ValueError("OECD_CPI_BYTES")
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
    if (
        reader.fieldnames is None
        or len(reader.fieldnames) != len(_COLUMNS)
        or (set(reader.fieldnames) != _COLUMNS)
    ):
        raise ValueError("OECD_CPI_HEADER")
    observations: list[tuple[str, str]] = []
    try:
        records = list(reader)
    except csv.Error:
        raise ValueError("OECD_CPI_CSV") from None
    for row in records:
        if (
            len(observations) == 34
            or None in row
            or any(row[key] != value for key, value in _DIMENSIONS.items())
            or row["OBS_STATUS"] != "A"
            or row["UNIT_MULT"] not in {"", "0"}
            or row["DURABILITY"] != ""
            or not re.fullmatch(r"\d{4}-\d{2}", row["TIME_PERIOD"] or "")
            or not row["OBS_VALUE"]
        ):
            raise ValueError("OECD_CPI_OBSERVATION")
        observations.append((row["TIME_PERIOD"] + "-01", row["OBS_VALUE"]))
    # Reuse the monthly range and missing-period validation, without substituting
    # FRED bytes or attributing the OECD response to FRED.
    rows, missing = _cpi_rows(
        [("date", "value"), *sorted(observations)],
        series_id=_SERIES,
        identity=_IDENTITY,
        start=requested.start,
        end=requested.end,
        evidence=sha256(raw).hexdigest(),
    )
    rows = [
        row | OECD_TASK.fields() | {"subject": dict(kind="series", namespace="oecd", key=_SERIES)}
        for row in rows
    ]
    if (parent is None) != (prior_rows is None):
        raise ValueError("OECD_CPI_REVISION_ANCESTRY")
    if parent is not None and prior_rows is not None:
        if parent["source_ref"] != OECD_SOURCE:
            raise ValueError("OECD_CPI_REVISION_SOURCE")
        rows = select_revision_rows(prior_rows, rows, value_fields=("value",))
    return build_package_e_candidate(
        task=OECD_TASK,
        rows=rows,
        raw_members={OECD_MEMBER: (raw, "text/csv")},
        requested=requested,
        partition_id="oecd_india_cpi",
        scope="oecd_india_total_cpi_2015_nsa",
        source_ref=OECD_SOURCE,
        mapping_version="oecd_sdmx_india_cpi_v1",
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=missing,
        kind="baseline" if parent is None else "correction",
        parent=parent,
    )
