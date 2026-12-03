"""Bounded, transport-injected collection from the dated NSE OI archive."""

from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path

from market_data.artifacts import BlobStore
from market_data.collector import DateRange, TaskKey
from market_data.repair import Calendar, RepairPlan, plan
from market_data.transport import Downloader, FetchError, FetchReceipt, OpenResponse

_NSE = "nsearchives.nseindia.com"
_NSE_LEGACY = "archives.nseindia.com"
_MONTHS = "JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split()
_TASK = TaskKey("flows_participant_oi", "nse", "local_direct")
_SGB_TASK = TaskKey("sgb_quotes", "nse", "local_direct")


@dataclass(frozen=True, slots=True)
class OiRepair:
    requested: RepairPlan
    retained: tuple[tuple[date, FetchReceipt], ...]
    failed: tuple[tuple[date, str], ...]
    unattempted: tuple[date, ...]
    retry_after_seconds: int | None


@dataclass(frozen=True, slots=True)
class SgbQuoteRepair:
    """Bounded, date-addressed SGB archive collection outcome."""

    requested: RepairPlan
    retained: tuple[tuple[date, FetchReceipt], ...]
    failed: tuple[tuple[date, str], ...]
    unattempted: tuple[date, ...]
    retry_after_seconds: int | None


def repair_participant_oi(
    store: BlobStore,
    calendar: Calendar,
    window: DateRange,
    now: datetime,
    retained_days: set[date],
    *,
    batch: int,
    open_response: OpenResponse,
    manual: bool = False,
    after: date | None = None,
    validate_report: bool = True,
) -> OiRepair:
    """Fetch due gaps and revision overlap, never infer closure from an unavailable report."""
    if (
        calendar.task != _TASK
        or type(batch) is not int
        or not 1 <= batch <= 10
        or type(manual) is not bool
        or type(validate_report) is not bool
        or (after is not None and type(after) is not date)
    ):
        raise ValueError("NSE_OI_REPAIR_SCOPE")
    # Retention drives scheduling, but never counts as acceptance.
    requested = replace(
        plan(
            calendar,
            window,
            now,
            retained_days,
            batch=batch,
            manual=manual,
            after=after,
        ),
        complete_through=None,
    )
    received = []
    failed = []
    retry_after = None
    for day in requested.queued:
        try:
            received.append(
                (
                    day,
                    fetch_participant_oi(
                        store,
                        day,
                        open_response=open_response,
                        validate_report=validate_report,
                    ),
                )
            )
        except FetchError as exc:
            failed.append((day, str(exc)))
            if exc.status in {401, 403, 429} or exc.retry_after is not None:
                retry_after = exc.retry_after
                break
    unattempted = requested.queued[len(received) + len(failed) :]
    return OiRepair(requested, tuple(received), tuple(failed), unattempted, retry_after)


def fetch_participant_oi(
    store: BlobStore, day: date, *, open_response: OpenResponse, validate_report: bool = True
) -> FetchReceipt:
    """Retain a bounded CSV; repair requires validation before counting a retained day."""
    from market_data.package_e import parse_nse_participant_oi

    if type(day) is not date:
        raise ValueError("NSE_OI_DATE_REQUIRED")

    def validate(path: Path) -> None:
        if validate_report:
            parse_nse_participant_oi(path.read_bytes(), expected_day=day)

    return Downloader(store, frozenset({_NSE}), open_response=open_response).fetch(
        f"https://{_NSE}/content/nsccl/fao_participant_oi_{day:%d%m%Y}.csv",
        "text/csv",
        limit=64 * 1024,
        validate=validate,
        timeout=10,
        total_timeout=20,
    )


def repair_sgb_quotes(
    store: BlobStore,
    calendar: Calendar,
    window: DateRange,
    now: datetime,
    retained_days: set[date],
    *,
    batch: int,
    open_response: OpenResponse,
    manual: bool = False,
    after: date | None = None,
) -> SgbQuoteRepair:
    """Fetch only calendar-approved SGB quote gaps/revisions from dated archives.

    Select legacy or UDiFF by the exchange's format cutover date.
    Unknown calendar dates remain unknown, not market closures.
    ``retained_days`` must contain only dates whose candidates were accepted by
    the downstream importer. A fetched/staged candidate whose import failed
    remains a gap and is retried on the next daily run.
    """
    from market_data.package_e_sgb import (
        NSE_SGB_UDIFF_START,
        SGB_UDIFF_ZIP_LIMIT,
        nse_udiff_csv_member,
        parse_nse_legacy_sgb_quotes,
        parse_sgb_udiff_quotes,
    )

    if (
        calendar.task != _SGB_TASK
        or type(batch) is not int
        or not 1 <= batch <= 10
        or (after is not None and type(after) is not date)
    ):
        raise ValueError("NSE_SGB_REPAIR_SCOPE")
    requested = replace(
        plan(
            calendar,
            window,
            now,
            retained_days,
            batch=batch,
            manual=manual,
            after=after,
        ),
        complete_through=None,
    )
    received: list[tuple[date, FetchReceipt]] = []
    failed: list[tuple[date, str]] = []
    retry_after = None
    for day in requested.queued:
        legacy = day < NSE_SGB_UDIFF_START
        if legacy:
            host = _NSE_LEGACY
            month = _MONTHS[day.month - 1]
            filename = f"cm{day.day:02}{month}{day.year}bhav.csv.zip"
            path = f"/content/historical/EQUITIES/{day.year}/{month}/{filename}"
        else:
            host = _NSE
            path = f"/content/cm/BhavCopy_NSE_CM_0_0_0_{day:%Y%m%d}_F_0000.csv.zip"

        def validate(file: Path, expected_day: date = day, use_legacy: bool = legacy) -> None:
            raw = nse_udiff_csv_member(file.read_bytes())
            report = (
                parse_nse_legacy_sgb_quotes(raw)
                if use_legacy
                else parse_sgb_udiff_quotes(raw, exchange="NSE", sgb_series=frozenset({"GB"}))
            )
            if report.day != expected_day:
                raise ValueError("SGB_ARCHIVE_DATE_MISMATCH")

        try:
            receipt = Downloader(store, frozenset({host}), open_response=open_response).fetch(
                f"https://{host}{path}",
                "application/zip",
                limit=SGB_UDIFF_ZIP_LIMIT,
                validate=validate,
                timeout=15,
                total_timeout=30,
            )
            received.append((day, receipt))
        except FetchError as exc:
            failed.append((day, str(exc)))
            if exc.status in {401, 403, 429} or exc.retry_after is not None:
                retry_after = exc.retry_after
                break
    unattempted = requested.queued[len(received) + len(failed) :]
    return SgbQuoteRepair(
        requested, tuple(received), tuple(failed), tuple(unattempted), retry_after
    )
