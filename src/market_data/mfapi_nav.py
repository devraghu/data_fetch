"""Bounded MFAPI payload validation and per-scheme repair over explicit calendars."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256

from market_data.collector import CollectorError, DateRange
from market_data.contracts_v1 import strict_json
from market_data.repair import Calendar, plan
from market_data.transport import FetchError

_CODE = re.compile(r"[1-9][0-9]{0,11}")
_DAY = re.compile(r"([0-9]{2})-([0-9]{2})-([0-9]{4})")
_NAV = re.compile(r"(?:0|[1-9][0-9]{0,17})(?:\.[0-9]{1,18})?")
_MAX_BYTES = 16 * 1024 * 1024
_MAX_ROWS = 100_000


@dataclass(frozen=True)
class NavChange:
    code: str
    day: date
    nav: Decimal
    evidence: str
    corrected: bool


@dataclass(frozen=True)
class SchemeRepair:
    code: str
    requested: tuple[date, ...]
    missing: tuple[date, ...]
    changes: tuple[NavChange, ...]
    unknown_days: tuple[date, ...]
    reason: str
    raw: bytes | None = None


@dataclass(frozen=True)
class LatestSnapshot:
    observations: dict[str, tuple[date, Decimal]]
    missing_nav: frozenset[str]


def _code(value: object) -> str:
    if type(value) is int:
        value = str(value)
    if not isinstance(value, str) or not _CODE.fullmatch(value):
        raise CollectorError("INVALID_MFAPI_CODE")
    return value


def _decode(raw: bytes) -> object:
    if not 0 < len(raw) <= _MAX_BYTES:
        raise CollectorError("MFAPI_PAYLOAD_SIZE")
    try:
        return strict_json(raw)
    except (ValueError, RecursionError) as exc:
        raise CollectorError("INVALID_MFAPI_JSON") from exc


def _observation(row: object) -> tuple[date, Decimal]:
    if not isinstance(row, dict):
        raise CollectorError("INVALID_MFAPI_OBSERVATION")
    stamp, value = row.get("date"), row.get("nav")
    match = _DAY.fullmatch(stamp) if isinstance(stamp, str) else None
    if match is None or not isinstance(value, str) or not _NAV.fullmatch(value):
        raise CollectorError("INVALID_MFAPI_OBSERVATION")
    day, month, year = map(int, match.groups())
    nav = Decimal(value)
    try:
        observed = date(year, month, day)
    except ValueError as exc:
        raise CollectorError("INVALID_MFAPI_DATE") from exc
    if nav <= 0:
        raise CollectorError("NONPOSITIVE_MFAPI_NAV")
    return observed, nav


def parse_history(raw: bytes, code: str) -> dict[date, Decimal]:
    document = _decode(raw)
    if not isinstance(document, dict) or not isinstance(document.get("meta"), dict):
        raise CollectorError("INVALID_MFAPI_HISTORY")
    if document.get("status") != "SUCCESS" or _code(document["meta"].get("scheme_code")) != code:
        raise CollectorError("MFAPI_HISTORY_IDENTITY_OR_STATUS")
    rows = document.get("data")
    if not isinstance(rows, list) or len(rows) > _MAX_ROWS:
        raise CollectorError("INVALID_MFAPI_HISTORY_ROWS")
    result: dict[date, Decimal] = {}
    for row in rows:
        day, value = _observation(row)
        if day in result:
            raise CollectorError("DUPLICATE_MFAPI_DATE")
        result[day] = value
    return result


def inspect_latest(raw: bytes) -> LatestSnapshot:
    """Distinguish explicit null NAV from an invalid bulk response."""
    rows = _decode(raw)
    if not isinstance(rows, list) or not 0 < len(rows) <= _MAX_ROWS:
        raise CollectorError("INVALID_MFAPI_BULK")
    result: dict[str, tuple[date, Decimal]] = {}
    missing: set[str] = set()
    for row in rows:
        if not isinstance(row, dict) or "nav" not in row:
            raise CollectorError("INVALID_MFAPI_OBSERVATION")
        code = _code(row.get("schemeCode"))
        if code in result or code in missing:
            raise CollectorError("DUPLICATE_MFAPI_SCHEME")
        if row["nav"] is None:
            # Presence is not a usable price. Still validate the supplied date.
            _observation({"nav": "1", "date": row.get("date")})
            missing.add(code)
        else:
            result[code] = _observation(row)
    if not result:
        raise CollectorError("MFAPI_BULK_NO_USABLE_NAV")
    return LatestSnapshot(result, frozenset(missing))


def parse_latest(raw: bytes) -> dict[str, tuple[date, Decimal]]:
    """Return only a fully valued bulk response for strict callers."""
    result = inspect_latest(raw)
    if result.missing_nav:
        raise CollectorError("PARTIAL_MFAPI_BULK_NAV")
    return result.observations


def repair_history(
    calendar: Calendar,
    window: DateRange,
    now: datetime,
    accepted: Mapping[str, Mapping[date, Decimal]],
    fetch: Callable[[str, DateRange], bytes],
    *,
    scheme_budget: int,
    day_budget: int,
    after_code: str | None = None,
) -> tuple[SchemeRepair, ...]:
    """Run a bounded sequential repair; only accepted checkpoints come from the caller.

    The keys of ``accepted`` define registry scope, including inactive schemes
    and new codes with empty history. A caller supplies the approved transport
    and persists source bytes before accepting any returned change. Returns
    original bytes for each usable response (including verified no-change).
    """
    if (
        calendar.task.dataset_id != "mf_nav"
        or calendar.task.provider_id != "mfapi"
        or not 1 <= scheme_budget <= 8
        or (after_code is not None and _code(after_code) != after_code)
    ):
        raise CollectorError("INVALID_MFAPI_REPAIR_SCOPE")
    results = []
    for code in sorted(accepted):
        if _code(code) != code:
            raise CollectorError("INVALID_MFAPI_CODE")
        if after_code is not None and code <= after_code:
            continue
        results.append(_repair_one(calendar, window, now, code, accepted[code], fetch, day_budget))
        if len(results) == scheme_budget:
            break
    return tuple(results)


def _repair_one(
    calendar: Calendar,
    window: DateRange,
    now: datetime,
    code: str,
    accepted: Mapping[date, Decimal],
    fetch: Callable[[str, DateRange], bytes],
    budget: int,
) -> SchemeRepair:
    work = plan(calendar, window, now, set(accepted), batch=budget)
    if not work.queued:
        return SchemeRepair(
            code, (), (), (), work.unknown, "CALENDAR_UNKNOWN" if work.unknown else "NOT_DUE"
        )
    try:
        raw = fetch(code, DateRange(min(work.queued), max(work.queued)))
        response = parse_history(raw, code)
    except FetchError:
        return SchemeRepair(code, work.queued, work.queued, (), work.unknown, "HISTORY_UNAVAILABLE")
    except CollectorError:
        return SchemeRepair(code, work.queued, work.queued, (), work.unknown, "HISTORY_INVALID")
    digest = sha256(raw).hexdigest()
    missing = tuple(day for day in work.queued if day not in response)
    changes = tuple(
        NavChange(code, day, response[day], digest, day in accepted)
        for day in work.queued
        if day in response and response[day] != accepted.get(day)
    )
    return SchemeRepair(
        code,
        work.queued,
        missing,
        changes,
        work.unknown,
        "PARTIAL_HISTORY" if missing or work.unknown else "HISTORY_VERIFIED",
        raw,
    )
