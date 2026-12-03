"""Offline parsing of AMFI NAVAll; never asserts universe or day qualification."""

from __future__ import annotations

import csv
import re
from collections import Counter
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from hashlib import sha256
from io import StringIO

from market_data.collector import CollectorError

_MAX_BYTES = 32 * 1024 * 1024
_MAX_ROWS = 100_000
_HEADER = (
    "schemecode",
    "isindivpayout/isingrowth",
    "isindivreinvestment",
    "schemename",
    "netassetvalue",
    "date",
)
_HEADER_WITH_PLAN_OPTION = (*_HEADER[:4], "plan", "option", *_HEADER[4:])
_SECTION = re.compile(r"(?:(?:open|closed?)[ -]ended|interval(?: fund)?)\s+schemes\s*\(.+\)", re.I)
_CODE = re.compile(r"[1-9][0-9]{0,11}")
_NAV = re.compile(r"[0-9]{1,18}(?:\.[0-9]{1,18})?")
_DATE = re.compile(r"([0-9]{2})-([a-z]{3})-([0-9]{4})", re.I | re.ASCII)
_MONTHS = dict(zip("jan feb mar apr may jun jul aug sep oct nov dec".split(), range(1, 13)))


@dataclass(frozen=True)
class NavAllRow:
    code: str
    date: date | None
    nav: Decimal | None
    issue: str | None
    section: str | None
    amc: str | None
    name: str | None
    isin_growth_or_payout: str | None
    isin_reinvestment: str | None
    line: int


@dataclass(frozen=True)
class NavAll:
    sha256: str
    rows: tuple[NavAllRow, ...]
    present_codes: frozenset[str]
    duplicate_codes: frozenset[str]
    issues: dict[str, int]
    nav_days: dict[date, int]
    section_counts: dict[str, int]
    terminated: bool


def _date(text: str) -> date | None:
    if match := _DATE.fullmatch(text):
        day, month, year = match.groups()
        try:
            return date(int(year), _MONTHS[month.lower()], int(day))
        except (KeyError, ValueError):
            pass
    return None


def _observation(
    row: list[str], expected_width: int, section: str | None, amc: str | None, line: int
) -> NavAllRow:
    if len(row) != expected_width:
        return NavAllRow(row[0], None, None, "NAV_ROW_SHAPE", section, amc, None, None, None, line)
    code, isin, reinvestment, name = row[:4]
    # Plan and Option, when supplied, remain available in the retained raw feed.
    value, stamp = row[-2:]
    day = _date(stamp)
    nav = Decimal(value) if _NAV.fullmatch(value) else None
    if not section or not amc or not name:
        issue = "NAV_ROW_CONTEXT"
    elif day is None:
        issue = "INVALID_NAV_DATE"
    elif nav is None:
        issue = "INVALID_NAV"
    elif nav.is_zero():
        issue = "ZERO_NAV_TERMINAL_OUTCOME_UNKNOWN"
    else:
        issue = None
    return NavAllRow(
        code, day, nav, issue, section, amc, name, isin or None, reinvestment or None, line
    )


def parse_navall(raw: bytes) -> NavAll:  # noqa: C901 - one pass over header/section/row state
    """Keep identity presence distinct from NAV validity, recency and coverage.

    Raw content (including malformed/duplicate rows) is the evidence. The
    consumer must separately verify the acquisition, day and expected scope.
    """
    if not 0 < len(raw) <= _MAX_BYTES or b"\0" in raw:
        raise CollectorError("NAVAll payload outside bounds")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise CollectorError("NAVAll invalid encoding") from exc
    reader = csv.reader(StringIO(text, newline=""), delimiter=";", strict=True)
    rows: list[NavAllRow] = []
    codes: set[str] = set()
    duplicates: set[str] = set()
    issues: Counter[str] = Counter()
    days: Counter[date] = Counter()
    sections: Counter[str] = Counter()
    section = amc = None
    header_width = 0
    unscoped_rows = 0
    try:
        for fields in reader:
            if reader.line_num > 2 * _MAX_ROWS:
                raise CollectorError("NAVAll line limit")
            row = [field.strip() for field in fields]
            if not any(row):
                continue
            fields = tuple("".join(field.lower().split()) for field in row)
            if fields in (_HEADER, _HEADER_WITH_PLAN_OPTION):
                header_width = len(row)
            elif len(row) == 1 and _SECTION.fullmatch(row[0]):
                section, amc = row[0], None
                sections.setdefault(section, 0)
            elif len(row) == 1 and section and row[0].lower().endswith("mutual fund"):
                amc = row[0]
            elif _CODE.fullmatch(row[0]):
                if len(rows) >= _MAX_ROWS:
                    raise CollectorError("NAVAll row limit")
                if not header_width:
                    unscoped_rows += 1
                observation = _observation(
                    row,
                    header_width or len(_HEADER),
                    section if header_width else None,
                    amc if header_width else None,
                    reader.line_num,
                )
                rows.append(observation)
                if observation.issue:
                    issues[observation.issue] += 1
                if observation.date is not None:
                    days[observation.date] += 1
                if section:
                    sections[section] += 1
                if row[0] in codes:
                    duplicates.add(row[0])
                    issues["DUPLICATE_SCHEME_CODE"] += 1
                codes.add(row[0])
            else:
                issues["UNRECOGNIZED_NAV_LINE"] += 1
                # Do not attach subsequent records to a stale AMC/section.
                section = amc = None
    except csv.Error as exc:
        raise CollectorError("NAVAll malformed CSV") from exc
    if not header_width or not rows:
        raise CollectorError("NAVAll data or expected header missing")
    if unscoped_rows:
        issues["NAV_ROWS_BEFORE_HEADER"] = unscoped_rows
    terminated = text.endswith(("\r", "\n"))
    if not terminated:
        issues["NAV_LINE_TERMINATOR_MISSING"] += 1
    return NavAll(
        sha256(raw).hexdigest(),
        tuple(rows),
        frozenset(codes),
        frozenset(duplicates),
        dict(issues),
        dict(days),
        dict(sections),
        terminated,
    )
