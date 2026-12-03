"""Fixture validation of AMFI's structured scheme-level monthly average AUM."""

from __future__ import annotations

import re
from calendar import monthrange
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from hashlib import sha256

from market_data.collector import CollectorError
from market_data.contracts_v1 import strict_json

_CODE = re.compile(r"[1-9][0-9]{0,11}")
_AMOUNT = re.compile(r"(?:0|[1-9][0-9]{0,23})(?:\.[0-9]{1,10})?")
_EXCLUDING = "ExcludingFundOfFundsDomesticButIncludingFundOfFundsOverseas"
_DOMESTIC = "FundOfFundsDomestic"


@dataclass(frozen=True)
class SchemeAverageAum:
    scheme_code: str
    # Requested financial period, not a retrieval or publication date.
    period_start: date
    excluding_domestic_fof_crore: Decimal | None
    domestic_fof_crore: Decimal | None
    evidence: str


@dataclass(frozen=True)
class QuarterlyComponent:
    scheme_code: str
    period_start: date
    period_end: date
    component: str
    amount_crore: Decimal
    evidence: str


def _one_of(row: dict, first: str, second: str) -> object:
    if first in row and second in row:
        raise CollectorError("AMBIGUOUS_AMFI_AUM_FIELD")
    return row.get(first, row.get(second))


def _amount(block: dict, key: str) -> Decimal | None:
    value = block.get(key)
    if value is None or value == "":
        return None
    if type(value) is int:
        value = str(value)
    elif isinstance(value, Decimal):
        value = format(value, "f")
    if not isinstance(value, str) or not _AMOUNT.fullmatch(value):
        raise CollectorError("INVALID_AMFI_AUM_AMOUNT")
    return Decimal(value)


def _scheme(row: object, month: date, evidence: str) -> SchemeAverageAum:
    if not isinstance(row, dict):
        raise CollectorError("INVALID_AMFI_AUM_SCHEME")
    code = _one_of(row, "AMFI_Code", "amfi_code")
    if type(code) is int:
        code = str(code)
    if not isinstance(code, str) or not _CODE.fullmatch(code):
        raise CollectorError("INVALID_AMFI_AUM_CODE")
    block = _one_of(row, "AverageAumForTheMonth", "averageAumForTheMonth")
    if not isinstance(block, dict):
        raise CollectorError("INVALID_AMFI_AUM_AVERAGE_BLOCK")
    return SchemeAverageAum(
        code, month, _amount(block, _EXCLUDING), _amount(block, _DOMESTIC), evidence
    )


def parse_scheme_monthly_average(raw: bytes, *, period_start: date) -> tuple[SchemeAverageAum, ...]:
    """Parse a scoped structured response, not a page shell or point-in-time AUM.

    The caller must bind ``period_start`` and crore units to verified request
    evidence before use outside fixtures. Unknown values stay null.
    """
    if period_start.day != 1 or not 0 < len(raw) <= 16 * 1024**2:
        raise CollectorError("INVALID_AMFI_AUM_SCOPE")
    try:
        payload = strict_json(raw, parse_float=Decimal)
    except (ValueError, RecursionError) as exc:
        raise CollectorError("INVALID_AMFI_AUM_JSON") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise CollectorError("INVALID_AMFI_AUM_DATA")
    evidence = sha256(raw).hexdigest()
    rows: dict[str, SchemeAverageAum] = {}
    for group in payload["data"]:
        if not isinstance(group, dict) or not isinstance(group.get("schemes"), list):
            raise CollectorError("INVALID_AMFI_AUM_GROUP")
        for record in group["schemes"]:
            item = _scheme(record, period_start, evidence)
            if item.scheme_code in rows or len(rows) >= 100_000:
                raise CollectorError("DUPLICATE_OR_EXCESS_AMFI_AUM_SCHEMES")
            rows[item.scheme_code] = item
    if not rows or not any(
        row.excluding_domestic_fof_crore is not None or row.domestic_fof_crore is not None
        for row in rows.values()
    ):
        raise CollectorError("NO_AMFI_AUM_OBSERVATIONS")
    return tuple(rows[code] for code in sorted(rows))


def parse_quarterly_components(  # noqa: C901 - validate source envelope and single-code scope
    raw: bytes, *, period_start: date, requested_code: str
) -> tuple[QuarterlyComponent, ...]:
    """Extract the requested code only; the caller must verify request-period binding.

    The provider's nested field is named ``AverageAumForTheMonth`` even when
    accessed through a quarterly request. Retain that supplied name as a
    component label; do not claim an individual month or a combined total.
    """
    if (
        not _CODE.fullmatch(requested_code)
        or period_start.day != 1
        or period_start.month not in (1, 4, 7, 10)
        or not 0 < len(raw) <= 16 * 1024**2
    ):
        raise CollectorError("INVALID_AMFI_AUM_SCOPE")
    try:
        payload = strict_json(raw, parse_float=Decimal)
    except (ValueError, RecursionError) as exc:
        raise CollectorError("INVALID_AMFI_AUM_JSON") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise CollectorError("INVALID_AMFI_AUM_DATA")
    matches = []
    for group in payload["data"]:
        if not isinstance(group, dict) or not isinstance(group.get("schemes"), list):
            raise CollectorError("INVALID_AMFI_AUM_GROUP")
        for row in group["schemes"]:
            if not isinstance(row, dict):
                raise CollectorError("INVALID_AMFI_AUM_SCHEME")
            code = _one_of(row, "AMFI_Code", "amfi_code")
            if str(code) == requested_code:
                matches.append(row)
    if len(matches) != 1:
        raise CollectorError("AMFI_AUM_SCHEME_MISSING_OR_AMBIGUOUS")
    row = _scheme(matches[0], period_start, sha256(raw).hexdigest())
    month = period_start.month + 2
    end = date(period_start.year, month, monthrange(period_start.year, month)[1])
    components = (
        (_EXCLUDING, row.excluding_domestic_fof_crore),
        (_DOMESTIC, row.domestic_fof_crore),
    )
    result = tuple(
        QuarterlyComponent(requested_code, period_start, end, name, amount, row.evidence)
        for name, amount in components
        if amount is not None
    )
    if not result:
        raise CollectorError("NO_AMFI_AUM_OBSERVATIONS")
    return result
