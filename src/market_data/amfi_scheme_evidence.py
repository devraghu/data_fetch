"""Scheme identity evidence from NAVAll, independent of NAV availability."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from market_data.amfi_nav import parse_navall
from market_data.collector import CollectorError
from market_data.contracts_v1 import ContractError, isin


@dataclass(frozen=True)
class SchemeEvidence:
    scheme_code: str
    name: str
    fund_house: str
    source_date: date | None
    section: str
    isin_growth_or_payout: str | None
    isin_reinvestment: str | None
    artifact_sha256: str
    source_line: int


@dataclass(frozen=True)
class SchemeEvidenceResult:
    rows: tuple[SchemeEvidence, ...]
    rejected_codes: frozenset[str]
    partial: bool


def extract_navall_schemes(raw: bytes) -> SchemeEvidenceResult:
    """Keep source roles as supplied; do not infer a payout/growth split or lifecycle."""
    parsed = parse_navall(raw)
    result = []
    rejected = set(parsed.duplicate_codes)
    for row in parsed.rows:
        if row.code in rejected or not (row.name and row.amc and row.section):
            rejected.add(row.code)
            continue
        try:
            for identifier in (row.isin_growth_or_payout, row.isin_reinvestment):
                if identifier:
                    isin(identifier)
        except ContractError:
            rejected.add(row.code)
            continue
        result.append(
            SchemeEvidence(
                row.code,
                row.name,
                row.amc,
                row.date,
                row.section,
                row.isin_growth_or_payout,
                row.isin_reinvestment,
                parsed.sha256,
                row.line,
            )
        )
    if not result:
        raise CollectorError("NO_AMFI_SCHEME_EVIDENCE")
    # This is not a whole-market or even a verified source-universe master.
    return SchemeEvidenceResult(tuple(result), frozenset(rejected), partial=True)
