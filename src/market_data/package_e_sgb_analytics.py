"""Per-ISIN, observation-only analytics for SGB candidates."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection, Mapping
from datetime import date
from decimal import Decimal
from typing import Any

from market_data.contracts_v1 import Document


def analyze_sgb(
    masters: list[Document] | tuple[Document, ...],
    quotes: list[Document] | tuple[Document, ...],
    *,
    as_of: date,
    expected_sessions: Mapping[str, Collection[date]] | None = None,
) -> tuple[dict[str, Any], ...]:
    """Calculate transparent descriptive metrics without filling absent data.

    Moving averages use the latest five and twenty observed close prices for
    that ISIN (not calendar-filled bars). Volume/turnover summaries include
    only observed values. Maturity/coupon stay null if the master lacks them.
    If supplied, expected sessions must be listing-aware for each ISIN.
    """
    if type(as_of) is not date:
        raise ValueError("SGB_ANALYTICS_AS_OF")
    master_by_isin: dict[str, Document] = {}
    for row in masters:
        isin = row.get("values", {}).get("isin")
        if not isin:
            continue
        if isin in master_by_isin and master_by_isin[isin] != row:
            raise ValueError("SGB_ANALYTICS_CONFLICTING_MASTER")
        master_by_isin[isin] = row
    quote_by_isin: dict[str, list[Document]] = defaultdict(list)
    for row in quotes:
        if row.get("dataset_id") != "sgb_quotes":
            raise ValueError("SGB_ANALYTICS_DATASET")
        isin = row.get("subject", {}).get("key")
        if not isin:
            continue
        if date.fromisoformat(row["observed"]["end"]) <= as_of:
            quote_by_isin[isin].append(row)

    result = []
    for isin in sorted(set(master_by_isin) | set(quote_by_isin) | set(expected_sessions or {})):
        master = master_by_isin.get(isin)
        values = master.get("values", {}) if master else {}
        dated = sorted(
            ((date.fromisoformat(row["observed"]["end"]), row) for row in quote_by_isin[isin]),
            key=lambda item: item[0],
        )
        if len({day for day, _ in dated}) != len(dated):
            raise ValueError("SGB_ANALYTICS_DUPLICATE_DATE")
        closes = [Decimal(row["values"]["price"]) for _, row in dated]
        latest_day, latest = dated[-1] if dated else (None, None)
        latest_values = latest["values"] if latest else {}
        expected = None if expected_sessions is None else expected_sessions.get(isin)
        missing = (
            None
            if expected is None
            else sorted({day for day in expected if day <= as_of} - {day for day, _ in dated})
        )
        result.append(
            {
                "isin": isin,
                "quote_date": latest_day.isoformat() if latest_day else None,
                "quote_age_days": (as_of - latest_day).days if latest_day else None,
                "maturity_date": values.get("maturity_date"),
                "days_to_maturity": (
                    (date.fromisoformat(values["maturity_date"]) - as_of).days
                    if values.get("maturity_date")
                    else None
                ),
                "coupon_percent": values.get("coupon_percent"),
                "close": latest_values.get("price"),
                "sma_5_observations": _mean(closes[-5:]),
                "sma_5_count": min(5, len(closes)),
                "sma_20_observations": _mean(closes[-20:]),
                "sma_20_count": min(20, len(closes)),
                "volume": latest_values.get("volume"),
                "turnover_inr": latest_values.get("turnover_inr"),
                "observations": len(dated),
                "first_quote_date": dated[0][0].isoformat() if dated else None,
                "missing_sessions": None
                if missing is None
                else [day.isoformat() for day in missing],
                "rationale": (
                    "Metrics use dated observed NSE/BSE quote rows for this ISIN only; "
                    "missing terms, prices, volume and turnover remain unavailable."
                ),
            }
        )
    return tuple(result)


def latest_issued_nse_gold_proxy(
    masters: list[Document] | tuple[Document, ...],
    quotes: list[Document] | tuple[Document, ...],
) -> dict[str, Any] | None:
    """Select latest-issued tranche's observed NSE close without LTP fallback."""
    candidates = []
    for master in masters:
        values = master.get("values", {})
        issue_date, isin = values.get("issue_date"), values.get("isin")
        if not issue_date or not isin:
            continue
        candidates.append((date.fromisoformat(issue_date), isin))
    if not candidates:
        return None
    issue_date, isin = max(candidates)
    observed = [
        row
        for row in quotes
        if row.get("subject", {}).get("key") == isin
        and row.get("provider_id") == "nse"
        and row.get("values", {}).get("price") is not None
    ]
    if not observed:
        return None
    quote = max(observed, key=lambda row: row["observed"]["end"])
    return {
        "basis": "sgb_reference_proxy",
        "isin": isin,
        "issue_date": issue_date.isoformat(),
        "quote_date": quote["observed"]["end"],
        "price_inr_per_unit": quote["values"]["price"],
        "rationale": (
            "Latest-issued bond's observed NSE close; no LTP substitution or tranche blend."
        ),
    }


def _mean(values: list[Decimal]) -> str | None:
    return str(sum(values) / len(values)) if values else None
