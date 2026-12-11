"""Shared offline Stage 1 candidate validation and evidence-bound packaging.

This shared boundary validates every registered Stage 1 dataset except
``mf_nav``, whose AMFI daily and MFAPI repair packages have source-specific
builders. It does not claim that a native collector exists: callers must
retain source evidence and use a source-specific verifier before publication.

Exactly one provider-native format is parsed by this module: the dated NSCCL
participant open-interest report CSV
(``nsearchives.nseindia.com/content/nsccl/fao_participant_oi_{DDMMYYYY}.csv``),
qualified by the retained ING1.01 header evidence. The dated title is
accepted in the captured two-line form and in the one-line CSV forms the
evidence decodes (an unquoted record with the year in a second field plus
empty padding, or one fully quoted field holding the comma-dated title);
every other title text is rejected. Header names must match
``NSE_OI_HEADER`` exactly after whitespace stripping. The sibling
``package_e_yahoo_fx`` reader owns the Yahoo ``INR=X`` chart format. Every
other Package E native format (Investing.com JSON, NSDL HTML, RBI pages,
FRED series, MoSPI, IBJA PDFs) is explicitly unqualified in this repository:
rows for those datasets are packaged only from caller-normalized
observations bound to caller-retained raw evidence, never from silent
native-format parsing here.

Cross-repo interface (ArthikaMF owns verified intake, retained CAS, ancestry
and replay; no persistent history is consulted or trusted below):

* :func:`validate_package_e_rows` — history-independent validation of one
  package's normalized rows against its manifest: row count, declared
  coverage, per-partition field inventory, row/manifest scope agreement,
  per-dataset financial semantics and baseline/delta/correction revision
  pairing. It returns the within-package revision index for the caller's
  own ancestry bookkeeping.
* :func:`package_e_dimensions` — the semantic sub-series projection (CPI
  population/base, FX scale, bullion attributes, rate convention, OI
  participant/category, SGB exchange/event type) that must stay stable per
  portable logical identity inside one package.
* :func:`rows_from_jsonl` — exact Stage 1 v1 JSONL parsing for intake.
* :func:`build_package_e_candidate` / :func:`verify_package_e_candidate` —
  reusable raw-evidence-plus-rows packaging through the existing helpers for
  every Package E dataset; baseline, delta and correction kinds, with
  explicitly unvalued dates recordable as partition ``missing`` entries
  without claiming ``expected_count``.
* :func:`parse_nse_participant_oi`, :func:`nse_participant_oi_rows`,
  :func:`nse_participant_oi_revision_rows`,
  :func:`build_nse_participant_oi_package`,
  :func:`verify_nse_participant_oi_package` — the qualified NSCCL CSV path.

Financial arithmetic in this module is exact at wire scale (integer
coefficient arithmetic on parsed decimals), never context-rounded. Supplied
participant-OI ratios are validated only for recognized share-of-gross
formula ids and only for a positive gross; any other supplied formula id
passes through as uninterpreted qualified metadata, and a zero denominator
is never resolved. Packages carry ``normalization_version="package_e_v1"``
and ``selection_policy_version="evidence_only_v1"`` exactly. Offline
candidates are private (``local``/``private_market``) with ``local_direct``
acquisition first. Rows keep their caller-chosen
``provider_key``/``observation_key`` ids, source ``session_timezone`` and
timestamp presence; nothing here performs network I/O, persistence,
scheduling or publication, invents sources or formulas, or claims complete
coverage: normalized bytes are the parser's or caller's projection of
retained evidence, never normalized-as-raw, and partitions stay ``partial``
with unknown universe.

Flagged limitations (deliberately not worked around here): the shared
``contracts_v1`` flow-cash arithmetic uses the default 28-digit Decimal
context, so wire-scale rows beyond that precision can be rejected by the
shared contract before this module's exact-scale re-check runs; the contract
owner decides any change. No other Package E native format is parsed, so
their row normalization quality stays the caller's responsibility.
"""

from __future__ import annotations

import csv
import io
import re
from bisect import bisect_right
from collections.abc import Callable, Iterable, Mapping, Sequence, Set
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
from typing import Any

from market_data import contracts_v1 as contract
from market_data.artifacts import ArtifactError, validate_member
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.packages import encode

NORMALIZATION_VERSION = "package_e_v1"
SELECTION_POLICY_VERSION = "evidence_only_v1"
PACKAGE_E_DATASETS = (
    "flows_cash",
    "flows_participant_oi",
    "flows_fpi_daily",
    "flows_fpi_monthly",
    "sgb_master",
    "sgb_cashflows",
    "sgb_quotes",
    "sgb_events",
    "rates_10y",
    "fx_rates",
    "policy_rates",
    "cpi",
    "bullion_observed",
    "bullion_proxy",
)
STAGE1_DATASETS = (
    "mf_scheme_master",
    "mf_profiles",
    "mf_aum",
    "mf_benchmark_map",
    "mf_ter",
    "mf_holdings",
    "mf_lifecycle_events",
    "equity_master",
    "equity_eod",
    "corporate_actions",
    "equity_lifecycle_events",
    "index_price",
    "index_tri",
    *PACKAGE_E_DATASETS,
    "rates_short_tenor",
)
PACKAGE_E_ROW_LIMIT = 100_000
PACKAGE_E_LINE_LIMIT = 64 * 1024
NORMALIZED_MEMBER = "normalized/observations.jsonl"
LINEAGE_NAMESPACE = (
    "dataset_id",
    "provider_id",
    "acquisition_route",
    "lineage_group",
    "frequency",
    "unit",
    "basis",
    "classification",
    "mapping_version",
    "normalization_version",
    "selection_policy_version",
)
_REQUIRED_ROW_KEYS = (
    "dataset_id",
    "provider_id",
    "acquisition_route",
    "frequency",
    "unit",
    "basis",
    "subject",
    "observation_key",
    "observed",
    "values",
    "evidence",
)


class PackageEError(CollectorError):
    """Stable ``CODE: detail`` messages; never echoes upstream input."""


def _stamp(value: datetime, code: str) -> str:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise PackageEError(f"{code}: timezone-aware datetimes are required")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


# --- Exact-scale decimal arithmetic --------------------------------------------------


def _coefficient(value: str) -> tuple[int, int]:
    """Exact signed coefficient and exponent; Decimal construction never rounds."""
    number = Decimal(value)
    sign, digits, exponent = number.as_tuple()
    if not isinstance(exponent, int):
        # Only NaN/infinity tuples carry a non-integer exponent; wire decimals never do.
        raise PackageEError("PACKAGE_E_DECIMAL: only finite decimals are exact")
    magnitude = int("".join(map(str, digits)) or "0")
    return (magnitude if not sign else -magnitude), exponent


def _exact_sum(*values: str) -> tuple[int, int]:
    """Exact sum of decimal strings as (integer total, shared exponent)."""
    parts = [_coefficient(value) for value in values]
    exponent = min(part_exponent for _, part_exponent in parts)
    return (
        sum(value * 10 ** (part_exponent - exponent) for value, part_exponent in parts),
        exponent,
    )


def _exact_negated(value: str) -> str:
    return value[1:] if value.startswith("-") else f"-{value}"


def _exact_equals(expected: str, total: int, exponent: int) -> bool:
    value, value_exponent = _coefficient(expected)
    floor = min(exponent, value_exponent)
    return total * 10 ** (exponent - floor) == value * 10 ** (value_exponent - floor)


# --- Semantic dimension projection -------------------------------------------------


_DIMENSION_FIELDS: dict[str, tuple[str, ...]] = {
    "mf_scheme_master": ("plan", "option"),
    "mf_profiles": (),
    "mf_aum": ("scope",),
    "mf_benchmark_map": ("benchmark_id", "benchmark_basis"),
    "mf_ter": ("plan", "option"),
    "mf_holdings": ("security_id", "isin", "asset_type", "currency"),
    "mf_lifecycle_events": (),
    "equity_master": ("exchange", "listing_series"),
    "equity_eod": ("exchange", "listing_series", "adj_close_basis"),
    "corporate_actions": ("event_type",),
    "equity_lifecycle_events": (),
    "index_price": ("currency", "proxy_for"),
    "index_tri": ("currency",),
    "flows_cash": (),
    "flows_participant_oi": ("participant", "instrument_category"),
    "flows_fpi_daily": (),
    "flows_fpi_monthly": (),
    "sgb_master": (),
    "sgb_cashflows": ("cashflow_type", "methodology"),
    "sgb_quotes": ("exchange",),
    "sgb_events": ("event_type",),
    "rates_10y": ("tenor", "convention"),
    "rates_short_tenor": ("tenor", "convention"),
    "fx_rates": ("base", "quote", "base_quantity"),
    "policy_rates": ("rate_type",),
    "cpi": ("population", "geography", "base_year", "seasonal_adjustment"),
    "bullion_observed": ("metal", "purity", "mass_unit", "location", "tax_premium_basis"),
    "bullion_proxy": ("metal", "purity", "mass_unit", "methodology", "contract_basis"),
}


def package_e_dimensions(row: contract.Document) -> tuple[tuple[str, Any], ...]:
    """Project the values-level fields that identify a row's semantic sub-series.

    Row-level ``frequency``/``unit``/``basis`` are already identity components
    of the revision key, so they are not repeated here. The projection is
    ordered and comparable; a field the row omits projects as ``None``, so
    the within-package consistency check treats presence drift between rows
    of one identity as a mismatch. Rows that already passed
    :func:`market_data.contracts_v1.observation` carry every registry field.
    """
    dataset = row["dataset_id"]
    if dataset not in _DIMENSION_FIELDS:
        raise PackageEError(f"PACKAGE_E_DATASET: {dataset!r} is not a Package E dataset")
    values = row["values"]
    return tuple((name, values.get(name)) for name in _DIMENSION_FIELDS[dataset])


# --- Per-dataset financial validation ----------------------------------------------


def _shared_contract_only(doc: contract.Document, _provider: str) -> None:
    """No extra rule: contracts_v1 owns this dataset's financial semantics.

    ``fx_rates`` pair direction and positive scale plus bullion proxy/observed
    classification are enforced by the shared contract validators, which use
    only exact Decimal comparisons (no context arithmetic).
    """


def _flows_cash(doc: contract.Document, _provider: str) -> None:
    """Exact-scale buy/sell/net and total arithmetic for the INR-crore report.

    contracts_v1 validates first with default-context Decimal arithmetic; this
    exact re-check catches sums that coincide only after context rounding.
    """
    values = doc["values"]
    for prefix in ("fii", "dii"):
        net, exponent = _exact_sum(
            values[f"{prefix}_buy"], _exact_negated(values[f"{prefix}_sell"])
        )
        if not _exact_equals(values[f"{prefix}_net"], net, exponent):
            raise PackageEError(
                f"PACKAGE_E_FLOWS_NET: {prefix}_net must equal {prefix}_buy - {prefix}_sell at "
                "wire scale"
            )
    if values["total_net"] is not None:
        total, exponent = _exact_sum(values["fii_net"], values["dii_net"])
        if not _exact_equals(values["total_net"], total, exponent):
            raise PackageEError(
                "PACKAGE_E_FLOWS_TOTAL: total_net must equal fii_net + dii_net at wire scale"
            )


def _flows_fpi_monthly(doc: contract.Document, _provider: str) -> None:
    values = doc["values"]
    if values["total_net"] is not None:
        total, exponent = _exact_sum(values["equity_net"], values["debt_net"])
        if not _exact_equals(values["total_net"], total, exponent):
            raise PackageEError(
                "PACKAGE_E_FPI_TOTAL: total_net must equal equity_net + debt_net at wire scale"
            )


# Recognized participant-OI ratio formula ids (a Package E normalization
# contract, not a provider claim): the share of one side in the gross
# (long + short) open interest. Any other supplied formula id passes through
# as uninterpreted qualified metadata; this module never computes a ratio.
_OI_RECOGNIZED_RATIO_FORMULAS = frozenset({"long_share_of_gross", "short_share_of_gross"})


def _flows_participant_oi(doc: contract.Document, _provider: str) -> None:
    values = doc["values"]
    if values["net"] is not None and values["net"] != values["long"] - values["short"]:
        raise PackageEError("PACKAGE_E_OI_NET: net must equal long - short")
    if (values["supplied_ratio"] is None) != (values["ratio_formula"] is None):
        raise PackageEError(
            "PACKAGE_E_OI_RATIO_FIELDS: supplied_ratio and ratio_formula appear together"
        )
    if values["ratio_formula"] in _OI_RECOGNIZED_RATIO_FORMULAS:
        if values["long"] + values["short"] <= 0:
            raise PackageEError(
                "PACKAGE_E_OI_RATIO_DENOMINATOR: a share-of-gross ratio needs a positive gross; "
                "a zero denominator is never resolved"
            )
        if not 0 <= Decimal(values["supplied_ratio"]) <= 1:
            raise PackageEError("PACKAGE_E_OI_RATIO_RANGE: a share-of-gross ratio lies in [0, 1]")


def _sgb_master(doc: contract.Document, _provider: str) -> None:
    values = doc["values"]
    issue = date.fromisoformat(values["issue_date"])
    if values["maturity_date"] is not None and date.fromisoformat(values["maturity_date"]) <= issue:
        raise PackageEError("PACKAGE_E_SGB_MASTER_MATURITY: maturity_date must be after issue_date")
    if values["early_redemption_from"] is not None:
        early = date.fromisoformat(values["early_redemption_from"])
        if early <= issue or (
            values["maturity_date"] is not None
            and early > date.fromisoformat(values["maturity_date"])
        ):
            raise PackageEError(
                "PACKAGE_E_SGB_MASTER_EARLY_REDEMPTION: early_redemption_from must lie within "
                "(issue_date, maturity_date]"
            )
    if values["coupon_percent"] is not None and Decimal(values["coupon_percent"]) < 0:
        raise PackageEError("PACKAGE_E_SGB_MASTER_COUPON: coupon_percent must not be negative")
    if values["issue_price_inr"] is not None and Decimal(values["issue_price_inr"]) <= 0:
        raise PackageEError("PACKAGE_E_SGB_MASTER_ISSUE_PRICE: issue_price_inr must be positive")


def _sgb_cashflows(doc: contract.Document, _provider: str) -> None:
    values = doc["values"]
    if doc["basis"] == "confirmed" and doc["data_class"] != "observed":
        raise PackageEError(
            "PACKAGE_E_SGB_CASHFLOW_CLASS: a confirmed cash flow is observed, not derived"
        )
    if values["amount"] is not None and Decimal(values["amount"]) <= 0:
        raise PackageEError(
            "PACKAGE_E_SGB_CASHFLOW_AMOUNT: a present cash-flow amount must be positive"
        )


def _sgb_quotes(doc: contract.Document, provider: str) -> None:
    values = doc["values"]
    for field in ("open", "high", "low", "previous_close", "ltp"):
        if values[field] is not None and Decimal(values[field]) <= 0:
            raise PackageEError(
                f"PACKAGE_E_SGB_QUOTE_PRICE: {field} must be positive when supplied"
            )
    if values["turnover_inr"] is not None and Decimal(values["turnover_inr"]) < 0:
        raise PackageEError("PACKAGE_E_SGB_QUOTE_TURNOVER: turnover_inr must not be negative")
    if (
        values["high"] is not None
        and values["low"] is not None
        and Decimal(values["high"]) < Decimal(values["low"])
    ):
        raise PackageEError("PACKAGE_E_SGB_QUOTE_RANGE: high must not be below low")
    if values["last_trade_date"] is not None and date.fromisoformat(
        values["last_trade_date"]
    ) > date.fromisoformat(doc["observed"]["end"]):
        raise PackageEError(
            "PACKAGE_E_SGB_QUOTE_LAST_TRADE: last_trade_date must not be after the observation"
        )
    if provider in {"nse", "bse"} and values["exchange"] != provider.upper():
        raise PackageEError(
            "PACKAGE_E_SGB_QUOTE_EXCHANGE: exchange quotes come from the exchange provider itself"
        )


def _sgb_events(doc: contract.Document, _provider: str) -> None:
    values = doc["values"]
    if values["redemption_price"] is not None and Decimal(values["redemption_price"]) <= 0:
        raise PackageEError("PACKAGE_E_SGB_EVENT_PRICE: redemption_price must be positive")
    if doc["basis"] == "confirmed":
        if values["redemption_date"] is None:
            raise PackageEError(
                "PACKAGE_E_SGB_EVENT_REDEMPTION_DATE: a confirmed redemption carries its date"
            )
        if date.fromisoformat(values["redemption_date"]) > date.fromisoformat(
            doc["observed"]["end"]
        ):
            raise PackageEError(
                "PACKAGE_E_SGB_EVENT_FUTURE_REDEMPTION: a confirmed redemption is not dated in "
                "the future"
            )


def _rates_10y(doc: contract.Document, _provider: str) -> None:
    values = doc["values"]
    close = Decimal(values["close"])
    if close <= 0:
        raise PackageEError("PACKAGE_E_RATE_CLOSE: the close yield must be positive")
    quoted = {
        name: Decimal(values[name]) if values[name] is not None else None
        for name in ("open", "high", "low")
    }
    for name, value in quoted.items():
        if value is not None and value <= 0:
            raise PackageEError(f"PACKAGE_E_RATE_{name.upper()}: the {name} yield must be positive")
    if (values["change"] is None) != (values["change_unit"] is None):
        raise PackageEError("PACKAGE_E_RATE_CHANGE_UNIT: change and change_unit appear together")
    high, low, open_price = quoted["high"], quoted["low"], quoted["open"]
    if high is not None and low is not None and high < low:
        raise PackageEError("PACKAGE_E_RATE_OHLC: high must not be below low")
    if high is not None and ((open_price is not None and high < open_price) or high < close):
        raise PackageEError("PACKAGE_E_RATE_OHLC: high must not be below open/close")
    if low is not None and ((open_price is not None and low > open_price) or low > close):
        raise PackageEError("PACKAGE_E_RATE_OHLC: low must not be above open/close")


def _policy_rates(doc: contract.Document, _provider: str) -> None:
    values = doc["values"]
    if Decimal(values["rate"]) < 0:
        raise PackageEError(
            "PACKAGE_E_POLICY_RATE_NEGATIVE: an RBI policy/reserve ratio is not negative"
        )
    if (
        values["announced_on"] is not None
        and values["effective_on"] is not None
        and date.fromisoformat(values["effective_on"]) < date.fromisoformat(values["announced_on"])
    ):
        raise PackageEError(
            "PACKAGE_E_POLICY_EFFECTIVE_BEFORE_ANNOUNCED: effective_on must not precede "
            "announced_on"
        )


def _cpi(doc: contract.Document, _provider: str) -> None:
    if Decimal(doc["values"]["value"]) <= 0:
        raise PackageEError("PACKAGE_E_CPI_VALUE: a CPI index value must be positive")


STAGE1_FINANCIAL_VALIDATORS: dict[str, Callable[[contract.Document, str], None]] = {
    "mf_scheme_master": _shared_contract_only,
    "mf_profiles": _shared_contract_only,
    "mf_aum": _shared_contract_only,
    "mf_benchmark_map": _shared_contract_only,
    "mf_ter": _shared_contract_only,
    "mf_holdings": _shared_contract_only,
    "mf_lifecycle_events": _shared_contract_only,
    "equity_master": _shared_contract_only,
    "equity_eod": _shared_contract_only,
    "corporate_actions": _shared_contract_only,
    "equity_lifecycle_events": _shared_contract_only,
    "index_price": _shared_contract_only,
    "index_tri": _shared_contract_only,
    "flows_cash": _flows_cash,
    "flows_fpi_daily": _shared_contract_only,
    "flows_participant_oi": _flows_participant_oi,
    "flows_fpi_monthly": _flows_fpi_monthly,
    "sgb_master": _sgb_master,
    "sgb_cashflows": _sgb_cashflows,
    "sgb_quotes": _sgb_quotes,
    "sgb_events": _sgb_events,
    "rates_10y": _rates_10y,
    "rates_short_tenor": _shared_contract_only,
    "fx_rates": _shared_contract_only,
    "policy_rates": _policy_rates,
    "cpi": _cpi,
    "bullion_observed": _shared_contract_only,
    "bullion_proxy": _shared_contract_only,
}
PACKAGE_E_FINANCIAL_VALIDATORS = {
    dataset: STAGE1_FINANCIAL_VALIDATORS[dataset] for dataset in PACKAGE_E_DATASETS
}

_OI_STANDARD_CATEGORIES = frozenset(
    {
        "future_index",
        "future_stock",
        "option_index_call",
        "option_index_put",
        "option_stock_call",
        "option_stock_put",
    }
)


def _participant_oi_totals(
    rows: Sequence[contract.Document],
) -> set[tuple[str, str, str]]:
    """Check all-category totals and return participant groups with ±1 drift."""
    groups: dict[tuple[str, str, str], dict[str, contract.Document]] = {}
    for row in rows:
        values = row["values"]
        key = (values["participant"], row["observed"]["start"], row["observed"]["end"])
        groups.setdefault(key, {})[values["instrument_category"]] = row
    warning_groups: set[tuple[str, str, str]] = set()
    for categories in groups.values():
        if "total" not in categories or not _OI_STANDARD_CATEGORIES <= categories.keys():
            continue
        total_row = categories["total"]
        total_values = total_row["values"]
        long_total = sum(
            categories[name]["values"]["long"] for name in _OI_STANDARD_CATEGORIES
        )
        short_total = sum(
            categories[name]["values"]["short"] for name in _OI_STANDARD_CATEGORIES
        )
        drift = (
            abs(long_total - total_values["long"]),
            abs(short_total - total_values["short"]),
        )
        if any(value > 1 for value in drift):
            raise PackageEError(
                "PACKAGE_E_OI_TOTAL: summed standard categories must equal the total row"
            )
        if any(drift):
            warning_groups.add(
                (
                    total_values["participant"],
                    total_row["observed"]["start"],
                    total_row["observed"]["end"],
                )
            )
    return warning_groups


_OI_TOTAL_DRIFT_ERROR = "PACKAGE_E_OI_TOTAL_DRIFT"


def _oi_total_drift_error(count: int, *, sample_ref: str) -> contract.Document:
    return {
        "code": _OI_TOTAL_DRIFT_ERROR,
        "category": "source_quality",
        "stage": "normalize",
        "http_code": None,
        "subprocess_code": None,
        "retryable": False,
        "message": (
            f"{count} participant-OI group(s) had a one-contract composition or total "
            "difference; affected observations are retained with warning quality"
        ),
        "attempt_count": 1,
        "sample_ref": sample_ref,
    }


# --- Shared row validation ----------------------------------------------------------


def _require_scope(
    manifest: contract.Document, registry: contract.Document
) -> tuple[str, Callable[[contract.Document, str], None]]:
    """Bind the manifest to Package E scope and the exact interface versions."""
    contract.manifest(manifest, registry)
    dataset = manifest["dataset_id"]
    if dataset not in STAGE1_FINANCIAL_VALIDATORS:
        raise PackageEError(f"STAGE1_DATASET: {dataset!r} is not a Stage 1 dataset")
    if (
        manifest["normalization_version"] != NORMALIZATION_VERSION
        or manifest["selection_policy_version"] != SELECTION_POLICY_VERSION
    ):
        raise PackageEError(
            "PACKAGE_E_VERSION: exact normalization/selection versions are required"
        )
    return dataset, STAGE1_FINANCIAL_VALIDATORS[dataset]


def _require_partitions(
    manifest: contract.Document,
) -> tuple[list[contract.Document], list[tuple[str, str]]]:
    """Reject completeness claims and lay out non-overlapping observed partitions."""
    for partition in manifest["partitions"]:
        if (
            partition["state"] == "complete"
            or partition["accepted_through"] is not None
            or partition["universe"] == "verified_complete"
        ):
            raise PackageEError(
                "PACKAGE_E_COMPLETENESS_CLAIM: offline packages cannot claim complete, "
                "verified or accepted coverage"
            )
    observed = sorted(
        (part for part in manifest["partitions"] if part["observed_range"]),
        key=lambda part: part["observed_range"]["start"],
    )
    ranges = [(part["observed_range"]["start"], part["observed_range"]["end"]) for part in observed]
    if any(left[1] >= right[0] for left, right in zip(ranges, ranges[1:])):
        raise PackageEError("PACKAGE_E_AMBIGUOUS_PARTITIONS: observed partition ranges overlap")
    return observed, ranges


def _require_row_scope(manifest: contract.Document, row: contract.Document) -> None:
    for field in (
        "dataset_id",
        "provider_id",
        "acquisition_route",
        "frequency",
        "unit",
        "basis",
    ):
        if manifest[field] != row[field]:
            raise PackageEError(f"PACKAGE_E_MANIFEST_FIELD: row/manifest mismatch on {field}")


def _require_row_evidence(row: contract.Document, evidence: Set[str]) -> None:
    if row["evidence"] not in evidence:
        raise PackageEError("PACKAGE_E_ROW_EVIDENCE: row evidence is not a manifest member")
    if row["quality"] == "failed":
        raise PackageEError(
            "PACKAGE_E_ROW_QUALITY: a failed observation cannot enter an accepted batch"
        )


def _require_revision_pairing(kind: str, row: contract.Document) -> None:
    if kind == "correction":
        if row["revision_status"] != "corrected" or row["revision"] < 1:
            raise PackageEError(
                "PACKAGE_E_KIND_REVISION: a correction row revises a prior observation"
            )
    elif row["revision_status"] == "corrected" or row["revision"] != 0:
        raise PackageEError("PACKAGE_E_KIND_REVISION: baseline/delta rows are new observations")


def _row_key(row: contract.Document) -> tuple[str, ...]:
    subject = row["subject"]
    return (
        row["dataset_id"],
        row["provider_id"],
        row["basis"],
        row["frequency"],
        row["unit"],
        subject["kind"],
        subject["namespace"],
        subject["key"],
        row["observation_key"],
        row["observed"]["start"],
        row["observed"]["end"],
    )


def _remember_dimensions(
    dimensions: dict[tuple[str, ...], tuple[tuple[str, Any], ...]],
    identity: tuple[str, ...],
    row: contract.Document,
) -> None:
    projection = package_e_dimensions(row)
    if identity in dimensions and dimensions[identity] != projection:
        raise PackageEError(
            "PACKAGE_E_DIMENSION_MISMATCH: one logical identity carries two semantic "
            "dimension sets"
        )
    dimensions[identity] = projection


def _require_partition_coverage(
    counts: Sequence[int],
    bounds: Sequence[tuple[str, str] | None],
    populated: Sequence[Set[str]],
    ranges: Sequence[tuple[str, str]],
    observed: Sequence[contract.Document],
) -> None:
    for count, extent, populated_fields, (start, end), partition in zip(
        counts, bounds, populated, ranges, observed, strict=True
    ):
        if count != partition["observed_count"] or extent != (start, end):
            raise PackageEError(
                "PACKAGE_E_PARTITION_COVERAGE: declared observed range/count does not match rows"
            )
        if populated_fields != set(partition["covered_fields"]):
            raise PackageEError(
                "PACKAGE_E_PARTITION_FIELDS: populated value fields must equal the partition's "
                "covered_fields"
            )


def validate_package_e_rows(
    manifest: contract.Document,
    rows: Iterable[contract.Document],
    registry: contract.Document,
) -> contract.RevisionIndex:
    """Validate one package's normalized rows against its manifest and registry.

    Independent of persistent history: corrections are accepted as explicit
    revised rows (``revision >= 1`` with ``corrected`` status) without a prior
    index, and the returned within-package revision index lets the caller
    keep its own ancestry. Raises ``ValueError`` subclasses with stable
    codes: unqualified completeness claims, row/manifest scope mismatches,
    coverage/count/range disagreement, per-partition field-inventory
    disagreement (populated value fields must equal ``covered_fields``),
    duplicate logical observations, dimension drift inside one identity, and
    per-dataset financial rule violations, in addition to every
    ``contracts_v1`` shape/semantic error. Partitions without an observed
    range carry no rows and are not field-inventoried locally.
    """
    dataset, financial = _require_scope(manifest, registry)
    materialized = list(rows)
    if not materialized:
        raise PackageEError("PACKAGE_E_EMPTY: a package carries at least one normalized row")
    if len(materialized) > PACKAGE_E_ROW_LIMIT:
        raise PackageEError("PACKAGE_E_ROW_LIMIT: too many normalized rows")
    observed, ranges = _require_partitions(manifest)
    starts = [start for start, _ in ranges]
    counts = [0] * len(ranges)
    bounds: list[tuple[str, str] | None] = [None] * len(ranges)
    populated: list[set[str]] = [set() for _ in ranges]
    evidence = {m["sha256"] for m in manifest["members"] if m["role"] != "normalized"}
    kind = manifest["kind"]
    seen: set[tuple[str, ...]] = set()
    dimensions: dict[tuple[str, ...], tuple[tuple[str, Any], ...]] = {}
    index: contract.RevisionIndex = {}
    for row in materialized:
        contract.observation(row, registry)
        _require_row_scope(manifest, row)
        financial(row, manifest["provider_id"])
        _require_row_evidence(row, evidence)
        start, end = row["observed"]["start"], row["observed"]["end"]
        i = bisect_right(starts, start) - 1
        if i < 0 or end > ranges[i][1]:
            raise PackageEError(
                "PACKAGE_E_RECORD_OUTSIDE_PARTITIONS: a row lies outside declared observed "
                "coverage"
            )
        counts[i] += 1
        populated[i].update(name for name, value in row["values"].items() if value is not None)
        previous = bounds[i]
        bounds[i] = (
            (start, end) if previous is None else (min(previous[0], start), max(previous[1], end))
        )
        key = _row_key(row)
        if key in seen:
            raise PackageEError("PACKAGE_E_DUPLICATE_ROW: duplicate logical observation")
        seen.add(key)
        _require_revision_pairing(kind, row)
        _remember_dimensions(dimensions, key[:-2], row)
        index[key] = row["revision"]
    if dataset == "flows_participant_oi":
        warning_groups = _participant_oi_totals(materialized)
        if warning_groups:
            for row in materialized:
                values = row["values"]
                key = (values["participant"], row["observed"]["start"], row["observed"]["end"])
                if (
                    key in warning_groups
                    and values["instrument_category"] == "total"
                    and row["quality"] != "warning"
                ):
                    raise PackageEError(
                        "PACKAGE_E_OI_TOTAL: tolerated drift must mark the total row warning"
                    )
            if not any(
                error.get("code") == _OI_TOTAL_DRIFT_ERROR for error in manifest["errors"]
            ):
                raise PackageEError(
                    "PACKAGE_E_OI_TOTAL: tolerated drift needs a manifest warning entry"
                )
    _require_partition_coverage(counts, bounds, populated, ranges, observed)
    return index


def rows_from_jsonl(raw: bytes) -> list[contract.Document]:
    """Parse exact Stage 1 v1 JSONL bytes; blank or oversized lines are errors."""
    if not raw:
        raise PackageEError("PACKAGE_E_EMPTY: the normalized member has no rows")
    lines = raw.split(b"\n")
    if lines[-1] == b"":
        lines.pop()
    rows: list[contract.Document] = []
    for line in lines:
        if not line.strip():
            raise PackageEError("PACKAGE_E_JSONL: a blank line is not a row")
        if len(line) > PACKAGE_E_LINE_LIMIT:
            raise PackageEError("PACKAGE_E_LINE_LIMIT: a normalized line exceeds the byte bound")
        row = contract.strict_json(line)
        if not isinstance(row, dict):
            raise PackageEError("PACKAGE_E_JSONL: a normalized line must be a JSON object")
        rows.append(row)
        if len(rows) > PACKAGE_E_ROW_LIMIT:
            raise PackageEError("PACKAGE_E_ROW_LIMIT: too many normalized rows")
    return rows


# --- Qualified NSCCL participant open-interest report CSV ----------------------------

NSE_OI_BYTES_LIMIT = 64 * 1024
NSE_OI_RECORD_LIMIT = 256
NSE_OI_MAPPING_VERSION = "nse_participant_oi_columns_v1"
NSE_OI_PARTICIPANT = r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}"
NSE_OI_HEADER = (
    "Client Type",
    "Future Index Long",
    "Future Index Short",
    "Future Stock Long",
    "Future Stock Short",
    "Option Index Call Long",
    "Option Index Put Long",
    "Option Index Call Short",
    "Option Index Put Short",
    "Option Stock Call Long",
    "Option Stock Put Long",
    "Option Stock Call Short",
    "Option Stock Put Short",
    "Total Long Contracts",
    "Total Short Contracts",
)
NSE_OI_CATEGORY_COLUMNS = (
    # (normalized instrument_category, long column, short column)
    ("future_index", "Future Index Long", "Future Index Short"),
    ("future_stock", "Future Stock Long", "Future Stock Short"),
    ("option_index_call", "Option Index Call Long", "Option Index Call Short"),
    ("option_index_put", "Option Index Put Long", "Option Index Put Short"),
    ("option_stock_call", "Option Stock Call Long", "Option Stock Call Short"),
    ("option_stock_put", "Option Stock Put Long", "Option Stock Put Short"),
    ("total", "Total Long Contracts", "Total Short Contracts"),
)
NSE_OI_TITLE = re.compile(
    r"Participant wise Open Interest \(no\. of contracts\) in Equity Derivatives"
    r" as on ([A-Z][a-z]{2}) ([0-9]{1,2})\s+([0-9]{4})"
)
_NSE_OI_MONTHS = {
    "Jan": 1,
    "Feb": 2,
    "Mar": 3,
    "Apr": 4,
    "May": 5,
    "Jun": 6,
    "Jul": 7,
    "Aug": 8,
    "Sep": 9,
    "Oct": 10,
    "Nov": 11,
    "Dec": 12,
}


@dataclass(frozen=True, slots=True)
class ParticipantOiObservation:
    participant: str
    instrument_category: str
    long_contracts: int
    short_contracts: int
    quality: str = "passed"


@dataclass(frozen=True, slots=True)
class NseParticipantOiReport:
    day: date
    title: str
    observations: tuple[ParticipantOiObservation, ...]
    warning_participants: tuple[str, ...] = ()
    aggregate_warning: bool = False


def _read_oi_records(raw: bytes) -> list[list[str]]:
    if type(raw) is not bytes:
        raise PackageEError("NSE_OI_INPUT: the raw report must be bytes")
    if not raw or len(raw) > NSE_OI_BYTES_LIMIT:
        raise PackageEError("NSE_OI_SIZE: the report is empty or exceeds the byte bound")
    try:
        text = raw.decode("utf-8").removeprefix("\ufeff")
    except UnicodeDecodeError:
        raise PackageEError("NSE_OI_DECODE: the report is not valid UTF-8") from None
    try:
        records = list(csv.reader(io.StringIO(text, newline="")))
    except csv.Error:
        raise PackageEError("NSE_OI_PARSE: the report is not bounded CSV") from None
    if len(records) > NSE_OI_RECORD_LIMIT:
        raise PackageEError("NSE_OI_RECORD_LIMIT: too many CSV records")
    return records


def _oi_header_index(records: Sequence[Sequence[str]]) -> int:
    header_index = next(
        (
            index
            for index, record in enumerate(records)
            if record and record[0].strip().casefold() == "client type"
        ),
        None,
    )
    if header_index is None:
        raise PackageEError("NSE_OI_HEADER: the documented Client Type header row is missing")
    return header_index


def _oi_title_day(records: Sequence[Sequence[str]], header_index: int) -> tuple[str, date]:
    title_records = [record for record in records[:header_index] if record]
    if not title_records:
        raise PackageEError("NSE_OI_TITLE: the dated title precedes the header as plain text")
    title = "\n".join(",".join(record) for record in title_records)
    tokens: list[str] = []
    for record in title_records:
        for field in record:
            token = field.replace('"', " ").replace(",", " ").strip()
            if token:
                tokens.append(token)
    if not tokens:
        raise PackageEError("NSE_OI_TITLE: the dated title does not match the documented report")
    match = NSE_OI_TITLE.fullmatch(" ".join(tokens))
    if match is None or match.group(1) not in _NSE_OI_MONTHS:
        raise PackageEError("NSE_OI_TITLE: the dated title does not match the documented report")
    try:
        title_day = date(int(match.group(3)), _NSE_OI_MONTHS[match.group(1)], int(match.group(2)))
    except ValueError:
        raise PackageEError("NSE_OI_TITLE: the dated title is not a calendar date") from None
    return title, title_day


def _oi_counts(record: Sequence[str]) -> list[int]:
    counts: list[int] = []
    for field in record[1:]:
        value = field.strip()
        if re.fullmatch(r"[0-9]+", value) is None:
            raise PackageEError("NSE_OI_COUNT: contract counts are plain non-negative integers")
        counts.append(int(value))
    return counts


def _oi_row(
    record: Sequence[str], columns: Mapping[str, int]
) -> tuple[str, dict[str, tuple[int, int]], bool]:
    if len(record) != len(NSE_OI_HEADER):
        raise PackageEError("NSE_OI_ROW_SHAPE: a data row must have exactly the columns")
    label = record[0].strip()
    if re.fullmatch(NSE_OI_PARTICIPANT, label) is None:
        raise PackageEError("NSE_OI_PARTICIPANT: a participant label is not a portable id")
    counts = _oi_counts(record)
    row = {
        category: (counts[columns[long_name]], counts[columns[short_name]])
        for category, long_name, short_name in NSE_OI_CATEGORY_COLUMNS
    }
    standard = (
        sum(row[name][0] for name in _OI_STANDARD_CATEGORIES),
        sum(row[name][1] for name in _OI_STANDARD_CATEGORIES),
    )
    drift = (abs(standard[0] - row["total"][0]), abs(standard[1] - row["total"][1]))
    if any(value > 1 for value in drift):
        raise PackageEError(
            "NSE_OI_TOTAL: the six standard categories must sum to the total columns"
        )
    return label.casefold(), row, any(drift)


def _oi_participants(
    records: Sequence[Sequence[str]], header_index: int, columns: Mapping[str, int]
) -> tuple[
    dict[str, dict[str, tuple[int, int]]],
    dict[str, tuple[int, int]] | None,
    set[str],
    bool,
]:
    participants: dict[str, dict[str, tuple[int, int]]] = {}
    aggregate: dict[str, tuple[int, int]] | None = None
    warning_participants: set[str] = set()
    aggregate_warning = False
    for record in records[header_index + 1 :]:
        if not record:
            continue
        key, row, has_drift = _oi_row(record, columns)
        if key == "total":
            if aggregate is not None:
                raise PackageEError("NSE_OI_DUPLICATE: the aggregate Total row appears twice")
            aggregate = row
            aggregate_warning = has_drift
        elif key in participants:
            raise PackageEError("NSE_OI_DUPLICATE: a participant label appears twice")
        else:
            participants[key] = row
            if has_drift:
                warning_participants.add(key)
    return participants, aggregate, warning_participants, aggregate_warning


def _require_oi_aggregate(
    participants: Mapping[str, Mapping[str, tuple[int, int]]],
    aggregate: Mapping[str, tuple[int, int]],
) -> bool:
    warning = False
    for category, _, _ in NSE_OI_CATEGORY_COLUMNS:
        summed = (
            sum(participants[name][category][0] for name in participants),
            sum(participants[name][category][1] for name in participants),
        )
        drift = (
            abs(summed[0] - aggregate[category][0]),
            abs(summed[1] - aggregate[category][1]),
        )
        if any(value > 1 for value in drift):
            raise PackageEError(
                "NSE_OI_AGGREGATE: the aggregate Total row must equal the participant sums"
            )
        warning = warning or any(drift)
    return warning


def parse_nse_participant_oi(raw: bytes, *, expected_day: date) -> NseParticipantOiReport:
    """Parse one dated NSCCL participant-OI report; the caller owns provenance.

    The accepted layout is exactly the retained ING1.01 evidence: a dated
    title precedes the header — either the captured two-line form or a
    one-line CSV record (unquoted with the year as a second field plus
    empty padding, or one fully quoted field holding the comma-dated
    title) — and header names match ``NSE_OI_HEADER`` exactly after
    whitespace stripping. Contract counts are plain non-negative integers;
    the six standard category columns sum to the total columns on every
    row; an optional aggregate ``Total`` row may differ from participant
    sums by at most one contract per long/short value, which is retained
    with warning quality. Participants are casefolded ids; the report title date must
    equal the caller's ``expected_day`` (the dated report's own day). Any
    other layout is rejected, never reinterpreted; empty padding fields in
    a title record carry no title content.
    """
    if type(expected_day) is not date:
        raise PackageEError("NSE_OI_DAY: expected_day must be a datetime.date")
    records = _read_oi_records(raw)
    header_index = _oi_header_index(records)
    title, title_day = _oi_title_day(records, header_index)
    if title_day != expected_day:
        raise PackageEError("NSE_OI_DATE_MISMATCH: the title date must equal the requested day")
    if tuple(field.strip() for field in records[header_index]) != NSE_OI_HEADER:
        raise PackageEError("NSE_OI_COLUMNS: header names/order do not match the documented report")
    # Numeric columns are offset by one: the header's first column is the label.
    columns = {name: index - 1 for index, name in enumerate(NSE_OI_HEADER)}
    participants, aggregate, warning_participants, aggregate_warning = _oi_participants(
        records, header_index, columns
    )
    if not participants:
        raise PackageEError("NSE_OI_EMPTY: the report has no participant rows")
    if aggregate is not None:
        aggregate_warning = _require_oi_aggregate(participants, aggregate) or aggregate_warning
    observations = tuple(
        ParticipantOiObservation(
            participant=label,
            instrument_category=category,
            long_contracts=participants[label][category][0],
            short_contracts=participants[label][category][1],
            quality=(
                "warning"
                if label in warning_participants or aggregate_warning
                else "passed"
            ),
        )
        for label in sorted(participants)
        for category, _, _ in NSE_OI_CATEGORY_COLUMNS
    )
    return NseParticipantOiReport(
        day=title_day,
        title=title,
        observations=observations,
        warning_participants=tuple(sorted(warning_participants)),
        aggregate_warning=aggregate_warning,
    )


NSE_PARTICIPANT_OI = TaskKey("flows_participant_oi", "nse", "local_direct")
NSE_OI_RAW_MEMBER = "raw/fao_participant_oi.csv"
_NSE_OI_SEMANTICS = {"frequency": "session", "unit": "contracts", "basis": "open_interest"}


def nse_participant_oi_rows(
    report: NseParticipantOiReport, *, evidence: str, fetched_at: str
) -> list[contract.Document]:
    """Project one parsed report into portable session observations.

    The market scope comes from the report title (equity derivatives); the
    NSE CSV supplies no ratios, so ``supplied_ratio``/``ratio_formula`` stay
    unavailable and none are computed here.
    """
    day = report.day.isoformat()
    return [
        {
            "schema_version": 1,
            **NSE_PARTICIPANT_OI.fields(),
            **_NSE_OI_SEMANTICS,
            "subject": {"kind": "flow_scope", "namespace": "nse", "key": "equity_derivatives"},
            "provider_key": "fao_participant_oi",
            "observation_key": f"{observation.participant}:{observation.instrument_category}",
            "observed": {"start": day, "end": day},
            "session_timezone": "Asia/Kolkata",
            "published_at": None,
            "fetched_at": fetched_at,
            "observed_at": None,
            "evidence": evidence,
            "revision": 0,
            "revision_status": "unknown",
            "data_class": "observed",
            "quality": observation.quality,
            "values": {
                "participant": observation.participant,
                "instrument_category": observation.instrument_category,
                "long": observation.long_contracts,
                "short": observation.short_contracts,
                "net": observation.long_contracts - observation.short_contracts,
                "supplied_ratio": None,
                "ratio_formula": None,
            },
        }
        for observation in report.observations
    ]


def nse_participant_oi_revision_rows(
    prior_rows: Sequence[contract.Document], report_rows: Sequence[contract.Document]
) -> list[contract.Document]:
    """Select and stamp the rows a revised report actually corrects.

    A dated revision corrects only observations whose contract counts
    changed: unchanged rows are not re-sent, a new label cannot ride along
    inside a correction, and a dropped label needs operator review instead
    of a silent fix.
    """
    prior: dict[tuple[str, str, str], contract.Document] = {}
    for row in prior_rows:
        if row.get("dataset_id") != "flows_participant_oi" or "observation_key" not in row:
            raise PackageEError("NSE_OI_PRIOR_ROW: prior rows must be participant-OI rows")
        key = (row["observation_key"], row["observed"]["start"], row["observed"]["end"])
        if key in prior:
            raise PackageEError("NSE_OI_PRIOR_ROW: a duplicate prior observation")
        prior[key] = row
    corrections: list[contract.Document] = []
    present: set[tuple[str, str, str]] = set()
    for row in report_rows:
        key = (row["observation_key"], row["observed"]["start"], row["observed"]["end"])
        present.add(key)
        old = prior.get(key)
        if old is None:
            raise PackageEError(
                "NSE_OI_UNEXPECTED_NEW: a correction cannot introduce a new observation"
            )
        if (row["values"]["long"], row["values"]["short"]) == (
            old["values"]["long"],
            old["values"]["short"],
        ):
            continue
        corrections.append({**row, "revision": old["revision"] + 1, "revision_status": "corrected"})
    if any(key not in present for key in prior):
        raise PackageEError(
            "NSE_OI_PRIOR_ROW_NOT_IN_REPORT: the revised report dropped a prior observation"
        )
    if not corrections:
        raise PackageEError("NSE_OI_NOTHING_CORRECTED: the revision changed no contract counts")
    return corrections


def _link_correction(manifest: contract.Document, parent: contract.Document) -> None:
    for field in LINEAGE_NAMESPACE:
        if manifest.get(field) != parent.get(field):
            raise PackageEError(
                f"PACKAGE_E_PARENT_MISMATCH: a correction keeps the {field} lineage"
            )
    try:
        parent_id, base_id, sequence = parent["snapshot_id"], parent["base_id"], parent["sequence"]
    except (KeyError, TypeError):
        raise PackageEError("PACKAGE_E_PARENT: the parent manifest lacks identity fields") from None
    if type(sequence) is not int or sequence < 0:
        raise PackageEError("PACKAGE_E_PARENT: the parent sequence must be a non-negative count")
    manifest.update(parent_id=parent_id, base_id=base_id, sequence=sequence + 1)
    manifest.update(snapshot_id="package-e-" + sha256(encode(manifest)).hexdigest())


def _baseline_identity(manifest: contract.Document) -> None:
    snapshot = "package-e-" + sha256(encode(manifest)).hexdigest()
    manifest.update(snapshot_id=snapshot, base_id=snapshot, parent_id=None, sequence=0)


def build_nse_participant_oi_package(
    raw: bytes,
    *,
    day: date,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
    parent: contract.Document | None = None,
    prior_rows: Sequence[contract.Document] | None = None,
) -> CandidatePackage:
    """Build one private local_direct candidate from retained report bytes.

    A baseline carries every parsed observation of the day. A correction
    (``parent`` manifest plus ``prior_rows``) carries only the observations
    whose counts the revised report changed, stamped as explicit
    corrections. Publication, scheduling and canonical acceptance stay out
    of scope, and the package stays partial with unknown universe.
    """
    if (parent is None) != (prior_rows is None):
        raise PackageEError("NSE_OI_CORRECTION_INPUT: parent and prior_rows appear together")
    fetched = _stamp(fetched_at, "NSE_OI_FETCH_TIME")
    created = _stamp(created_at, "NSE_OI_CREATED_AT")
    try:
        lineage = registry["providers"]["nse"][0]
    except (KeyError, IndexError, TypeError):
        raise PackageEError("NSE_OI_REGISTRY: the nse provider must be registry-shaped") from None
    report = parse_nse_participant_oi(raw, expected_day=day)
    rows = nse_participant_oi_rows(report, evidence=sha256(raw).hexdigest(), fetched_at=fetched)
    total_warning_groups = _participant_oi_totals(rows)
    if total_warning_groups:
        for row in rows:
            values = row["values"]
            key = (values["participant"], row["observed"]["start"], row["observed"]["end"])
            if key in total_warning_groups and values["instrument_category"] == "total":
                row["quality"] = "warning"
    participant_warning_groups = set(report.warning_participants) | {
        participant for participant, _, _ in total_warning_groups
    }
    oi_warning_count = len(participant_warning_groups) + int(report.aggregate_warning)
    if parent is not None and prior_rows is not None:
        rows = nse_participant_oi_revision_rows(prior_rows, rows)
    members = {
        NSE_OI_RAW_MEMBER: raw,
        NORMALIZED_MEMBER: b"".join(encode(row) + b"\n" for row in rows),
    }
    manifest = {
        "schema_version": 1,
        **NSE_PARTICIPANT_OI.fields(),
        **_NSE_OI_SEMANTICS,
        "delivery_host": "local",
        "classification": "private_market",
        "source_ref": "nsccl_fao_participant_oi_csv",
        "rights_ref": "private_review_only",
        "lineage_group": lineage,
        "collector_version": "package_e_v1",
        "collector_commit": collector_commit,
        "created_at": created,
        "fetched_at": fetched,
        "published_at": None,
        "mapping_version": NSE_OI_MAPPING_VERSION,
        "normalization_version": NORMALIZATION_VERSION,
        "selection_policy_version": SELECTION_POLICY_VERSION,
        "kind": "correction" if parent is not None else "baseline",
        "members": [
            {
                "path": NSE_OI_RAW_MEMBER,
                "sha256": sha256(raw).hexdigest(),
                "size_bytes": len(raw),
                "content_type": "text/csv",
                "role": "raw",
            },
            {
                "path": NORMALIZED_MEMBER,
                "sha256": sha256(members[NORMALIZED_MEMBER]).hexdigest(),
                "size_bytes": len(members[NORMALIZED_MEMBER]),
                "content_type": "application/x-ndjson",
                "role": "normalized",
            },
        ],
        "partitions": [
            {
                "partition_id": f"nse_participant_oi_{day.isoformat()}",
                "scope": "nse_equity_derivatives_participant_oi",
                "expected_range": DateRange(day, day).fields(),
                "observed_range": DateRange(day, day).fields(),
                "observed_count": len(rows),
                "expected_count": None,
                "missing": [],
                "state": "partial",
                "universe": "unknown",
                "universe_evidence": None,
                "covered_fields": ["participant", "instrument_category", "long", "short", "net"],
                "unavailable_fields": ["supplied_ratio", "ratio_formula"],
                "accepted_through": None,
            }
        ],
        "quality": "warning",
        "errors": (
            [
                _oi_total_drift_error(
                    oi_warning_count,
                    sample_ref=NSE_OI_RAW_MEMBER,
                )
            ]
            if oi_warning_count
            else []
        ),
    }
    if parent is None:
        _baseline_identity(manifest)
    else:
        _link_correction(manifest, parent)
    validate_package_e_rows(manifest, rows, registry)
    return CandidatePackage(manifest, members)


def verify_nse_participant_oi_package(
    manifest: contract.Document,
    members: Mapping[str, bytes],
    registry: contract.Document,
    *,
    prior_rows: Sequence[contract.Document] | None = None,
) -> None:
    """Re-derive the package from its own retained raw bytes before import.

    A baseline must rebuild byte-for-byte from the raw report alone, so
    normalized-as-raw or hand-edited normalized bytes cannot pass. A
    correction additionally needs the parent's retained rows to re-derive
    exactly the changed observations; ancestry and CAS stay caller-owned.
    """
    if set(members) != {NSE_OI_RAW_MEMBER, NORMALIZED_MEMBER}:
        raise PackageEError("NSE_OI_MEMBERS: the package carries exactly raw and normalized")
    if (
        len(manifest["partitions"]) != 1
        or manifest["mapping_version"] != NSE_OI_MAPPING_VERSION
        or manifest["source_ref"] != "nsccl_fao_participant_oi_csv"
        or manifest["fetched_at"] is None
    ):
        raise PackageEError("NSE_OI_MEMBERS: this is not an NSCCL participant-OI package")
    if (manifest["kind"] == "correction") != (prior_rows is not None):
        raise PackageEError("NSE_OI_VERIFY_INPUT: corrections need the parent's retained rows")
    rows = rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(manifest, rows, registry)
    [partition] = manifest["partitions"]
    day = date.fromisoformat(partition["observed_range"]["start"])
    parent = None
    if manifest["kind"] == "correction":
        parent = {
            **{field: manifest[field] for field in LINEAGE_NAMESPACE},
            "snapshot_id": manifest["parent_id"],
            "base_id": manifest["base_id"],
            "sequence": manifest["sequence"] - 1,
        }
    rebuilt = build_nse_participant_oi_package(
        members[NSE_OI_RAW_MEMBER],
        day=day,
        fetched_at=contract.instant(manifest["fetched_at"]),
        created_at=contract.instant(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
        parent=parent,
        prior_rows=prior_rows,
    )
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise PackageEError(
            "NSE_OI_EVIDENCE_MISMATCH: normalized bytes are not the parser's projection of the "
            "raw report"
        )


# --- Generic raw-evidence-plus-rows packaging ---------------------------------------


def _coverage_split(
    dataset: str, rows: Sequence[contract.Document], registry: contract.Document
) -> tuple[list[str], list[str]]:
    fields = registry["dataset_fields"].get(dataset)
    if not isinstance(fields, list) or len(fields) < 6:
        raise PackageEError(f"PACKAGE_E_REGISTRY: dataset {dataset!r} is not registry-shaped")
    expected = {spec.split(":", 1)[0] for spec in fields[5].split()}
    present: set[str] = set()
    for row in rows:
        values = row.get("values")
        if not isinstance(values, dict):
            raise PackageEError("PACKAGE_E_ROW: rows must carry a values object")
        present.update(name for name, value in values.items() if value is not None)
    if not present <= expected:
        raise PackageEError("PACKAGE_E_FIELDS: a row carries value fields outside the registry")
    return sorted(present), sorted(expected - present)


def _row_is_shaped(row: object) -> bool:
    if not isinstance(row, dict) or any(key not in row for key in _REQUIRED_ROW_KEYS):
        return False
    subject, observed = row["subject"], row["observed"]
    return (
        isinstance(subject, dict)
        and isinstance(subject.get("namespace"), str)
        and isinstance(subject.get("key"), str)
        and isinstance(observed, dict)
        and isinstance(observed.get("start"), str)
        and isinstance(observed.get("end"), str)
    )


def _require_candidate_scope(
    task: TaskKey,
    kind: str,
    parent: contract.Document | None,
    rows: Sequence[contract.Document],
    raw_members: Mapping[str, tuple[bytes, str]],
    registry: contract.Document,
) -> None:
    if task.dataset_id not in STAGE1_FINANCIAL_VALIDATORS:
        raise PackageEError(f"STAGE1_DATASET: {task.dataset_id!r} is not a Stage 1 dataset")
    if kind not in {"baseline", "correction", "delta"}:
        raise PackageEError(
            "PACKAGE_E_KIND: this builder emits baseline, correction or delta packages"
        )
    if (kind in {"correction", "delta"}) != (parent is not None):
        raise PackageEError("PACKAGE_E_PARENT: corrections and deltas need their parent manifest")
    if not raw_members:
        raise PackageEError("PACKAGE_E_RAW_EVIDENCE: at least one raw evidence member is required")
    if not rows:
        raise PackageEError("PACKAGE_E_EMPTY: a package carries at least one normalized row")
    if len(rows) > PACKAGE_E_ROW_LIMIT:
        raise PackageEError("PACKAGE_E_ROW_LIMIT: too many normalized rows")
    if task.provider_id not in registry.get("providers", {}):
        raise PackageEError("PACKAGE_E_PROVIDER: the provider is not in the registry")


def _require_row_shapes(task: TaskKey, rows: Sequence[contract.Document]) -> None:
    if not all(_row_is_shaped(row) for row in rows):
        raise PackageEError("PACKAGE_E_ROW: rows must be observation-shaped objects")
    fields = task.fields().items()
    if any(row[field] != value for row in rows for field, value in fields):
        raise PackageEError("PACKAGE_E_ROW: rows must carry the task's dataset/provider/route")


def _uniform_semantics(rows: Sequence[contract.Document]) -> dict[str, str]:
    semantics = {field: {row[field] for row in rows} for field in ("frequency", "unit", "basis")}
    if any(len(values) != 1 for values in semantics.values()):
        raise PackageEError("PACKAGE_E_MIXED_SEMANTICS: one package keeps one frequency/unit/basis")
    return {field: next(iter(values)) for field, values in semantics.items()}


def _missing_periods(
    missing: Sequence[DateRange], window: contract.Document
) -> list[contract.Document]:
    periods: list[contract.Document] = []
    for period in missing:
        if not isinstance(period, DateRange):
            raise PackageEError(
                "PACKAGE_E_MISSING_PERIOD: missing entries are DateRange days/intervals"
            )
        if not (
            window["start"] <= period.start.isoformat() and period.end.isoformat() <= window["end"]
        ):
            raise PackageEError(
                "PACKAGE_E_REQUEST_RANGE: missing periods must lie inside the requested window"
            )
        periods.append(period.fields())
    return periods


def _ordered_rows(
    rows: Sequence[contract.Document], window: contract.Document
) -> list[contract.Document]:
    ordered = sorted(
        rows,
        key=lambda row: (
            row["observed"]["start"],
            row["observed"]["end"],
            row["observation_key"],
            row["subject"]["namespace"],
            row["subject"]["key"],
        ),
    )
    for row in ordered:
        if not (
            window["start"] <= row["observed"]["start"] and row["observed"]["end"] <= window["end"]
        ):
            raise PackageEError(
                "PACKAGE_E_REQUEST_RANGE: rows must lie inside the requested window"
            )
    return ordered


def _evidence_members(
    raw_members: Mapping[str, tuple[bytes, str]],
) -> tuple[dict[str, bytes], list[contract.Document]]:
    members: dict[str, bytes] = {}
    member_meta: list[contract.Document] = []
    for name, (blob, media) in raw_members.items():
        if name == NORMALIZED_MEMBER:
            raise PackageEError("PACKAGE_E_RAW_MEMBER: the normalized member path is reserved")
        try:
            validate_member(name, media)
        except ArtifactError:
            raise PackageEError(
                "PACKAGE_E_RAW_MEMBER: raw evidence needs a valid member path/media pair"
            ) from None
        members[name] = blob
        member_meta.append(
            {
                "path": name,
                "sha256": sha256(blob).hexdigest(),
                "size_bytes": len(blob),
                "content_type": media,
                "role": "raw",
            }
        )
    return members, member_meta


def _link_manifest_identity(
    manifest: contract.Document, kind: str, parent: contract.Document | None
) -> None:
    if parent is not None:
        if kind == "baseline":
            raise PackageEError("PACKAGE_E_PARENT: a baseline has no parent manifest")
        _link_correction(manifest, parent)
    elif kind != "baseline":
        raise PackageEError("PACKAGE_E_PARENT: corrections and deltas need their parent manifest")
    else:
        _baseline_identity(manifest)


def build_package_e_candidate(
    *,
    task: TaskKey,
    rows: Sequence[contract.Document],
    errors: Sequence[contract.Document] = (),
    raw_members: Mapping[str, tuple[bytes, str]],
    requested: DateRange,
    partition_id: str,
    scope: str,
    source_ref: str,
    mapping_version: str,
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
    kind: str = "baseline",
    parent: contract.Document | None = None,
    missing: Sequence[DateRange] = (),
) -> CandidatePackage:
    """Package caller-normalized observations with their retained raw evidence.

    No provider-native parsing happens here: every Package E format except
    the qualified NSCCL participant-OI CSV (and the sibling Yahoo reader)
    stays unqualified in this repository, so the caller supplies final
    normalized rows plus the exact evidence bytes they were derived from.
    This builder never invents, converts or fills values; it derives the
    manifest semantics from the rows, keeps one frequency/unit/basis per
    package, sorts rows deterministically, records explicitly unvalued
    ``missing`` dates without claiming ``expected_count``, and refuses
    unqualified completeness. Baselines stand alone; corrections and deltas
    link to a parent manifest through the shared lineage helper. Rows keep
    their own ids, timezone and timestamps.
    """
    _require_candidate_scope(task, kind, parent, rows, raw_members, registry)
    _require_row_shapes(task, rows)
    semantics = _uniform_semantics(rows)
    window = requested.fields()
    missing_periods = _missing_periods(missing, window)
    ordered = _ordered_rows(rows, window)
    package_errors = list(errors)
    oi_warning_groups: set[tuple[str, str, str]] = set()
    if task.dataset_id == "flows_participant_oi":
        oi_warning_groups = _participant_oi_totals(ordered)
        if oi_warning_groups:
            ordered = [
                {
                    **row,
                    "quality": "warning",
                }
                if (
                    row["values"]["instrument_category"] == "total"
                    and (
                        row["values"]["participant"],
                        row["observed"]["start"],
                        row["observed"]["end"],
                    )
                    in oi_warning_groups
                )
                else row
                for row in ordered
            ]
    if oi_warning_groups:
        package_errors.append(
            _oi_total_drift_error(
                len(oi_warning_groups),
                sample_ref=NORMALIZED_MEMBER,
            )
        )
    members, member_meta = _evidence_members(raw_members)
    normalized = b"".join(encode(row) + b"\n" for row in ordered)
    members[NORMALIZED_MEMBER] = normalized
    member_meta.append(
        {
            "path": NORMALIZED_MEMBER,
            "sha256": sha256(normalized).hexdigest(),
            "size_bytes": len(normalized),
            "content_type": "application/x-ndjson",
            "role": "normalized",
        }
    )
    covered, unavailable = _coverage_split(task.dataset_id, ordered, registry)
    manifest = {
        "schema_version": 1,
        **task.fields(),
        "delivery_host": "local",
        "classification": "private_market",
        "source_ref": source_ref,
        "rights_ref": "private_review_only",
        "lineage_group": registry["providers"][task.provider_id][0],
        "collector_version": "package_e_v1",
        "collector_commit": collector_commit,
        "created_at": _stamp(created_at, "PACKAGE_E_CREATED_AT"),
        "fetched_at": None if fetched_at is None else _stamp(fetched_at, "PACKAGE_E_FETCH_TIME"),
        "published_at": None,
        "frequency": semantics["frequency"],
        "unit": semantics["unit"],
        "basis": semantics["basis"],
        "kind": kind,
        "mapping_version": mapping_version,
        "normalization_version": NORMALIZATION_VERSION,
        "selection_policy_version": SELECTION_POLICY_VERSION,
        "members": member_meta,
        "partitions": [
            {
                "partition_id": partition_id,
                "scope": scope,
                "expected_range": window,
                "observed_range": {
                    "start": min(row["observed"]["start"] for row in ordered),
                    "end": max(row["observed"]["end"] for row in ordered),
                },
                "observed_count": len(ordered),
                "expected_count": None,
                "missing": missing_periods,
                "state": "partial",
                "universe": "unknown",
                "universe_evidence": None,
                "covered_fields": covered,
                "unavailable_fields": unavailable,
                "accepted_through": None,
            }
        ],
        "quality": "warning",
        "errors": package_errors,
    }
    _link_manifest_identity(manifest, kind, parent)
    validate_package_e_rows(manifest, ordered, registry)
    return CandidatePackage(manifest, members)


def verify_package_e_candidate(
    manifest: contract.Document, members: Mapping[str, bytes], registry: contract.Document
) -> list[contract.Document]:
    """Bind supplied member bytes to the manifest, then validate its rows.

    Unlike the NSCCL path, normalized rows cannot be re-derived from raw
    evidence here: the native formats stay unqualified, so verification
    checks member shape, exact digests and full row validation instead.
    """
    contract.manifest(manifest, registry)
    declared = {item["path"]: item for item in manifest["members"]}
    if set(members) != set(declared):
        raise PackageEError("PACKAGE_E_MEMBER_SET: supplied members must match the manifest")
    normalized = [item for item in manifest["members"] if item["role"] == "normalized"]
    if len(normalized) != 1 or normalized[0]["path"] != NORMALIZED_MEMBER:
        raise PackageEError("PACKAGE_E_MEMBER_PATH: this repository's normalized path is fixed")
    if normalized[0]["content_type"] != "application/x-ndjson":
        raise PackageEError("PACKAGE_E_MEMBER_PATH: normalized bytes are Stage 1 v1 JSONL")
    for name, item in declared.items():
        try:
            validate_member(name, item["content_type"])
        except ArtifactError:
            raise PackageEError(
                "PACKAGE_E_RAW_MEMBER: declared members need a valid path/media pair"
            ) from None
        blob = members[name]
        if sha256(blob).hexdigest() != item["sha256"] or len(blob) != item["size_bytes"]:
            raise PackageEError("PACKAGE_E_MEMBER_DIGEST: member bytes do not match the manifest")
    rows = rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(manifest, rows, registry)
    return rows
