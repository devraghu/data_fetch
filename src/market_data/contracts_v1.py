"""Offline v1 contract schemas. No I/O except caller-provided JSON and registry."""

import json
import re
from calendar import monthrange
from collections.abc import Callable, Iterable, Mapping, Sequence, Set
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
from typing import Any, NoReturn

from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

Document = dict[str, Any]
Validator = Callable[[Any], None]
Spec = str | Validator
RevisionIndex = dict[tuple[str, ...], int]
DayKey = tuple[str, str, str]
SemanticValidator = Callable[[Document, str], None]
DEFAULT_ABSENCE_OBSERVATION_DAYS = 10
PORTABLE_IDENTITY_NAMESPACES = frozenset(
    {
        "amfi",
        "amc",
        "bse",
        "curated",
        "fixture",
        "fred",
        "groww",
        "oecd",
        "ibja",
        "investing",
        "isin",
        "mfapi",
        "mospi",
        "nifty_indices",
        "nse",
        "nsdl",
        "rbi",
        "stocks_events",
        "yahoo",
    }
)


class ContractError(ValueError):
    """A record cannot be accepted under the selected contract."""


def require(condition: object, field: str) -> None:
    if not condition:
        raise ContractError(field)


def shape(value: Any, /, **fields: Spec) -> None:
    require(type(value) is dict and value.keys() == fields.keys(), f"fields: {list(fields)}")
    for key, spec in fields.items():
        try:
            check(value[key], spec)
        except (ValueError, TypeError, OverflowError) as exc:
            raise ContractError(f"{key}: {exc}") from exc


def choices(*values: str) -> Validator:
    return lambda value: require(type(value) is str and value in values, "unknown enum value")


def array(spec: Spec, *, maximum: int = 10_000, minimum: int = 0) -> Validator:
    def validate(value: Any) -> None:
        require(type(value) is list and minimum <= len(value) <= maximum, "array size")
        for item in value:
            check(item, spec)

    return validate


def regex(value: Any, pattern: str) -> None:
    require(type(value) is str and re.fullmatch(pattern, value) is not None, pattern)


def day(value: Any) -> None:
    regex(value, r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
    date.fromisoformat(value)


def utc(value: Any) -> None:
    regex(value, r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z")
    datetime.fromisoformat(value)


def count(value: Any, *, signed: bool = False) -> None:
    require(type(value) is int and (signed or value >= 0), "integer")


def version(value: Any) -> None:
    require(type(value) is int and value == 1, "unsupported schema_version")


def text(value: Any, limit: int = 1000) -> None:
    require(type(value) is str and 0 < len(value) <= limit and value.isprintable(), "text")


def ratio(value: Any) -> None:
    shape(value, new="decimal", old="decimal")
    require(min(Decimal(value["new"]), Decimal(value["old"])) > 0, "positive new/old")


def period(value: Any) -> None:
    shape(value, start="date", end="date")
    require(value["start"] <= value["end"], "reversed date range")


def identity(value: Any) -> None:
    shape(
        value,
        kind=choices("scheme", "listing", "security", "index", "flow_scope", "tranche", "series"),
        namespace="id",
        key="id",
    )
    require(
        value["namespace"] in PORTABLE_IDENTITY_NAMESPACES, "unknown/private identity namespace"
    )


def terminal(value: Any) -> None:
    shape(
        value,
        outcome=choices("terminal_outcome_unknown", "cash", "conversion", "mixed"),
        cash_amount="decimal?",
        currency="currency?",
        conversion="ratio?",
    )
    cash, currency, conversion = (value[k] for k in ("cash_amount", "currency", "conversion"))
    require((cash is None) == (currency is None), "cash amount/currency pair")
    require(
        value["outcome"]
        == {
            (False, False): "terminal_outcome_unknown",
            (True, False): "cash",
            (False, True): "conversion",
            (True, True): "mixed",
        }[(cash is not None, conversion is not None)],
        "terminal terms mismatch",
    )


def relation(value: Any) -> None:
    shape(value, predecessor=identity, successor=identity, terms=terminal)
    require(value["predecessor"] != value["successor"], "self relationship")


def lifecycle(value: Any) -> None:
    shape(
        value,
        status=choices(
            "active",
            "suspended",
            "matured",
            "merged",
            "delisted",
            "liquidated",
            "closed",
            "unknown",
        ),
        basis=choices("confirmed", "inferred", "unknown"),
        effective_from="date?",
        effective_to="date?",
        known_at="utc?",
        recorded_at="utc",
        confidence=choices("high", "medium", "low", "unknown"),
        reason="text",
        evidence="sha",
        relationships=array(relation),
        terminal=terminal,
    )
    if value["effective_to"] is not None:
        require(
            value["effective_from"] is not None and value["effective_from"] < value["effective_to"],
            "effective interval [from,to)",
        )
    require(
        value["status"] != "presumed_inactive", "absence inference is local, not a source event"
    )
    if value["known_at"]:
        require(
            instant(value["known_at"]) <= instant(value["recorded_at"]),
            "known_at after recorded_at",
        )


def instant(value: str) -> datetime:
    return datetime.fromisoformat(value)


def input_ref(value: Any) -> None:
    shape(value, provider_id="id", series_id="id", observed_on="date", evidence="sha")


TYPES: dict[str, Validator] = {
    "id": lambda x: regex(x, r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}"),
    "sha": lambda x: regex(x, r"[0-9a-f]{64}"),
    "commit": lambda x: regex(x, r"[0-9a-f]{40}"),
    "text": text,
    "date": day,
    "utc": utc,
    "count": count,
    "integer": lambda x: count(x, signed=True),
    "decimal": lambda x: regex(x, r"-?(?:0|[1-9][0-9]{0,37})(?:\.[0-9]{1,38})?"),
    "currency": lambda x: regex(x, r"[A-Z]{3}"),
    "exchange": choices("NSE", "BSE"),
    "metal": choices("gold", "silver"),
    "mass": choices("g", "10g", "kg"),
    "ratio": ratio,
    "lifecycle": lifecycle,
    "coverage": choices("complete", "partial", "unknown"),
    "event_status": choices("planned", "cancelled", "revised", "confirmed", "unknown"),
    "inputs": array(input_ref, minimum=1),
    "bool": lambda x: require(type(x) is bool, "boolean"),
}


def check(value: Any, spec: Spec) -> None:
    if isinstance(spec, str):
        if spec.endswith("?"):
            if value is None:
                return
            spec = spec[:-1]
        spec = TYPES[spec]
    spec(value)


def strict_json(raw: str | bytes, *, parse_float: Callable[[str], Any] = float) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> Document:
        out = dict(items)
        require(len(out) == len(items), "duplicate JSON key")
        return out

    def invalid(value: str) -> NoReturn:
        raise ContractError(f"non-JSON constant: {value}")

    return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid, parse_float=parse_float)


def route(registry: Document, dataset: str, provider: str, acquisition: str) -> None:
    version(registry.get("schema_version"))
    require(dataset in registry["dataset_fields"], "unknown dataset")
    require(provider in registry["providers"], "unknown provider")
    providers = registry["dataset_fields"][dataset][0].split()
    require(
        provider in providers
        or provider == "unknown_origin"
        or (provider == "curated" and dataset in registry["curated_datasets"]),
        "dataset/provider mismatch",
    )
    require(
        acquisition in registry["providers"][provider][1:],
        "provider/acquisition mismatch",
    )


def observation(doc: Document, registry: Document) -> None:
    shape(
        doc,
        schema_version=version,
        dataset_id="id",
        provider_id="id",
        acquisition_route="id",
        subject=identity,
        provider_key="id",
        observation_key="id",
        observed=period,
        frequency="id",
        unit="id",
        basis="id",
        session_timezone="text?",
        published_at="utc?",
        fetched_at="utc?",
        observed_at="utc?",
        evidence="sha",
        revision="count",
        revision_status=choices("provisional", "final", "corrected", "unknown"),
        data_class=choices("observed", "derived", "manual", "proxy"),
        quality=choices("passed", "warning", "failed", "unknown"),
        values=lambda _: None,
    )
    dataset, provider = doc["dataset_id"], doc["provider_id"]
    route(registry, dataset, provider, doc["acquisition_route"])
    _, frequency, unit, basis, kinds, fields = registry["dataset_fields"][dataset]
    for key, allowed in (("frequency", frequency), ("unit", unit), ("basis", basis)):
        require(doc[key] in allowed.split(), f"wrong {key}")
    require(doc["subject"]["kind"] in kinds.split(), "wrong subject kind")
    shape(doc["values"], **dict(field.split(":", 1) for field in fields.split()))
    observation_time(doc)
    observation_semantics(doc, dataset, provider)


def observation_time(doc: Document) -> None:
    start, end = (date.fromisoformat(doc["observed"][key]) for key in ("start", "end"))
    freq = doc["frequency"]
    if freq in {"day", "session", "event", "snapshot"}:
        require(start == end, "single-date observation")
    elif freq in {"month", "quarter", "year"}:
        months = {"month": 1, "quarter": 3, "year": 12}[freq]
        require(
            start.day == 1
            and (start.month - 1) % months == 0
            and (end.year * 12 + end.month) - (start.year * 12 + start.month) == months - 1
            and end.day == monthrange(end.year, end.month)[1],
            "period alignment",
        )
    if freq == "session":
        require(doc["session_timezone"] is not None, "session timezone required")
    if doc["session_timezone"] is not None:
        try:
            ZoneInfo(doc["session_timezone"])
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ContractError("invalid session timezone") from exc


def equity_eod(doc: Document, provider: str) -> None:
    v = doc["values"]
    require(v["date"] == doc["observed"]["start"], "equity date mismatch")
    require(
        provider not in {"nse", "bse"} or v["exchange"] == provider.upper(), "exchange mismatch"
    )
    require((v["adj_close"] is None) == (v["adj_close_basis"] is None), "adjusted close basis")
    require(
        v["dividends"] is None or Decimal(v["dividends"]) != 0 or v["event_coverage"] == "complete",
        "zero needs verified no-event coverage",
    )
    open_price = Decimal(v["open"]) if v["open"] is not None else None
    high = Decimal(v["high"]) if v["high"] is not None else None
    low = Decimal(v["low"]) if v["low"] is not None else None
    close = Decimal(v["close"])
    require(
        (high is None or low is None or high >= low)
        and (high is None or open_price is None or high >= open_price)
        and (high is None or high >= close)
        and (low is None or open_price is None or low <= open_price)
        and (low is None or low <= close),
        "invalid OHLC ordering",
    )
    if v["stock_splits"] is not None and Decimal(v["stock_splits"]["new"]) == Decimal(
        v["stock_splits"]["old"]
    ):
        require(v["event_coverage"] == "complete", "1:1 needs verified no-event coverage")


def validate_isin_fields(values: Document) -> None:
    for name, value in values.items():
        if (name.startswith("isin_") or name == "isin") and value is not None:
            isin(value)


def validate_flow_cash(values: Document) -> None:
    for prefix in ("fii", "dii"):
        buy, sell, net = (
            Decimal(values[f"{prefix}_{suffix}"]) for suffix in ("buy", "sell", "net")
        )
        require(buy >= 0 and sell >= 0 and net == buy - sell, f"{prefix} net semantics")
    if values["total_net"] is not None:
        require(
            Decimal(values["total_net"]) == Decimal(values["fii_net"]) + Decimal(values["dii_net"]),
            "total flow net semantics",
        )


def validate_equity(doc: Document, provider: str) -> None:
    equity_eod(doc, provider)


def validate_proxy(doc: Document, _provider: str) -> None:
    require(doc["data_class"] == "proxy", "proxy classification")
    require(Decimal(doc["values"]["price"]) > 0, "proxy price must be positive")


def validate_observed_bullion(doc: Document, _provider: str) -> None:
    require(
        doc["data_class"] == "observed"
        and (doc["basis"] != "annual_average" or doc["frequency"] == "year"),
        "observed bullion semantics",
    )
    require(
        doc["basis"] != "monthly_average" or doc["frequency"] == "month",
        "monthly bullion average period semantics",
    )
    require(Decimal(doc["values"]["price"]) > 0, "bullion price must be positive")


def validate_nav(doc: Document, _provider: str) -> None:
    nav = Decimal(doc["values"]["nav"])
    require(nav >= 0 and (nav != 0 or doc["quality"] != "passed"), "zero NAV needs review")


def validate_sgb_cashflows(doc: Document, _provider: str) -> None:
    if doc["basis"] == "scheduled":
        require(
            doc["data_class"] == "derived" and doc["values"]["methodology"] is not None,
            "schedule provenance",
        )


def validate_fx(doc: Document, _provider: str) -> None:
    values = doc["values"]
    require(values["base"] != values["quote"], "FX base and quote must differ")
    require(
        Decimal(values["base_quantity"]) > 0 and Decimal(values["rate"]) > 0, "positive FX values"
    )


def validate_nonnegative_amount(field: str, description: str) -> SemanticValidator:
    def validate(doc: Document, _provider: str) -> None:
        require(Decimal(doc["values"][field]) >= 0, f"negative {description}")

    return validate


def validate_positive_close(doc: Document, _provider: str) -> None:
    require(Decimal(doc["values"]["close"]) > 0, "index close must be positive")


def validate_positive_quote(doc: Document, _provider: str) -> None:
    require(Decimal(doc["values"]["price"]) > 0, "quote price must be positive")


SEMANTIC_VALIDATORS: dict[str, SemanticValidator] = {
    "equity_eod": validate_equity,
    "bullion_proxy": validate_proxy,
    "bullion_observed": validate_observed_bullion,
    "mf_nav": validate_nav,
    "sgb_cashflows": validate_sgb_cashflows,
    "flows_cash": lambda doc, _provider: validate_flow_cash(doc["values"]),
    "flows_fpi_daily": lambda _doc, _provider: None,
    "fx_rates": validate_fx,
    "mf_aum": validate_nonnegative_amount("amount", "AUM"),
    "mf_ter": validate_nonnegative_amount("ter", "TER"),
    "index_price": validate_positive_close,
    "index_tri": validate_positive_close,
    "sgb_quotes": validate_positive_quote,
}


def observation_semantics(doc: Document, dataset: str, provider: str) -> None:
    validate_isin_fields(doc["values"])
    validator = SEMANTIC_VALIDATORS.get(dataset)
    if validator:
        validator(doc, provider)


def safe_path(value: Any) -> None:
    regex(value, r"[A-Za-z0-9_][A-Za-z0-9_.-]*(?:/[A-Za-z0-9_][A-Za-z0-9_.-]*)*")
    require(len(value) <= 240, "path too long")


def isin(value: str) -> None:
    require(re.fullmatch(r"[A-Z]{2}[A-Z0-9]{10}", value) is not None, "invalid ISIN shape")
    expanded = "".join(str(ord(char) - 55) if char.isalpha() else char for char in value)
    checksum = 0
    for index, char in enumerate(reversed(expanded)):
        digit = int(char) * (2 if index % 2 else 1)
        checksum += digit // 10 + digit % 10
    require(checksum % 10 == 0, "invalid ISIN checksum")


def member(value: Any) -> None:
    shape(
        value,
        path=safe_path,
        sha256="sha",
        size_bytes="count",
        content_type=choices(
            "application/json",
            "application/x-ndjson",
            "text/csv",
            "text/plain",
            "text/html",
            "application/vnd.apache.parquet",
            "application/pdf",
            "application/zip",
        ),
        role=choices("raw", "normalized", "evidence"),
    )
    require(0 < value["size_bytes"] < 512 * 1024**2, "member size limit")


def coverage(value: Any) -> None:
    shape(
        value,
        partition_id="id",
        scope="id",
        expected_range=period,
        observed_range=lambda x: period(x) if x is not None else None,
        observed_count="count",
        expected_count="count?",
        missing=array(period),
        state=choices("complete", "partial", "stale", "unavailable", "not_due"),
        universe=choices("verified_complete", "partial", "unknown"),
        universe_evidence="sha?",
        covered_fields=array("id"),
        unavailable_fields=array("id"),
        accepted_through="date?",
    )
    observed, expected = value["observed_range"], value["expected_range"]
    require((value["observed_count"] == 0) == (observed is None), "observed range/count mismatch")
    for interval in value["missing"] + ([observed] if observed else []):
        require(
            expected["start"] <= interval["start"] <= interval["end"] <= expected["end"],
            "range outside requested scope",
        )
    fields = value["covered_fields"] + value["unavailable_fields"]
    require(len(fields) == len(set(fields)), "duplicate field coverage")
    if value["universe"] == "verified_complete":
        require(value["universe_evidence"] is not None, "universe evidence missing")
    if value["state"] == "complete":
        require(
            not value["missing"]
            and value["expected_count"] is not None
            and value["expected_count"] == value["observed_count"],
            "unsupported completeness",
        )
    if value["accepted_through"]:
        accepted = value["accepted_through"]
        require(
            observed is not None
            and observed["start"] <= accepted <= observed["end"]
            and all(gap["start"] > accepted for gap in value["missing"]),
            "unsupported watermark",
        )


def error(value: Any) -> None:
    shape(
        value,
        code="id",
        category="id",
        stage="id",
        http_code="count?",
        subprocess_code="integer?",
        retryable="bool",
        message=lambda x: text(x, 240),
        attempt_count="count",
        sample_ref=safe_path_or_null,
    )


def safe_path_or_null(value: Any) -> None:
    if value is not None:
        safe_path(value)


def _private_evidence_members(doc: Document) -> None:
    dataset, acquisition = doc["dataset_id"], doc["acquisition_route"]
    if any(item["content_type"] == "application/zip" for item in doc["members"]):
        nse_sgb_zip = (dataset, doc["provider_id"], acquisition) == (
            "sgb_quotes",
            "nse",
            "local_direct",
        ) and doc["source_ref"] in {"nse_cm_udiff_bhavcopy_csv", "nse_cm_legacy_sgb_bhavcopy_csv"}
        nse_equity_eod_zip = (
            dataset == "equity_eod"
            and doc["provider_id"] == "nse"
            and acquisition in {"github", "local_direct"}
            and doc["source_ref"] == "nse_cm_equity_bhavcopy_csv"
        )
        zip_source = (nse_sgb_zip or nse_equity_eod_zip) and all(
            item["role"] == "raw"
            for item in doc["members"]
            if item["content_type"] == "application/zip"
        )
        private_nse_zip = (
            zip_source
            and doc["classification"] == "private_market"
            and doc["delivery_host"] == "local"
        )
        granted_public_nse_zip = (
            zip_source
            and doc["classification"] == "public_eligible"
            and doc["delivery_host"] == "github"
        )
        require(
            private_nse_zip or granted_public_nse_zip,
            "ZIP evidence is scoped to a granted NSE source",
        )
    if any(item["content_type"] == "text/html" for item in doc["members"]):
        html_source_allowed = (
            dataset
            in {"flows_fpi_monthly", "sgb_master", "sgb_events", "policy_rates", "rates_10y"}
            or (dataset == "fx_rates" and doc["provider_id"] == "rbi")
            or (
                dataset == "flows_cash"
                and doc["source_ref"] == "groww_cash_dashboard_html"
                and doc["provider_id"] == "groww"
            )
        )
        private_html = (
            doc["classification"] == "private_market" and doc["delivery_host"] == "local"
        )
        public_html_grant = (
            doc["classification"] == "public_eligible"
            and doc["delivery_host"] == "github"
            and (
                (
                    dataset == "flows_cash"
                    and doc["provider_id"] == "groww"
                    and doc["source_ref"] == "groww_cash_dashboard_html"
                )
                or (
                    dataset == "fx_rates"
                    and doc["provider_id"] == "rbi"
                    and doc["source_ref"] == "rbi_reference_rate_archive_html"
                )
                or (
                    dataset == "flows_fpi_monthly"
                    and doc["provider_id"] == "nsdl"
                    and doc["source_ref"] == "nsdl_fpi_yearwise_rpttype6_html"
                )
                or (
                    dataset == "policy_rates"
                    and doc["provider_id"] == "rbi"
                    and doc["source_ref"]
                    in {"rbi_press_release_notice_html", "rbi_handbook_table_40_html"}
                )
                or (
                    dataset == "sgb_events"
                    and doc["provider_id"] == "rbi"
                    and doc["source_ref"] == "rbi_sgb_redemption_press_release_html"
                )
            )
        )
        require(
            html_source_allowed
            and (
                private_html
                or (
                    public_html_grant
                    and dataset
                    in {
                        "flows_cash",
                        "flows_fpi_monthly",
                        "fx_rates",
                        "policy_rates",
                        "sgb_events",
                    }
                )
            )
            and acquisition == "local_direct"
            and all(
                item["role"] == "raw"
                for item in doc["members"]
                if item["content_type"] == "text/html"
            ),
            "HTML evidence requires an exact source grant and a raw-only member role",
        )


def manifest(doc: Document, registry: Document) -> None:
    shape(
        doc,
        schema_version=version,
        snapshot_id="id",
        dataset_id="id",
        provider_id="id",
        acquisition_route="id",
        delivery_host=choices("github", "local", "archive"),
        classification=choices("public_eligible", "private_market"),
        source_ref="id",
        rights_ref="id",
        lineage_group="id",
        collector_version="id",
        collector_commit="commit",
        mapping_version="id",
        normalization_version="id",
        selection_policy_version="id",
        created_at="utc",
        fetched_at="utc?",
        published_at="utc?",
        frequency="id",
        unit="id",
        basis="id",
        kind=choices("baseline", "delta", "correction"),
        base_id="id",
        parent_id="id?",
        sequence="count",
        members=array(member, minimum=1),
        partitions=array(coverage, minimum=1),
        quality=choices("passed", "warning"),
        errors=array(error, maximum=10),
    )
    dataset, acquisition = doc["dataset_id"], doc["acquisition_route"]
    route(registry, dataset, doc["provider_id"], acquisition)
    _private_evidence_members(doc)
    require(
        doc["delivery_host"] != "github" or doc["classification"] == "public_eligible",
        "private package cannot be delivered publicly",
    )
    require(
        acquisition != "private_manual" or doc["classification"] == "private_market",
        "private manual package cannot be public",
    )
    if doc["provider_id"] == "unknown_origin":
        require(
            doc["classification"] == "private_market" and doc["quality"] == "warning",
            "unattributed seed is private evidence",
        )
    config = registry["dataset_fields"][dataset]
    for key, i in (("frequency", 1), ("unit", 2), ("basis", 3)):
        require(doc[key] in config[i].split(), f"manifest {key}")
    baseline = doc["kind"] == "baseline"
    require(
        baseline
        == (doc["sequence"] == 0)
        == (doc["parent_id"] is None)
        == (doc["snapshot_id"] == doc["base_id"]),
        "invalid baseline/parent/sequence",
    )
    require(doc["parent_id"] != doc["snapshot_id"], "self parent")
    for items, key in ((doc["members"], "path"), (doc["partitions"], "partition_id")):
        require(
            len(items) == len({item[key].casefold() for item in items}),
            "duplicate member/partition",
        )
    expected_fields = {spec.split(":")[0] for spec in config[5].split()}
    for partition in doc["partitions"]:
        require(
            set(partition["covered_fields"] + partition["unavailable_fields"]) == expected_fields,
            "incomplete field coverage inventory",
        )
        if doc["provider_id"] == "unknown_origin":
            require(
                partition["universe"] != "verified_complete"
                and partition["state"] != "complete"
                and partition["accepted_through"] is None,
                "unattributed seed is not accepted coverage",
            )
        if partition["universe_evidence"] is not None:
            require(
                partition["universe_evidence"] in {m["sha256"] for m in doc["members"]},
                "universe evidence is not a manifest member",
            )
    if doc["fetched_at"] is not None:
        require(
            instant(doc["fetched_at"]) <= instant(doc["created_at"]),
            "fetch after manifest creation",
        )
    if doc["published_at"] is not None:
        require(
            instant(doc["created_at"]) <= instant(doc["published_at"]),
            "manifest publication precedes creation",
        )


def descriptor(doc: Document, manifest_bytes: bytes, registry: Document) -> Document:
    """Bind a ready descriptor to exact manifest bytes; host trust is caller-owned."""
    shape(
        doc,
        schema_version=version,
        dataset_id="id",
        provider_id="id",
        acquisition_route="id",
        snapshot_id="id",
        manifest_path=safe_path,
        manifest_sha256="sha",
    )
    require(sha256(manifest_bytes).hexdigest() == doc["manifest_sha256"], "manifest checksum")
    result = strict_json(manifest_bytes)
    manifest(result, registry)
    for key in ("dataset_id", "provider_id", "acquisition_route", "snapshot_id"):
        require(doc[key] == result[key], f"descriptor {key}")
    return result


def identity_alias(doc: Document) -> None:
    """A versioned, evidence-bearing mapping; overlap resolution is not last-write-wins."""
    shape(
        doc,
        schema_version=version,
        mapping_version="id",
        subject=identity,
        alias_type=choices(
            "scheme_code",
            "amc_code",
            "isin_growth",
            "isin_reinvestment",
            "isin_payout",
            "isin",
            "exchange_symbol",
            "provider_symbol",
            "tranche_code",
            "listing_series",
        ),
        alias_namespace="id",
        alias_value="id",
        exchange="exchange?",
        series="id?",
        effective_from="date?",
        effective_to="date?",
        known_at="utc?",
        recorded_at="utc",
        evidence="sha",
    )
    require(
        doc["alias_namespace"] in PORTABLE_IDENTITY_NAMESPACES,
        "unknown/private alias namespace",
    )
    if doc["alias_type"] == "exchange_symbol":
        require(
            doc["subject"]["kind"] == "listing"
            and doc["exchange"]
            and doc["series"]
            and doc["alias_namespace"] == doc["exchange"].lower(),
            "exchange symbol requires listing/exchange/series",
        )
    if doc["alias_type"] == "isin":
        isin(doc["alias_value"])
    if doc["alias_type"] == "isin_growth":
        isin(doc["alias_value"])
    if doc["alias_type"] == "isin_reinvestment":
        isin(doc["alias_value"])
    if doc["alias_type"] == "isin_payout":
        isin(doc["alias_value"])
    if doc["effective_to"] is not None:
        require(
            doc["effective_from"] is not None and doc["effective_from"] < doc["effective_to"],
            "effective interval [from,to)",
        )
    if doc["known_at"]:
        require(instant(doc["known_at"]) <= instant(doc["recorded_at"]), "known-at ordering")


def replay(chain: Sequence[Document], registry: Document) -> None:
    """Verify ordered manifest lineage before a caller considers any promotion."""
    require(len(chain) > 0, "missing baseline")
    base = chain[0]
    require(base.get("kind") == "baseline", "missing baseline")
    namespace = (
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
    seen = set()
    for i, doc in enumerate(chain):
        manifest(doc, registry)
        require(doc["snapshot_id"] not in seen, "reused snapshot id")
        seen.add(doc["snapshot_id"])
        require(
            doc["sequence"] == i
            and doc["base_id"] == base["snapshot_id"]
            and all(doc[key] == base[key] for key in namespace),
            "incompatible replay chain",
        )
        if i:
            require(doc["parent_id"] == chain[i - 1]["snapshot_id"], "missing/wrong parent")


def verify_records(
    doc: Document,
    records: Iterable[Document],
    registry: Document,
    prior: Mapping[tuple[str, ...], int] | None = None,
) -> RevisionIndex:
    """Validate a normalized record batch against its manifest and prior source revisions.

    Return a new revision index; the caller owns package bytes, coverage verification and
    persistent acceptance. The index never selects canonical values across providers.
    """
    manifest(doc, registry)
    require(doc["provider_id"] != "unknown_origin", "unattributed seed is not an accepted batch")
    index = {} if prior is None else dict(prior)
    seen = set()
    evidence = {member["sha256"] for member in doc["members"] if member["role"] != "normalized"}
    ranges = [part["observed_range"] for part in doc["partitions"] if part["observed_range"]]
    for row in records:
        observation(row, registry)
        for field in (
            "dataset_id",
            "provider_id",
            "acquisition_route",
            "frequency",
            "unit",
            "basis",
        ):
            require(doc[field] == row[field], f"record/manifest mismatch: {field}")
        require(row["evidence"] in evidence, "unreferenced row evidence")
        require(row["quality"] != "failed", "failed observation cannot enter accepted batch")
        require(
            any(
                r["start"] <= row["observed"]["start"] <= row["observed"]["end"] <= r["end"]
                for r in ranges
            ),
            "record outside declared observed coverage",
        )
        subject = row["subject"]
        key = (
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
        require(key not in seen, "duplicate logical observation")
        seen.add(key)
        if key in index:
            require(
                doc["kind"] == "correction"
                and row["revision_status"] == "corrected"
                and row["revision"] > index[key],
                "non-increasing or unannounced revision",
            )
        else:
            require(doc["kind"] != "correction", "missing prior observation")
        index[key] = row["revision"]
    return index


def provider_policy(provider: str, registry: Document) -> Document:
    """A null deadline or overlap is unqualified; it must never turn into a due rule."""
    require(provider in registry["providers"], "unknown provider")
    result = {
        "schema_version": 1,
        "provider_id": provider,
        "dataset_id": None,
        "series_id": None,
        **registry["policy_defaults"],
        "calendar": registry["providers"][provider][0],
        "qualification": "unmeasured",
    }
    calendar_policy(result, registry)
    return result


def calendar_policy(doc: Document, registry: Document) -> None:
    shape(
        doc,
        schema_version=version,
        provider_id="id",
        dataset_id="id?",
        series_id="id?",
        calendar="id",
        calendar_version="id?",
        timezone="text",
        deadline_local=lambda x: regex(x, r"(?:[01][0-9]|2[0-3]):[0-5][0-9]")
        if x is not None
        else None,
        revision_overlap_periods="count?",
        qualification=choices("unmeasured", "qualified"),
    )
    require(doc["provider_id"] in registry["providers"], "unknown provider")
    require(doc["calendar"] == registry["providers"][doc["provider_id"]][0], "calendar mismatch")
    try:
        ZoneInfo(doc["timezone"])
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ContractError("invalid policy timezone") from exc
    if doc["qualification"] == "qualified":
        require(
            all(
                doc[k] is not None
                for k in (
                    "dataset_id",
                    "series_id",
                    "calendar_version",
                    "deadline_local",
                    "revision_overlap_periods",
                )
            ),
            "unqualified calendar scope/deadline/overlap",
        )
        field = registry["dataset_fields"].get(doc["dataset_id"])
        require(
            field and doc["provider_id"] in field[0].split(), "calendar dataset/provider mismatch"
        )


def amfi_snapshot(doc: Document) -> None:
    """Validate evidence shape; qualification is a local decision, not a producer flag."""
    shape(
        doc,
        schema_version=version,
        provider_id=choices("amfi"),
        snapshot_id="id",
        scope_id="id",
        scope_version="id",
        policy_version="id",
        calendar_version="id?",
        day="date?",
        day_basis=choices("publication", "observation", "unknown"),
        day_evidence="sha?",
        published_at="utc?",
        observed_at="utc?",
        fetched_at="utc?",
        evidence="sha",
        full_scope="bool",
        headers_ok="bool",
        sections_ok="bool",
        counts_ok="bool",
        truncated="bool",
        lost_codes="count?",
        unknown_codes="count?",
        mass_shrink="bool",
        scope_changed="bool",
    )
    require(
        (doc["day"] is None) == (doc["day_basis"] == "unknown") == (doc["day_evidence"] is None),
        "day evidence mismatch",
    )
    if doc["day_basis"] == "publication":
        require(doc["published_at"] is not None, "publication timestamp required")
        require(
            instant(doc["published_at"]).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
            == doc["day"],
            "publication day must be IST",
        )
    if doc["day_basis"] == "observation":
        require(doc["observed_at"] is not None, "observation timestamp required")
        require(
            instant(doc["observed_at"]).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
            == doc["day"],
            "observation day must be IST",
        )


def absence_policy(doc: Document) -> None:
    shape(
        doc,
        schema_version=version,
        policy_version="id",
        timezone=choices("Asia/Kolkata"),
        absence_observation_days="count",
        settings=settings_ref,
    )
    require(doc["absence_observation_days"] > 0, "positive absence threshold")


def absence_day(
    doc: Document,
    *,
    accepted: bool,
    fresh: bool,
    live_observation: bool,
    seen_days: Set[DayKey],
) -> DayKey | None:
    """Return a de-duplication key or None; never mutate counters or canonical state."""
    amfi_snapshot(doc)
    if not (
        accepted
        and fresh
        and live_observation
        and doc["day"]
        and doc["day_basis"] != "unknown"
        and doc["day_evidence"]
        and doc["calendar_version"]
        and doc["fetched_at"]
        and doc["full_scope"]
        and doc["headers_ok"]
        and doc["sections_ok"]
        and doc["counts_ok"]
        and not doc["truncated"]
        and doc["lost_codes"] == doc["unknown_codes"] == 0
        and not doc["mass_shrink"]
        and not doc["scope_changed"]
    ):
        return None
    key = ("amfi", doc["scope_id"], doc["day"])
    return None if key in seen_days else key


def settings_ref(value: Any) -> None:
    shape(value, schema_version="count", profile_id="id", nonsecret_sha256="sha")
    require(value["schema_version"] > 0, "settings version")


STATES = ("success", "partial", "failed", "no_change", "blocked", "not_due", "skipped")
COUNT_FIELDS = (
    "fetched",
    "parsed",
    "validated",
    "inserted",
    "updated",
    "unchanged",
    "quarantined",
    "rejected",
    "unresolved",
    "metadata_updates",
)


def optional_period(value: Any) -> None:
    if value is not None:
        period(value)


def task_report(value: Any) -> None:
    shape(
        value,
        dataset_id="id",
        provider_id="id",
        acquisition_route="id",
        delivery_route=choices("direct", "package", "seed", "manual"),
        stage="id",
        attempt_count="count",
        retry_count="count",
        requested=optional_period,
        received=optional_period,
        accepted=optional_period,
        prior_watermark="date?",
        current_watermark="date?",
        expected_count="count?",
        observed_count="count?",
        coverage=choices("complete", "partial", "stale", "unavailable", "not_due"),
        state=choices(*STATES),
        reason="id",
        committed="bool",
        counts=lambda x: shape(x, **dict.fromkeys(COUNT_FIELDS, "count?")),
        errors=array(error, maximum=3),
        omitted_errors="count",
        detail_ref=safe_path_or_null,
    )
    require(value["retry_count"] <= max(0, value["attempt_count"] - 1), "retry count")
    if value["state"] in {"success", "no_change"}:
        require(value["coverage"] == "complete", "successful task requires complete due coverage")
    if value["state"] == "not_due":
        require(value["coverage"] == "not_due", "not-due coverage mismatch")
    if not value["committed"]:
        require(
            all(
                value["counts"][k] in {None, 0} for k in ("inserted", "updated", "metadata_updates")
            ),
            "uncommitted changes",
        )
        require(
            value["accepted"] is None and value["prior_watermark"] == value["current_watermark"],
            "uncommitted accepted state",
        )


def run_report(doc: Document, registry: Document) -> None:
    shape(
        doc,
        schema_version=version,
        run_id="id",
        job=choices("refresh_daily", "refresh_weekly"),
        host="id",
        route="id",
        started_at="utc",
        finished_at="utc?",
        duration_ms="count?",
        settings=settings_ref,
        outcome=choices("running", "success", "partial", "failed", "no_change", "not_due"),
        exit_policy=choices("legacy", "ingestion_v1"),
        exit_code="count?",
        finalization_failed="bool",
        severity=choices("none", "warning", "error"),
        report_ref=safe_path,
        detail_ref=safe_path_or_null,
        scheduler_id="id?",
        tasks=array(task_report),
        task_counts=lambda x: shape(x, **dict.fromkeys(STATES, "count")),
        detail_task_counts=lambda x: shape(x, **dict.fromkeys(STATES, "count")),
        errors=array(error, maximum=10),
        omitted_errors="count",
    )
    running = doc["outcome"] == "running"
    require(
        all((doc[key] is None) == running for key in ("finished_at", "duration_ms", "exit_code")),
        "run completion fields",
    )
    if not running:
        require(instant(doc["started_at"]) <= instant(doc["finished_at"]), "run time ordering")
    if not running and doc["exit_policy"] == "ingestion_v1":
        require(
            doc["exit_code"] == {"partial": 3, "failed": 1}.get(doc["outcome"], 0), "exit policy"
        )
    for task in doc["tasks"]:
        route(registry, task["dataset_id"], task["provider_id"], task["acquisition_route"])
        require(
            task["delivery_route"] != "direct" or task["acquisition_route"] == "local_direct",
            "task delivery/acquisition mismatch",
        )
    require(
        doc["task_counts"]
        == {
            state: sum(t["state"] == state for t in doc["tasks"]) + doc["detail_task_counts"][state]
            for state in STATES
        },
        "task totals",
    )
    require(
        not any(doc["detail_task_counts"].values()) or doc["detail_ref"] is not None,
        "paged tasks need a detail reference",
    )
    if not running:
        counts = doc["task_counts"]
        incomplete = sum(counts[s] for s in ("partial", "failed", "blocked"))
        verified = sum(counts[s] for s in ("partial", "success", "no_change"))
        outcome = (
            "failed"
            if doc["finalization_failed"] or (incomplete and not verified)
            else "partial"
            if incomplete
            else "success"
            if counts["success"]
            else "no_change"
            if counts["no_change"]
            else "not_due"
        )
        require(doc["outcome"] == outcome, "run outcome does not match task results")
    require(
        len(doc["errors"]) + sum(len(task["errors"]) for task in doc["tasks"]) <= 10,
        "run error sample limit",
    )
    require(
        len(json.dumps(doc, ensure_ascii=False, separators=(",", ":")).encode()) <= 128 * 1024,
        "normal report size limit; use referenced detail pages",
    )
