"""Bounded lifecycle-event packages from the structured stocks.events API.

The API is a third-party compilation of official exchange files. Raw monthly
shards and issuer records are retained so every normalized transition can be
rebuilt locally. The package does not infer a terminal outcome or source
events from issuer inactivity.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from pathlib import Path
from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import NORMALIZED_MEMBER, build_package_e_candidate
from market_data.packages import encode
from market_data.transport import Downloader, OpenResponse, https_response

EQUITY_LIFECYCLE_TASK = TaskKey("equity_lifecycle_events", "stocks_events", "github")
EQUITY_LIFECYCLE_SOURCE_REF = "stocks_events_lifecycle_api_json"
EQUITY_LIFECYCLE_MAPPING_VERSION = "stocks_events_api_v1_lifecycle_projection_v1"
EQUITY_LIFECYCLE_MAX_DAYS = 30
EQUITY_LIFECYCLE_MAX_ISSUERS = 256
EQUITY_LIFECYCLE_MONTH_BYTES = 5 * 1024 * 1024
EQUITY_LIFECYCLE_COMPANY_BYTES = 2 * 1024 * 1024
EQUITY_LIFECYCLE_HOST = "stocks.events"
EQUITY_LIFECYCLE_BASE = "https://stocks.events/api/v1"
EQUITY_LIFECYCLE_METADATA_MEMBER = "raw/stocks_events/source_metadata.json"
_SLUG = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}\Z")
_SOURCE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
_SOURCE_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}\Z")
_LIFECYCLE_TYPES = frozenset(
    {
        "identity",
        "listing",
        "merger",
        "demerger",
        "capital_reduction",
        "consolidation",
        "split",
        "bonus",
        "rights",
    }
)
_IDENTITY_SUBTYPES = frozenset({"symbol_change", "name_change", "isin_change"})
_PUBLICATION_FIELDS = {
    "delivery_host",
    "classification",
    "rights_ref",
    "published_at",
    "snapshot_id",
    "base_id",
    "parent_id",
    "sequence",
}


def default_equity_lifecycle_window(today: date) -> DateRange:
    if type(today) is not date:
        raise ValueError("EQUITY_LIFECYCLE_WINDOW")
    return DateRange(today - timedelta(days=EQUITY_LIFECYCLE_MAX_DAYS - 1), today)


def _validate_window(requested: DateRange) -> None:
    if (
        type(requested.start) is not date
        or type(requested.end) is not date
        or (requested.end - requested.start).days >= EQUITY_LIFECYCLE_MAX_DAYS
    ):
        raise CollectorError("EQUITY_LIFECYCLE_RECOVERY_WINDOW")


def _json(raw: bytes, limit: int, code: str) -> contract.Document:
    if type(raw) is not bytes or not 0 < len(raw) <= limit:
        raise CollectorError(f"{code}_SIZE")
    try:
        return contract.strict_json(raw)
    except (ValueError, RecursionError, OverflowError):
        raise CollectorError(f"{code}_JSON") from None


def _month(day: date) -> str:
    return f"{day.year:04d}-{day.month:02d}"


def _months(requested: DateRange) -> tuple[str, ...]:
    result = []
    year, month = requested.start.year, requested.start.month
    while (year, month) <= (requested.end.year, requested.end.month):
        result.append(f"{year:04d}-{month:02d}")
        if month == 12:
            year, month = year + 1, 1
        else:
            month += 1
    if len(result) > 2:
        raise CollectorError("EQUITY_LIFECYCLE_MONTH_SHARD_LIMIT")
    return tuple(result)


def _type(event: Mapping[str, object]) -> tuple[str, str]:
    kind = event.get("type", event.get("event_type", event.get("t")))
    subtype = event.get("subtype", event.get("st", ""))
    if subtype is None:
        subtype = ""
    if not isinstance(kind, str) or not isinstance(subtype, str):
        raise CollectorError("EQUITY_LIFECYCLE_EVENT_TYPE")
    return kind.casefold(), subtype.casefold()


def _event_id(event: Mapping[str, object]) -> str | None:
    value = event.get("event_id", event.get("id"))
    if type(value) is int and value >= 0:
        value = str(value)
    if not isinstance(value, str) or not _SOURCE_ID.fullmatch(value):
        return None
    return value


def _month_envelope(raw: bytes, month: str) -> tuple[contract.Document, list[contract.Document]]:
    document = _json(raw, EQUITY_LIFECYCLE_MONTH_BYTES, "EQUITY_LIFECYCLE_MONTH")
    if (
        not isinstance(document, dict)
        or document.get("key") != month
        or document.get("field") != "ex"
        or type(document.get("count")) is not int
        or not isinstance(document.get("events"), list)
        or document["count"] != len(document["events"])
        or len(document["events"]) > 20_000
    ):
        raise CollectorError("EQUITY_LIFECYCLE_MONTH_ENVELOPE")
    events = document["events"]
    for event in events:
        if not isinstance(event, dict):
            raise CollectorError("EQUITY_LIFECYCLE_MONTH_RECORD")
        kind, _ = _type(event)
        if kind not in _LIFECYCLE_TYPES:
            continue
        slug = event.get("slug")
        event_id = _event_id(event)
        if (
            not isinstance(slug, str)
            or not _SLUG.fullmatch(slug)
            or event_id is None
        ):
            raise CollectorError("EQUITY_LIFECYCLE_MONTH_IDENTITY")
    return document, events


def _company_document(raw: bytes, slug: str) -> tuple[contract.Document, list[contract.Document]]:
    document = _json(raw, EQUITY_LIFECYCLE_COMPANY_BYTES, "EQUITY_LIFECYCLE_COMPANY")
    if (
        not isinstance(document, dict)
        or not isinstance(document.get("issuer"), dict)
        or not isinstance(document.get("events"), list)
        or len(document["events"]) > 20_000
    ):
        raise CollectorError("EQUITY_LIFECYCLE_COMPANY_ENVELOPE")
    issuer = document["issuer"]
    if issuer.get("slug", slug) != slug:
        raise CollectorError("EQUITY_LIFECYCLE_COMPANY_SLUG")
    issuer_id = issuer.get("issuer_id", issuer.get("id", slug))
    if type(issuer_id) is int and issuer_id >= 0:
        issuer_id = str(issuer_id)
    if not isinstance(issuer_id, str) or not _SOURCE_ID.fullmatch(issuer_id):
        issuer_id = slug
    events = document["events"]
    if any(not isinstance(event, dict) for event in events):
        raise CollectorError("EQUITY_LIFECYCLE_COMPANY_RECORD")
    return document, events


def _date_field(event: Mapping[str, object], *fields: str) -> date | None:
    for field in fields:
        value = event.get(field)
        if value is None:
            continue
        if not isinstance(value, str) or not _SOURCE_DATE.fullmatch(value):
            raise CollectorError("EQUITY_LIFECYCLE_EVENT_DATE")
        try:
            return date.fromisoformat(value)
        except ValueError:
            raise CollectorError("EQUITY_LIFECYCLE_EVENT_DATE") from None
    return None


def _valid_isin(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        contract.isin(value)
    except (ValueError, TypeError):
        return None
    return value


def _confidence(event: Mapping[str, object]) -> tuple[str, str]:
    value = event.get("confidence")
    if value is None:
        return "unknown", "unknown"
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        raise CollectorError("EQUITY_LIFECYCLE_CONFIDENCE")
    try:
        score = Decimal(str(value))
    except InvalidOperation:
        raise CollectorError("EQUITY_LIFECYCLE_CONFIDENCE") from None
    if not score.is_finite() or not Decimal(0) <= score <= Decimal(1):
        raise CollectorError("EQUITY_LIFECYCLE_CONFIDENCE")
    label = "high" if score >= Decimal("0.9") else "medium" if score >= Decimal("0.7") else "low"
    flags = event.get("flags")
    sources = event.get("sources")
    inferred = isinstance(flags, list) and any(
        isinstance(flag, str)
        and any(token in flag.casefold() for token in ("infer", "assum", "counterpart"))
        for flag in flags
    )
    if isinstance(sources, list) and sources and not inferred and score >= Decimal("0.9"):
        basis = "confirmed"
    elif score > 0:
        basis = "inferred"
    else:
        basis = "unknown"
    return label, basis


def _status(kind: str, subtype: str) -> str:
    if kind == "merger":
        return "merged"
    if kind == "listing":
        return {
            "listed": "active",
            "listing": "active",
            "resumed": "active",
            "resumption": "active",
            "delisted": "delisted",
            "delisting": "delisted",
            "suspended": "suspended",
            "suspension": "suspended",
            "cancelled": "closed",
            "cancellation": "closed",
        }.get(subtype, "unknown")
    if kind in {"identity", "demerger", "capital_reduction", "consolidation", "split", "bonus", "rights"}:
        if kind == "identity" and subtype not in _IDENTITY_SUBTYPES:
            return "unknown"
        return "active"
    return "unknown"


def _identity(namespace: str, key: str) -> dict[str, str]:
    return {"kind": "security", "namespace": namespace, "key": key}


def _relations(event: Mapping[str, object], status: str) -> list[dict[str, object]]:
    if status != "merged":
        return []
    predecessor = _valid_isin(event.get("isin_at_event"))
    successor = _valid_isin(event.get("isin_after"))
    if predecessor is None or successor is None or predecessor == successor:
        return []
    return [
        {
            "predecessor": _identity("isin", predecessor),
            "successor": _identity("isin", successor),
            "terms": {
                "outcome": "terminal_outcome_unknown",
                "cash_amount": None,
                "currency": None,
                "conversion": None,
            },
        }
    ]


def _project_event(
    event: Mapping[str, object],
    *,
    issuer_id: str,
    slug: str,
    evidence: str,
    fetched_at: datetime,
    requested: DateRange,
    indexed_effective_date: date | None = None,
) -> contract.Document | None:
    kind, subtype = _type(event)
    if kind not in _LIFECYCLE_TYPES:
        return None
    event_id = _event_id(event)
    if event_id is None:
        raise CollectorError("EQUITY_LIFECYCLE_EVENT_ID")
    effective = _date_field(
        event, "effective_from", "effective_on", "effective_date", "date", "ex"
    ) or indexed_effective_date
    if effective is None or not requested.start <= effective <= requested.end:
        return None
    if kind == "identity" and subtype not in _IDENTITY_SUBTYPES:
        return None
    isin = _valid_isin(event.get("isin_at_event")) or _valid_isin(event.get("instrument_id"))
    subject = _identity("isin", isin) if isin is not None else _identity("stocks_events", issuer_id)
    confidence, basis = _confidence(event)
    status = _status(kind, subtype)
    detail = event.get("detail", "")
    if not isinstance(detail, str) or len(detail) > 800 or not detail.isprintable():
        raise CollectorError("EQUITY_LIFECYCLE_EVENT_DETAIL")
    reason = f"{kind}/{subtype}" + (f": {detail}" if detail else "")
    recorded_at = fetched_at.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    relations = _relations(event, status)
    source_key = event.get("issuer_id", issuer_id)
    if not isinstance(source_key, str) or not _SOURCE_ID.fullmatch(source_key):
        source_key = issuer_id
    return {
        "schema_version": 1,
        **EQUITY_LIFECYCLE_TASK.fields(),
        "subject": subject,
        "provider_key": source_key,
        "observation_key": event_id,
        "observed": {"start": effective.isoformat(), "end": effective.isoformat()},
        "frequency": "event",
        "unit": "mixed_disclosure",
        "basis": "lifecycle",
        "session_timezone": None,
        "published_at": None,
        "fetched_at": recorded_at,
        "observed_at": None,
        "evidence": evidence,
        "revision": 0,
        "revision_status": "unknown",
        "data_class": "observed" if basis == "confirmed" else "derived",
        "quality": "warning",
        "values": {
            "event": {
                "status": status,
                "basis": basis,
                "effective_from": effective.isoformat(),
                "effective_to": None,
                "known_at": None,
                "recorded_at": recorded_at,
                "confidence": confidence,
                "reason": reason,
                "evidence": evidence,
                "relationships": relations,
                "terminal": {
                    "outcome": "terminal_outcome_unknown",
                    "cash_amount": None,
                    "currency": None,
                    "conversion": None,
                },
            }
        },
    }


def _select_events(
    month_payloads: Mapping[str, bytes],
    company_payloads: Mapping[str, bytes],
    *,
    requested: DateRange,
    fetched_at: datetime,
) -> tuple[list[contract.Document], dict[str, object]]:
    requested_ids: dict[str, set[str]] = {}
    indexed_dates: dict[tuple[str, str], date] = {}
    month_metadata = []
    for month in _months(requested):
        raw = month_payloads.get(month)
        if raw is None:
            raise CollectorError("EQUITY_LIFECYCLE_MONTH_MISSING")
        document, events = _month_envelope(raw, month)
        ids = set()
        for item in events:
            kind, _ = _type(item)
            if kind not in _LIFECYCLE_TYPES:
                continue
            day = _date_field(item, "ex")
            if day is not None and requested.start <= day <= requested.end:
                event_id = _event_id(item)
                if event_id is None:
                    raise CollectorError("EQUITY_LIFECYCLE_MONTH_IDENTITY")
                ids.add(event_id)
                requested_ids.setdefault(item["slug"], set()).add(event_id)
                indexed_dates[(item["slug"], event_id)] = day
        month_metadata.append(
            {"key": month, "as_of": document.get("asOf"), "event_count": document["count"]}
        )
    if len(requested_ids) > EQUITY_LIFECYCLE_MAX_ISSUERS:
        raise CollectorError("EQUITY_LIFECYCLE_ISSUER_LIMIT")
    if set(company_payloads) != set(requested_ids):
        raise CollectorError("EQUITY_LIFECYCLE_COMPANY_SET")

    rows = []
    source_event_ids: set[tuple[str, str]] = set()
    for slug in sorted(requested_ids):
        raw = company_payloads[slug]
        document, events = _company_document(raw, slug)
        issuer_id = document["issuer"]["issuer_id"]
        evidence = sha256(raw).hexdigest()
        found = set()
        for event in events:
            kind, _ = _type(event)
            event_id = _event_id(event)
            if kind not in _LIFECYCLE_TYPES or event_id not in requested_ids[slug]:
                continue
            if (slug, event_id) in source_event_ids:
                raise CollectorError("EQUITY_LIFECYCLE_DUPLICATE_EVENT")
            source_event_ids.add((slug, event_id))
            found.add(event_id)
            row = _project_event(
                event,
                issuer_id=issuer_id,
                slug=slug,
                evidence=evidence,
                fetched_at=fetched_at,
                requested=requested,
                indexed_effective_date=indexed_dates[(slug, event_id)],
            )
            if row is not None:
                rows.append(row)
        if found != requested_ids[slug]:
            raise CollectorError("EQUITY_LIFECYCLE_EVENT_NOT_RESOLVED")
    if not rows:
        raise CollectorError("EQUITY_LIFECYCLE_NO_EVENTS_IN_WINDOW")
    metadata: dict[str, object] = {
        "schema": "stocks_events_lifecycle_projection_v1",
        "api": f"{EQUITY_LIFECYCLE_BASE}/",
        "api_as_of": max(
            (item["as_of"] for item in month_metadata if isinstance(item["as_of"], str)),
            default=None,
        ),
        "requested": requested.fields(),
        "month_shards": month_metadata,
        "issuer_documents": len(company_payloads),
        "normalized_events": len(rows),
        "provider_methodology": "https://stocks.events/methodology",
        "rights_caveat": (
            "Provider says its records are built from official exchange files; no explicit "
            "exchange redistribution grant was verified. Attribution is retained."
        ),
        "limitations": [
            "Monthly shards are indexed by ex-date; dates outside provider coverage are not inferred.",
            "Only identity, listing, merger, demerger, capital-reduction and related "
            "security-lifecycle event types are normalized.",
            "Third-party confidence is preserved as a label; weak or flagged records remain inferred.",
            "Terminal consideration and conversion terms remain unknown unless separately reviewed.",
            "Bonus, rights, split and consolidation details remain in raw evidence; the lifecycle "
            "contract does not promote them to price adjustments.",
        ],
    }
    return rows, metadata


def _member_name(slug: str) -> str:
    if not _SLUG.fullmatch(slug):
        raise CollectorError("EQUITY_LIFECYCLE_SLUG")
    return f"raw/stocks_events/company_{slug}.json"


def _build(
    month_payloads: Mapping[str, bytes],
    company_payloads: Mapping[str, bytes],
    *,
    requested: DateRange,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    rows, metadata = _select_events(
        month_payloads, company_payloads, requested=requested, fetched_at=fetched_at
    )
    members = {
        f"raw/stocks_events/month_{month}.json": (month_payloads[month], "application/json")
        for month in _months(requested)
    }
    members.update(
        {
            _member_name(slug): (company_payloads[slug], "application/json")
            for slug in sorted(company_payloads)
        }
    )
    members[EQUITY_LIFECYCLE_METADATA_MEMBER] = (encode(metadata), "application/json")
    return build_package_e_candidate(
        task=EQUITY_LIFECYCLE_TASK,
        rows=rows,
        raw_members=members,
        requested=requested,
        partition_id=f"stocks_events_lifecycle_{requested.start:%Y%m%d}_{requested.end:%Y%m%d}",
        scope="stocks_events_exchange_derived_lifecycle",
        source_ref=EQUITY_LIFECYCLE_SOURCE_REF,
        mapping_version=EQUITY_LIFECYCLE_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def build_equity_lifecycle_candidate(
    month_payloads: Mapping[str, bytes],
    company_payloads: Mapping[str, bytes],
    *,
    requested: DateRange,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    """Public test seam for deterministic API-reply fixture projection."""
    _validate_window(requested)
    if not re.fullmatch(r"[0-9a-f]{40}", collector_commit):
        raise CollectorError("EQUITY_LIFECYCLE_COLLECTOR_COMMIT")
    if (
        fetched_at.tzinfo is None
        or fetched_at.utcoffset() is None
        or created_at.tzinfo is None
        or created_at.utcoffset() is None
        or created_at < fetched_at
    ):
        raise CollectorError("EQUITY_LIFECYCLE_TIMESTAMP")
    if set(month_payloads) != set(_months(requested)):
        raise CollectorError("EQUITY_LIFECYCLE_MONTH_SET")
    return _build(
        month_payloads,
        company_payloads,
        requested=requested,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def collect_equity_lifecycle_candidate(
    store: BlobStore,
    *,
    requested: DateRange,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse = https_response,
) -> CandidatePackage:
    """Fetch the exact month shards and only issuers that contain lifecycle events."""
    _validate_window(requested)
    downloader = Downloader(store, frozenset({EQUITY_LIFECYCLE_HOST}), open_response=open_response)
    month_payloads: dict[str, bytes] = {}
    company_payloads: dict[str, bytes] = {}
    receipts = []
    for month in _months(requested):
        def validate_month(path: Path) -> None:
            _month_envelope(path.read_bytes(), month)

        receipt = downloader.fetch(
            f"{EQUITY_LIFECYCLE_BASE}/month/{month}",
            "application/json",
            limit=EQUITY_LIFECYCLE_MONTH_BYTES,
            validate=validate_month,
            timeout=10,
            total_timeout=30,
        )
        month_payloads[month] = store.verify(receipt.blob).read_bytes()
        receipts.append(receipt)
    slugs = set()
    for month in _months(requested):
        _, events = _month_envelope(month_payloads[month], month)
        for event in events:
            kind, _ = _type(event)
            if kind in _LIFECYCLE_TYPES and _date_field(event, "ex") is not None:
                effective = _date_field(event, "ex")
                if effective is not None and requested.start <= effective <= requested.end:
                    slugs.add(event["slug"])
    if len(slugs) > EQUITY_LIFECYCLE_MAX_ISSUERS:
        raise CollectorError("EQUITY_LIFECYCLE_ISSUER_LIMIT")
    if not slugs:
        raise CollectorError("EQUITY_LIFECYCLE_NO_EVENTS_IN_WINDOW")
    for slug in sorted(slugs):
        def validate_company(path: Path) -> None:
            _company_document(path.read_bytes(), slug)

        receipt = downloader.fetch(
            f"{EQUITY_LIFECYCLE_BASE}/company/{slug}",
            "application/json",
            limit=EQUITY_LIFECYCLE_COMPANY_BYTES,
            validate=validate_company,
            timeout=10,
            total_timeout=30,
        )
        company_payloads[slug] = store.verify(receipt.blob).read_bytes()
        receipts.append(receipt)
    fetched_at = max(receipt.fetched_at for receipt in receipts)
    return build_equity_lifecycle_candidate(
        month_payloads,
        company_payloads,
        requested=requested,
        fetched_at=fetched_at,
        created_at=datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
    )


def verify_equity_lifecycle_candidate(
    manifest: contract.Document, members: Mapping[str, bytes], registry: contract.Document
) -> None:
    """Rebuild normalized lifecycle values from exact month and issuer JSON."""
    if manifest["fetched_at"] is None:
        raise CollectorError("EQUITY_LIFECYCLE_FETCH_TIME")
    partition = manifest["partitions"][0]
    requested = DateRange(
        date.fromisoformat(partition["expected_range"]["start"]),
        date.fromisoformat(partition["expected_range"]["end"]),
    )
    months = _months(requested)
    month_paths = {f"raw/stocks_events/month_{month}.json" for month in months}
    company_paths = {
        path
        for path in members
        if path.startswith("raw/stocks_events/company_") and path.endswith(".json")
    }
    expected = month_paths | company_paths | {EQUITY_LIFECYCLE_METADATA_MEMBER, NORMALIZED_MEMBER}
    if set(members) != expected or not company_paths:
        raise CollectorError("EQUITY_LIFECYCLE_MEMBER_SET")
    month_payloads = {
        month: members[f"raw/stocks_events/month_{month}.json"] for month in months
    }
    company_payloads = {}
    for path in company_paths:
        slug = path.removeprefix("raw/stocks_events/company_").removesuffix(".json")
        if not _SLUG.fullmatch(slug):
            raise CollectorError("EQUITY_LIFECYCLE_MEMBER_PATH")
        company_payloads[slug] = members[path]
    rebuilt = build_equity_lifecycle_candidate(
        month_payloads,
        company_payloads,
        requested=requested,
        fetched_at=datetime.fromisoformat(manifest["fetched_at"].replace("Z", "+00:00")),
        created_at=datetime.fromisoformat(manifest["created_at"].replace("Z", "+00:00")),
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise CollectorError("EQUITY_LIFECYCLE_EVIDENCE_MISMATCH")
