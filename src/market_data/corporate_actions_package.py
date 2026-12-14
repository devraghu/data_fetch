"""NSE ex-date and BSE forthcoming corporate-action source packages.

The NSE route has no source event or revision identifiers. BSE's observed
route is a forthcoming-actions feed whose query dates are request metadata,
not evidence of historical coverage. Both lanes retain their exact JSON
response; neither infers payment, confirmation, cancellation, or revision
semantics from dates alone.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from pathlib import Path
from typing import Any

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import NORMALIZED_MEMBER, build_package_e_candidate, rows_from_jsonl
from market_data.packages import encode
from market_data.transport import (
    BSE_ACTIONS_HOST,
    BSE_ACTIONS_URL,
    NSE_ACTIONS_IN_HOST,
    NSE_ACTIONS_IN_URL,
    Downloader,
    FetchError,
    OpenResponse,
    https_response,
)

NSE_CORPORATE_ACTIONS_TASK = TaskKey("corporate_actions", "nse", "github")
BSE_CORPORATE_ACTIONS_TASK = TaskKey("corporate_actions", "bse", "local_direct")
NSE_CORPORATE_ACTIONS_SOURCE_REF = "nse_corporate_actions_api_json"
BSE_CORPORATE_ACTIONS_SOURCE_REF = "bse_corporate_actions_forthcoming_json"
NSE_CORPORATE_ACTIONS_MAPPING_VERSION = "nse_corporate_actions_api_v1"
BSE_CORPORATE_ACTIONS_MAPPING_VERSION = "bse_corporate_actions_forthcoming_v1"
NSE_CORPORATE_ACTIONS_RAW_MEMBER = "raw/nse/corporate_actions.json"
BSE_CORPORATE_ACTIONS_RAW_MEMBER = "raw/bse/corporate_actions.json"
BSE_CORPORATE_ACTIONS_REQUEST_MEMBER = "raw/bse/corporate_actions_request.json"

_MAX_DAYS = 30
_JSON_BYTES_LIMIT = 2 * 1024**2
_ROW_LIMIT = 100_000
_NO_VALUE = frozenset({"", "-", "na", "n/a", "null"})
_DATE_FORMATS = (
    "%Y-%m-%d",
    "%Y%m%d",
    "%d-%b-%Y",
    "%d-%b-%y",
    "%d %b %Y",
    "%d-%m-%Y",
    "%d/%m/%Y",
)
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
_ISIN = re.compile(r"[A-Z]{2}[A-Z0-9]{10}")
_MONEY = re.compile(
    r"(?<![A-Za-z])(?:INR|Rs\.?|Re\.?|₹)\s*" r"([0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)(?:\.([0-9]+))?",
    re.IGNORECASE,
)
_RATIO = re.compile(r"(?<![0-9.])([0-9]+(?:\.[0-9]+)?)\s*:\s*([0-9]+(?:\.[0-9]+)?)(?![0-9.])")
_EVENT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("bonus_issue", re.compile(r"\bbonus\b", re.IGNORECASE)),
    ("share_split", re.compile(r"\b(?:split|sub[- ]?division|subdivision)\b", re.IGNORECASE)),
    ("rights_issue", re.compile(r"\bright(?:s)?\b", re.IGNORECASE)),
    ("buyback", re.compile(r"\bbuy[ -]?back\b", re.IGNORECASE)),
    ("dividend", re.compile(r"\bdividend\b", re.IGNORECASE)),
    ("distribution", re.compile(r"\bdistribution\b", re.IGNORECASE)),
    ("interest", re.compile(r"\binterest\b", re.IGNORECASE)),
    ("redemption", re.compile(r"\bredemption\b", re.IGNORECASE)),
    ("merger", re.compile(r"\b(?:merger|amalgamation)\b", re.IGNORECASE)),
    ("demerger", re.compile(r"\bdemerger\b", re.IGNORECASE)),
    ("book_closure", re.compile(r"\bbook closure\b", re.IGNORECASE)),
)


def _validate_window(requested: DateRange) -> None:
    if type(requested) is not DateRange or (requested.end - requested.start).days >= _MAX_DAYS:
        raise CollectorError("CORPORATE_ACTIONS_RECOVERY_WINDOW")


def _stamp(value: datetime, code: str) -> str:
    if value.utcoffset() is None:
        raise CollectorError(code)
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _query_window(requested: DateRange) -> str:
    return encode(
        {
            "schema_version": 1,
            "query_window": requested.fields(),
            "coverage_semantics": "forthcoming_metadata_only",
        }
    ).decode()


def _row_dict(value: object, exchange: str, index: int) -> dict[str, Any]:
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise CollectorError(f"{exchange}_CORPORATE_ACTIONS_ROW_INVALID")
    if index >= _ROW_LIMIT:
        raise CollectorError(f"{exchange}_CORPORATE_ACTIONS_ROW_LIMIT")
    return value


def _json_rows(raw: bytes, exchange: str) -> list[dict[str, Any]]:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= _JSON_BYTES_LIMIT or b"\0" in raw:
        raise CollectorError(f"{exchange}_CORPORATE_ACTIONS_RESPONSE_SIZE")
    try:
        value = contract.strict_json(raw, parse_float=Decimal)
    except (ValueError, RecursionError, OverflowError):
        raise CollectorError(f"{exchange}_CORPORATE_ACTIONS_JSON_INVALID") from None
    if not isinstance(value, list):
        raise CollectorError(f"{exchange}_CORPORATE_ACTIONS_SCHEMA")
    if not value:
        raise CollectorError(f"{exchange}_CORPORATE_ACTIONS_EMPTY_RESPONSE")
    return [_row_dict(row, exchange, index) for index, row in enumerate(value)]


def _canonical_key(key: str) -> str:
    return re.sub(r"[^a-z0-9]", "", key.casefold())


def _field(row: Mapping[str, Any], *names: str) -> Any:
    wanted = {_canonical_key(name) for name in names}
    found = [value for key, value in row.items() if _canonical_key(key) in wanted]
    present = [value for value in found if value is not None and value != ""]
    if len(present) > 1 and any(value != present[0] for value in present[1:]):
        raise CollectorError("CORPORATE_ACTIONS_FIELD_CONFLICT")
    return present[0] if present else None


def _optional_text(value: Any, code: str, *, limit: int = 1000) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise CollectorError(code)
    text = value.strip()
    if text.casefold() in _NO_VALUE:
        return None
    if len(text) > limit or not text.isprintable():
        raise CollectorError(code)
    return text


def _required_text(value: Any, code: str, *, limit: int = 1000) -> str:
    text = _optional_text(value, code, limit=limit)
    if text is None:
        raise CollectorError(code)
    return text


def _source_date(value: Any, code: str) -> date | None:
    if value is None:
        return None
    if isinstance(value, int) and not isinstance(value, bool):
        value = str(value)
    if not isinstance(value, str):
        raise CollectorError(code)
    text = value.strip()
    if text.casefold() in _NO_VALUE:
        return None
    for form in _DATE_FORMATS:
        try:
            return datetime.strptime(text.title() if "%b" in form else text, form).date()
        except ValueError:
            continue
    raise CollectorError(code)


def _optional_date(row: Mapping[str, Any], code: str, *aliases: str) -> date | None:
    wanted = {_canonical_key(name) for name in aliases}
    values = [
        value
        for key, value in row.items()
        if _canonical_key(key) in wanted and value is not None and value != ""
    ]
    candidates = [_source_date(value, code) for value in values]
    dates = {candidate for candidate in candidates if candidate is not None}
    if len(dates) > 1:
        raise CollectorError(f"{code}_CONFLICT")
    return next(iter(dates), None)


def _event_type(purpose: str) -> str:
    matched = [name for name, pattern in _EVENT_PATTERNS if pattern.search(purpose)]
    return matched[0] if len(matched) == 1 else "unclassified"


def _decimal_text(value: Decimal) -> str:
    return format(value, "f")


def _action_amount(purpose: str) -> tuple[str | None, str | None]:
    matches = list(_MONEY.finditer(purpose))
    if len(matches) != 1:
        return None, None
    whole, fractional = matches[0].groups()
    try:
        amount = Decimal(whole.replace(",", "") + (f".{fractional}" if fractional else ""))
    except InvalidOperation:
        return None, None
    if not amount.is_finite() or amount <= 0:
        return None, None
    return _decimal_text(amount), "INR"


def _action_ratio(purpose: str, event_type: str) -> dict[str, str] | None:
    if event_type not in {"bonus_issue", "share_split"}:
        return None
    matches = list(_RATIO.finditer(purpose))
    if len(matches) != 1:
        return None
    try:
        new, old = (Decimal(part) for part in matches[0].groups())
    except InvalidOperation:
        return None
    if not new.is_finite() or not old.is_finite() or new <= 0 or old <= 0:
        return None
    return {"new": _decimal_text(new), "old": _decimal_text(old)}


def _purpose_fields(purpose: str) -> tuple[str, str | None, str | None, dict[str, str] | None]:
    event_type = _event_type(purpose)
    amount, currency = _action_amount(purpose)
    return event_type, amount, currency, _action_ratio(purpose, event_type)


def _security_key(exchange: str, symbol: str, series: str, isin: str | None) -> dict[str, str]:
    if exchange == "NSE" and isin is not None:
        return {"kind": "security", "namespace": "isin", "key": isin}
    if exchange == "BSE":
        return {"kind": "listing", "namespace": "bse", "key": symbol}
    digest = sha256(encode([symbol.upper(), series.upper()])).hexdigest()[:32]
    return {"kind": "listing", "namespace": "nse", "key": f"listing_{digest}"}


def _identity_digest(
    exchange: str,
    symbol: str,
    series: str,
    isin: str | None,
    ex_date: date,
    purpose: str,
    event_type: str,
) -> str:
    if exchange == "NSE":
        identity = [
            exchange,
            symbol.strip().upper(),
            series.strip().upper(),
            isin or "",
            ex_date.isoformat(),
            " ".join(purpose.split()).casefold(),
            event_type,
        ]
    else:
        identity = [
            exchange,
            symbol,
            ex_date.isoformat(),
            " ".join(purpose.split()).casefold(),
            event_type,
        ]
    return sha256(encode(identity)).hexdigest()


def _nse_action(row: Mapping[str, Any], requested: DateRange) -> dict[str, Any]:
    symbol = _required_text(_field(row, "symbol"), "NSE_CORPORATE_ACTIONS_SYMBOL", limit=128)
    series = _optional_text(_field(row, "series"), "NSE_CORPORATE_ACTIONS_SERIES", limit=32) or ""
    raw_isin = _optional_text(_field(row, "isin"), "NSE_CORPORATE_ACTIONS_ISIN", limit=12)
    isin = None if raw_isin is None else raw_isin.upper()
    if isin is not None and _ISIN.fullmatch(isin) is None:
        raise CollectorError("NSE_CORPORATE_ACTIONS_ISIN")
    purpose = _required_text(_field(row, "subject", "purpose"), "NSE_CORPORATE_ACTIONS_PURPOSE")
    ex_date = _optional_date(row, "NSE_CORPORATE_ACTIONS_EX_DATE", "exDate", "ex_date")
    if ex_date is None:
        raise CollectorError("NSE_CORPORATE_ACTIONS_EX_DATE")
    if not requested.start <= ex_date <= requested.end:
        raise CollectorError("NSE_CORPORATE_ACTIONS_OUTSIDE_REQUEST")
    record_date = _optional_date(
        row, "NSE_CORPORATE_ACTIONS_RECORD_DATE", "recDate", "recordDate", "record_date"
    )
    payment_date = _optional_date(
        row, "NSE_CORPORATE_ACTIONS_PAYMENT_DATE", "paymentDate", "payment_date"
    )
    announced_on = _optional_date(
        row, "NSE_CORPORATE_ACTIONS_ANNOUNCED_ON", "announcedOn", "announcementDate"
    )
    event_type, amount, currency, ratio = _purpose_fields(purpose)
    digest = _identity_digest("NSE", symbol, series, isin, ex_date, purpose, event_type)
    return {
        "exchange": "NSE",
        "symbol": symbol,
        "series": series,
        "isin": isin,
        "ex_date": ex_date,
        "record_date": record_date,
        "payment_date": payment_date,
        "announced_on": announced_on,
        "purpose": purpose,
        "event_type": event_type,
        "amount": amount,
        "currency": currency,
        "ratio": ratio,
        "subject": _security_key("NSE", symbol, series, isin),
        "identity_digest": digest,
    }


def _bse_code(value: Any) -> str:
    if type(value) is int:
        text = str(value)
    elif isinstance(value, str):
        text = value.strip()
    else:
        raise CollectorError("BSE_CORPORATE_ACTIONS_SCRIP_CODE")
    if re.fullmatch(r"[0-9]{1,8}", text) is None or int(text) <= 0:
        raise CollectorError("BSE_CORPORATE_ACTIONS_SCRIP_CODE")
    return text


def _bse_action(row: Mapping[str, Any]) -> dict[str, Any]:
    code = _bse_code(_field(row, "scrip_code", "scripcode", "SCRIP_CD", "SecurityCode"))
    purpose = _required_text(_field(row, "Purpose", "purpose"), "BSE_CORPORATE_ACTIONS_PURPOSE")
    ex_date = _optional_date(
        row, "BSE_CORPORATE_ACTIONS_EX_DATE", "Ex_date", "exdate", "ex_date", "ExDate"
    )
    if ex_date is None:
        raise CollectorError("BSE_CORPORATE_ACTIONS_EX_DATE")
    record_date = _optional_date(
        row, "BSE_CORPORATE_ACTIONS_RECORD_DATE", "RD_Date", "record_date", "recorddate"
    )
    payment_date = _optional_date(
        row, "BSE_CORPORATE_ACTIONS_PAYMENT_DATE", "payment_date", "paymentdate"
    )
    announced_on = _optional_date(
        row, "BSE_CORPORATE_ACTIONS_ANNOUNCED_ON", "announcement_date", "announced_on"
    )
    event_type, amount, currency, ratio = _purpose_fields(purpose)
    digest = _identity_digest("BSE", code, "", None, ex_date, purpose, event_type)
    return {
        "exchange": "BSE",
        "symbol": code,
        "series": "",
        "isin": None,
        "ex_date": ex_date,
        "record_date": record_date,
        "payment_date": payment_date,
        "announced_on": announced_on,
        "purpose": purpose,
        "event_type": event_type,
        "amount": amount,
        "currency": currency,
        "ratio": ratio,
        "subject": _security_key("BSE", code, "", None),
        "identity_digest": digest,
    }


def _parse_actions(raw: bytes, exchange: str, requested: DateRange) -> list[dict[str, Any]]:
    rows = _json_rows(raw, exchange)
    parsed = [
        _nse_action(row, requested) if exchange == "NSE" else _bse_action(row) for row in rows
    ]
    identities = [row["identity_digest"] for row in parsed]
    if len(identities) != len(set(identities)):
        raise CollectorError(f"{exchange}_CORPORATE_ACTIONS_DUPLICATE_IDENTITY")
    return parsed


def _observation(
    action: Mapping[str, Any],
    *,
    provider: str,
    acquisition_route: str,
    evidence: str,
    fetched_at: datetime,
    registry: contract.Document,
) -> contract.Document:
    event_date = action["ex_date"]
    digest = action["identity_digest"]
    row: contract.Document = {
        "schema_version": 1,
        "dataset_id": "corporate_actions",
        "provider_id": provider,
        "acquisition_route": acquisition_route,
        "subject": action["subject"],
        "provider_key": f"action_{digest[:40]}",
        "observation_key": f"action_{digest[:40]}",
        "observed": {"start": event_date.isoformat(), "end": event_date.isoformat()},
        "frequency": "event",
        "unit": "corporate_action",
        "basis": "mixed_disclosure",
        "session_timezone": None,
        "published_at": None,
        "fetched_at": _stamp(fetched_at, "CORPORATE_ACTIONS_FETCH_TIME"),
        "observed_at": None,
        "evidence": evidence,
        "revision": 0,
        "revision_status": "unknown",
        "data_class": "observed",
        "quality": "warning",
        "values": {
            "event_type": action["event_type"],
            "purpose": action["purpose"],
            "amount": action["amount"],
            "currency": action["currency"],
            "ratio": action["ratio"],
            "announced_on": (
                None if action["announced_on"] is None else action["announced_on"].isoformat()
            ),
            "ex_date": event_date.isoformat(),
            "record_date": (
                None if action["record_date"] is None else action["record_date"].isoformat()
            ),
            "payment_date": (
                None if action["payment_date"] is None else action["payment_date"].isoformat()
            ),
            "event_status": "unknown",
        },
    }
    contract.observation(row, registry)
    return row


def _package_errors(exchange: str) -> list[contract.Document]:
    if exchange == "NSE":
        return [
            {
                "code": "NSE_ACTION_IDS_REVISIONS_UNAVAILABLE",
                "category": "source_quality",
                "stage": "normalize",
                "http_code": None,
                "subprocess_code": None,
                "retryable": False,
                "message": (
                    "NSE rows have no source event or revision IDs; derived keys do not link "
                    "cancellations or revisions"
                ),
                "attempt_count": 1,
                "sample_ref": NSE_CORPORATE_ACTIONS_RAW_MEMBER,
            }
        ]
    return [
        {
            "code": "BSE_ACTIONS_HISTORICAL_COVERAGE_UNAVAILABLE",
            "category": "coverage",
            "stage": "normalize",
            "http_code": None,
            "subprocess_code": None,
            "retryable": False,
            "message": (
                "The BSE route is forthcoming metadata; query dates are retained separately "
                "and do not establish historical coverage"
            ),
            "attempt_count": 1,
            "sample_ref": BSE_CORPORATE_ACTIONS_REQUEST_MEMBER,
        },
        {
            "code": "BSE_ACTION_IDS_ISIN_REVISIONS_UNAVAILABLE",
            "category": "source_quality",
            "stage": "normalize",
            "http_code": None,
            "subprocess_code": None,
            "retryable": False,
            "message": (
                "BSE rows lack source event IDs, ISINs, and revision IDs; derived keys do not "
                "link exchange-equivalent events"
            ),
            "attempt_count": 1,
            "sample_ref": BSE_CORPORATE_ACTIONS_RAW_MEMBER,
        },
    ]


def _effective_range(requested: DateRange, actions: list[dict[str, Any]]) -> DateRange:
    dates = [action["ex_date"] for action in actions]
    return DateRange(min(requested.start, min(dates)), max(requested.end, max(dates)))


def _build_candidate(
    raw: bytes,
    *,
    exchange: str,
    requested: DateRange,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
) -> CandidatePackage:
    _validate_window(requested)
    actions = _parse_actions(raw, exchange, requested)
    source_ref = (
        NSE_CORPORATE_ACTIONS_SOURCE_REF if exchange == "NSE" else BSE_CORPORATE_ACTIONS_SOURCE_REF
    )
    task = NSE_CORPORATE_ACTIONS_TASK if exchange == "NSE" else BSE_CORPORATE_ACTIONS_TASK
    mapping = (
        NSE_CORPORATE_ACTIONS_MAPPING_VERSION
        if exchange == "NSE"
        else BSE_CORPORATE_ACTIONS_MAPPING_VERSION
    )
    raw_path = (
        NSE_CORPORATE_ACTIONS_RAW_MEMBER if exchange == "NSE" else BSE_CORPORATE_ACTIONS_RAW_MEMBER
    )
    raw_members: dict[str, tuple[bytes, str]] = {raw_path: (raw, "application/json")}
    package_range = requested
    missing: tuple[DateRange, ...] = ()
    if exchange == "BSE":
        package_range = _effective_range(requested, actions)
        raw_members[BSE_CORPORATE_ACTIONS_REQUEST_MEMBER] = (
            _query_window(requested).encode(),
            "application/json",
        )
        # This lane returns forthcoming rows regardless of the query-window
        # labels. The requested dates are explicitly unavailable as history,
        # even when one happens to coincide with a forthcoming event date.
        missing = (requested,)
    evidence = sha256(raw).hexdigest()
    rows = [
        _observation(
            action,
            provider=task.provider_id,
            acquisition_route=task.acquisition_route,
            evidence=evidence,
            fetched_at=fetched_at,
            registry=registry,
        )
        for action in actions
    ]
    candidate = build_package_e_candidate(
        task=task,
        rows=rows,
        raw_members=raw_members,
        requested=package_range,
        partition_id=f"{exchange.casefold()}_corporate_actions",
        scope=(
            "ex_date_query_unqualified_history"
            if exchange == "NSE"
            else "forthcoming_rows_unqualified_history"
        ),
        source_ref=source_ref,
        mapping_version=mapping,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=missing,
    )
    candidate.manifest["errors"] = _package_errors(exchange)
    contract.manifest(candidate.manifest, registry)
    return candidate


def _validate_json_path(path: Path, exchange: str, requested: DateRange) -> None:
    _parse_actions(path.read_bytes(), exchange, requested)


def _nse_url(requested: DateRange) -> str:
    return (
        f"{NSE_ACTIONS_IN_URL}?index=equities"
        f"&from_date={requested.start:%d-%m-%Y}&to_date={requested.end:%d-%m-%Y}"
    )


def collect_corporate_actions_candidate(
    store: BlobStore,
    *,
    exchange: str,
    requested: DateRange,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse = https_response,
    now: datetime | None = None,
) -> CandidatePackage:
    """Fetch one fixed exchange route with a bounded 30-calendar-day request."""
    exchange = exchange.upper()
    if exchange not in {"NSE", "BSE"}:
        raise CollectorError("CORPORATE_ACTIONS_SOURCE_SCOPE")
    _validate_window(requested)
    if exchange == "NSE":
        url, host, route_flag = _nse_url(requested), NSE_ACTIONS_IN_HOST, "nse"
    else:
        url = (
            f"{BSE_ACTIONS_URL}?ddlcategorys=E&ddlindustrys=&segment=0&strSearch=D"
            f"&Fdate={requested.start:%Y%m%d}&TDate={requested.end:%Y%m%d}"
        )
        host, route_flag = BSE_ACTIONS_HOST, "bse"
    transfer = Downloader(store, frozenset({host}), open_response=open_response)
    try:
        if route_flag == "nse":
            receipt = transfer.fetch(
                url,
                "application/json",
                limit=_JSON_BYTES_LIMIT,
                validate=lambda path: _validate_json_path(path, exchange, requested),
                timeout=15,
                total_timeout=30,
                allow_nse_actions_query=True,
            )
        else:
            receipt = transfer.fetch(
                url,
                "application/json",
                limit=_JSON_BYTES_LIMIT,
                validate=lambda path: _validate_json_path(path, exchange, requested),
                timeout=15,
                total_timeout=30,
                allow_bse_actions_query=True,
            )
    except FetchError:
        raise
    raw = store.verify(receipt.blob).read_bytes()
    candidate = _build_candidate(
        raw,
        exchange=exchange,
        requested=requested,
        fetched_at=receipt.fetched_at,
        created_at=now or datetime.now(UTC),
        collector_commit=collector_commit,
        registry=registry,
    )
    verify_corporate_actions_candidate(candidate.manifest, candidate.members, registry)
    return candidate


def _request_from_member(raw: bytes) -> DateRange:
    try:
        metadata = contract.strict_json(raw)
        if (
            not isinstance(metadata, dict)
            or set(metadata) != {"schema_version", "query_window", "coverage_semantics"}
            or metadata["schema_version"] != 1
            or metadata["coverage_semantics"] != "forthcoming_metadata_only"
            or not isinstance(metadata["query_window"], dict)
            or set(metadata["query_window"]) != {"start", "end"}
        ):
            raise ValueError
        request = DateRange(
            date.fromisoformat(metadata["query_window"]["start"]),
            date.fromisoformat(metadata["query_window"]["end"]),
        )
        _validate_window(request)
        if _query_window(request).encode() != raw:
            raise ValueError
        return request
    except (KeyError, TypeError, ValueError, RecursionError, OverflowError):
        raise CollectorError("BSE_CORPORATE_ACTIONS_REQUEST_METADATA") from None


def verify_corporate_actions_candidate(
    manifest: Mapping[str, object],
    members: Mapping[str, bytes],
    registry: contract.Document,
) -> None:
    """Rebuild action rows from exact retained JSON and request-window evidence."""
    try:
        doc = dict(manifest)
        contract.manifest(doc, registry)
        source_ref = doc.get("source_ref")
        if source_ref == NSE_CORPORATE_ACTIONS_SOURCE_REF:
            exchange = "NSE"
            raw_path = NSE_CORPORATE_ACTIONS_RAW_MEMBER
            expected_members = {raw_path, NORMALIZED_MEMBER}
            partitions = doc.get("partitions")
            if (
                not isinstance(partitions, list)
                or len(partitions) != 1
                or not isinstance(partitions[0], dict)
            ):
                raise ValueError
            period = partitions[0].get("expected_range")
            if (
                not isinstance(period, dict)
                or not isinstance(period.get("start"), str)
                or not isinstance(period.get("end"), str)
            ):
                raise ValueError
            requested = DateRange(
                date.fromisoformat(period["start"]),
                date.fromisoformat(period["end"]),
            )
        elif source_ref == BSE_CORPORATE_ACTIONS_SOURCE_REF:
            exchange = "BSE"
            raw_path = BSE_CORPORATE_ACTIONS_RAW_MEMBER
            expected_members = {
                raw_path,
                BSE_CORPORATE_ACTIONS_REQUEST_MEMBER,
                NORMALIZED_MEMBER,
            }
            requested = _request_from_member(members[BSE_CORPORATE_ACTIONS_REQUEST_MEMBER])
        else:
            raise ValueError
        if set(members) != expected_members:
            raise ValueError
        if doc.get("fetched_at") is None:
            raise ValueError
        fetched_at = datetime.fromisoformat(str(doc["fetched_at"]).replace("Z", "+00:00"))
        created_at = datetime.fromisoformat(str(doc["created_at"]).replace("Z", "+00:00"))
        rebuilt = _build_candidate(
            members[raw_path],
            exchange=exchange,
            requested=requested,
            fetched_at=fetched_at,
            created_at=created_at,
            collector_commit=str(doc["collector_commit"]),
            registry=registry,
        )
        publication_fields = {
            "delivery_host",
            "classification",
            "rights_ref",
            "published_at",
            "snapshot_id",
            "base_id",
            "parent_id",
            "sequence",
        }
        source_manifest = {
            key: value for key, value in doc.items() if key not in publication_fields
        }
        rebuilt_manifest = {
            key: value for key, value in rebuilt.manifest.items() if key not in publication_fields
        }
        if rebuilt_manifest != source_manifest or rebuilt.members != dict(members):
            raise ValueError
        rows_from_jsonl(members[NORMALIZED_MEMBER])
    except (KeyError, TypeError, ValueError, IndexError, RecursionError, OverflowError):
        raise CollectorError("CORPORATE_ACTIONS_SOURCE_PROJECTION_MISMATCH") from None


def default_corporate_actions_window(today: date) -> DateRange:
    """Daily overlap window includes today and is capped at 30 calendar days."""
    return DateRange(today - timedelta(days=_MAX_DAYS - 1), today)
