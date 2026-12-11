"""Sanitized RBI notification snapshots for sovereign-gold-bond issue dates."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from zoneinfo import ZoneInfo

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, CollectorError, DateRange, TaskKey
from market_data.package_e import (
    NORMALIZED_MEMBER,
    PackageEError,
    build_package_e_candidate,
)
from market_data.package_e_sgb import (
    RBI_SGB_INDEX_BYTES_LIMIT,
    RBI_SGB_NOTIFICATION_BYTES_LIMIT,
    RbiSgbIndexEntry,
    RbiSgbIssueTranche,
    parse_rbi_sgb_index,
    parse_rbi_sgb_notification,
    rbi_sgb_notification_rows,
)
from market_data.transport import Downloader, OpenResponse, https_response

RBI_SGB_MASTER_TASK = TaskKey("sgb_master", "rbi", "github")
RBI_SGB_MASTER_SOURCE_REF = "rbi_sgb_notification_projection_json"
RBI_SGB_MASTER_MAPPING_VERSION = "rbi_sgb_notification_projection_v2"
_RBI_SGB_MASTER_MAPPING_VERSION_V1 = "rbi_sgb_notification_projection_v1"
RBI_SGB_MASTER_BASELINE_START = date(2015, 1, 1)
RBI_SGB_MASTER_RECOVERY_DAYS = 30
RBI_SGB_MASTER_MAX_NOTIFICATIONS = 64
RBI_SGB_INDEX_URL = "https://www.rbi.org.in/scripts/bs_swarnabharat.aspx"
RBI_SGB_HOST = "www.rbi.org.in"
RBI_SGB_INDEX_MEMBER = "raw/rbi_sgb_notification_index.json"
RBI_SGB_INDEX_SCHEMA = "rbi_sgb_notification_index_projection_v1"
RBI_SGB_NOTIFICATION_SCHEMA = "rbi_sgb_notification_projection_v2"
_RBI_SGB_NOTIFICATION_SCHEMA_V1 = "rbi_sgb_notification_projection_v1"
_RBI_SGB_NON_ISSUANCE_TITLE = re.compile(
    r"\b(?:operational|procedural)\s+guidelines?\b"
    r"|\bmaximum limit of (?:investment|subscription)\b"
    r"|\bservicing the sovereign gold bonds?\b"
    r"|\bmarking of lien\b",
    re.I,
)
_RBI_SGB_AMENDMENT_TITLE = re.compile(
    r"\b(?:amendment|amended|revised|rescheduled|postponed)\b",
    re.I,
)
_RBI_SGB_REVIEWABLE_PARSE_CODES = frozenset(
    {
        "RBI_SGB_NOTIFICATION_AMENDMENT",
        "RBI_SGB_NOTIFICATION_DATE",
        "RBI_SGB_NOTIFICATION_EMPTY",
        "RBI_SGB_NOTIFICATION_PERIOD",
        "RBI_SGB_NOTIFICATION_ROW",
    }
)
_RBI_SGB_NON_ISSUANCE_CODE = "RBI_SGB_NOTICE_NON_ISSUANCE"
_RBI_NOTIFICATION_URL = re.compile(
    r"https://(?:www\.)?rbi\.org\.in/Scripts/NotificationUser\.aspx\?"
    r"Id=([1-9][0-9]{0,7})(?:&Mode=0)?\Z",
    re.IGNORECASE,
)
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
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


def default_rbi_sgb_master_window(today: date) -> DateRange:
    """Return the bounded full source-history window through the local current date."""
    if type(today) is not date or today < RBI_SGB_MASTER_BASELINE_START:
        raise ValueError("RBI_SGB_MASTER_WINDOW")
    return DateRange(RBI_SGB_MASTER_BASELINE_START, today)


def _validate_window(requested: DateRange, today: date) -> None:
    if (
        type(requested.start) is not date
        or type(requested.end) is not date
        or requested.start < RBI_SGB_MASTER_BASELINE_START
        or requested.start > requested.end
        or requested.end > today
    ):
        raise CollectorError("RBI_SGB_MASTER_WINDOW")
    if (
        requested.start != RBI_SGB_MASTER_BASELINE_START
        and (requested.end - requested.start).days >= RBI_SGB_MASTER_RECOVERY_DAYS
    ):
        raise CollectorError("RBI_SGB_MASTER_RECOVERY_WINDOW")


def _canonical_json(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("ascii")


def _source_date(value: object, *, error: str) -> date | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise CollectorError(error)
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise CollectorError(error) from None
    if parsed.isoformat() != value:
        raise CollectorError(error)
    return parsed


def _fixed_notification_url(document_id: str) -> str:
    return f"https://{RBI_SGB_HOST}/Scripts/NotificationUser.aspx?Id={document_id}"


def _validate_entry_url(entry: RbiSgbIndexEntry) -> str:
    match = _RBI_NOTIFICATION_URL.fullmatch(entry.url)
    parsed = urlsplit(entry.url)
    try:
        query = parse_qs(parsed.query, strict_parsing=True)
    except ValueError:
        raise CollectorError("RBI_SGB_MASTER_INDEX_LINK") from None
    if (
        entry.kind != "notification"
        or match is None
        or entry.document_id != match.group(1)
        or parsed.hostname not in {RBI_SGB_HOST, "rbi.org.in"}
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
        or query not in (
            {"Id": [match.group(1)]},
            {"Id": [match.group(1)], "Mode": ["0"]},
        )
    ):
        raise CollectorError("RBI_SGB_MASTER_INDEX_LINK")
    return match.group(1)


def _index_projection(
    raw: bytes, entries: Sequence[RbiSgbIndexEntry]
) -> tuple[bytes, dict[str, dict[str, object]]]:
    selected: dict[str, dict[str, object]] = {}
    for entry in entries:
        if (
            entry.kind != "notification"
            or entry.document_id is None
            or "sovereign gold bond" not in entry.title.casefold()
        ):
            continue
        document_id = _validate_entry_url(entry)
        if document_id in selected:
            raise CollectorError("RBI_SGB_MASTER_DUPLICATE_DOCUMENT")
        if len(selected) >= RBI_SGB_MASTER_MAX_NOTIFICATIONS:
            raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_LIMIT")
        selected[document_id] = {
            "document_id": document_id,
            "published": None if entry.published is None else entry.published.isoformat(),
            "section": entry.section,
            "title": entry.title,
            "url": _fixed_notification_url(document_id),
        }
    if not selected:
        raise CollectorError("RBI_SGB_MASTER_INDEX_EMPTY")
    projection = {
        "schema": RBI_SGB_INDEX_SCHEMA,
        "source_url": RBI_SGB_INDEX_URL,
        "source_sha256": sha256(raw).hexdigest(),
        "entries": [selected[key] for key in sorted(selected, key=int)],
    }
    return _canonical_json(projection), selected


def _notification_projection(
    raw: bytes,
    *,
    document_id: str,
    index_entry: Mapping[str, object],
) -> bytes:
    title = str(index_entry["title"])
    if _RBI_SGB_AMENDMENT_TITLE.search(title):
        disposition = "unresolved"
        diagnostic_code = "RBI_SGB_NOTIFICATION_AMENDMENT"
        tranches = ()
    else:
        try:
            tranches = parse_rbi_sgb_notification(raw)
        except PackageEError as exc:
            diagnostic_code = str(exc).split(":", 1)[0]
            if diagnostic_code not in _RBI_SGB_REVIEWABLE_PARSE_CODES:
                raise
            if (
                diagnostic_code == "RBI_SGB_NOTIFICATION_EMPTY"
                and _RBI_SGB_NON_ISSUANCE_TITLE.search(title)
            ):
                disposition = "excluded"
                diagnostic_code = _RBI_SGB_NON_ISSUANCE_CODE
            else:
                disposition = "unresolved"
            tranches = ()
        else:
            disposition = "issuance"
            diagnostic_code = None

    projection: dict[str, Any] = {
        "schema": RBI_SGB_NOTIFICATION_SCHEMA,
        "source": {
            **dict(index_entry),
            "source_sha256": sha256(raw).hexdigest(),
        },
        "disposition": disposition,
        "diagnostic_code": diagnostic_code,
        "tranches": [
            {
                "label": item.label,
                "issue_date": item.issue_date.isoformat(),
                "subscription_period": item.subscription_period,
            }
            for item in tranches
        ],
    }
    if projection["source"]["document_id"] != document_id:
        raise CollectorError("RBI_SGB_MASTER_DOCUMENT_MISMATCH")
    return _canonical_json(projection)


def _strict_document(payload: bytes, code: str) -> dict[str, Any]:
    try:
        value = contract.strict_json(payload)
    except (ValueError, RecursionError, OverflowError):
        raise CollectorError(code) from None
    if not isinstance(value, dict):
        raise CollectorError(code)
    try:
        if _canonical_json(value) != payload:
            raise CollectorError(code)
    except (TypeError, ValueError, OverflowError):
        raise CollectorError(code) from None
    return value


def _read_index_projection(payload: bytes) -> dict[str, dict[str, object]]:
    document = _strict_document(payload, "RBI_SGB_MASTER_INDEX_PROJECTION")
    if (
        set(document) != {"schema", "source_url", "source_sha256", "entries"}
        or document.get("schema") != RBI_SGB_INDEX_SCHEMA
        or document.get("source_url") != RBI_SGB_INDEX_URL
        or not isinstance(document.get("source_sha256"), str)
        or not _DIGEST.fullmatch(document["source_sha256"])
        or not isinstance(document.get("entries"), list)
        or not 1 <= len(document["entries"]) <= RBI_SGB_MASTER_MAX_NOTIFICATIONS
    ):
        raise CollectorError("RBI_SGB_MASTER_INDEX_PROJECTION")
    output: dict[str, dict[str, object]] = {}
    for item in document["entries"]:
        if (
            not isinstance(item, dict)
            or set(item) != {"document_id", "published", "section", "title", "url"}
            or not isinstance(item.get("document_id"), str)
            or not re.fullmatch(r"[1-9][0-9]{0,7}", item["document_id"])
            or item["document_id"] in output
            or not isinstance(item.get("section"), str)
            or len(item["section"]) > 300
            or not isinstance(item.get("title"), str)
            or not 1 <= len(item["title"]) <= 500
            or "sovereign gold bond" not in item["title"].casefold()
        ):
            raise CollectorError("RBI_SGB_MASTER_INDEX_PROJECTION")
        url = item.get("url")
        if not isinstance(url, str):
            raise CollectorError("RBI_SGB_MASTER_INDEX_PROJECTION")
        match = _RBI_NOTIFICATION_URL.fullmatch(url)
        if (
            match is None
            or match.group(1) != item["document_id"]
            or url != _fixed_notification_url(item["document_id"])
        ):
            raise CollectorError("RBI_SGB_MASTER_INDEX_PROJECTION")
        _source_date(item["published"], error="RBI_SGB_MASTER_INDEX_PROJECTION")
        output[item["document_id"]] = item
    if list(output) != sorted(output, key=int):
        raise CollectorError("RBI_SGB_MASTER_INDEX_ORDER")
    return output


def _read_notification_projection(
    payload: bytes,
    *,
    document_id: str,
    index_entry: Mapping[str, object],
) -> tuple[tuple[RbiSgbIssueTranche, ...], str, str | None]:
    document = _strict_document(payload, "RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
    schema = document.get("schema")
    if schema == _RBI_SGB_NOTIFICATION_SCHEMA_V1:
        if (
            set(document) != {"schema", "source", "tranches"}
            or not isinstance(document.get("source"), dict)
            or not isinstance(document.get("tranches"), list)
            or not 1 <= len(document["tranches"]) <= 64
        ):
            raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
        disposition = "issuance"
        diagnostic_code = None
    elif schema == RBI_SGB_NOTIFICATION_SCHEMA:
        if (
            set(document)
            != {"schema", "source", "disposition", "diagnostic_code", "tranches"}
            or not isinstance(document.get("source"), dict)
            or not isinstance(document.get("tranches"), list)
            or document.get("disposition") not in {"issuance", "excluded", "unresolved"}
        ):
            raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
        disposition = str(document["disposition"])
        diagnostic_code = document.get("diagnostic_code")
        if disposition == "issuance":
            if diagnostic_code is not None or not 1 <= len(document["tranches"]) <= 64:
                raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
        elif disposition == "excluded":
            if (
                diagnostic_code != _RBI_SGB_NON_ISSUANCE_CODE
                or document["tranches"] != []
            ):
                raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
        elif (
            diagnostic_code not in _RBI_SGB_REVIEWABLE_PARSE_CODES
            or document["tranches"] != []
        ):
            raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
    else:
        raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")

    if (
        set(document["source"]) != set(index_entry) | {"source_sha256"}
        or any(
            document["source"].get(key) != value for key, value in index_entry.items()
        )
        or document["source"].get("document_id") != document_id
        or not isinstance(document["source"].get("source_sha256"), str)
        or not _DIGEST.fullmatch(document["source"]["source_sha256"])
    ):
        raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
    tranches: list[RbiSgbIssueTranche] = []
    seen: set[tuple[str, date]] = set()
    for item in document["tranches"]:
        if (
            not isinstance(item, dict)
            or set(item) != {"label", "issue_date", "subscription_period"}
            or not isinstance(item.get("label"), str)
            or not 1 <= len(item["label"]) <= 256
            or not isinstance(item.get("subscription_period"), str)
            or not 1 <= len(item["subscription_period"]) <= 256
        ):
            raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
        issue_date = _source_date(
            item["issue_date"], error="RBI_SGB_MASTER_NOTIFICATION_PROJECTION"
        )
        if issue_date is None:
            raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
        identity = (item["label"], issue_date)
        if identity in seen:
            raise CollectorError("RBI_SGB_MASTER_DUPLICATE_TRANCHE")
        seen.add(identity)
        tranches.append(RbiSgbIssueTranche(item["label"], issue_date, item["subscription_period"]))
    if disposition != "issuance" and tranches:
        raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
    return tuple(tranches), disposition, diagnostic_code


def _rows_from_projections(
    index_projection: bytes,
    notification_projections: Mapping[str, bytes],
    *,
    requested: DateRange,
    fetched_at: datetime,
    registry: contract.Document,
) -> list[contract.Document]:
    index_entries = _read_index_projection(index_projection)
    if set(notification_projections) != set(index_entries):
        raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_SET")
    fetched = fetched_at.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    rows: list[contract.Document] = []
    for document_id in sorted(index_entries, key=int):
        projection = notification_projections[document_id]
        tranches, disposition, _diagnostic_code = _read_notification_projection(
            projection,
            document_id=document_id,
            index_entry=index_entries[document_id],
        )
        if disposition != "issuance":
            continue
        evidence = sha256(projection).hexdigest()
        for row in rbi_sgb_notification_rows(tranches, document_id=document_id, evidence=evidence):
            day = date.fromisoformat(row["values"]["issue_date"])
            if not requested.start <= day <= requested.end:
                continue
            row["acquisition_route"] = "github"
            row["fetched_at"] = fetched
            row["values"]["terms"] = (
                f"{row['values']['terms']}; source page SHA-256 "
                f"{_read_notification_projection_source_digest(projection)}"
            )
            contract.observation(row, registry)
            rows.append(row)
    if not rows:
        raise CollectorError("RBI_SGB_MASTER_NO_ROWS_IN_WINDOW")
    return rows


def _read_notification_projection_source_digest(payload: bytes) -> str:
    document = _strict_document(payload, "RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
    source = document.get("source")
    if not isinstance(source, dict) or not isinstance(source.get("source_sha256"), str):
        raise CollectorError("RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
    return source["source_sha256"]


def _notification_review_errors(
    notification_projections: Mapping[str, bytes],
) -> list[contract.Document]:
    reviewed: dict[str, list[str]] = {"excluded": [], "unresolved": []}
    for document_id, projection in notification_projections.items():
        document = _strict_document(projection, "RBI_SGB_MASTER_NOTIFICATION_PROJECTION")
        if document.get("schema") != RBI_SGB_NOTIFICATION_SCHEMA:
            continue
        disposition = document.get("disposition")
        if disposition in reviewed:
            reviewed[disposition].append(document_id)

    errors: list[contract.Document] = []
    if reviewed["excluded"]:
        first_id = min(reviewed["excluded"], key=int)
        count = len(reviewed["excluded"])
        errors.append(
            {
                "code": "RBI_SGB_NOTICE_EXCLUDED",
                "category": "source_coverage",
                "stage": "normalize",
                "http_code": None,
                "subprocess_code": None,
                "retryable": False,
                "message": (
                    f"{count} RBI SGB notice(s) matched explicit non-issuance title "
                    "markers; retained as projections, not tranche observations"
                ),
                "attempt_count": 1,
                "sample_ref": f"raw/rbi_sgb_notification_{first_id}.json",
            }
        )
    if reviewed["unresolved"]:
        first_id = min(reviewed["unresolved"], key=int)
        count = len(reviewed["unresolved"])
        errors.append(
            {
                "code": "RBI_SGB_NOTICE_UNRESOLVED",
                "category": "source_coverage",
                "stage": "normalize",
                "http_code": None,
                "subprocess_code": None,
                "retryable": False,
                "message": (
                    f"{count} RBI SGB notice(s) remain unresolved; per-notice parser "
                    "codes are retained and amendment precedence is not inferred"
                ),
                "attempt_count": 1,
                "sample_ref": f"raw/rbi_sgb_notification_{first_id}.json",
            }
        )
    return errors


def _build_candidate(
    *,
    index_projection: bytes,
    notification_projections: Mapping[str, bytes],
    requested: DateRange,
    fetched_at: datetime,
    created_at: datetime,
    collector_commit: str,
    registry: contract.Document,
    mapping_version: str = RBI_SGB_MASTER_MAPPING_VERSION,
) -> CandidatePackage:
    rows = _rows_from_projections(
        index_projection,
        notification_projections,
        requested=requested,
        fetched_at=fetched_at,
        registry=registry,
    )
    raw_members: dict[str, tuple[bytes, str]] = {
        RBI_SGB_INDEX_MEMBER: (index_projection, "application/json")
    }
    for document_id, projection in sorted(
        notification_projections.items(), key=lambda item: int(item[0])
    ):
        raw_members[f"raw/rbi_sgb_notification_{document_id}.json"] = (
            projection,
            "application/json",
        )
    review_errors = _notification_review_errors(notification_projections)
    return build_package_e_candidate(
        task=RBI_SGB_MASTER_TASK,
        rows=rows,
        errors=review_errors,
        raw_members=raw_members,
        requested=requested,
        partition_id=f"rbi_sgb_issue_dates_{requested.start}_{requested.end}",
        scope="rbi_sgb_notification_issue_dates",
        source_ref=RBI_SGB_MASTER_SOURCE_REF,
        mapping_version=mapping_version,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def collect_rbi_sgb_master_candidate(
    store: BlobStore,
    *,
    requested: DateRange,
    collector_commit: str,
    registry: contract.Document,
    open_response: OpenResponse = https_response,
    now: datetime | None = None,
) -> CandidatePackage:
    """Collect all listed RBI SGB notifications into a sanitized source snapshot."""
    today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
    _validate_window(requested, today)
    downloader = Downloader(
        store,
        frozenset({RBI_SGB_HOST}),
        open_response=open_response,
    )

    def validate_index(path: Path) -> None:
        parse_rbi_sgb_index(path.read_bytes())

    index_receipt = downloader.fetch(
        RBI_SGB_INDEX_URL,
        "text/html",
        limit=RBI_SGB_INDEX_BYTES_LIMIT,
        validate=validate_index,
        timeout=10,
        total_timeout=15,
    )
    index_raw = store.verify(index_receipt.blob).read_bytes()
    entries = parse_rbi_sgb_index(index_raw)
    index_projection, index_entries = _index_projection(index_raw, entries)
    notification_projections: dict[str, bytes] = {}
    fetched_values = [index_receipt.fetched_at]
    for document_id, index_entry in sorted(index_entries.items(), key=lambda item: int(item[0])):

        def validate_notification(
            path: Path,
            *,
            expected_document_id: str = document_id,
            expected_index_entry: Mapping[str, object] = index_entry,
        ) -> None:
            _notification_projection(
                path.read_bytes(),
                document_id=expected_document_id,
                index_entry=expected_index_entry,
            )

        detail_receipt = downloader.fetch(
            _fixed_notification_url(document_id),
            "text/html",
            limit=RBI_SGB_NOTIFICATION_BYTES_LIMIT,
            validate=validate_notification,
            timeout=10,
            total_timeout=15,
            package_e_query="rbi_sgb_notification",
        )
        raw = store.verify(detail_receipt.blob).read_bytes()
        notification_projections[document_id] = _notification_projection(
            raw,
            document_id=document_id,
            index_entry=index_entry,
        )
        fetched_values.append(detail_receipt.fetched_at)
    fetched_at = max(fetched_values).astimezone(UTC)
    created_at = now or datetime.now(UTC)
    if created_at.tzinfo is None or created_at.utcoffset() is None:
        raise CollectorError("RBI_SGB_MASTER_TIMESTAMP")
    created_at = max(created_at.astimezone(UTC), fetched_at)
    candidate = _build_candidate(
        index_projection=index_projection,
        notification_projections=notification_projections,
        requested=requested,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )
    verify_rbi_sgb_master_candidate(candidate.manifest, candidate.members, registry)
    return candidate


def _manifest_range(partition: Mapping[str, Any]) -> DateRange:
    expected = partition.get("expected_range")
    if not isinstance(expected, dict):
        raise CollectorError("RBI_SGB_MASTER_PACKAGE_INVALID")
    start = _source_date(expected.get("start"), error="RBI_SGB_MASTER_PACKAGE_INVALID")
    end = _source_date(expected.get("end"), error="RBI_SGB_MASTER_PACKAGE_INVALID")
    if start is None or end is None:
        raise CollectorError("RBI_SGB_MASTER_PACKAGE_INVALID")
    return DateRange(start, end)


def _manifest_timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise CollectorError("RBI_SGB_MASTER_PACKAGE_INVALID")
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise CollectorError("RBI_SGB_MASTER_PACKAGE_INVALID") from None
    if result.tzinfo is None or result.utcoffset() is None:
        raise CollectorError("RBI_SGB_MASTER_PACKAGE_INVALID")
    return result.astimezone(UTC)


def verify_rbi_sgb_master_candidate(  # noqa: C901 - bind source inventory and normalized projections
    manifest: Mapping[str, object],
    members: Mapping[str, bytes],
    registry: contract.Document,
) -> None:
    """Rebuild RBI issue-date claims from bounded, sanitized JSON projections."""
    doc = dict(manifest)
    contract.manifest(doc, registry)
    if (
        doc.get("dataset_id") != "sgb_master"
        or doc.get("provider_id") != "rbi"
        or doc.get("acquisition_route") != "github"
        or doc.get("source_ref") != RBI_SGB_MASTER_SOURCE_REF
        or doc.get("mapping_version")
        not in {RBI_SGB_MASTER_MAPPING_VERSION, _RBI_SGB_MASTER_MAPPING_VERSION_V1}
    ):
        raise CollectorError("RBI_SGB_MASTER_PACKAGE_INVALID")
    partitions = doc.get("partitions")
    if (
        not isinstance(partitions, list)
        or len(partitions) != 1
        or not isinstance(partitions[0], dict)
    ):
        raise CollectorError("RBI_SGB_MASTER_PACKAGE_INVALID")
    partition = partitions[0]
    requested = _manifest_range(partition)
    _validate_window(requested, datetime.now(ZoneInfo("Asia/Kolkata")).date())
    if (
        partition.get("partition_id") != f"rbi_sgb_issue_dates_{requested.start}_{requested.end}"
        or partition.get("scope") != "rbi_sgb_notification_issue_dates"
    ):
        raise CollectorError("RBI_SGB_MASTER_PACKAGE_INVALID")
    fetched_at = _manifest_timestamp(doc.get("fetched_at"))
    created_at = _manifest_timestamp(doc.get("created_at"))
    if created_at < fetched_at:
        raise CollectorError("RBI_SGB_MASTER_PACKAGE_INVALID")

    declared_members = doc.get("members")
    if not isinstance(declared_members, list) or any(
        not isinstance(item, dict) or not isinstance(item.get("path"), str)
        for item in declared_members
    ):
        raise CollectorError("RBI_SGB_MASTER_MEMBER_SET")
    if set(members) != {item["path"] for item in declared_members}:
        raise CollectorError("RBI_SGB_MASTER_MEMBER_SET")
    if RBI_SGB_INDEX_MEMBER not in members or NORMALIZED_MEMBER not in members:
        raise CollectorError("RBI_SGB_MASTER_MEMBER_SET")
    index_projection = members[RBI_SGB_INDEX_MEMBER]
    index_entries = _read_index_projection(index_projection)
    notification_projections: dict[str, bytes] = {}
    for document_id in index_entries:
        path = f"raw/rbi_sgb_notification_{document_id}.json"
        projection = members.get(path)
        if not isinstance(projection, bytes):
            raise CollectorError("RBI_SGB_MASTER_MEMBER_SET")
        notification_projections[document_id] = projection
    if set(members) != {
        RBI_SGB_INDEX_MEMBER,
        NORMALIZED_MEMBER,
        *(f"raw/rbi_sgb_notification_{key}.json" for key in index_entries),
    }:
        raise CollectorError("RBI_SGB_MASTER_MEMBER_SET")

    rebuilt = _build_candidate(
        index_projection=index_projection,
        notification_projections=notification_projections,
        requested=requested,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=str(doc.get("collector_commit", "")),
        registry=registry,
        mapping_version=str(doc.get("mapping_version", "")),
    )
    source_manifest = {key: value for key, value in doc.items() if key not in _PUBLICATION_FIELDS}
    rebuilt_manifest = {
        key: value for key, value in rebuilt.manifest.items() if key not in _PUBLICATION_FIELDS
    }
    if source_manifest != rebuilt_manifest or rebuilt.members != dict(members):
        raise CollectorError("RBI_SGB_MASTER_PROJECTION_MISMATCH")
