"""Compact extracted-only data-branch batches (gzipped JSONL under year/month folders).

The data branch stores immutable extracted observations, never raw provider
bytes. Raw evidence is represented by its descriptor (path, content type,
size and SHA-256) in the manifest provenance; row ``evidence`` hashes are
checked against those descriptors without requiring the raw bytes to be
present in Git.

Batches are deltas/upserts: a builder compares candidate observations with
the observations already published for the same lane and emits only rows that
are new or whose semantic body changed. Snapshot-frequency rows keep one
stable logical key across capture dates so unchanged daily snapshots do not
re-emit every entity. Changed rows increment ``revision`` and set
``revision_status = "corrected"``.
"""

from __future__ import annotations

import gzip
import io
import json
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Mapping, Sequence

from market_data import contracts_v1 as contract
from market_data.collector import CandidatePackage, load_registry
from market_data.packages import encode

EXTRACTED_FORMAT = "extracted_jsonl_gz_v1"
EXTRACTED_SCHEMA_VERSION = 1
OBSERVATIONS_FILE = "observations.jsonl.gz"
MANIFEST_FILE = "manifest.json"
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_FILE_BYTES = 90 * 1024 * 1024
MAX_UNCOMPRESSED_BYTES = 256 * 1024 * 1024
MAX_ROWS = 100_000
MAX_LINE_BYTES = 64 * 1024
_SNAPSHOT_FREQUENCY = "snapshot"
_SHA = re.compile(r"[0-9a-f]{64}")
_TIMESTAMP_FIELDS = ("created_at", "fetched_at")


class ExtractedError(ValueError):
    """Stable extracted-batch failure; never includes upstream payload bytes."""


@dataclass(frozen=True, slots=True)
class ExtractedBatch:
    manifest: dict[str, Any]
    rows: tuple[dict[str, Any], ...]
    lines: tuple[bytes, ...]
    compressed: bytes
    uncompressed: bytes
    directory: Path | None = None

    @property
    def batch_id(self) -> str:
        return str(self.manifest["batch_id"])


@dataclass(frozen=True, slots=True)
class BuiltExtractedBatch:
    state: str
    manifest: dict[str, Any] | None = None
    compressed: bytes | None = None
    rows: int = 0
    existing_path: Path | None = None


def _sha256(raw: bytes) -> str:
    return sha256(raw).hexdigest()


def _require(condition: object, code: str) -> None:
    if not condition:
        raise ExtractedError(code)


def _safe_relative(value: Any, code: str) -> str:
    if not isinstance(value, str) or not value or "\\" in value or value.startswith("/"):
        raise ExtractedError(code)
    parsed = PurePosixPath(value)
    if not parsed.parts or any(part in {"", ".", ".."} for part in parsed.parts):
        raise ExtractedError(code)
    if parsed.as_posix() != value:
        raise ExtractedError(code)
    return value


def _valid_timestamp(value: Any) -> str:
    if not isinstance(value, str):
        raise ExtractedError("EXTRACTED_TIMESTAMP_INVALID")
    try:
        contract.instant(value)
    except (TypeError, ValueError):
        raise ExtractedError("EXTRACTED_TIMESTAMP_INVALID") from None
    return value


def _valid_day(value: Any) -> str:
    if not isinstance(value, str):
        raise ExtractedError("EXTRACTED_DATE_INVALID")
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise ExtractedError("EXTRACTED_DATE_INVALID") from None
    if parsed.isoformat() != value:
        raise ExtractedError("EXTRACTED_DATE_INVALID")
    return value


def _task_fields(manifest: Mapping[str, Any]) -> tuple[str, str, str]:
    values = (
        manifest.get("dataset_id"),
        manifest.get("provider_id"),
        manifest.get("acquisition_route"),
    )
    if any(not isinstance(value, str) for value in values):
        raise ExtractedError("EXTRACTED_MANIFEST_INVALID")
    try:
        for value in values:
            contract.check(value, "id")
    except ValueError:
        raise ExtractedError("EXTRACTED_MANIFEST_INVALID") from None
    return values  # type: ignore[return-value]


def observation_storage_key(row: Mapping[str, Any]) -> tuple[str, ...]:
    """Stable logical key used for delta comparison and upsert identity.

    Time-series rows include their observation period, matching the shared
    observation contract. Snapshot rows intentionally omit the capture date:
    re-observing the same unchanged snapshot on a later date is not a new
    observation, while a changed snapshot row updates the same logical key.
    """
    subject = row["subject"]
    base = (
        str(row["dataset_id"]),
        str(row["provider_id"]),
        str(row["acquisition_route"]),
        str(row["basis"]),
        str(row["frequency"]),
        str(row["unit"]),
        str(subject["kind"]),
        str(subject["namespace"]),
        str(subject["key"]),
        str(row["observation_key"]),
    )
    if row["frequency"] == _SNAPSHOT_FREQUENCY:
        return base
    observed = row["observed"]
    return (*base, str(observed["start"]), str(observed["end"]))


def stable_row_view(row: Mapping[str, Any]) -> dict[str, Any]:
    """Semantic row body for equality: ignore receipt time, raw hash and capture date."""
    def clean(value: Any) -> Any:
        if isinstance(value, dict):
            return {
                key: clean(item)
                for key, item in value.items()
                if key not in {"fetched_at", "evidence", "recorded_at"}
            }
        if isinstance(value, list):
            return [clean(item) for item in value]
        return value

    result = clean(
        {
            key: value
            for key, value in row.items()
            if key not in {"fetched_at", "evidence", "revision", "revision_status"}
        }
    )
    if row.get("frequency") == _SNAPSHOT_FREQUENCY:
        result.pop("observed", None)
    return result


def stable_row_digest(row: Mapping[str, Any]) -> str:
    return _sha256(encode(stable_row_view(row)))


def _raw_members_from_candidate(manifest: Mapping[str, Any]) -> list[dict[str, Any]]:
    raw: list[dict[str, Any]] = []
    for item in manifest.get("members", []):
        if not isinstance(item, Mapping) or item.get("role") == "normalized":
            continue
        raw.append(
            {
                "path": item["path"],
                "sha256": item["sha256"],
                "size_bytes": item["size_bytes"],
                "content_type": item["content_type"],
            }
        )
    if not raw:
        raise ExtractedError("EXTRACTED_RAW_PROVENANCE_REQUIRED")
    return sorted(raw, key=lambda item: item["path"])


def _source_urls(manifest: Mapping[str, Any]) -> list[str]:
    found: set[str] = set()
    for value in manifest.values():
        if isinstance(value, str) and value.startswith(("https://", "http://")):
            found.add(value)
    return sorted(found)


def _candidate_rows(  # noqa: C901
    candidate: CandidatePackage, registry: Mapping[str, Any]
) -> list[dict[str, Any]]:
    manifest = candidate.manifest
    normalized_member = next(
        (item for item in manifest.get("members", []) if item.get("role") == "normalized"),
        None,
    )
    if normalized_member is None:
        raise ExtractedError("EXTRACTED_NORMALIZED_MEMBER_REQUIRED")
    path = normalized_member["path"]
    normalized = candidate.members.get(path)
    if not isinstance(normalized, bytes) or not normalized:
        raise ExtractedError("EXTRACTED_NORMALIZED_MEMBER_MISSING")
    if sha256(normalized).hexdigest() != normalized_member.get("sha256"):
        raise ExtractedError("EXTRACTED_NORMALIZED_MEMBER_CHANGED")
    lines = normalized.split(b"\n")
    if lines[-1] == b"":
        lines.pop()
    if not lines or len(lines) > MAX_ROWS:
        raise ExtractedError("EXTRACTED_ROW_LIMIT")
    rows: list[dict[str, Any]] = []
    for line in lines:
        if not 0 < len(line) <= MAX_LINE_BYTES:
            raise ExtractedError("EXTRACTED_ROW_INVALID")
        try:
            row = contract.strict_json(line)
        except (TypeError, ValueError):
            raise ExtractedError("EXTRACTED_ROW_INVALID") from None
        if not isinstance(row, dict):
            raise ExtractedError("EXTRACTED_ROW_INVALID")
        try:
            contract.observation(row, dict(registry))
        except (TypeError, ValueError):
            raise ExtractedError("EXTRACTED_ROW_INVALID") from None
        rows.append(row)
    return rows


def lane_directory(
    repo: Path,
    manifest: Mapping[str, Any],
    *,
    lane: str,
) -> Path:
    dataset, provider, route = _task_fields(manifest)
    source_ref = manifest.get("source_ref")
    if not isinstance(source_ref, str):
        raise ExtractedError("EXTRACTED_MANIFEST_INVALID")
    for part in (source_ref, lane):
        try:
            contract.check(part, "id")
        except ValueError:
            raise ExtractedError("EXTRACTED_MANIFEST_INVALID") from None
    return Path(repo).joinpath("datasets", dataset, provider, route, source_ref, lane)


def batch_target_path(
    manifest: Mapping[str, Any],
    *,
    lane: str,
) -> str:
    dataset, provider, route = _task_fields(manifest)
    source_ref = manifest["source_ref"]
    batch_id = manifest["batch_id"]
    created = contract.instant(manifest["created_at"]).astimezone(UTC)
    for part in (source_ref, lane, batch_id):
        try:
            contract.check(part, "id")
        except ValueError:
            raise ExtractedError("EXTRACTED_MANIFEST_INVALID") from None
    return "/".join(
        (
            "datasets",
            dataset,
            provider,
            route,
            source_ref,
            lane,
            f"{created.year:04d}",
            f"{created.month:02d}",
            batch_id,
        )
    )


def validate_manifest(  # noqa: C901
    manifest: Any,
    registry: Mapping[str, Any],
    *,
    expected_task: tuple[str, str, str] | None = None,
    expected_source_ref: str | None = None,
) -> dict[str, Any]:
    """Validate extracted batch manifest shape and provenance without raw bytes."""
    _require(isinstance(manifest, dict), "EXTRACTED_MANIFEST_INVALID")
    if (
        manifest.get("schema_version") != EXTRACTED_SCHEMA_VERSION
        or manifest.get("format") != EXTRACTED_FORMAT
        or manifest.get("extractor_version") != EXTRACTED_FORMAT
    ):
        raise ExtractedError("EXTRACTED_MANIFEST_INVALID")
    dataset, provider, route = _task_fields(manifest)
    if expected_task is not None and (dataset, provider, route) != expected_task:
        raise ExtractedError("EXTRACTED_TASK_MISMATCH")
    source_ref = manifest.get("source_ref")
    try:
        contract.check(source_ref, "id")
    except ValueError:
        raise ExtractedError("EXTRACTED_MANIFEST_INVALID") from None
    if expected_source_ref is not None and source_ref != expected_source_ref:
        raise ExtractedError("EXTRACTED_SOURCE_REF_MISMATCH")
    if (
        manifest.get("delivery_host") != "github"
        or manifest.get("classification") != "public_eligible"
        or not isinstance(manifest.get("rights_ref"), str)
    ):
        raise ExtractedError("EXTRACTED_PUBLIC_SCOPE_INVALID")
    for key in (
        "snapshot_id",
        "batch_id",
        "base_id",
        "lineage_group",
        "collector_version",
        "mapping_version",
        "normalization_version",
        "selection_policy_version",
        "frequency",
        "unit",
        "basis",
    ):
        try:
            contract.check(manifest.get(key), "id")
        except ValueError:
            raise ExtractedError("EXTRACTED_MANIFEST_INVALID") from None
    if manifest["snapshot_id"] != manifest["batch_id"]:
        raise ExtractedError("EXTRACTED_BATCH_ID_INVALID")
    if manifest.get("published_at") is not None:
        raise ExtractedError("EXTRACTED_PUBLICATION_FIELD_INVALID")
    _valid_timestamp(manifest.get("created_at"))
    if manifest.get("fetched_at") is not None:
        _valid_timestamp(manifest.get("fetched_at"))
    try:
        collector_commit = manifest.get("collector_commit")
        contract.check(collector_commit, "commit")
    except ValueError:
        raise ExtractedError("EXTRACTED_MANIFEST_INVALID") from None
    config = registry.get("dataset_fields", {}).get(dataset)
    if not isinstance(config, list) or len(config) < 6:
        raise ExtractedError("EXTRACTED_REGISTRY_INVALID")
    for key, index in (("frequency", 1), ("unit", 2), ("basis", 3)):
        if manifest[key] not in str(config[index]).split():
            raise ExtractedError("EXTRACTED_MANIFEST_INVALID")
    kind = manifest.get("kind")
    if kind not in {"baseline", "delta", "correction"}:
        raise ExtractedError("EXTRACTED_MANIFEST_INVALID")
    sequence = manifest.get("sequence")
    if type(sequence) is not int or sequence < 0:
        raise ExtractedError("EXTRACTED_MANIFEST_INVALID")
    parent_id = manifest.get("parent_id")
    baseline = kind == "baseline"
    _require(
        baseline
        == (sequence == 0)
        == (parent_id is None)
        == (manifest["snapshot_id"] == manifest["base_id"]),
        "EXTRACTED_LINEAGE_INVALID",
    )
    if not baseline:
        try:
            contract.check(parent_id, "id")
            contract.check(manifest.get("base_id"), "id")
        except ValueError:
            raise ExtractedError("EXTRACTED_LINEAGE_INVALID") from None
        _require(parent_id != manifest["snapshot_id"], "EXTRACTED_LINEAGE_INVALID")

    members = manifest.get("members")
    if not isinstance(members, list) or len(members) != 1:
        raise ExtractedError("EXTRACTED_MEMBERS_INVALID")
    member = members[0]
    if not isinstance(member, dict):
        raise ExtractedError("EXTRACTED_MEMBERS_INVALID")
    _require(
        member.get("path") == OBSERVATIONS_FILE
        and member.get("role") == "normalized"
        and member.get("content_type") == "application/gzip"
        and isinstance(member.get("sha256"), str)
        and _SHA.fullmatch(member["sha256"]) is not None
        and type(member.get("size_bytes")) is int
        and 0 < member["size_bytes"] <= MAX_FILE_BYTES,
        "EXTRACTED_MEMBERS_INVALID",
    )

    data = manifest.get("data")
    if not isinstance(data, dict):
        raise ExtractedError("EXTRACTED_DATA_INVALID")
    _require(
        data.get("path") == OBSERVATIONS_FILE
        and data.get("content_type") == "application/gzip"
        and data.get("sha256") == member["sha256"]
        and data.get("size_bytes") == member["size_bytes"]
        and isinstance(data.get("uncompressed_sha256"), str)
        and _SHA.fullmatch(data["uncompressed_sha256"]) is not None
        and type(data.get("uncompressed_size_bytes")) is int
        and 0 < data["uncompressed_size_bytes"] <= MAX_UNCOMPRESSED_BYTES
        and type(data.get("row_count")) is int
        and 0 < data["row_count"] <= MAX_ROWS,
        "EXTRACTED_DATA_INVALID",
    )

    provenance = manifest.get("provenance")
    if not isinstance(provenance, dict) or provenance.get("raw_retained") is not False:
        raise ExtractedError("EXTRACTED_PROVENANCE_INVALID")
    raw_members = provenance.get("raw_members")
    if not isinstance(raw_members, list) or not raw_members:
        raise ExtractedError("EXTRACTED_PROVENANCE_INVALID")
    seen_raw: set[tuple[str, str, int]] = set()
    for item in raw_members:
        if not isinstance(item, dict):
            raise ExtractedError("EXTRACTED_PROVENANCE_INVALID")
        path = _safe_relative(item.get("path"), "EXTRACTED_PROVENANCE_INVALID")
        _require(
            isinstance(item.get("content_type"), str)
            and bool(item["content_type"])
            and isinstance(item.get("sha256"), str)
            and _SHA.fullmatch(item["sha256"]) is not None
            and type(item.get("size_bytes")) is int
            and 0 < item["size_bytes"],
            "EXTRACTED_PROVENANCE_INVALID",
        )
        _require("content" not in item and "bytes" not in item, "EXTRACTED_RAW_BYTES_FORBIDDEN")
        key = (path, item["sha256"], item["size_bytes"])
        _require(key not in seen_raw, "EXTRACTED_PROVENANCE_INVALID")
        seen_raw.add(key)
    urls = provenance.get("source_urls", [])
    _require(
        isinstance(urls, list)
        and all(isinstance(url, str) and url.startswith(("https://", "http://")) for url in urls),
        "EXTRACTED_PROVENANCE_INVALID",
    )

    partitions = manifest.get("partitions")
    if not isinstance(partitions, list) or len(partitions) != 1:
        raise ExtractedError("EXTRACTED_PARTITIONS_INVALID")
    part = partitions[0]
    if not isinstance(part, dict):
        raise ExtractedError("EXTRACTED_PARTITIONS_INVALID")
    for key in ("partition_id", "scope"):
        try:
            contract.check(part.get(key), "id")
        except ValueError:
            raise ExtractedError("EXTRACTED_PARTITIONS_INVALID") from None
    expected_range = part.get("expected_range")
    observed_range = part.get("observed_range")
    if not isinstance(expected_range, dict) or not isinstance(observed_range, dict):
        raise ExtractedError("EXTRACTED_PARTITIONS_INVALID")
    expected_start = _valid_day(expected_range.get("start"))
    expected_end = _valid_day(expected_range.get("end"))
    observed_start = _valid_day(observed_range.get("start"))
    observed_end = _valid_day(observed_range.get("end"))
    _require(
        expected_start <= expected_end and observed_start <= observed_end,
        "EXTRACTED_PARTITIONS_INVALID",
    )
    _require(part.get("observed_count") == data["row_count"], "EXTRACTED_PARTITIONS_INVALID")
    _require(
        part.get("state")
        in {"partial", "complete", "missing", "stale", "unavailable", "not_due", "closed"}
        and part.get("universe") in {"unknown", "verified_complete"}
        and part.get("accepted_through") is None
        and part.get("universe_evidence") is None
        and isinstance(part.get("missing"), list)
        and isinstance(part.get("covered_fields"), list)
        and isinstance(part.get("unavailable_fields"), list),
        "EXTRACTED_PARTITIONS_INVALID",
    )
    for missing in part["missing"]:
        if not isinstance(missing, dict):
            raise ExtractedError("EXTRACTED_PARTITIONS_INVALID")
        start = _valid_day(missing.get("start"))
        end = _valid_day(missing.get("end"))
        _require(expected_start <= start <= end <= expected_end, "EXTRACTED_PARTITIONS_INVALID")
    row_count = manifest.get("row_count")
    retrieved_count = manifest.get("retrieved_count")
    _require(
        type(row_count) is int
        and row_count == data["row_count"]
        and type(retrieved_count) is int
        and row_count <= retrieved_count <= MAX_ROWS,
        "EXTRACTED_PARTITIONS_INVALID",
    )
    if manifest.get("source_partitions") is not None:
        _require(isinstance(manifest["source_partitions"], list), "EXTRACTED_PARTITIONS_INVALID")
    _require(
        manifest.get("quality") in {"passed", "warning"}
        and isinstance(manifest.get("errors"), list)
        and len(manifest["errors"]) <= 10,
        "EXTRACTED_MANIFEST_INVALID",
    )
    return manifest


def _decompress_bounded(compressed: bytes, expected_size: int) -> bytes:
    if not compressed.startswith(b"\x1f\x8b"):
        raise ExtractedError("EXTRACTED_GZIP_INVALID")
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(compressed), mode="rb") as stream:
            raw = stream.read(expected_size + 1)
    except (OSError, EOFError, ValueError):
        raise ExtractedError("EXTRACTED_GZIP_INVALID") from None
    if len(raw) != expected_size:
        raise ExtractedError("EXTRACTED_GZIP_INVALID")
    return raw


def validate_batch(  # noqa: C901
    manifest: dict[str, Any],
    compressed: bytes,
    registry: Mapping[str, Any],
    *,
    expected_task: tuple[str, str, str] | None = None,
    expected_source_ref: str | None = None,
) -> ExtractedBatch:
    """Verify file hashes, gzip/JSONL bounds and every observation row."""
    validate_manifest(
        manifest,
        registry,
        expected_task=expected_task,
        expected_source_ref=expected_source_ref,
    )
    if not isinstance(compressed, bytes) or not 0 < len(compressed) <= MAX_FILE_BYTES:
        raise ExtractedError("EXTRACTED_FILE_INVALID")
    member = manifest["members"][0]
    data = manifest["data"]
    if len(compressed) != member["size_bytes"] or _sha256(compressed) != member["sha256"]:
        raise ExtractedError("EXTRACTED_FILE_HASH_MISMATCH")
    uncompressed = _decompress_bounded(compressed, data["uncompressed_size_bytes"])
    if _sha256(uncompressed) != data["uncompressed_sha256"]:
        raise ExtractedError("EXTRACTED_FILE_HASH_MISMATCH")
    if not uncompressed.endswith(b"\n"):
        raise ExtractedError("EXTRACTED_ROW_INVALID")
    lines = uncompressed[:-1].split(b"\n")
    if len(lines) != data["row_count"] or len(lines) != manifest["row_count"]:
        raise ExtractedError("EXTRACTED_ROW_COUNT_MISMATCH")
    raw_hashes = {item["sha256"] for item in manifest["provenance"]["raw_members"]}
    rows: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, ...]] = set()
    part = manifest["partitions"][0]
    min_start: str | None = None
    max_end: str | None = None
    for line in lines:
        if not 0 < len(line) <= MAX_LINE_BYTES:
            raise ExtractedError("EXTRACTED_ROW_INVALID")
        try:
            row = contract.strict_json(line)
        except (TypeError, ValueError):
            raise ExtractedError("EXTRACTED_ROW_INVALID") from None
        if not isinstance(row, dict) or encode(row) != line:
            raise ExtractedError("EXTRACTED_ROW_INVALID")
        try:
            contract.observation(row, dict(registry))
        except (TypeError, ValueError):
            raise ExtractedError("EXTRACTED_ROW_INVALID") from None
        if any(
            row[key] != manifest[key]
            for key in (
                "dataset_id",
                "provider_id",
                "acquisition_route",
                "frequency",
                "unit",
                "basis",
            )
        ):
            raise ExtractedError("EXTRACTED_ROW_MANIFEST_MISMATCH")
        if row.get("evidence") not in raw_hashes:
            raise ExtractedError("EXTRACTED_ROW_EVIDENCE_UNREFERENCED")
        revision = row.get("revision")
        if type(revision) is not int or revision < 0:
            raise ExtractedError("EXTRACTED_ROW_REVISION_INVALID")
        if (revision > 0) != (row.get("revision_status") == "corrected"):
            raise ExtractedError("EXTRACTED_ROW_REVISION_INVALID")
        if manifest["kind"] == "baseline" and revision != 0:
            raise ExtractedError("EXTRACTED_ROW_REVISION_INVALID")
        key = observation_storage_key(row)
        if key in seen_keys:
            raise ExtractedError("EXTRACTED_DUPLICATE_OBSERVATION")
        seen_keys.add(key)
        observed = row["observed"]
        start, end = observed["start"], observed["end"]
        if not (part["expected_range"]["start"] <= start <= end <= part["expected_range"]["end"]):
            raise ExtractedError("EXTRACTED_ROW_OUTSIDE_REQUEST")
        min_start = start if min_start is None or start < min_start else min_start
        max_end = end if max_end is None or end > max_end else max_end
        rows.append(row)
    if part["observed_range"] != {"start": min_start, "end": max_end}:
        raise ExtractedError("EXTRACTED_OBSERVED_RANGE_MISMATCH")
    return ExtractedBatch(
        manifest,
        tuple(rows),
        tuple(lines),
        compressed,
        uncompressed,
    )


def read_manifest(path: Path) -> dict[str, Any]:
    """Read one bounded manifest JSON document from a batch directory."""
    manifest_path = path / MANIFEST_FILE
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise ExtractedError("EXTRACTED_MANIFEST_MISSING")
    try:
        size = manifest_path.stat().st_size
        if size > MAX_MANIFEST_BYTES:
            raise ExtractedError("EXTRACTED_MANIFEST_TOO_LARGE")
        value = json.loads(manifest_path.read_bytes())
    except ExtractedError:
        raise
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        raise ExtractedError("EXTRACTED_MANIFEST_INVALID") from None
    if not isinstance(value, dict):
        raise ExtractedError("EXTRACTED_MANIFEST_INVALID")
    return value


def read_batch_directory(
    directory: Path,
    registry: Mapping[str, Any],
    *,
    expected_task: tuple[str, str, str] | None = None,
    expected_source_ref: str | None = None,
) -> ExtractedBatch:
    """Read and validate one extracted batch directory from a checkout."""
    directory = Path(directory)
    if directory.is_symlink() or not directory.is_dir():
        raise ExtractedError("EXTRACTED_BATCH_UNAVAILABLE")
    entries = sorted(item.name for item in directory.iterdir())
    if entries != sorted([MANIFEST_FILE, OBSERVATIONS_FILE]):
        raise ExtractedError("EXTRACTED_FILE_SET_INVALID")
    for name in entries:
        item = directory / name
        if item.is_symlink() or not item.is_file():
            raise ExtractedError("EXTRACTED_FILE_SET_INVALID")
    manifest = read_manifest(directory)
    payload_path = directory / OBSERVATIONS_FILE
    if payload_path.stat().st_size > MAX_FILE_BYTES:
        raise ExtractedError("EXTRACTED_FILE_INVALID")
    try:
        compressed = payload_path.read_bytes()
    except OSError:
        raise ExtractedError("EXTRACTED_FILE_INVALID") from None
    batch = validate_batch(
        manifest,
        compressed,
        registry,
        expected_task=expected_task,
        expected_source_ref=expected_source_ref,
    )
    return ExtractedBatch(
        batch.manifest,
        batch.rows,
        batch.lines,
        batch.compressed,
        batch.uncompressed,
        directory.resolve(),
    )


def _batch_directories(lane_dir: Path) -> list[Path]:
    if not lane_dir.exists():
        return []
    if lane_dir.is_symlink() or not lane_dir.is_dir():
        raise ExtractedError("EXTRACTED_LAYOUT_INVALID")
    output: list[Path] = []
    for year in sorted(lane_dir.iterdir(), key=lambda item: item.name):
        if year.is_symlink() or not year.is_dir() or not re.fullmatch(r"[0-9]{4}", year.name):
            raise ExtractedError("EXTRACTED_LAYOUT_INVALID")
        for month in sorted(year.iterdir(), key=lambda item: item.name):
            if (
                month.is_symlink()
                or not month.is_dir()
                or not re.fullmatch(r"0[1-9]|1[0-2]", month.name)
            ):
                raise ExtractedError("EXTRACTED_LAYOUT_INVALID")
            for batch in sorted(month.iterdir(), key=lambda item: item.name):
                if batch.is_symlink() or not batch.is_dir():
                    raise ExtractedError("EXTRACTED_LAYOUT_INVALID")
                output.append(batch)
    return output


def _batch_order(manifest: Mapping[str, Any]) -> tuple[int, datetime, str]:
    return (
        int(manifest.get("sequence", 0)),
        contract.instant(manifest["created_at"]),
        str(manifest["batch_id"]),
    )


def _state_from_batches(
    batches: Iterable[ExtractedBatch],
    *,
    snapshot_rows: bool,
    only_overlap: tuple[str, str] | None = None,
) -> dict[tuple[str, ...], dict[str, Any]]:
    state: dict[tuple[str, ...], dict[str, Any]] = {}
    for batch in batches:
        manifest = batch.manifest
        if only_overlap is not None and not snapshot_rows:
            observed = manifest["partitions"][0]["observed_range"]
            if observed["end"] < only_overlap[0] or observed["start"] > only_overlap[1]:
                continue
        for row in batch.rows:
            key = observation_storage_key(row)
            previous = state.get(key)
            if previous is None or int(row["revision"]) >= int(previous["revision"]):
                state[key] = row
    return state


def _latest_batch(
    batches: Sequence[ExtractedBatch],
) -> ExtractedBatch | None:
    if not batches:
        return None
    return max(batches, key=lambda item: _batch_order(item.manifest))


def load_lane_batches(
    lane_dir: Path,
    registry: Mapping[str, Any],
    *,
    expected_task: tuple[str, str, str] | None = None,
    expected_source_ref: str | None = None,
) -> list[ExtractedBatch]:
    """Read all valid extracted batches for one lane directory, oldest first."""
    batches = [
        read_batch_directory(
            directory,
            registry,
            expected_task=expected_task,
            expected_source_ref=expected_source_ref,
        )
        for directory in _batch_directories(lane_dir)
    ]
    return sorted(batches, key=lambda item: _batch_order(item.manifest))


def _gzip_bytes(raw: bytes) -> bytes:
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as stream:
        stream.write(raw)
    return buffer.getvalue()


def _derive_partition(
    candidate_part: Mapping[str, Any],
    rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    start = min(row["observed"]["start"] for row in rows)
    end = max(row["observed"]["end"] for row in rows)
    return {
        "partition_id": candidate_part["partition_id"],
        "scope": candidate_part["scope"],
        "expected_range": dict(candidate_part["expected_range"]),
        "observed_range": {"start": start, "end": end},
        "observed_count": len(rows),
        "expected_count": candidate_part.get("expected_count"),
        "missing": [dict(item) for item in candidate_part.get("missing", [])],
        "state": candidate_part.get("state", "partial"),
        "universe": candidate_part.get("universe", "unknown"),
        "universe_evidence": None,
        "covered_fields": list(candidate_part.get("covered_fields", [])),
        "unavailable_fields": list(candidate_part.get("unavailable_fields", [])),
        "accepted_through": None,
    }


def build_extracted_batch(  # noqa: C901
    candidate: CandidatePackage,
    *,
    repo: Path,
    lane: str,
    registry: Mapping[str, Any] | None = None,
) -> BuiltExtractedBatch:
    """Convert a validated public candidate into one delta extracted batch.

    Existing batches in ``repo`` are inspected read-only. When no observation
    is new or changed, ``state == "no_change"`` and no new file is produced.
    """
    registry = registry if registry is not None else load_registry()
    manifest = candidate.manifest
    dataset, provider, route = _task_fields(manifest)
    source_ref = manifest.get("source_ref")
    lane_dir = lane_directory(repo, manifest, lane=lane)
    raw_members = _raw_members_from_candidate(manifest)
    rows_in = _candidate_rows(candidate, registry)
    if not rows_in:
        raise ExtractedError("EXTRACTED_EMPTY_BATCH")
    frequencies = {row["frequency"] for row in rows_in}
    if len(frequencies) != 1:
        raise ExtractedError("EXTRACTED_MIXED_FREQUENCY")
    snapshot_rows = next(iter(frequencies)) == _SNAPSHOT_FREQUENCY

    existing_dirs = _batch_directories(lane_dir) if lane_dir.exists() else []
    existing_manifests: list[tuple[Path, dict[str, Any]]] = []
    for directory in existing_dirs:
        existing_manifest = read_manifest(directory)
        validate_manifest(
            existing_manifest,
            registry,
            expected_task=(dataset, provider, route),
            expected_source_ref=source_ref,
        )
        existing_manifests.append((directory, existing_manifest))
    existing_manifests.sort(key=lambda item: _batch_order(item[1]))

    candidate_min = min(row["observed"]["start"] for row in rows_in)
    candidate_max = max(row["observed"]["end"] for row in rows_in)
    relevant: list[ExtractedBatch] = []
    for directory, existing_manifest in existing_manifests:
        if not snapshot_rows:
            observed = existing_manifest["partitions"][0]["observed_range"]
            if observed["end"] < candidate_min or observed["start"] > candidate_max:
                continue
        relevant.append(
            read_batch_directory(
                directory,
                registry,
                expected_task=(dataset, provider, route),
                expected_source_ref=source_ref,
            )
        )
    prior_rows = _state_from_batches(relevant, snapshot_rows=snapshot_rows)

    delta: list[dict[str, Any]] = []
    for row in rows_in:
        key = observation_storage_key(row)
        prior = prior_rows.get(key)
        if prior is not None and stable_row_digest(prior) == stable_row_digest(row):
            continue
        updated = json.loads(encode(row))
        if prior is None:
            updated["revision"] = 0
            updated["revision_status"] = "unknown"
        else:
            updated["revision"] = int(prior["revision"]) + 1
            updated["revision_status"] = "corrected"
        try:
            contract.observation(updated, registry)
        except (TypeError, ValueError):
            raise ExtractedError("EXTRACTED_ROW_INVALID") from None
        delta.append(updated)
    if not delta:
        latest = existing_manifests[-1] if existing_manifests else None
        return BuiltExtractedBatch(
            "no_change",
            manifest=latest[1] if latest else None,
            existing_path=latest[0].resolve() if latest else None,
            rows=0,
        )
    delta.sort(key=observation_storage_key)
    lines = [encode(row) for row in delta]
    uncompressed = b"\n".join(lines) + b"\n"
    compressed = _gzip_bytes(uncompressed)
    if len(compressed) > MAX_FILE_BYTES or len(uncompressed) > MAX_UNCOMPRESSED_BYTES:
        raise ExtractedError("EXTRACTED_SIZE_LIMIT")
    partitions = manifest.get("partitions")
    if not isinstance(partitions, list) or not partitions:
        raise ExtractedError("EXTRACTED_PARTITIONS_INVALID")
    source_partitions = json.loads(encode(partitions))
    source_part = partitions[0]
    derived_part = _derive_partition(source_part, delta)
    latest = existing_manifests[-1][1] if existing_manifests else None
    if latest is None:
        kind = "baseline"
        sequence = 0
        parent_id = None
    else:
        kind = "delta"
        sequence = int(latest["sequence"]) + 1
        parent_id = latest["batch_id"]
    compressed_sha = _sha256(compressed)
    uncompressed_sha = _sha256(uncompressed)
    extracted_manifest: dict[str, Any] = {
        "schema_version": EXTRACTED_SCHEMA_VERSION,
        "format": EXTRACTED_FORMAT,
        "extractor_version": EXTRACTED_FORMAT,
        "dataset_id": dataset,
        "provider_id": provider,
        "acquisition_route": route,
        "source_ref": source_ref,
        "delivery_host": "github",
        "classification": "public_eligible",
        "rights_ref": manifest["rights_ref"],
        "lineage_group": manifest["lineage_group"],
        "collector_version": manifest["collector_version"],
        "collector_commit": manifest["collector_commit"],
        "mapping_version": manifest["mapping_version"],
        "normalization_version": manifest["normalization_version"],
        "selection_policy_version": manifest["selection_policy_version"],
        "created_at": manifest["created_at"],
        "fetched_at": manifest.get("fetched_at"),
        "published_at": None,
        "frequency": manifest["frequency"],
        "unit": manifest["unit"],
        "basis": manifest["basis"],
        "kind": kind,
        "sequence": sequence,
        "parent_id": parent_id,
        "members": [
            {
                "path": OBSERVATIONS_FILE,
                "sha256": compressed_sha,
                "size_bytes": len(compressed),
                "content_type": "application/gzip",
                "role": "normalized",
            }
        ],
        "data": {
            "path": OBSERVATIONS_FILE,
            "content_type": "application/gzip",
            "sha256": compressed_sha,
            "size_bytes": len(compressed),
            "uncompressed_sha256": uncompressed_sha,
            "uncompressed_size_bytes": len(uncompressed),
            "row_count": len(delta),
        },
        "partitions": [derived_part],
        "source_partitions": source_partitions,
        "row_count": len(delta),
        "retrieved_count": len(rows_in),
        "provenance": {
            "raw_retained": False,
            "raw_members": raw_members,
            "source_urls": _source_urls(manifest),
        },
        "quality": manifest.get("quality", "warning"),
        "errors": json.loads(encode(manifest.get("errors", []))),
    }
    stable_for_id = {
        key: value
        for key, value in extracted_manifest.items()
        if key not in {"snapshot_id", "base_id", *_TIMESTAMP_FIELDS}
    }
    batch_id = "extracted-" + _sha256(encode(stable_for_id))
    extracted_manifest["snapshot_id"] = batch_id
    extracted_manifest["batch_id"] = batch_id
    if latest is None:
        extracted_manifest["base_id"] = batch_id
    else:
        extracted_manifest["base_id"] = latest.get("base_id") or latest["batch_id"]
    validate_manifest(
        extracted_manifest,
        registry,
        expected_task=(dataset, provider, route),
        expected_source_ref=source_ref,
    )
    # Validate the exact bytes before returning them for publication.
    validated = validate_batch(
        extracted_manifest,
        compressed,
        registry,
        expected_task=(dataset, provider, route),
        expected_source_ref=source_ref,
    )
    return BuiltExtractedBatch(
        "published",
        manifest=validated.manifest,
        compressed=validated.compressed,
        rows=len(validated.rows),
    )


def write_extracted_batch_directory(batch: BuiltExtractedBatch, output: Path) -> Path:
    """Write ``manifest.json`` and ``observations.jsonl.gz`` to a new directory."""
    if batch.state != "published" or batch.manifest is None or batch.compressed is None:
        raise ExtractedError("EXTRACTED_EMPTY_BATCH")
    output = Path(output)
    if output.exists() or output.is_symlink():
        raise ExtractedError("EXTRACTED_OUTPUT_EXISTS")
    output.mkdir(parents=True)
    try:
        (output / MANIFEST_FILE).write_bytes(encode(batch.manifest) + b"\n")
        (output / OBSERVATIONS_FILE).write_bytes(batch.compressed)
    except OSError:
        import shutil

        shutil.rmtree(output, ignore_errors=True)
        raise ExtractedError("EXTRACTED_WRITE_FAILED") from None
    return output


__all__ = [
    "EXTRACTED_FORMAT",
    "MANIFEST_FILE",
    "OBSERVATIONS_FILE",
    "BuiltExtractedBatch",
    "ExtractedBatch",
    "ExtractedError",
    "batch_target_path",
    "build_extracted_batch",
    "lane_directory",
    "load_lane_batches",
    "observation_storage_key",
    "read_batch_directory",
    "read_manifest",
    "stable_row_digest",
    "validate_batch",
    "validate_manifest",
    "write_extracted_batch_directory",
]
