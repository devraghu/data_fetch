"""Per-task v1 distribution protocol; no GitHub or database client is activated."""

import json
import re
from bisect import bisect_right
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import partial
from hashlib import sha256
from pathlib import Path
from typing import Protocol

from market_data import contracts_v1 as contract
from market_data.artifacts import Blob, BlobStore, file_chunks, inspect_payload, validate_member
from market_data.collector import TaskKey

META_LIMIT = 1024 * 1024
CHAIN_LIMIT = 128
PACKAGE_MEMBER_LIMIT = 256
REPLAY_MEMBER_LIMIT = 4096
REPLAY_BYTES_LIMIT = 4 * 1024**3
ROW_LIMIT = 100_000
LINE_LIMIT = 64 * 1024


class PackageError(ValueError):
    pass


def encode(doc: object) -> bytes:
    return json.dumps(doc, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def namespace(task: TaskKey) -> str:
    for field in task.fields().values():
        _identifier(field)
    return "/".join(task.fields().values())


def _identifier(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,127}", value):
        raise PackageError("INVALID_DISTRIBUTION_ID")
    return value


@dataclass(frozen=True, slots=True)
class Pointer:
    generation: int
    snapshot: str

    def __post_init__(self) -> None:
        if type(self.generation) is not int or not 0 < self.generation < 2**63:
            raise PackageError("INVALID_GENERATION")
        _identifier(self.snapshot)


class Reader(Protocol):
    """Repository-pinned adapter. `read` must not follow arbitrary manifest URLs."""

    @property
    def repository(self) -> str: ...
    def head(self, scope: str) -> Pointer | None: ...
    def read(self, key: str) -> Iterable[bytes]: ...


class DeliveryReader(Reader, Protocol):
    def download(self, scope: str, blob: Blob, media: str, store: BlobStore) -> None:
        """Retain one immutable asset; the caller independently verifies it."""
        ...


class Remote(Reader, Protocol):
    """Create-only objects and atomic CAS of one task-specific accepted pointer."""

    def begin(self, scope: str, snapshot: str, doc: contract.Document) -> None: ...
    def create(self, key: str, chunks: Iterable[bytes]) -> None: ...
    def advance(self, scope: str, before: Pointer | None, after: Pointer) -> bool: ...
    def has_accepted(self, scope: str, snapshot: str) -> bool: ...


def metadata(chunks: Iterable[bytes]) -> bytes:
    result = bytearray()
    for piece in chunks:
        if len(result) + len(piece) > META_LIMIT:
            raise PackageError("METADATA_LIMIT")
        result.extend(piece)
    if not result:
        raise PackageError("EMPTY_METADATA")
    return bytes(result)


def descriptor_key(scope: str, snapshot: str) -> str:
    return f"{scope}/snapshots/{_identifier(snapshot)}.json"


def blob_key(scope: str, digest: str) -> str:
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise PackageError("INVALID_DIGEST")
    return f"{scope}/blobs/{digest}"


def bind_manifest(scope: str, manifest: contract.Document, raw: bytes) -> contract.Document:
    digest = sha256(raw).hexdigest()
    return {
        "schema_version": 1,
        **{
            k: manifest[k]
            for k in ("dataset_id", "provider_id", "acquisition_route", "snapshot_id")
        },
        "manifest_path": blob_key(scope, digest),
        "manifest_sha256": digest,
    }


def check_task(doc: contract.Document, task: TaskKey) -> None:
    if any(doc.get(key) != value for key, value in task.fields().items()):
        raise PackageError("WRONG_TASK")


def discover_chain(
    read: Callable[[str], Iterable[bytes]], task: TaskKey, tip: str, registry: contract.Document
) -> list[contract.Document]:
    scope = namespace(task)
    chain: list[contract.Document] = []
    seen: set[str] = set()
    while tip:
        if tip in seen or len(chain) >= CHAIN_LIMIT:
            raise PackageError("CHAIN_LIMIT_OR_CYCLE")
        seen.add(tip)
        descriptor = contract.strict_json(metadata(read(descriptor_key(scope, tip))))
        if not isinstance(descriptor, dict):
            raise PackageError("INVALID_DESCRIPTOR")
        check_task(descriptor, task)
        if descriptor.get("snapshot_id") != tip:
            raise PackageError("WRONG_SNAPSHOT")
        digest = descriptor.get("manifest_sha256")
        if not isinstance(digest, str):
            raise PackageError("INVALID_DIGEST")
        path = blob_key(scope, digest)
        if path != descriptor.get("manifest_path"):
            raise PackageError("WRONG_MANIFEST_PATH")
        manifest = contract.descriptor(descriptor, metadata(read(path)), registry)
        if len(manifest["members"]) > PACKAGE_MEMBER_LIMIT:
            raise PackageError("MEMBER_LIMIT")
        if manifest["classification"] != "public_eligible" or manifest["delivery_host"] != "github":
            raise PackageError("NOT_PUBLIC_PACKAGE")
        chain.append(manifest)
        tip = manifest["parent_id"]
    chain.reverse()
    contract.replay(chain, registry)
    return chain


def check_replay_budget(chain: Iterable[contract.Document]) -> None:
    sizes: dict[str, int] = {}
    for doc in chain:
        if len(doc["members"]) > PACKAGE_MEMBER_LIMIT:
            raise PackageError("MEMBER_LIMIT")
        for _, blob, _, _ in members(doc):
            if sizes.setdefault(blob.sha256, blob.size) != blob.size:
                raise PackageError("INCONSISTENT_MEMBER_SIZE")
    if len(sizes) > REPLAY_MEMBER_LIMIT or sum(sizes.values()) > REPLAY_BYTES_LIMIT:
        raise PackageError("REPLAY_SIZE_LIMIT")


def members(doc: contract.Document) -> Iterable[tuple[str, Blob, str, str]]:
    for item in doc["members"]:
        name, media = item["path"], item["content_type"]
        validate_member(name, media)
        if item["role"] == "normalized" and media != "application/x-ndjson":
            raise PackageError("UNSUPPORTED_NORMALIZED_FORMAT")
        yield name, Blob(item["sha256"], item["size_bytes"]), media, item["role"]


def checked_member(store: BlobStore, blob: Blob, media: str) -> Path:
    path = store.verify(blob)
    inspect_payload(path, media)
    return path


def records(doc: contract.Document, store: BlobStore) -> Iterable[contract.Document]:
    if any(
        p["state"] == "complete"
        or p["accepted_through"] is not None
        or p["universe"] == "verified_complete"
        for p in doc["partitions"]
    ):
        raise PackageError("UNQUALIFIED_COMPLETENESS_CLAIM")
    partitions = sorted(
        (p for p in doc["partitions"] if p["observed_range"]),
        key=lambda p: p["observed_range"]["start"],
    )
    ranges = [(p["observed_range"]["start"], p["observed_range"]["end"]) for p in partitions]
    if any(left[1] >= right[0] for left, right in zip(ranges, ranges[1:])):
        raise PackageError("AMBIGUOUS_PARTITION_RANGES")
    starts = [start for start, _ in ranges]
    bounds: list[tuple[str, str] | None] = [None] * len(ranges)
    counts = [0] * len(ranges)
    rows = 0
    for _, blob, media, role in members(doc):
        path = checked_member(store, blob, media)
        if role != "normalized":
            continue
        with path.open("rb") as source:
            while raw := source.readline(LINE_LIMIT + 1):
                rows += 1
                if len(raw) > LINE_LIMIT or rows > ROW_LIMIT:
                    raise PackageError("RECORD_LIMIT")
                row = contract.strict_json(raw)
                yield row  # The contract validates the row's period before iteration resumes.
                start, end = row["observed"]["start"], row["observed"]["end"]
                i = bisect_right(starts, start) - 1
                if i < 0 or end > ranges[i][1]:
                    raise PackageError("RECORD_OUTSIDE_PARTITIONS")
                counts[i] += 1
                prior = bounds[i]
                bounds[i] = (min(prior[0], start), max(prior[1], end)) if prior else (start, end)
    if rows == 0 or any(
        count != part["observed_count"] or extent != declared
        for count, extent, declared, part in zip(counts, bounds, ranges, partitions, strict=True)
    ):
        raise PackageError("PARTITION_COVERAGE_MISMATCH")


def replay_members(
    chain: Iterable[contract.Document], store: BlobStore, registry: contract.Document
) -> contract.RevisionIndex:
    index: contract.RevisionIndex = {}
    for doc in chain:
        index = contract.verify_records(doc, records(doc, store), registry, index)
        if len(index) > ROW_LIMIT:
            raise PackageError("REPLAY_RECORD_LIMIT")
    return index


@dataclass(frozen=True, slots=True)
class PublicationGrant:
    repository: str
    task: TaskKey
    source_ref: str
    rights_ref: str


class Publisher:
    def __init__(
        self,
        remote: Remote,
        store: BlobStore,
        registry: contract.Document,
        grants: frozenset[PublicationGrant],
    ):
        self.remote, self.store, self.registry, self.grants = remote, store, registry, grants

    def publish(
        self, task: TaskKey, doc: contract.Document, *, rotate_from: str | None = None
    ) -> Pointer:
        scope = namespace(task)
        raw = metadata((encode(doc),))
        doc = contract.strict_json(raw)
        contract.manifest(doc, self.registry)
        check_task(doc, task)
        snapshot = _identifier(doc["snapshot_id"])
        self._require_grant(task, doc)
        before = self.remote.head(scope)
        descriptor = encode(bind_manifest(scope, doc, raw))
        key = descriptor_key(scope, snapshot)
        chain, already_published = self._publication_chain(
            task, doc, before, rotate_from, key, descriptor
        )
        # Retained originals are required for local publication/replay.
        check_replay_budget(chain)
        replay_members(chain, self.store, self.registry)
        if not already_published:
            self.remote.begin(scope, snapshot, doc)
        for _, blob, _, _ in members(doc):
            asset = blob_key(scope, blob.sha256)
            if not already_published:
                self.remote.create(asset, file_chunks(self.store.verify(blob)))
            self.store.put(self.remote.read(asset), expected=blob)
        if already_published:
            assert before is not None
            return before
        self._put_meta(blob_key(scope, sha256(raw).hexdigest()), raw)
        self._put_meta(key, descriptor)
        after = Pointer(1 if before is None else before.generation + 1, snapshot)
        if not self.remote.advance(scope, before, after) and self.remote.head(scope) != after:
            raise PackageError("PUBLICATION_RACE")
        return after

    def _require_grant(self, task: TaskKey, doc: contract.Document) -> None:
        if (
            doc["classification"] != "public_eligible"
            or doc["delivery_host"] != "github"
            or PublicationGrant(self.remote.repository, task, doc["source_ref"], doc["rights_ref"])
            not in self.grants
        ):
            raise PackageError("PUBLICATION_NOT_PERMITTED")

    def _publication_chain(
        self,
        task: TaskKey,
        doc: contract.Document,
        before: Pointer | None,
        rotate_from: str | None,
        key: str,
        descriptor: bytes,
    ) -> tuple[list[contract.Document], bool]:
        chain = (
            discover_chain(self.remote.read, task, before.snapshot, self.registry) if before else []
        )
        already_published = before is not None and before.snapshot == doc["snapshot_id"]
        if already_published:
            if metadata(self.remote.read(key)) != descriptor:
                raise PackageError("IMMUTABLE_CONFLICT")
        elif self.remote.has_accepted(namespace(task), doc["snapshot_id"]):
            raise PackageError("REUSED_ACCEPTED_SNAPSHOT")
        elif doc["kind"] == "baseline":
            if (before.snapshot if before else None) != rotate_from:
                raise PackageError("BASELINE_ROTATION_REQUIRES_CURRENT_TIP")
            chain = []
        elif rotate_from is not None:
            raise PackageError("INVALID_ROTATION")
        if not already_published:
            chain.append(doc)
        contract.replay(chain, self.registry)
        if len(chain) > CHAIN_LIMIT:
            raise PackageError("CHAIN_LIMIT_OR_CYCLE")
        return chain, already_published

    def _put_meta(self, key: str, raw: bytes) -> None:
        self.remote.create(key, (raw,))
        if metadata(self.remote.read(key)) != raw:
            raise PackageError("REMOTE_VERIFICATION_FAILED")


def retain_members(store: BlobStore, doc: contract.Document, supplied: Mapping[str, bytes]) -> None:
    expected = list(members(doc))
    if {name for name, _, _, _ in expected} != supplied.keys():
        raise PackageError("MEMBER_SET_MISMATCH")
    for name, blob, media, _ in expected:
        store.put(
            (supplied[name],),
            expected=blob,
            validate=partial(inspect_payload, media=media),
        )
