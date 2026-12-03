"""Immutable, verified data blobs and bounded ZIP ingestion."""

import hashlib
import os
import stat
import struct
import tempfile
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile

from market_data.contracts_v1 import safe_path

CHUNK = 64 * 1024
MEMBER_LIMIT = 512 * 1024**2 - 1
_EXTENSIONS = {
    "application/json": {".json"},
    "application/x-ndjson": {".jsonl", ".ndjson"},
    "text/csv": {".csv"},
    "text/plain": {".txt"},
    "text/html": {".html"},
    "application/vnd.apache.parquet": {".parquet"},
    "application/pdf": {".pdf"},
    "application/zip": {".zip"},
}


class ArtifactError(ValueError):
    """Stable error code; never includes upstream input."""


class MissingBlob(ArtifactError):
    pass


@dataclass(frozen=True, slots=True)
class Blob:
    sha256: str
    size: int

    def __post_init__(self) -> None:
        if (
            len(self.sha256) != 64
            or any(c not in "0123456789abcdef" for c in self.sha256)
            or type(self.size) is not int
            or not 0 < self.size <= MEMBER_LIMIT
        ):
            raise ArtifactError("INVALID_BLOB")


def file_chunks(path: Path) -> Iterable[bytes]:
    with path.open("rb") as stream:
        while chunk := stream.read(CHUNK):
            yield chunk


def inspect_payload(path: Path, media: str) -> None:
    """Check the declared format's envelope, not provider-specific semantics."""
    with path.open("rb") as stream:
        head = stream.read(CHUNK)
        if media in {"application/json", "application/x-ndjson", "text/plain", "text/csv"}:
            clean = head.removeprefix(b"\xef\xbb\xbf").lstrip()
            if not clean or clean.startswith((b"<", b"#!", b"MZ")) or b"\0" in head:
                raise ArtifactError("UNEXPECTED_PAYLOAD")
            if media.startswith("application/") and clean[:1] not in {b"{", b"["}:
                raise ArtifactError("UNEXPECTED_PAYLOAD")
        elif media == "application/vnd.apache.parquet":
            if len(head) < 12 or head[:4] != b"PAR1":
                raise ArtifactError("UNEXPECTED_PAYLOAD")
            stream.seek(-4, os.SEEK_END)
            if stream.read() != b"PAR1":
                raise ArtifactError("UNEXPECTED_PAYLOAD")
        elif media == "text/html":
            # Private document evidence only; manifest validation restricts use.
            # The envelope is never rendered or executed.
            clean = head.removeprefix(b"\xef\xbb\xbf").lstrip().lower()
            if b"\0" in head or not clean.startswith((b"<!doctype html", b"<html")):
                raise ArtifactError("UNEXPECTED_PAYLOAD")
        elif not (
            (media == "application/pdf" and head.startswith(b"%PDF-"))
            or (media == "application/zip" and head.startswith(b"PK\x03\x04"))
        ):
            raise ArtifactError("UNEXPECTED_PAYLOAD")


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def replace_checkpoint(path: Path, raw: bytes) -> None:
    """Replace a mutable receipt under the caller's lock, never a content blob."""
    fd, name = tempfile.mkstemp(prefix=".checkpoint-", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "wb") as writer:
            writer.write(raw)
            writer.flush()
            os.fsync(writer.fileno())
        os.replace(temporary, path)
        _sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


class BlobStore:
    """Private, operator-owned root; partially written files are never readable as blobs."""

    def __init__(self, root: Path):
        self.root = root
        root.mkdir(parents=True, exist_ok=True, mode=0o700)

    def _path(self, blob: Blob) -> Path:
        return self.root / blob.sha256

    def verify(self, blob: Blob) -> Path:
        path = self._path(blob)
        try:
            info = path.lstat()
        except FileNotFoundError:
            raise MissingBlob("MISSING_BLOB") from None
        if not stat.S_ISREG(info.st_mode) or info.st_size != blob.size:
            raise ArtifactError("DAMAGED_BLOB")
        digest = hashlib.sha256()
        for chunk in file_chunks(path):
            digest.update(chunk)
        if digest.hexdigest() != blob.sha256:
            raise ArtifactError("DAMAGED_BLOB")
        return path

    def put(
        self,
        chunks: Iterable[bytes],
        *,
        limit: int = MEMBER_LIMIT,
        expected: Blob | None = None,
        validate: Callable[[Path], None] | None = None,
    ) -> Blob:
        if not 0 < limit <= MEMBER_LIMIT:
            raise ArtifactError("INVALID_SIZE_LIMIT")
        if expected:
            limit = min(limit, expected.size)
        fd, name = tempfile.mkstemp(prefix=".incoming-", dir=self.root)
        temporary = Path(name)
        try:
            with os.fdopen(fd, "wb") as writer:
                digest = hashlib.sha256()
                size = 0
                for chunk in chunks:
                    size += len(chunk)
                    if size > limit:
                        raise ArtifactError("ARTIFACT_TOO_LARGE")
                    digest.update(chunk)
                    writer.write(chunk)
                writer.flush()
                os.fchmod(writer.fileno(), 0o400)
                os.fsync(writer.fileno())
            blob = Blob(digest.hexdigest(), size)
            if expected is not None and blob != expected:
                raise ArtifactError("ARTIFACT_CHECKSUM")
            if validate:
                validate(temporary)
            try:
                os.link(temporary, self._path(blob))
            except FileExistsError:
                self.verify(blob)
            _sync_directory(self.root)
            return blob
        finally:
            temporary.unlink(missing_ok=True)


def unpack_zip(
    store: BlobStore,
    archive: Blob,
    expected: Mapping[str, tuple[Blob, str]],
    *,
    total_limit: int,
    entry_limit: int = 256,
) -> dict[str, Blob]:
    """Never extract by path; return an index only after all members verify."""
    if (
        not 0 < len(expected) <= entry_limit
        or sum(b.size for b, _ in expected.values()) > total_limit
    ):
        raise ArtifactError("ARCHIVE_LIMIT")
    try:
        # Bound central directory parsing as well as decompressed output.
        if archive.size > min(total_limit, 64 * 1024**2):
            raise ArtifactError("ARCHIVE_LIMIT")
        path = store.verify(archive)
        _check_zip_index(path, archive.size, entry_limit)
        with ZipFile(path) as bundle:
            entries = bundle.infolist()
            if len(entries) != len(expected) or len(
                {i.filename.casefold() for i in entries}
            ) != len(entries):
                raise ArtifactError("ARCHIVE_LAYOUT")
            for info in entries:
                name = info.filename
                safe_path(name)
                mode = info.external_attr >> 16
                if (
                    name != info.orig_filename
                    or name not in expected
                    or stat.S_IFMT(mode) not in {0, stat.S_IFREG}
                    or mode & 0o111
                    or info.flag_bits & 1
                    or info.compress_type not in {ZIP_STORED, ZIP_DEFLATED}
                    or info.file_size > max(1, info.compress_size) * 200
                ):
                    raise ArtifactError("ARCHIVE_MEMBER")
                blob, media = expected[name]
                validate_member(name, media)
                if blob.size != info.file_size:
                    raise ArtifactError("ARCHIVE_SIZE")
            result = {}
            for info in entries:
                blob, media = expected[info.filename]
                with bundle.open(info) as reader:
                    result[info.filename] = store.put(
                        iter(lambda: reader.read(CHUNK), b""),
                        expected=blob,
                        validate=partial(inspect_payload, media=media),
                    )
            return result
    except (BadZipFile, NotImplementedError, RuntimeError, ValueError):
        raise ArtifactError("INVALID_ARCHIVE") from None


def _check_zip_index(path: Path, size: int, entry_limit: int) -> None:
    """Bound the central directory before ZipFile allocates entry metadata."""
    # Maximum legacy comment + EOCD + the ZIP64 locator immediately preceding it.
    probe = 65_535 + 22 + 20
    with path.open("rb") as stream:
        stream.seek(max(0, size - probe))
        tail = stream.read(probe)
    start = tail.rfind(b"PK\x05\x06")
    if start < 0 or len(tail) - start < 22:
        raise ArtifactError("ARCHIVE_INDEX")
    if start >= 20 and tail[start - 20 : start - 16] == b"PK\x06\x07":
        raise ArtifactError("ARCHIVE_ZIP64_UNSUPPORTED")
    disk, directory_disk, on_disk, count, directory_size, offset, comment = struct.unpack_from(
        "<4H2IH", tail, start + 4
    )
    if (
        disk != 0
        or directory_disk != 0
        or not 0 < count == on_disk <= entry_limit
        or not 0 < directory_size <= entry_limit * 4096
        or offset + directory_size != size - len(tail) + start
        or start + 22 + comment != len(tail)
    ):
        raise ArtifactError("ARCHIVE_INDEX")


def validate_member(name: str, media: str) -> None:
    safe_path(name)
    if Path(name).suffix.lower() not in _EXTENSIONS.get(media, set()):
        raise ArtifactError("MEMBER_FORMAT")
