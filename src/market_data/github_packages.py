"""Task-scoped GitHub Release publisher for verified market-data packages."""

from __future__ import annotations

import base64
import re
import tempfile
import time
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from hashlib import sha256
from time import time_ns
from typing import Any, BinaryIO, Literal
from urllib.parse import quote, urlsplit

import requests

from market_data import contracts_v1 as contract
from market_data.artifacts import CHUNK, MEMBER_LIMIT
from market_data.collector import TaskKey, load_registry
from market_data.github_proof import (
    API,
    API_PREFIX,
    ASSET_HOST,
    REPOSITORY,
    REPOSITORY_ID,
)
from market_data.packages import (
    CHAIN_LIMIT,
    PACKAGE_MEMBER_LIMIT,
    REPLAY_MEMBER_LIMIT,
    PackageError,
    Pointer,
    descriptor_key,
    encode,
    namespace,
)

API_LIMIT = 2 * 1024 * 1024
REQUEST_LIMIT = 4500
RELEASE_ASSET_LIMIT = MEMBER_LIMIT
RELEASE_ASSET_COUNT_LIMIT = PACKAGE_MEMBER_LIMIT + 2
STATE_ASSET_LIMIT = REPLAY_MEMBER_LIMIT + CHAIN_LIMIT + 2
MAX_RETRY_AFTER = 120


class GitHubPackageError(PackageError):
    """Sanitized GitHub API failure; never includes request URLs or response bodies."""

    def __init__(
        self, code: str, status: int | None = None, retry_after: int | None = None
    ) -> None:
        super().__init__(code)
        self.status = status
        self.retry_after = retry_after


@dataclass(frozen=True, slots=True)
class _AssetPin:
    tag: str
    asset_id: int
    size: int
    digest: str

    def fields(self) -> dict[str, int | str]:
        return {
            "tag": self.tag,
            "asset_id": self.asset_id,
            "size": self.size,
            "sha256": self.digest,
        }


def _positive_id(value: Any) -> int:
    if type(value) is not int or not 0 < value < 2**63:
        raise GitHubPackageError("GITHUB_BAD_NUMERIC_ID")
    return value


def _snapshot(value: Any) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,127}", value):
        raise GitHubPackageError("GITHUB_INVALID_SNAPSHOT")
    return value


def _retry_after(response: requests.Response) -> int | None:
    raw = response.headers.get("Retry-After")
    if raw is not None:
        try:
            return max(0, int(raw))
        except ValueError:
            try:
                target = parsedate_to_datetime(raw)
                if target.tzinfo is None:
                    target = target.replace(tzinfo=UTC)
                return max(0, int((target - datetime.now(UTC)).total_seconds()))
            except (TypeError, ValueError, OverflowError):
                return None
    if response.headers.get("X-RateLimit-Remaining") == "0":
        reset = response.headers.get("X-RateLimit-Reset", "")
        if reset.isdecimal():
            return max(0, int(reset) - int(time.time()))
    return None


def _body(response: requests.Response, limit: int) -> bytes:
    result = bytearray()
    try:
        for chunk in response.iter_content(CHUNK):
            if len(result) + len(chunk) > limit:
                raise GitHubPackageError("GITHUB_RESPONSE_LIMIT")
            result.extend(chunk)
    except requests.RequestException:
        raise GitHubPackageError("GITHUB_TRANSPORT") from None
    return bytes(result)


class GitHubPackageRemote:
    """Immutable per-snapshot releases with a task-specific atomic accepted ref.

    The release contains only one package. The mutable ref contains the accepted
    replay chain and its bounded asset lookup table; it is not a shared data branch.
    """

    repository = REPOSITORY

    def __init__(
        self,
        task: TaskKey,
        *,
        token: str | None,
        write: bool,
        registry: contract.Document | None = None,
        namespace_label: Literal["production", "test"] = "production",
    ) -> None:
        self.task = task
        self.scope = namespace(task)
        if namespace_label not in {"production", "test"}:
            raise GitHubPackageError("GITHUB_INVALID_NAMESPACE")
        self.namespace_label = namespace_label
        self._scope_identity = f"{namespace_label}\0{self.scope}"
        self.registry = load_registry() if registry is None else registry
        contract.route(
            self.registry,
            task.dataset_id,
            task.provider_id,
            task.acquisition_route,
        )
        if write and (
            token is None
            or not 20 <= len(token) <= 512
            or any(ord(char) < 33 or ord(char) > 126 for char in token)
        ):
            raise GitHubPackageError("GITHUB_WRITE_TOKEN_REQUIRED")
        self._token, self._write = token, write
        self._session = requests.Session()
        self._session.trust_env = False
        self._remaining = REQUEST_LIMIT
        scope_hash = sha256(self._scope_identity.encode()).hexdigest()
        self.ref = f"heads/market-data-{namespace_label}-{scope_hash[:24]}"
        self._head: Pointer | None = None
        self._head_sha: str | None = None
        self._chain: list[str] = []
        self._accepted_assets: dict[str, _AssetPin] = {}
        self._pending_assets: dict[str, _AssetPin] = {}
        self._releases: dict[str, tuple[int, str, dict[str, dict[str, Any]]]] = {}
        self._target_snapshot: str | None = None
        self._target_kind: str | None = None
        self._target_manifest_digest: str | None = None
        self._target_release: int | None = None
        self._target_tag: str | None = None
        self._target_name: str | None = None
        self._target_assets: dict[str, dict[str, Any]] = {}

        repo = self._json("GET", API_PREFIX)
        if (
            not isinstance(repo, dict)
            or repo.get("id") != REPOSITORY_ID
            or repo.get("full_name") != REPOSITORY
            or repo.get("private") is not False
        ):
            raise GitHubPackageError("GITHUB_WRONG_REPOSITORY")

    @contextmanager
    def _request(  # noqa: C901 - host checks, bounded retries and response ownership stay explicit
        self,
        method: str,
        url: str,
        *,
        raw: bytes | BinaryIO | None = None,
        media: str | None = None,
        headers: Mapping[str, str] | None = None,
        authorized: bool = True,
    ) -> Iterator[requests.Response]:
        target = urlsplit(url)
        host = target.hostname
        if (
            target.scheme != "https"
            or target.netloc != host
            or target.username is not None
            or target.password is not None
            or target.fragment
            or host not in {"api.github.com", "uploads.github.com", ASSET_HOST}
        ):
            raise GitHubPackageError("GITHUB_UNTRUSTED_HOST")
        if method != "GET" and not self._write:
            raise GitHubPackageError("GITHUB_READ_ONLY")
        request_headers = {
            "Accept-Encoding": "identity",
            "User-Agent": "arthikamf-market-data-publisher",
        }
        if headers:
            if any(name.lower() == "authorization" for name in headers):
                raise GitHubPackageError("GITHUB_INVALID_REQUEST_HEADER")
            request_headers.update(headers)
        if media:
            request_headers["Content-Type"] = media
        if authorized and self._token and host != ASSET_HOST:
            request_headers["Authorization"] = f"Bearer {self._token}"

        for attempt in range(3):
            if self._remaining <= 0:
                raise GitHubPackageError("GITHUB_REQUEST_BUDGET")
            self._remaining -= 1
            if raw is not None and not isinstance(raw, bytes):
                raw.seek(0)
            try:
                response = self._session.request(
                    method,
                    url,
                    headers=request_headers,
                    data=raw,
                    stream=True,
                    allow_redirects=False,
                    timeout=(8, 300 if method == "POST" else 45),
                )
            except requests.RequestException:
                raise GitHubPackageError("GITHUB_TRANSPORT") from None
            retry_after = _retry_after(response)
            rate_limited = response.status_code == 429 or (
                response.status_code == 403
                and (
                    response.headers.get("X-RateLimit-Remaining") == "0"
                    or "Retry-After" in response.headers
                )
            )
            retry_server = 500 <= response.status_code <= 599
            if (rate_limited or retry_server) and attempt < 2:
                wait = retry_after if retry_after is not None else 2**attempt
                response.close()
                if wait > MAX_RETRY_AFTER:
                    raise GitHubPackageError(
                        "GITHUB_RETRY_DELAY_EXCEEDS_LIMIT",
                        response.status_code,
                        wait,
                    )
                time.sleep(wait)
                continue
            if rate_limited:
                response.close()
                raise GitHubPackageError("GITHUB_RATE_LIMIT", response.status_code, retry_after)
            try:
                yield response
            finally:
                response.close()
            return
        raise GitHubPackageError("GITHUB_RETRY_LIMIT")

    def _json(self, method: str, path: str, *, data: Any = None) -> Any:
        with self._request(
            method,
            API + path,
            raw=encode(data) if data is not None else None,
            media="application/json" if data is not None else None,
            headers={"Accept": "application/vnd.github+json"},
        ) as response:
            if response.status_code not in {200, 201}:
                raise GitHubPackageError("GITHUB_API_STATUS", response.status_code)
            return contract.strict_json(_body(response, API_LIMIT))

    def _tag(self, snapshot: str) -> str:
        scoped = sha256(self._scope_identity.encode()).hexdigest()[:24]
        version = sha256(snapshot.encode()).hexdigest()
        return f"market-data-{scoped}-{version}"

    def publication_tag(self, snapshot: str) -> str:
        """Return the deterministic immutable release tag for a checked snapshot."""
        return self._tag(_snapshot(snapshot))

    def _release_name(self, snapshot: str) -> str:
        scope_hash = sha256(self._scope_identity.encode()).hexdigest()[:16]
        return f"ArthikaMF {self.namespace_label} package {scope_hash} {snapshot[:48]}"

    def _release_body(self, snapshot: str, doc: contract.Document) -> str:
        fields = self.task.fields()
        return (
            "ArthikaMF Stage 1 package. "
            f"Task: {fields['dataset_id']}/{fields['provider_id']}/"
            f"{fields['acquisition_route']}. "
            f"Source reference: {doc['source_ref']}. "
            f"Rights reference: {doc['rights_ref']}. "
            f"Snapshot: {snapshot}. "
            f"Manifest SHA-256: {sha256(encode(doc)).hexdigest()}. "
            "Only the task's accepted ref identifies an accepted replay chain."
        )

    def _release(
        self,
        snapshot: str,
        *,
        create: bool,
        doc: contract.Document | None = None,
    ) -> tuple[int, str, dict[str, dict[str, Any]]]:
        tag = self._tag(snapshot)
        if tag in self._releases:
            return self._releases[tag]
        name = self._release_name(snapshot)
        try:
            release = self._json(
                "GET",
                f"{API_PREFIX}/releases/tags/{quote(tag, safe='')}",
            )
        except GitHubPackageError as exc:
            if not create or exc.status != 404:
                raise
            if doc is None:
                raise GitHubPackageError("GITHUB_RELEASE_METADATA_REQUIRED") from None
            release = self._json(
                "POST",
                f"{API_PREFIX}/releases",
                data={
                    "tag_name": tag,
                    "target_commitish": "main",
                    "name": name,
                    "body": self._release_body(snapshot, doc),
                    "draft": False,
                    "prerelease": True,
                    "make_latest": "false",
                },
            )
        if (
            not isinstance(release, dict)
            or release.get("tag_name") != tag
            or release.get("name") != name
            or release.get("draft") is not False
            or release.get("prerelease") is not True
            or (doc is not None and release.get("body") != self._release_body(snapshot, doc))
        ):
            raise GitHubPackageError("GITHUB_WRONG_RELEASE")
        release_id = _positive_id(release.get("id"))
        assets = self._list_release_assets(release_id)
        result = (release_id, tag, assets)
        self._releases[tag] = result
        return result

    def _asset_name(self, key: str) -> str:
        prefix = f"{self.scope}/"
        if not key.startswith(prefix):
            raise GitHubPackageError("GITHUB_WRONG_TASK")
        path = key.removeprefix(prefix)
        if re.fullmatch(r"blobs/[0-9a-f]{64}", path):
            return "blob-" + path.removeprefix("blobs/")
        match = re.fullmatch(r"snapshots/([a-z0-9][a-z0-9_.-]{0,127})\.json", path)
        if match:
            return f"descriptor-{match.group(1)}.json"
        raise GitHubPackageError("GITHUB_INVALID_PACKAGE_KEY")

    def begin(self, scope: str, snapshot: str, doc: contract.Document) -> None:
        if not self._write:
            raise GitHubPackageError("GITHUB_READ_ONLY")
        snapshot = _snapshot(snapshot)
        if scope != self.scope or snapshot != doc.get("snapshot_id"):
            raise GitHubPackageError("GITHUB_WRONG_TASK")
        if any(doc.get(key) != value for key, value in self.task.fields().items()):
            raise GitHubPackageError("GITHUB_WRONG_TASK")
        if doc.get("classification") != "public_eligible" or doc.get("delivery_host") != "github":
            raise GitHubPackageError("GITHUB_PRIVATE_PACKAGE")
        if doc.get("kind") not in {"baseline", "delta", "correction"}:
            raise GitHubPackageError("GITHUB_INVALID_PACKAGE_KIND")
        manifest_digest = sha256(encode(doc)).hexdigest()
        if self._target_snapshot is not None:
            if (
                self._target_snapshot == snapshot
                and self._target_kind == doc["kind"]
                and self._target_manifest_digest == manifest_digest
            ):
                return
            raise GitHubPackageError("GITHUB_PUBLICATION_ALREADY_OPEN")
        release_id, tag, assets = self._release(snapshot, create=True, doc=doc)
        self._target_snapshot = snapshot
        self._target_kind = doc["kind"]
        self._target_manifest_digest = manifest_digest
        self._target_release = release_id
        self._target_tag = tag
        self._target_name = self._release_name(snapshot)
        self._target_assets = assets

    def _pin(self, value: Any) -> _AssetPin:
        contract.shape(
            value,
            tag="id",
            asset_id="count",
            size="count",
            sha256="sha",
        )
        tag = value["tag"]
        if not isinstance(tag, str) or not re.fullmatch(
            r"market-data-[0-9a-f]{24}-[0-9a-f]{64}", tag
        ):
            raise GitHubPackageError("GITHUB_INVALID_ASSET_TAG")
        asset_id = _positive_id(value["asset_id"])
        if type(value["size"]) is not int or not 0 < value["size"] <= RELEASE_ASSET_LIMIT:
            raise GitHubPackageError("GITHUB_INVALID_ASSET_SIZE")
        return _AssetPin(tag, asset_id, value["size"], value["sha256"])

    def create(  # noqa: C901 - one bounded upload and retry-safe asset verification flow
        self, key: str, chunks: Iterable[bytes]
    ) -> None:
        if not self._write or self._target_release is None or self._target_snapshot is None:
            raise GitHubPackageError("GITHUB_PUBLICATION_NOT_OPEN")
        name = self._asset_name(key)
        if name.startswith("descriptor-") and name != f"descriptor-{self._target_snapshot}.json":
            raise GitHubPackageError("GITHUB_WRONG_SNAPSHOT")
        if key in self._pending_assets:
            return

        with tempfile.TemporaryFile(mode="w+b") as payload:
            digest = sha256()
            size = 0
            for chunk in chunks:
                if not isinstance(chunk, bytes) or not chunk:
                    raise GitHubPackageError("GITHUB_EMPTY_OR_INVALID_ASSET")
                size += len(chunk)
                if size > RELEASE_ASSET_LIMIT:
                    raise GitHubPackageError("GITHUB_ASSET_LIMIT")
                digest.update(chunk)
                payload.write(chunk)
            actual_sha = digest.hexdigest()
            if size == 0:
                raise GitHubPackageError("GITHUB_EMPTY_OR_INVALID_ASSET")
            if name.startswith("blob-") and name.removeprefix("blob-") != actual_sha:
                raise GitHubPackageError("GITHUB_CONTENT_ADDRESS_MISMATCH")

            existing = self._target_assets.get(name)
            if existing is None:
                url = (
                    f"https://uploads.github.com{API_PREFIX}/releases/"
                    f"{self._target_release}/assets?name={quote(name, safe='')}"
                )
                with self._request(
                    "POST",
                    url,
                    raw=payload,
                    media="application/octet-stream",
                ) as response:
                    if response.status_code == 201:
                        asset = contract.strict_json(_body(response, API_LIMIT))
                    elif response.status_code == 422:
                        self._reload_target_assets()
                        asset = self._target_assets.get(name)
                        if asset is None:
                            raise GitHubPackageError("GITHUB_ASSET_CONFLICT", response.status_code)
                    else:
                        raise GitHubPackageError("GITHUB_UPLOAD_STATUS", response.status_code)
                if not isinstance(asset, dict):
                    raise GitHubPackageError("GITHUB_INVALID_ASSET")
                self._assert_asset(asset, name, self._target_release, size)
                remote_digest = asset.get("digest")
                if remote_digest is not None and remote_digest != f"sha256:{actual_sha}":
                    raise GitHubPackageError("GITHUB_ASSET_DIGEST")
                self._target_assets[name] = asset
            else:
                self._assert_asset(existing, name, self._target_release, size)
                remote_digest = existing.get("digest")
                if remote_digest is not None and remote_digest != f"sha256:{actual_sha}":
                    raise GitHubPackageError("GITHUB_ASSET_CONFLICT")

            self._pending_assets[key] = _AssetPin(
                self._target_tag or "",
                _positive_id(self._target_assets[name].get("id")),
                size,
                actual_sha,
            )

    def _reload_target_assets(self) -> None:
        if self._target_release is None:
            raise GitHubPackageError("GITHUB_PUBLICATION_NOT_OPEN")
        self._releases.pop(self._target_tag or "", None)
        release = self._json(
            "GET",
            f"{API_PREFIX}/releases/tags/{quote(self._target_tag or '', safe='')}",
        )
        if (
            not isinstance(release, dict)
            or release.get("id") != self._target_release
            or release.get("tag_name") != self._target_tag
        ):
            raise GitHubPackageError("GITHUB_WRONG_RELEASE")
        _, _, assets = self._release(
            self._target_snapshot or "",
            create=False,
        )
        self._target_assets = assets

    def _assert_asset(self, asset: dict[str, Any], name: str, release_id: int, size: int) -> None:
        asset_id = _positive_id(asset.get("id"))
        if (
            asset.get("name") != name
            or asset.get("state") != "uploaded"
            or asset.get("size") != size
            or asset.get("browser_download_url")
            != f"https://github.com/{REPOSITORY}/releases/download/"
            f"{self._tag(self._target_snapshot or '')}/{name}"
        ):
            raise GitHubPackageError("GITHUB_WRONG_ASSET")
        if self._target_release != release_id or asset_id <= 0:
            raise GitHubPackageError("GITHUB_WRONG_ASSET")

    def _lookup(self, key: str) -> _AssetPin:
        pin = self._pending_assets.get(key) or self._accepted_assets.get(key)
        if pin is None:
            raise GitHubPackageError("GITHUB_UNPINNED_ASSET")
        return pin

    def read(self, key: str) -> Iterable[bytes]:
        name = self._asset_name(key)
        pin = self._lookup(key)
        return self._read_asset(name, pin)

    def _read_asset(self, name: str, pin: _AssetPin) -> Iterator[bytes]:
        doc = self._json("GET", f"{API_PREFIX}/releases/assets/{pin.asset_id}")
        if not isinstance(doc, dict):
            raise GitHubPackageError("GITHUB_INVALID_ASSET")
        self._assert_pinned_asset(doc, name, pin)
        url = f"{API}{API_PREFIX}/releases/assets/{pin.asset_id}"
        with self._request(
            "GET",
            url,
            headers={"Accept": "application/octet-stream"},
        ) as response:
            if response.status_code == 302:
                location = response.headers.get("Location", "")
            elif response.status_code == 200:
                yield from self._verified_chunks(response, pin)
                return
            else:
                raise GitHubPackageError("GITHUB_DOWNLOAD_STATUS", response.status_code)

        target = urlsplit(location)
        if (
            target.scheme != "https"
            or target.netloc != ASSET_HOST
            or target.fragment
            or len(location) > 8192
        ):
            raise GitHubPackageError("GITHUB_UNTRUSTED_REDIRECT")
        with self._request(
            "GET",
            location,
            headers={"Accept": "application/octet-stream"},
            authorized=False,
        ) as response:
            if response.status_code != 200:
                raise GitHubPackageError("GITHUB_DOWNLOAD_STATUS", response.status_code)
            yield from self._verified_chunks(response, pin)

    def _verified_chunks(self, response: requests.Response, pin: _AssetPin) -> Iterator[bytes]:
        digest = sha256()
        size = 0
        try:
            for chunk in response.iter_content(CHUNK):
                if not chunk:
                    continue
                size += len(chunk)
                if size > pin.size:
                    raise GitHubPackageError("GITHUB_ASSET_SIZE_MISMATCH")
                digest.update(chunk)
                yield chunk
        except requests.RequestException:
            raise GitHubPackageError("GITHUB_TRANSPORT") from None
        if size != pin.size or digest.hexdigest() != pin.digest:
            raise GitHubPackageError("GITHUB_ASSET_DIGEST")

    def _assert_pinned_asset(self, asset: dict[str, Any], name: str, pin: _AssetPin) -> None:
        if (
            asset.get("id") != pin.asset_id
            or asset.get("name") != name
            or asset.get("state") != "uploaded"
            or asset.get("size") != pin.size
            or asset.get("browser_download_url")
            != f"https://github.com/{REPOSITORY}/releases/download/{pin.tag}/{name}"
        ):
            raise GitHubPackageError("GITHUB_WRONG_ASSET")

    def _list_release_assets(self, release_id: int) -> dict[str, dict[str, Any]]:
        assets: dict[str, dict[str, Any]] = {}
        for page in range(1, 5):
            listed = self._json(
                "GET",
                f"{API_PREFIX}/releases/{release_id}/assets?per_page=100&page={page}",
            )
            if not isinstance(listed, list) or len(listed) > 100:
                raise GitHubPackageError("GITHUB_INVALID_ASSET_LIST")
            for asset in listed:
                if (
                    not isinstance(asset, dict)
                    or not isinstance(asset.get("name"), str)
                    or asset["name"] in assets
                    or asset.get("state") != "uploaded"
                    or type(asset.get("size")) is not int
                    or not 0 < asset["size"] <= RELEASE_ASSET_LIMIT
                ):
                    raise GitHubPackageError("GITHUB_INVALID_ASSET")
                _positive_id(asset.get("id"))
                assets[asset["name"]] = asset
                if len(assets) > RELEASE_ASSET_COUNT_LIMIT:
                    raise GitHubPackageError("GITHUB_RELEASE_ASSET_LIMIT")
            if len(listed) < 100:
                return assets
        raise GitHubPackageError("GITHUB_RELEASE_ASSET_LIMIT")

    def head(self, scope: str) -> Pointer | None:
        if scope != self.scope:
            raise GitHubPackageError("GITHUB_WRONG_TASK")
        try:
            ref = self._json("GET", f"{API_PREFIX}/git/ref/{self.ref}?probe={time_ns()}")
        except GitHubPackageError as exc:
            if exc.status != 404:
                raise
            self._head = None
            self._head_sha = None
            self._chain = []
            self._accepted_assets = {}
            return None
        if (
            not isinstance(ref, dict)
            or ref.get("ref") != f"refs/{self.ref}"
            or not isinstance(ref.get("object"), dict)
            or ref["object"].get("type") != "commit"
        ):
            raise GitHubPackageError("GITHUB_WRONG_REFERENCE")
        commit = ref["object"].get("sha")
        if not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{40}", commit):
            raise GitHubPackageError("GITHUB_BAD_GIT_ID")
        if self._head_sha == commit:
            return self._head
        signed = self._json(
            "GET",
            f"{API_PREFIX}/contents/accepted.json?ref={quote(commit, safe='')}",
        )
        if (
            not isinstance(signed, dict)
            or signed.get("path") != "accepted.json"
            or signed.get("encoding") != "base64"
            or not isinstance(signed.get("content"), str)
        ):
            raise GitHubPackageError("GITHUB_INVALID_INDEX")
        try:
            raw = base64.b64decode(signed["content"].replace("\n", ""), validate=True)
        except (ValueError, TypeError):
            raise GitHubPackageError("GITHUB_INVALID_INDEX") from None
        state = contract.strict_json(raw)
        self._load_state(state)
        self._head_sha = commit
        return self._head

    def _load_state(self, state: Any) -> None:
        contract.shape(
            state,
            schema_version=contract.version,
            repository_id="count",
            scope="text",
            generation="count",
            snapshot="id",
            chain=contract.array("id", maximum=CHAIN_LIMIT, minimum=1),
            assets=lambda _: None,
        )
        chain = state["chain"]
        assets = state["assets"]
        if (
            state["repository_id"] != REPOSITORY_ID
            or state["scope"] != self.scope
            or state["generation"] < len(chain)
            or state["snapshot"] != chain[-1]
            or len(chain) != len(set(chain))
            or not isinstance(assets, dict)
            or len(assets) > STATE_ASSET_LIMIT
        ):
            raise GitHubPackageError("GITHUB_INVALID_INDEX")
        known_snapshots = set(chain)
        accepted: dict[str, _AssetPin] = {}
        for key, value in assets.items():
            name = self._asset_name(key)
            pin = self._pin(value)
            if pin.tag not in {self._tag(item) for item in chain}:
                raise GitHubPackageError("GITHUB_INVALID_INDEX")
            if name.startswith("descriptor-"):
                snapshot = name.removeprefix("descriptor-").removesuffix(".json")
                if snapshot not in known_snapshots or pin.tag != self._tag(snapshot):
                    raise GitHubPackageError("GITHUB_INVALID_INDEX")
            if name.startswith("blob-") and pin.digest != name.removeprefix("blob-"):
                raise GitHubPackageError("GITHUB_INVALID_INDEX")
            accepted[key] = pin
        if any(descriptor_key(self.scope, item) not in accepted for item in chain):
            raise GitHubPackageError("GITHUB_INVALID_INDEX")
        self._chain = list(chain)
        self._accepted_assets = accepted
        self._head = Pointer(state["generation"], state["snapshot"])

    def has_accepted(self, scope: str, snapshot: str) -> bool:
        if scope != self.scope:
            raise GitHubPackageError("GITHUB_WRONG_TASK")
        return snapshot in self._chain

    def advance(  # noqa: C901 - one atomic per-task accepted-pointer transition
        self, scope: str, before: Pointer | None, after: Pointer
    ) -> bool:
        if scope != self.scope or not self._write:
            raise GitHubPackageError("GITHUB_WRONG_WRITE_SCOPE")
        if (
            self._target_snapshot != after.snapshot
            or before != self._head
            or after.generation != (before.generation + 1 if before else 1)
            or self._target_kind is None
        ):
            return False
        if self._target_kind == "baseline":
            chain = [after.snapshot]
            assets = dict(self._pending_assets)
        else:
            chain = [*self._chain, after.snapshot]
            assets = self._accepted_assets | self._pending_assets
        if len(chain) > CHAIN_LIMIT or len(assets) > STATE_ASSET_LIMIT:
            raise GitHubPackageError("GITHUB_ACCEPTED_INDEX_LIMIT")
        for snapshot in chain:
            if descriptor_key(self.scope, snapshot) not in assets:
                raise GitHubPackageError("GITHUB_MISSING_ACCEPTED_DESCRIPTOR")
        payload = {
            "schema_version": 1,
            "repository_id": REPOSITORY_ID,
            "scope": scope,
            "generation": after.generation,
            "snapshot": after.snapshot,
            "chain": chain,
            "assets": {key: pin.fields() for key, pin in sorted(assets.items())},
        }
        raw = encode(payload)
        if len(raw) > API_LIMIT // 2:
            raise GitHubPackageError("GITHUB_ACCEPTED_INDEX_LIMIT")
        tree = self._json(
            "POST",
            f"{API_PREFIX}/git/trees",
            data={
                "tree": [
                    {
                        "path": "accepted.json",
                        "mode": "100644",
                        "type": "blob",
                        "content": raw.decode(),
                    }
                ]
            },
        )
        if not isinstance(tree, dict):
            raise GitHubPackageError("GITHUB_INVALID_GIT_TREE")
        tree_sha = tree.get("sha")
        if not isinstance(tree_sha, str) or not re.fullmatch(r"[0-9a-f]{40}", tree_sha):
            raise GitHubPackageError("GITHUB_BAD_GIT_ID")
        commit = self._json(
            "POST",
            f"{API_PREFIX}/git/commits",
            data={
                "message": f"Accept market-data snapshot {after.snapshot}",
                "tree": tree_sha,
                "parents": [self._head_sha] if self._head_sha else [],
                "author": {
                    "name": "ArthikaMF market-data publisher",
                    "email": "market-data@users.noreply.github.com",
                },
                "committer": {
                    "name": "ArthikaMF market-data publisher",
                    "email": "market-data@users.noreply.github.com",
                },
            },
        )
        if not isinstance(commit, dict):
            raise GitHubPackageError("GITHUB_INVALID_GIT_COMMIT")
        commit_sha = commit.get("sha")
        if not isinstance(commit_sha, str) or not re.fullmatch(r"[0-9a-f]{40}", commit_sha):
            raise GitHubPackageError("GITHUB_BAD_GIT_ID")
        try:
            ref_path = f"{API_PREFIX}/git/refs/{self.ref}"
            if before is None:
                self._json(
                    "POST",
                    f"{API_PREFIX}/git/refs",
                    data={"ref": f"refs/{self.ref}", "sha": commit_sha},
                )
            else:
                self._json(
                    "PATCH",
                    ref_path,
                    data={"sha": commit_sha, "force": False},
                )
        except GitHubPackageError as exc:
            if exc.status in {409, 422}:
                return False
            raise
        self._head = after
        self._head_sha = commit_sha
        self._chain = chain
        self._accepted_assets = assets
        self._pending_assets = {}
        self._target_snapshot = None
        self._target_kind = None
        self._target_manifest_digest = None
        self._target_release = None
        self._target_tag = None
        self._target_name = None
        self._target_assets = {}
        return True
