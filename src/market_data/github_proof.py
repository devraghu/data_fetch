"""Bounded GitHub delivery adapter for the explicitly approved synthetic proof only."""

from __future__ import annotations

import base64
import re
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from hashlib import sha256
from time import time_ns
from typing import Any
from urllib.parse import urlsplit

import requests
from urllib3.exceptions import HTTPError

from market_data import contracts_v1 as contract
from market_data.artifacts import Blob, BlobStore
from market_data.fixture import FIXTURE_TASK
from market_data.packages import PackageError, Pointer, blob_key, encode, namespace
from market_data.transport import Downloader, Response

REPOSITORY = "devraghu/data_fetch"
REPOSITORY_ID = 1289941716
SCOPE = namespace(FIXTURE_TASK)
API = "https://api.github.com"
ASSET_HOST = "release-assets.githubusercontent.com"
ASSET_LIMIT = 64 * 1024
ASSET_COUNT = 8
API_LIMIT = 128 * 1024
API_PREFIX = f"/repos/{REPOSITORY}"


class GitHubProofError(PackageError):
    def __init__(self, code: str, status: int | None = None):
        super().__init__(code)
        self.status = status


def _body(response: requests.Response, limit: int) -> bytes:
    data = bytearray()
    for chunk in response.iter_content(8192):
        if len(data) + len(chunk) > limit:
            raise GitHubProofError("GITHUB_BODY_LIMIT")
        data.extend(chunk)
    return bytes(data)


def _sha(value: Any) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{40}", value):
        raise GitHubProofError("GITHUB_BAD_GIT_ID")
    return value


def _id(value: Any) -> int:
    if type(value) is not int or not 0 < value < 2**63:
        raise GitHubProofError("GITHUB_BAD_NUMERIC_ID")
    return value


class _AssetBody:
    def __init__(self, response: requests.Response, media: str, interrupt: bool):
        self.response, self.media = response, media
        self.status = response.status_code
        self.interrupt = interrupt
        self.started = False

    def getheader(self, name: str) -> str | None:
        value = self.response.headers.get(name)
        if name == "Content-Type" and value in {"application/octet-stream", self.media}:
            return self.media
        return value

    def read1(self, size: int) -> bytes:
        if self.interrupt and self.started:
            raise ConnectionResetError
        self.started = True
        try:
            return self.response.raw.read1(min(size, 16) if self.interrupt else size)
        except (OSError, requests.RequestException, HTTPError):
            raise ConnectionResetError from None


class GitHubProofRemote:
    """One sandbox release and one synthetic task ref; a reader has no write capability."""

    repository = REPOSITORY

    def __init__(self, label: str, *, token: str | None = None, write: bool = False):
        if not re.fullmatch(r"ing1-package-a-proof-[a-z0-9-]{4,32}", label):
            raise GitHubProofError("GITHUB_INVALID_PROOF_LABEL")
        if write and (token is None or not re.fullmatch(r"[A-Za-z0-9_]{20,256}", token)):
            raise GitHubProofError("GITHUB_WRITE_TOKEN_REQUIRED")
        self.label = label
        self.ref = f"heads/{label}"
        self._token, self._write = token, write
        self._session = requests.Session()
        self._session.trust_env = False
        self._remaining = 112
        self._release: int | None = None
        self._accepted_assets: dict[str, int] = {}
        self._pending_assets: dict[str, int] = {}
        self._head: Pointer | None = None
        self._seen: set[str] = set()
        self._head_sha: str | None = None
        self._discovered = False
        self.interrupt_next_download = False
        self.resumed_ranges: list[str] = []
        repo = self._json("GET", API_PREFIX)
        if repo["id"] != REPOSITORY_ID or repo["full_name"] != REPOSITORY or repo["private"]:
            raise GitHubProofError("GITHUB_WRONG_REPOSITORY")

    @contextmanager
    def _request(
        self,
        method: str,
        url: str,
        *,
        raw: bytes | None = None,
        media: str | None = None,
        headers: Mapping[str, str] | None = None,
        authorized: bool = True,
    ) -> Iterator[requests.Response]:
        target = urlsplit(url)
        host = target.hostname
        if (
            target.scheme != "https"
            or target.netloc != host
            or host not in {"api.github.com", "uploads.github.com", ASSET_HOST}
        ):
            raise GitHubProofError("GITHUB_UNTRUSTED_HOST")
        if method != "GET" and not self._write:
            raise GitHubProofError("GITHUB_READ_ONLY")
        if self._remaining <= 0:
            raise GitHubProofError("GITHUB_REQUEST_BUDGET")
        self._remaining -= 1
        request_headers = {"Accept-Encoding": "identity", "User-Agent": "stage1-package-a-proof"}
        request_headers.update(headers or {})
        if authorized and self._token and host != ASSET_HOST:
            request_headers["Authorization"] = f"Bearer {self._token}"
        if media:
            request_headers["Content-Type"] = media
        try:
            with self._session.request(
                method,
                url,
                headers=request_headers,
                data=raw,
                stream=True,
                allow_redirects=False,
                timeout=(8, 10),
            ) as response:
                yield response
        except requests.RequestException:
            raise GitHubProofError("GITHUB_TRANSPORT") from None

    def _json(self, method: str, path: str, *, data: Any = None) -> Any:
        with self._request(
            method,
            API + path,
            raw=encode(data) if data is not None else None,
            media="application/json" if data is not None else None,
            headers={"Accept": "application/vnd.github+json"},
        ) as response:
            if response.status_code not in {200, 201}:
                status = response.status_code
                if status == 429 or (
                    status == 403
                    and (
                        response.headers.get("X-RateLimit-Remaining") == "0"
                        or "Retry-After" in response.headers
                    )
                ):
                    raise GitHubProofError("GITHUB_RATE_LIMIT", status)
                raise GitHubProofError("GITHUB_API_STATUS", status)
            return contract.strict_json(_body(response, API_LIMIT))

    def _release_id(self, *, create: bool = False) -> int:
        if self._release is None:
            try:
                doc = self._json("GET", f"{API_PREFIX}/releases/tags/{self.label}")
            except GitHubProofError as exc:
                if not create or exc.status != 404:
                    raise
                doc = self._json(
                    "POST",
                    f"{API_PREFIX}/releases",
                    data={
                        "tag_name": self.label,
                        "target_commitish": "main",
                        "name": self.label,
                        "body": "Stage 1 Package A proof: synthetic NAV only. Not market data.",
                        "draft": False,
                        "prerelease": True,
                        "make_latest": "false",
                    },
                )
            if (
                doc["tag_name"] != self.label
                or doc["name"] != self.label
                or doc["draft"]
                or not doc["prerelease"]
            ):
                raise GitHubProofError("GITHUB_WRONG_RELEASE")
            self._release = _id(doc["id"])
        return self._release

    def _key(self, key: str) -> str:
        prefix = f"{SCOPE}/"
        if not key.startswith(prefix):
            raise GitHubProofError("GITHUB_WRONG_TASK")
        path = key.removeprefix(prefix)
        if re.fullmatch(r"blobs/[0-9a-f]{64}", path):
            return "blob-" + path.removeprefix("blobs/")
        if re.fullmatch(r"snapshots/fixture-[0-9a-f]{40}\.json", path):
            return path.removeprefix("snapshots/")
        raise GitHubProofError("GITHUB_INVALID_PROOF_KEY")

    def head(self, scope: str) -> Pointer | None:
        if scope != SCOPE:
            raise GitHubProofError("GITHUB_WRONG_TASK")
        if not self._write and self._discovered:
            return self._head
        try:
            # A just-created ref can be obscured by a cached anonymous 404.
            suffix = f"?proof_probe={time_ns()}" if not self._write else ""
            ref = self._json("GET", f"{API_PREFIX}/git/ref/{self.ref}{suffix}")
        except GitHubProofError as exc:
            if exc.status != 404:
                raise
            self._discovered = True
            return None
        if ref["ref"] != f"refs/{self.ref}" or ref["object"]["type"] != "commit":
            raise GitHubProofError("GITHUB_WRONG_REFERENCE")
        commit = _sha(ref["object"]["sha"])
        if self._head_sha == commit:
            return self._head
        signed = self._json("GET", f"{API_PREFIX}/contents/accepted.json?ref={commit}")
        if signed.get("path") != "accepted.json" or signed.get("encoding") != "base64":
            raise GitHubProofError("GITHUB_INVALID_INDEX")
        state = contract.strict_json(
            base64.b64decode(signed["content"].replace("\n", ""), validate=True)
        )
        self._load_state(state)
        self._head_sha = commit
        self._discovered = True
        return self._head

    def _load_state(self, state: contract.Document) -> None:
        contract.shape(
            state,
            schema_version=contract.version,
            repository_id="count",
            scope="text",
            release_id="count",
            generation="count",
            snapshot="id",
            assets=lambda _: None,
            history=contract.array("id", maximum=ASSET_COUNT, minimum=1),
        )
        if (
            state["repository_id"] != REPOSITORY_ID
            or state["scope"] != SCOPE
            or state["release_id"] != self._release_id()
        ):
            raise GitHubProofError("GITHUB_WRONG_INDEX_IDENTITY")
        assets = state["assets"]
        if not isinstance(assets, dict) or not 0 < len(assets) <= ASSET_COUNT:
            raise GitHubProofError("GITHUB_INVALID_INDEX")
        for key, asset in assets.items():
            self._key(key)
            _id(asset)
        self._accepted_assets = assets
        self._head = Pointer(state["generation"], state["snapshot"])
        history = state["history"]
        if (
            len(history) != len(set(history))
            or len(history) != self._head.generation
            or self._head.snapshot != history[-1]
            or not self._seen <= set(history)
            or any(f"{SCOPE}/snapshots/{snapshot}.json" not in assets for snapshot in history)
        ):
            raise GitHubProofError("GITHUB_INVALID_ACCEPTED_HISTORY")
        self._seen = set(history)
        self._history = history

    def has_accepted(self, scope: str, snapshot: str) -> bool:
        if scope != SCOPE:
            raise GitHubProofError("GITHUB_WRONG_TASK")
        return snapshot in self._seen

    def begin(self, scope: str, snapshot: str, doc: contract.Document) -> None:
        """Preserve the proof adapter's fixed release and synthetic-only scope."""
        if (
            scope != SCOPE
            or snapshot != doc.get("snapshot_id")
            or doc.get("dataset_id") != FIXTURE_TASK.dataset_id
            or doc.get("provider_id") != FIXTURE_TASK.provider_id
            or doc.get("acquisition_route") != FIXTURE_TASK.acquisition_route
        ):
            raise GitHubProofError("GITHUB_WRONG_TASK")

    def _asset(self, key: str) -> contract.Document:
        name = self._key(key)
        asset = self._accepted_assets.get(key) or self._pending_assets.get(key)
        if asset is None:
            raise GitHubProofError("GITHUB_UNPINNED_ASSET")
        doc = self._json("GET", f"{API_PREFIX}/releases/assets/{asset}")
        self._assert_asset(doc, asset, name)
        return doc

    def _assert_asset(self, doc: contract.Document, asset: int, name: str) -> None:
        if (
            doc["id"] != asset
            or doc["name"] != name
            or doc["state"] != "uploaded"
            or not 0 < doc["size"] <= ASSET_LIMIT
            or doc["browser_download_url"]
            != f"https://github.com/{REPOSITORY}/releases/download/{self.label}/{name}"
        ):
            raise GitHubProofError("GITHUB_WRONG_ASSET")

    def create(self, key: str, chunks: Iterable[bytes]) -> None:
        if not self._write:
            raise GitHubProofError("GITHUB_READ_ONLY")
        name = self._key(key)
        if key in self._accepted_assets or key in self._pending_assets:
            return
        raw = bytearray()
        for chunk in chunks:
            if len(raw) + len(chunk) > ASSET_LIMIT:
                raise GitHubProofError("GITHUB_ASSET_LIMIT")
            raw.extend(chunk)
        if (
            not raw
            or len(self._accepted_assets.keys() | self._pending_assets.keys()) >= ASSET_COUNT
        ):
            raise GitHubProofError("GITHUB_ASSET_LIMIT")
        release = self._release_id(create=True)
        url = f"https://uploads.github.com{API_PREFIX}/releases/{release}/assets?name={name}"
        with self._request("POST", url, raw=bytes(raw), media="application/octet-stream") as resp:
            if resp.status_code == 201:
                doc = contract.strict_json(_body(resp, API_LIMIT))
            elif resp.status_code == 422:
                entries = self._json("GET", f"{API_PREFIX}/releases/{release}/assets?per_page=20")
                candidates = [entry for entry in entries if entry["name"] == name]
                if len(candidates) != 1:
                    raise GitHubProofError("GITHUB_ASSET_CONFLICT")
                doc = candidates[0]
            else:
                raise GitHubProofError("GITHUB_UPLOAD_STATUS", resp.status_code)
        asset = _id(doc["id"])
        self._assert_asset(doc, asset, name)
        if doc.get("digest") != "sha256:" + sha256(raw).hexdigest() or doc["size"] != len(raw):
            raise GitHubProofError("GITHUB_ASSET_CONFLICT")
        self._pending_assets[key] = asset

    @contextmanager
    def _open_asset(
        self,
        url: str,
        headers: Mapping[str, str],
        _timeout: float,
        *,
        media: str,
        interrupt: bool,
    ) -> Iterator[Response]:
        with self._request("GET", url, headers=headers) as resp:
            if resp.status_code != 302:
                yield _AssetBody(resp, media, interrupt)
                return
            location = resp.headers.get("Location", "")
        target = urlsplit(location)
        if (
            target.scheme != "https"
            or target.netloc != ASSET_HOST
            or target.fragment
            or len(location) > 8192
        ):
            raise GitHubProofError("GITHUB_UNTRUSTED_REDIRECT")
        with self._request("GET", location, headers=headers, authorized=False) as asset:
            if asset.status_code in {301, 302, 303, 307, 308}:
                raise GitHubProofError("GITHUB_UNTRUSTED_REDIRECT")
            yield _AssetBody(asset, media, interrupt)

    def read(self, key: str) -> Iterable[bytes]:
        doc = self._asset(key)
        url = f"{API}{API_PREFIX}/releases/assets/{doc['id']}"
        with self._open_asset(
            url,
            {"Accept": "application/octet-stream"},
            10,
            media="application/octet-stream",
            interrupt=False,
        ) as src:
            if src.status != 200:
                raise GitHubProofError("GITHUB_DOWNLOAD_STATUS", src.status)
            read = bytearray()
            while chunk := src.read1(8192):
                read.extend(chunk)
                if len(read) > doc["size"]:
                    raise GitHubProofError("GITHUB_ASSET_LIMIT")
        if len(read) != doc["size"] or doc.get("digest") != "sha256:" + sha256(read).hexdigest():
            raise GitHubProofError("GITHUB_ASSET_DIGEST")
        return (bytes(read),)

    def download(self, scope: str, blob: Blob, media: str, store: BlobStore) -> None:
        doc = self._asset(blob_key(scope, blob.sha256))
        if doc.get("digest") != f"sha256:{blob.sha256}" or doc["size"] != blob.size:
            raise GitHubProofError("GITHUB_ASSET_DIGEST")
        url = f"{API}{API_PREFIX}/releases/assets/{doc['id']}"
        accept = {"Accept": "application/octet-stream"}
        with self._open_asset(url, accept, 10, media=media, interrupt=False) as src:
            if src.status != 200:
                raise GitHubProofError("GITHUB_DOWNLOAD_STATUS", src.status)
            etag = src.getheader("ETag")
        if etag is None or etag.startswith("W/"):
            raise GitHubProofError("GITHUB_NO_STRONG_ASSET_IDENTITY")
        interrupt = self.interrupt_next_download
        self.interrupt_next_download = False

        @contextmanager
        def open_asset(
            pinned: str,
            headers: Mapping[str, str],
            timeout: float,
        ) -> Iterator[Response]:
            if "Range" in headers:
                self.resumed_ranges.append(headers["Range"])
            with self._open_asset(
                pinned,
                dict(headers) | accept,
                timeout,
                media=media,
                interrupt=interrupt,
            ) as src:
                yield src

        Downloader(store, frozenset({"api.github.com"}), open_response=open_asset).fetch(
            url,
            media,
            limit=blob.size,
            expected=blob,
            etag=etag,
            validate=lambda _: None,
        )

    def advance(self, scope: str, before: Pointer | None, after: Pointer) -> bool:
        if scope != SCOPE or not self._write:
            raise GitHubProofError("GITHUB_WRONG_WRITE_SCOPE")
        if before != self._head or after.generation != (before.generation + 1 if before else 1):
            return False
        accepted = self._accepted_assets | self._pending_assets
        payload = {
            "schema_version": 1,
            "repository_id": REPOSITORY_ID,
            "scope": scope,
            "release_id": self._release_id(),
            "generation": after.generation,
            "snapshot": after.snapshot,
            "assets": accepted,
            "history": [*(self._history if before else []), after.snapshot],
        }
        tree = self._json(
            "POST",
            f"{API_PREFIX}/git/trees",
            data={
                "tree": [
                    {
                        "path": "accepted.json",
                        "mode": "100644",
                        "type": "blob",
                        "content": encode(payload).decode(),
                    }
                ]
            },
        )
        commit = self._json(
            "POST",
            f"{API_PREFIX}/git/commits",
            data={
                "message": "Accept synthetic Package A delivery proof",
                "tree": _sha(tree["sha"]),
                "parents": [self._head_sha] if self._head_sha else [],
                "author": {"name": "Package A synthetic proof", "email": "proof@example.invalid"},
                "committer": {
                    "name": "Package A synthetic proof",
                    "email": "proof@example.invalid",
                },
            },
        )
        sha = _sha(commit["sha"])
        try:
            if before:
                self._json(
                    "PATCH", f"{API_PREFIX}/git/refs/{self.ref}", data={"sha": sha, "force": False}
                )
            else:
                self._json(
                    "POST", f"{API_PREFIX}/git/refs", data={"ref": f"refs/{self.ref}", "sha": sha}
                )
        except GitHubProofError as exc:
            if exc.status not in {409, 422}:
                raise
            return False
        self._load_state(payload)
        self._head_sha = sha
        return True
