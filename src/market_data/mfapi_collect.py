"""Explicit, bounded MFAPI bulk and scheme-history acquisition."""

from __future__ import annotations

import re
from hashlib import sha256
from pathlib import Path
from urllib.parse import urlencode

from market_data.artifacts import BlobStore
from market_data.collector import CollectorError, DateRange
from market_data.mfapi_nav import inspect_latest, parse_history
from market_data.repair import WINDOW_LIMIT
from market_data.transport import Downloader, FetchError, FetchReceipt, OpenResponse

_HOST = "api.mfapi.in"
_BASE = f"https://{_HOST}/mf"
_LIMIT = 16 * 1024 * 1024


class MfapiCollector:
    """The caller supplies the authorized transport; no fallback or checkpoint writes."""

    def __init__(self, store: BlobStore, *, open_response: OpenResponse):
        self.store = store
        self._download = Downloader(store, frozenset({_HOST}), open_response=open_response)

    def fetch_latest(self) -> FetchReceipt:
        def validate(path: Path) -> None:
            inspect_latest(path.read_bytes())

        return self._download.fetch(
            f"{_BASE}/latest",
            "application/json",
            limit=_LIMIT,
            validate=validate,
            timeout=15,
            total_timeout=45,
        )

    def fetch_history(self, code: str, window: DateRange) -> FetchReceipt:
        if not re.fullmatch(r"[1-9][0-9]{0,11}", code):
            raise CollectorError("INVALID_MFAPI_CODE")
        if (window.end - window.start).days >= WINDOW_LIMIT:
            raise CollectorError("INVALID_MFAPI_HISTORY_WINDOW")

        def validate(path: Path) -> None:
            records = parse_history(path.read_bytes(), code)
            if any(not window.start <= day <= window.end for day in records):
                raise CollectorError("MFAPI_HISTORY_OUTSIDE_REQUEST")

        query = urlencode(
            {"startDate": window.start.isoformat(), "endDate": window.end.isoformat()}
        )
        return self._download.fetch(
            f"{_BASE}/{code}?{query}",
            "application/json",
            limit=_LIMIT,
            validate=validate,
            timeout=15,
            total_timeout=45,
            allow_mfapi_range=True,
        )

    def history_bytes(self, code: str, window: DateRange) -> bytes:
        """Adapter for the repair planner; return retained, independently verified bytes."""
        receipt = self.fetch_history(code, window)
        with self.store.verify(receipt.blob).open("rb") as source:
            raw = source.read(receipt.blob.size + 1)
        if len(raw) != receipt.blob.size or sha256(raw).hexdigest() != receipt.blob.sha256:
            raise FetchError("MFAPI_HISTORY_ARTIFACT_CHANGED")
        return raw
