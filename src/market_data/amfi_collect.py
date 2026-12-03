"""Bounded AMFI NAVAll acquisition for a separately authorized GitHub runner."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from market_data.amfi_nav import parse_navall
from market_data.amfi_nav_package import build_amfi_nav_baseline
from market_data.collector import CandidatePackage, DateRange, load_registry
from market_data.transport import Downloader

if TYPE_CHECKING:
    from market_data.artifacts import BlobStore
    from market_data.transport import OpenResponse

_HOST = "portal.amfiindia.com"
_SOURCE = f"https://{_HOST}/spages/NAVAll.txt"
_LIMIT = 32 * 1024**2


def _validate_navall(path: Path) -> None:
    parse_navall(path.read_bytes())


def collect_navall(
    store: BlobStore,
    requested: DateRange,
    *,
    collector_commit: str,
    open_response: OpenResponse,
) -> CandidatePackage:
    """Fetch one pinned endpoint into CAS and build a private review candidate.

    No publication, direct-local fallback, scheduler or credential lookup.
    The caller provides the runner transport explicitly.
    """
    downloader = Downloader(store, frozenset({_HOST}), open_response=open_response)
    receipt = downloader.fetch(
        _SOURCE,
        "text/plain",
        limit=_LIMIT,
        validate=_validate_navall,
        timeout=20,
        total_timeout=60,
    )
    raw = store.verify(receipt.blob).read_bytes()
    return build_amfi_nav_baseline(
        raw,
        requested,
        fetched_at=receipt.fetched_at,
        created_at=receipt.fetched_at,
        collector_commit=collector_commit,
        registry=load_registry(),
    )
