"""Bounded HTTPS acquisition. No redirects, ambient auth, or response-body logging.

Beside plain GET, fixed documented lanes include the NSE equities
corporate-action query (two approved hosts, one path and exact query pattern), the
Nifty Indices TRI page-method POST (one URL and one exact cinfo body
pattern), and the BSE forthcoming-actions query (one host/path and one exact
query pattern). None of the lanes accept credentials, resume identity,
another URL, query or method; all are single requests without retry or
redirect.
"""

import fcntl
import http.client
import json
import math
import re
import socket
import ssl
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from hashlib import sha256
from pathlib import Path
from queue import Empty, Queue
from threading import BoundedSemaphore, Event, Thread, Timer
from typing import Protocol
from urllib.parse import urlsplit

from market_data.artifacts import (
    CHUNK,
    MEMBER_LIMIT,
    ArtifactError,
    Blob,
    BlobStore,
    file_chunks,
    inspect_payload,
    unpack_zip,
)


class FetchError(ArtifactError):
    def __init__(self, code: str, *, status: int | None = None, retry_after: int | None = None):
        super().__init__(code)
        self.status, self.retry_after = status, retry_after

    @property
    def retryable(self) -> bool:
        return (
            self.status in {408, 429}
            or (self.status is not None and 500 <= self.status <= 599)
            or str(self) in {"TRANSFER_INTERRUPTED", "TRANSFER_TIMEOUT", "UPSTREAM_RATE_LIMIT"}
        )


class Response(Protocol):
    status: int

    def getheader(self, name: str) -> str | None: ...
    def read1(self, size: int) -> bytes: ...


_INVESTING_PAGE_RESPONSE_LIMIT = 32 * 1024**2


OpenResponse = Callable[[str, Mapping[str, str], float], AbstractContextManager[Response]]
OpenPostResponse = Callable[[str, Mapping[str, str], float, str], AbstractContextManager[Response]]
_CONNECT_SLOTS = BoundedSemaphore(8)


class _DeadlineExchange:
    def __init__(
        self,
        host: str,
        path: str,
        headers: Mapping[str, str],
        timeout: float,
        method: str = "GET",
        body: bytes | None = None,
    ):
        self.host, self.path, self.headers, self.timeout = host, path, headers, timeout
        self.method, self.body = method, body
        self.result: Queue[http.client.HTTPResponse | Exception] = Queue(maxsize=1)
        self.abandoned = Event()
        self.socket: socket.socket | None = None
        self.connection: http.client.HTTPSConnection | None = None
        self.handed_off = False

    def interrupt(self) -> None:
        self.abandoned.set()
        if self.socket is not None:
            try:
                self.socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def setup(self) -> None:
        try:
            connection = self.connection = http.client.HTTPSConnection(
                self.host,
                timeout=self.timeout,
            )
            connection.connect()
            if connection.sock is None:
                raise ConnectionError
            self.socket = connection.sock
            if self.abandoned.is_set():
                return
            connection.request(self.method, self.path, body=self.body, headers=self.headers)
            response = connection.getresponse()
            if self.abandoned.is_set():
                response.close()
            else:
                self.result.put(response)
        except Exception as exc:
            self.result.put(exc)
        finally:
            if self.abandoned.is_set() and self.connection is not None:
                self.connection.close()
            _CONNECT_SLOTS.release()

    def wait(self, expires: float) -> http.client.HTTPResponse:
        try:
            response = self.result.get(timeout=max(0, expires - time.monotonic()))
        except Empty:
            raise FetchError("TRANSFER_TIMEOUT") from None
        self.handed_off = True
        if time.monotonic() >= expires:
            if not isinstance(response, Exception):
                response.close()
            raise FetchError("TRANSFER_TIMEOUT")
        if isinstance(response, Exception):
            raise response
        return response


@contextmanager
def https_response(
    url: str,
    headers: Mapping[str, str],
    timeout: float,
    *,
    deadline: float | None = None,
    method: str = "GET",
    body: bytes | None = None,
) -> Iterator[Response]:
    target = urlsplit(url)
    if target.hostname is None:
        raise FetchError("UNTRUSTED_URL")
    expires = deadline if deadline is not None else time.monotonic() + timeout
    if not _CONNECT_SLOTS.acquire(blocking=False):
        raise FetchError("TRANSFER_BUSY")
    exchange = _DeadlineExchange(
        target.hostname,
        (target.path or "/") + (f"?{target.query}" if target.query else ""),
        headers,
        min(timeout, max(0.001, expires - time.monotonic())),
        method,
        body,
    )
    timer = Timer(max(0, expires - time.monotonic()), exchange.interrupt)
    timer.daemon = True
    timer.start()
    worker = Thread(target=exchange.setup, daemon=True)
    worker.start()
    try:
        with exchange.wait(expires) as response:
            yield response
    finally:
        timer.cancel()
        exchange.interrupt()
        if exchange.connection is not None and (exchange.handed_off or not worker.is_alive()):
            # On a timed-out setup the worker still owns the connection.
            exchange.connection.close()


CHROME_BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36"
)
INVESTING_PAGE_HEADERS = {
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "image/avif,image/webp,image/apng,*/*;q=0.8"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Cache-Control": "max-age=0",
    "Referer": "https://www.investing.com/rates-bonds/india-10-year-bond-yield",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "same-origin",
    "Sec-Fetch-User": "?1",
    "Upgrade-Insecure-Requests": "1",
    "User-Agent": CHROME_BROWSER_USER_AGENT,
}
FRED_CPI_HOST = "fred.stlouisfed.org"
FRED_CPI_HEADERS = {
    "Accept": "text/csv,application/csv,text/plain;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://fred.stlouisfed.org/series/INDCPIALLMINMEI",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "same-origin",
    "Sec-Fetch-User": "?1",
    "Upgrade-Insecure-Requests": "1",
    "User-Agent": CHROME_BROWSER_USER_AGENT,
}


@contextmanager
def investing_page_response(
    url: str,
    headers: Mapping[str, str],
    timeout: float,
) -> Iterator[Response]:
    """Fetch the one approved Investing.com page with Chrome impersonation.

    Response bytes remain in memory for immediate sanitization; callers must
    not persist this token-bearing HTML. Fixed browser navigation headers are
    supplied for the edge; no cookies, credentials or challenge handling are
    added.
    """
    from urllib.parse import urlsplit

    target = urlsplit(url)
    if (
        target.scheme != "https"
        or target.hostname != "www.investing.com"
        or target.netloc != "www.investing.com"
        or target.path != "/rates-bonds/india-10-year-bond-yield-historical-data"
        or target.query
        or target.fragment
    ):
        raise FetchError("UNTRUSTED_URL")
    request_headers = dict(headers) | INVESTING_PAGE_HEADERS
    with _cffi_response(url, request_headers, timeout, _INVESTING_PAGE_RESPONSE_LIMIT) as response:
        yield response


@contextmanager
def fred_cpi_response(
    url: str,
    headers: Mapping[str, str],
    timeout: float,
) -> Iterator[Response]:
    """Fetch the fixed FRED CPI CSV with Chrome negotiation and bounded memory.

    FRED's edge stalls or resets some non-browser TLS/HTTP profiles. This
    route uses the documented Chrome profile with fixed non-secret browser
    headers; it sends no cookies, credentials or retries and allows no
    alternate URL or provider fallback.
    """
    _trusted_host(url, frozenset({FRED_CPI_HOST}), package_e_query="fred_cpi")
    request_headers = dict(headers) | FRED_CPI_HEADERS
    with _cffi_response(url, request_headers, timeout, 64 * 1024) as response:
        yield response


@contextmanager
def investing_history_response(
    url: str, headers: Mapping[str, str], timeout: float
) -> Iterator[Response]:
    """Request the same public, date-filtered data used by the Investing page."""
    _trusted_host(url, frozenset({"api.investing.com"}), package_e_query="investing_10y")
    request_headers = dict(headers) | {
        "Accept": "application/json, text/plain, */*",
        "Origin": "https://www.investing.com",
        "Referer": "https://www.investing.com/",
        "domain-id": "www",
    }
    with _cffi_response(url, request_headers, timeout, 512 * 1024) as response:
        yield response


@contextmanager
def _cffi_response(
    url: str, headers: Mapping[str, str], timeout: float, limit: int
) -> Iterator[Response]:
    """Stream a bounded public response with a documented Chrome TLS profile."""
    from curl_cffi import requests as cffi_requests

    deadline = time.monotonic() + timeout
    try:
        response = cffi_requests.get(
            url,
            headers=dict(headers),
            impersonate="chrome",
            timeout=timeout,
            allow_redirects=False,
            stream=True,
        )
    except cffi_requests.errors.RequestsError:
        reason = "TRANSFER_TIMEOUT" if time.monotonic() >= deadline else "TRANSFER_INTERRUPTED"
        raise FetchError(reason) from None
    interrupter = Timer(max(0, deadline - time.monotonic()), response.close)
    interrupter.daemon = True
    interrupter.start()

    class _StreamingResponse:
        status = response.status_code

        def __init__(self) -> None:
            self._chunks = iter(response.iter_content(chunk_size=64 * 1024))
            self._buffer = bytearray()
            self._finished = False
            self._total = 0

        def getheader(self, name: str) -> str | None:
            return response.headers.get(name)

        def read1(self, size: int) -> bytes:
            if time.monotonic() >= deadline:
                raise FetchError("TRANSFER_TIMEOUT")
            while len(self._buffer) < size and not self._finished:
                try:
                    chunk = next(self._chunks)
                except StopIteration:
                    self._finished = True
                    break
                except Exception:
                    if time.monotonic() >= deadline:
                        raise FetchError("TRANSFER_TIMEOUT") from None
                    raise FetchError("TRANSFER_INTERRUPTED") from None
                if time.monotonic() >= deadline:
                    raise FetchError("TRANSFER_TIMEOUT")
                # curl_cffi does not promise iter_content chunks fit the caller's
                # read size. Retain the unread suffix up to the global cap.
                remaining = limit + 1 - self._total - len(self._buffer)
                self._buffer.extend(chunk[:remaining])
                if len(chunk) >= remaining:
                    self._finished = True
            result = bytes(self._buffer[:size])
            del self._buffer[:size]
            self._total += len(result)
            return result

    try:
        yield _StreamingResponse()
    finally:
        interrupter.cancel()
        response.close()


TRENDLYNE_HOST = "trendlyne.com"
_TRENDLYNE_RESPONSE_LIMIT = 16 * 1024**2


@contextmanager
def trendlyne_response(
    url: str, headers: Mapping[str, str], timeout: float
) -> Iterator[Response]:
    """Fetch a Trendlyne public page with a browser TLS/HTTP profile.

    The provider fronts its public pages with AWS WAF. A plain HTTP client is
    challenged even for a fixed, public navigation request. This transport uses
    the same documented Chrome profile as the Investing.com lane, adds only
    non-secret browser navigation headers, retains no cookies, and never
    attempts to solve or bypass a served challenge. A challenge response is
    surfaced as ``UPSTREAM_CHALLENGE`` by the transfer checks.
    """
    target = urlsplit(url)
    if (
        target.scheme != "https"
        or target.hostname != TRENDLYNE_HOST
        or target.netloc != TRENDLYNE_HOST
        or not target.path.startswith("/")
        or target.fragment
    ):
        raise FetchError("UNTRUSTED_URL")
    request_headers = dict(headers) | {
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://trendlyne.com/",
    }
    with _cffi_response(url, request_headers, timeout, _TRENDLYNE_RESPONSE_LIMIT) as response:
        yield response


_DEFAULT_HTTP = https_response


@contextmanager
def https_post_response(
    url: str,
    headers: Mapping[str, str],
    timeout: float,
    body: str,
    *,
    deadline: float | None = None,
) -> Iterator[Response]:
    """One bounded fixed-body POST; no retry, redirect or ambient auth."""
    with https_response(
        url, headers, timeout, deadline=deadline, method="POST", body=body.encode("utf-8")
    ) as response:
        yield response


_DEFAULT_POST_HTTP = https_post_response


@dataclass(frozen=True, slots=True)
class FetchReceipt:
    blob: Blob
    fetched_at: datetime
    host: str
    content_type: str


def retain_archive(
    store: BlobStore,
    fetched: FetchReceipt,
    expected: Mapping[str, tuple[Blob, str]],
    *,
    total_limit: int,
) -> Blob:
    """Publish a local, immutable receipt only after verifying every named member."""
    if fetched.content_type != "application/zip":
        raise FetchError("UNEXPECTED_ARCHIVE_TYPE")
    index = unpack_zip(store, fetched.blob, expected, total_limit=total_limit)
    receipt = {
        "schema_version": 1,
        "host": fetched.host,
        "fetched_at": fetched.fetched_at.isoformat(),
        "archive": {
            "sha256": fetched.blob.sha256,
            "size_bytes": fetched.blob.size,
            "content_type": fetched.content_type,
        },
        "members": [
            {
                "path": name,
                "sha256": index[name].sha256,
                "size_bytes": index[name].size,
                "content_type": expected[name][1],
            }
            for name in sorted(index)
        ],
    }
    return store.put((json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode(),))


def _header_int(value: str | None) -> int | None:
    return int(value) if value and re.fullmatch(r"[0-9]{1,12}", value) else None


def _retry_after(response: Response) -> int | None:
    value = response.getheader("Retry-After")
    if not value or len(value) > 64:
        return None
    seconds = _header_int(value)
    if seconds is not None:
        return seconds
    try:
        when = parsedate_to_datetime(value)
        if when.utcoffset() is not None:
            return max(0, math.ceil((when - datetime.now(UTC)).total_seconds()))
    except (ValueError, OverflowError):
        pass
    return None


# Two fixed documented lanes beside plain GET. The patterns are the whole
# allowed surface: callers cannot substitute another URL, query or body.
NSE_ACTIONS_HOST = "www.nseindia.com"
NSE_ACTIONS_IN_HOST = "www.nseindia.in"
NSE_ACTIONS_PATH = "/api/corporates-corporateActions"
NSE_ACTIONS_URL = f"https://{NSE_ACTIONS_HOST}{NSE_ACTIONS_PATH}"
NSE_ACTIONS_IN_URL = f"https://{NSE_ACTIONS_IN_HOST}{NSE_ACTIONS_PATH}"
# The .in mirror accepts the same fixed query with ordinary browser page
# context. These fixed headers do not add session state or bypass controls.
NSE_ACTIONS_IN_HEADERS = {
    "Referer": "https://www.nseindia.in/",
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/133.0.0.0 Safari/537.36"
    ),
}
# Reviewed fork collector route: index, both window dates, this exact order.
_NSE_ACTIONS_QUERY = re.compile(
    r"index=equities"
    r"&from_date=[0-9]{2}-[0-9]{2}-[0-9]{4}"
    r"&to_date=[0-9]{2}-[0-9]{2}-[0-9]{4}"
)
NIFTY_TRI_HOST = "www.niftyindices.com"
NIFTY_TRI_PATH = "/Backpage.aspx/getTotalReturnIndexString"
NIFTY_TRI_URL = f"https://{NIFTY_TRI_HOST}{NIFTY_TRI_PATH}"
NIFTY_TRI_FORM_PATH = "/BackPage/getTotalReturnIndexString"
NIFTY_TRI_FORM_URL = f"https://{NIFTY_TRI_HOST}{NIFTY_TRI_FORM_PATH}"
# Documented page-method body: one JSON key, fixed field order, identical
# name/indexName and dd-Mon-yyyy inclusive window dates.
_NIFTY_TRI_CINFO = re.compile(
    r"\{\"cinfo\":\"\{'name':'(?P<index>[A-Z0-9][A-Z0-9 .&-]{0,63})'"
    r",'startDate':'[0-9]{2}-[A-Z][a-z]{2}-[0-9]{4}'"
    r",'endDate':'[0-9]{2}-[A-Z][a-z]{2}-[0-9]{4}'"
    r",'indexName':'(?P=index)'\}\"\}"
)


# Reviewed BSE forthcoming-actions lane: the JSON XHR backend of the official
# corporates_act UI, documented by the trusted BseIndiaApi library. The query
# keeps this exact order: ex-date axis, empty industry filter, equity segment,
# D search flag, inclusive YYYYMMDD window. The window labels the request
# only: live evidence (2026-11-21 UTC) shows BSE may return forthcoming
# actions outside it, so it never scopes the retained rows.
BSE_ACTIONS_HOST = "api.bseindia.com"
BSE_ACTIONS_PATH = "/BseIndiaAPI/api/DefaultData/w"
BSE_ACTIONS_URL = f"https://{BSE_ACTIONS_HOST}{BSE_ACTIONS_PATH}"
_BSE_ACTIONS_QUERY = re.compile(
    r"ddlcategorys=E"
    r"&ddlindustrys="
    r"&segment=0"
    r"&strSearch=D"
    r"&Fdate=[0-9]{8}"
    r"&TDate=[0-9]{8}"
)
# Fixed route headers replicating the official UI's own XHR identity (the
# top-user-agents Chrome value pinned by the trusted library). The lane
# never attaches credentials, cookies or caller-supplied headers.
BSE_ACTIONS_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.5",
    "Origin": "https://www.bseindia.com",
    "Referer": "https://www.bseindia.com/corporates/corporates_act.html",
    "Connection": "close",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36"
    ),
}


_PACKAGE_E_QUERY: dict[str, tuple[str, str | re.Pattern[str], re.Pattern[str], str]] = {
    "amfi_scheme_data": (
        "portal.amfiindia.com",
        "/DownloadSchemeData_Po.aspx",
        re.compile(r"mf=0"),
        "text/csv",
    ),
    "amfi_benchmark_debt": (
        "www.amfiindia.com",
        "/otherdata/listofbenchmarkindices",
        re.compile(r"tab=debt-schemes"),
        "text/html",
    ),
    "amfi_benchmark_equity": (
        "www.amfiindia.com",
        "/otherdata/listofbenchmarkindices",
        re.compile(r"tab=equity-schemes"),
        "text/html",
    ),
    "amfi_benchmark_equity_sectoral": (
        "www.amfiindia.com",
        "/otherdata/listofbenchmarkindices",
        re.compile(r"tab=equity-sectorial"),
        "text/html",
    ),
    "amfi_benchmark_equity_thematic": (
        "www.amfiindia.com",
        "/otherdata/listofbenchmarkindices",
        re.compile(r"tab=equity-thematic"),
        "text/html",
    ),
    "amfi_benchmark_hybrid": (
        "www.amfiindia.com",
        "/otherdata/listofbenchmarkindices",
        re.compile(r"tab=hybrid-schemes"),
        "text/html",
    ),
    "amfi_benchmark_solution": (
        "www.amfiindia.com",
        "/otherdata/listofbenchmarkindices",
        re.compile(r"tab=solution-oriented"),
        "text/html",
    ),
    "amfi_aum_years": (
        "www.amfiindia.com",
        "/api/average-aum-schemewise",
        re.compile(r"strType=Categorywise&MF_ID=0"),
        "application/json",
    ),
    "amfi_aum_periods": (
        "www.amfiindia.com",
        "/api/average-aum-schemewise",
        re.compile(r"fyId=[0-9]{1,12}&strType=Categorywise&MF_ID=0"),
        "application/json",
    ),
    "amfi_aum_schemes": (
        "www.amfiindia.com",
        "/api/average-aum-schemewise",
        re.compile(r"strType=Categorywise&fyId=[0-9]{1,12}&periodId=[0-9]{1,12}&MF_ID=0"),
        "application/json",
    ),
    "nsdl_fpi": (
        "fpi.nsdl.co.in",
        "/Reports/Yearwise.aspx",
        re.compile(r"RptType=6"),
        "text/html",
    ),
    "rbi_notice": (
        "www.rbi.org.in",
        "/Scripts/BS_PressReleaseDisplay.aspx",
        re.compile(r"prid=[1-9][0-9]{0,7}"),
        "text/html",
    ),
    "rbi_sgb_notification": (
        "www.rbi.org.in",
        "/Scripts/NotificationUser.aspx",
        re.compile(r"Id=[1-9][0-9]{0,7}"),
        "text/html",
    ),
    "fred_cpi": (
        "fred.stlouisfed.org",
        "/graph/fredgraph.csv",
        re.compile(
            r"id=INDCPIALLMINMEI&cosd=[0-9]{4}-[0-9]{2}-[0-9]{2}&coed=[0-9]{4}-[0-9]{2}-[0-9]{2}"
        ),
        "text/csv",
    ),
    "rbi_handbook": (
        "www.rbi.org.in",
        "/scripts/PublicationsView.aspx",
        re.compile(r"id=23865"),
        "text/html",
    ),
    "oecd_cpi": (
        "sdmx.oecd.org",
        "/public/rest/v1/data/OECD.SDD.TPS,DSD_PRICES@DF_PRICES_ALL,1.0/IND.M.N.CPI.IX._T.N._Z",
        re.compile(r"startPeriod=[0-9]{4}-[0-9]{2}&endPeriod=[0-9]{4}-[0-9]{2}"),
        "text/csv",
    ),
    "investing_10y": (
        "api.investing.com",
        "/api/financialdata/historical/24014",
        re.compile(
            r"start-date=[0-9]{4}-[0-9]{2}-[0-9]{2}&end-date=[0-9]{4}-[0-9]{2}-[0-9]{2}&time-frame=Daily"
            r"&add-missing-rows=false"
        ),
        "application/json",
    ),
    "mospi_cpi": (
        "api.mospi.gov.in",
        "/api/cpi/getCPIData",
        re.compile(
            r"base_year=2024&limit=10&month_code=(?:[1-9]|1[0-2])&sector_code=3"
            r"&series=Current&state_code=1&year=20[0-9]{2}"
        ),
        "application/json",
    ),
    "trendlyne_amc_index": (
        "trendlyne.com",
        "/mutual-fund/amc/101/360-one-asset-management-limited/",
        re.compile(r""),
        "text/html",
    ),
    "nse_equity_master": (
        "archives.nseindia.com",
        "/content/equities/EQUITY_L.csv",
        re.compile(r""),
        "text/csv",
    ),
    "nse_fiidii_cash": (
        "www.nseindia.in",
        "/api/fiidiiTradeReact",
        re.compile(r""),
        "application/json",
    ),
    "tigzig_scheme_master": (
        "api.tigzig.com",
        "/mf/v1/download",
        re.compile(r"format=latest"),
        "text/csv",
    ),
}


TRENDLYNE_TAB_QUERY_TEMPLATES = {
    "Equity": (
        "category=Multi+%26+Flexi-Cap&category=Large-Cap&category=Large+%26+Mid-Cap&"
        "category=Mid-Cap&category=Small-Cap&category=ELSS&category=Dividend+Yield&"
        "category=Equity+-+Sectoral&category=Contra&category=Focused+Fund&category=Value&"
        "category=RGESS&category=Equity+-+Other&plan=Regular&plan=Direct&amc={amc_id}"
    ),
    "Hybrid": (
        "category=Aggressive+Allocation&category=Arbitrage+Fund&"
        "category=Dynamic+Asset+Allocation&category=Multi+Asset+Allocation&"
        "category=Conservative+Allocation&category=Balanced+Allocation&"
        "plan=Regular&plan=Direct&amc={amc_id}"
    ),
    "Debt": (
        "category=Low+Duration&category=Short+Duration&category=Medium+Duration&"
        "category=Medium+to+Long+Duration&category=Long+Duration&category=Dynamic+Bond&"
        "category=10+yr+Government+Bond&category=Government+Bond&category=Corporate+Bond&"
        "category=Credit+Risk&category=Floating+Rate&category=Banking+%26+PSU&"
        "category=Ultra+Short+Duration&category=Liquid&category=Money+Market&"
        "category=Overnight&plan=Regular&plan=Direct&amc={amc_id}"
    ),
    "Others": (
        "category=Fund+of+Funds&category=Index+Funds&category=Global+-+Other&"
        "plan=Regular&plan=Direct&amc={amc_id}"
    ),
}


def _trendlyne_query_pattern(template: str) -> re.Pattern[str]:
    return re.compile(re.escape(template).replace(re.escape("{amc_id}"), r"[1-9][0-9]{0,8}"))


for _tab, _template in TRENDLYNE_TAB_QUERY_TEMPLATES.items():
    _PACKAGE_E_QUERY[f"trendlyne_mf_index_{_tab.lower()}"] = (
        "trendlyne.com",
        "/mutual-fund/getMFdata/",
        _trendlyne_query_pattern(_template),
        "application/json",
    )

_PACKAGE_E_QUERY["trendlyne_scheme_page"] = (
    "trendlyne.com",
    re.compile(r"/mutual-fund/nav/[1-9][0-9]{0,8}/[A-Za-z0-9][A-Za-z0-9_.-]{0,180}/"),
    re.compile(r""),
    "text/html",
)


def _trusted_host(
    url: str,
    allowed_hosts: frozenset[str],
    *,
    allow_mfapi_range: bool = False,
    allow_nse_actions_query: bool = False,
    allow_bse_actions_query: bool = False,
    nifty_tri_post: bool = False,
    allow_yahoo_chart: bool = False,
    package_e_query: str | None = None,
) -> str:
    try:
        target = urlsplit(url)
        host = target.hostname
        query = _PACKAGE_E_QUERY.get(package_e_query) if package_e_query is not None else None
        if (
            target.scheme == "https"
            and host is not None
            and host in allowed_hosts
            and target.netloc == host
            and target.path.startswith("/")
            and (
                (
                    not target.query
                    and not allow_nse_actions_query
                    and not allow_bse_actions_query
                    and not allow_yahoo_chart
                    and package_e_query is None
                )
                or (
                    allow_mfapi_range
                    and host == "api.mfapi.in"
                    and re.fullmatch(r"/mf/[1-9][0-9]{0,11}", target.path)
                    and re.fullmatch(
                        r"startDate=[0-9]{4}-[0-9]{2}-[0-9]{2}"
                        r"&endDate=[0-9]{4}-[0-9]{2}-[0-9]{2}",
                        target.query,
                    )
                )
                or (
                    query is not None
                    and host == query[0]
                    and (
                        target.path == query[1]
                        if isinstance(query[1], str)
                        else query[1].fullmatch(target.path) is not None
                    )
                    and query[2].fullmatch(target.query)
                )
                or (
                    allow_nse_actions_query
                    and host in {NSE_ACTIONS_HOST, NSE_ACTIONS_IN_HOST}
                    and target.path == NSE_ACTIONS_PATH
                    and _NSE_ACTIONS_QUERY.fullmatch(target.query)
                )
                or (
                    allow_bse_actions_query
                    and host == BSE_ACTIONS_HOST
                    and target.path == BSE_ACTIONS_PATH
                    and _BSE_ACTIONS_QUERY.fullmatch(target.query)
                )
                or (
                    allow_yahoo_chart
                    and host == "query1.finance.yahoo.com"
                    and re.fullmatch(
                        r"/v8/finance/chart/(?:(?:INR|EURINR|GBPINR|JPYINR)%3DX|(?:GC|SI)%3DF)",
                        target.path,
                    )
                    and re.fullmatch(
                        r"period1=[0-9]{1,12}&period2=[0-9]{1,12}&interval=1d", target.query
                    )
                )
            )
            and (
                not nifty_tri_post
                or (
                    host == NIFTY_TRI_HOST
                    and target.path in {NIFTY_TRI_PATH, NIFTY_TRI_FORM_PATH}
                    and not target.query
                )
            )
            and not target.fragment
            and all(32 < ord(c) < 127 and c != "\\" for c in url)
        ):
            return host
    except ValueError:
        pass
    raise FetchError("UNTRUSTED_URL")


def _check_response(
    response: Response, media: str, limit: int, offset: int, expected: Blob | None, etag: str | None
) -> int | None:
    waf_action = (response.getheader("x-amzn-waf-action") or "").strip().lower()
    if response.status not in {200, 206} and waf_action in {"captcha", "challenge"}:
        raise FetchError("UPSTREAM_CHALLENGE", status=response.status)
    if response.status not in {200, 206}:
        delay = _retry_after(response)
        limited = response.status == 403 and (
            delay is not None or response.getheader("X-RateLimit-Remaining") == "0"
        )
        if limited and delay is None:
            reset = _header_int(response.getheader("X-RateLimit-Reset"))
            delay = max(0, math.ceil(reset - time.time())) if reset is not None else None
        raise FetchError(
            "UPSTREAM_RATE_LIMIT" if limited and delay is not None else "UPSTREAM_STATUS",
            status=response.status,
            retry_after=delay,
        )
    if response.status != (206 if offset else 200):
        raise FetchError("RANGE_NOT_HONORED")
    if offset:
        assert expected is not None
        requested = f"bytes {offset}-{expected.size - 1}/{expected.size}"
        if response.getheader("Content-Range") != requested:
            raise FetchError("RANGE_MISMATCH")
    if etag and response.getheader("ETag") != etag:
        raise FetchError("OBJECT_CHANGED")
    content_type = (response.getheader("Content-Type") or "").split(";", 1)[0]
    content_type = content_type.strip().lower()
    # FRED's fredgraph.csv route currently labels CSV as application/csv.
    # Accept that standard alias with the same CSV payload inspection.
    accepted_media = {media, "application/csv"} if media == "text/csv" else {media}
    if content_type not in accepted_media:
        raise FetchError("CONTENT_TYPE")
    if response.getheader("Content-Encoding") not in (None, "identity"):
        raise FetchError("CONTENT_ENCODING")
    raw_length = response.getheader("Content-Length")
    length = _header_int(raw_length)
    if raw_length is not None and (
        length is None or not 0 < length <= limit or (expected and length != limit)
    ):
        raise FetchError("CONTENT_LENGTH")
    return limit if expected else length


RBI_REFERENCE_RATE_URL = "https://www.rbi.org.in/scripts/ReferenceRateArchive.aspx"
RBI_POLICY_INDEX_URL = "https://www.rbi.org.in/Scripts/Annualpolicy.aspx"


class Downloader:
    def __init__(
        self,
        store: BlobStore,
        allowed_hosts: frozenset[str],
        *,
        open_response: OpenResponse = https_response,
        open_post_response: OpenPostResponse = https_post_response,
    ):
        self.store = store
        self.allowed_hosts = allowed_hosts
        self.open_response = open_response
        self.open_post_response = open_post_response

    def fetch(  # noqa: C901 - one transport policy followed by fresh/resume branches
        self,
        url: str,
        media: str,
        *,
        limit: int,
        validate: Callable[[Path], None],
        expected: Blob | None = None,
        etag: str | None = None,
        token: str | None = None,
        timeout: float = 30,
        total_timeout: float = 300,
        allow_mfapi_range: bool = False,
        allow_nse_actions_query: bool = False,
        allow_bse_actions_query: bool = False,
        nifty_tri_cinfo: str | None = None,
        allow_yahoo_chart: bool = False,
        package_e_query: str | None = None,
    ) -> FetchReceipt:
        """Resume only with a pinned checksum/length and a known strong ETag.

        ``allow_nse_actions_query``, ``allow_bse_actions_query`` and
        ``nifty_tri_cinfo`` select the three fixed documented lanes. They are
        mutually exclusive single requests that never take credentials, resume
        identity, an arbitrary URL, query or method; the cinfo body must match
        the documented pattern exactly. The current form URL is explicitly
        selected, never a fallback from the legacy route.
        """
        if (
            sum(
                (
                    allow_mfapi_range,
                    allow_nse_actions_query,
                    allow_bse_actions_query,
                    nifty_tri_cinfo is not None,
                    allow_yahoo_chart,
                    package_e_query is not None,
                )
            )
            > 1
        ):
            raise FetchError("INVALID_ROUTE")
        host = _trusted_host(
            url,
            self.allowed_hosts,
            allow_mfapi_range=allow_mfapi_range,
            allow_nse_actions_query=allow_nse_actions_query,
            allow_bse_actions_query=allow_bse_actions_query,
            nifty_tri_post=nifty_tri_cinfo is not None,
            allow_yahoo_chart=allow_yahoo_chart,
            package_e_query=package_e_query,
        )
        if allow_mfapi_range and (token is not None or expected is not None or etag is not None):
            raise FetchError("INVALID_MFAPI_RANGE_TRANSFER")
        if allow_nse_actions_query and (
            token is not None or expected is not None or etag is not None
        ):
            raise FetchError("INVALID_NSE_ACTION_TRANSFER")
        if allow_bse_actions_query and (
            token is not None or expected is not None or etag is not None
        ):
            raise FetchError("INVALID_BSE_ACTION_TRANSFER")
        if allow_yahoo_chart and (
            media != "application/json"
            or token is not None
            or expected is not None
            or etag is not None
        ):
            raise FetchError("INVALID_YAHOO_CHART_TRANSFER")
        if package_e_query is not None and (
            media != _PACKAGE_E_QUERY[package_e_query][3]
            or token is not None
            or expected is not None
            or etag is not None
        ):
            raise FetchError("INVALID_PACKAGE_E_TRANSFER")
        body: str | None = None
        tri_form = False
        if nifty_tri_cinfo is not None:
            if token is not None or expected is not None or etag is not None:
                raise FetchError("INVALID_NIFTY_TRI_TRANSFER")
            if _NIFTY_TRI_CINFO.fullmatch(nifty_tri_cinfo) is None:
                raise FetchError("INVALID_REQUEST_BODY")
            body = nifty_tri_cinfo
            tri_form = url == NIFTY_TRI_FORM_URL
            if media != ("text/html" if tri_form else "application/json"):
                raise FetchError("INVALID_NIFTY_TRI_TRANSFER")
        if not 0 < limit <= MEMBER_LIMIT or not 0 < timeout <= total_timeout <= 900:
            raise FetchError("INVALID_TRANSFER_LIMIT")
        if expected and expected.size > limit:
            raise FetchError("ARTIFACT_TOO_LARGE")
        if etag is not None and (
            expected is None or not re.fullmatch(r'"[\x21\x23-\x7e]{1,128}"', etag)
        ):
            raise FetchError("INVALID_RESUME_IDENTITY")
        if token is not None and not re.fullmatch(r"[A-Za-z0-9_.-]{1,1024}", token):
            raise FetchError("INVALID_CREDENTIAL")
        headers = {"Accept": media, "Accept-Encoding": "identity"}
        if package_e_query in {
            "amfi_aum_years",
            "amfi_aum_periods",
            "amfi_aum_schemes",
        }:
            headers["Referer"] = "https://www.amfiindia.com/aum-data/average-aum"
        if package_e_query is not None and package_e_query.startswith("trendlyne_"):
            headers["User-Agent"] = (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0 Safari/537.36"
            )
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        if allow_nse_actions_query and host == NSE_ACTIONS_IN_HOST:
            headers |= NSE_ACTIONS_IN_HEADERS
        if allow_bse_actions_query:
            # Fixed non-secret browser identity for the official UI's XHR
            # backend; no caller-supplied headers exist on this lane.
            headers |= BSE_ACTIONS_HEADERS
        if body is not None:
            headers["Content-Type"] = "application/json; charset=utf-8"
            headers["X-Requested-With"] = "XMLHttpRequest"
            headers["Referer"] = f"https://{NIFTY_TRI_HOST}/reports/historical-data"
            headers["User-Agent"] = (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/133.0.0.0 Safari/537.36 ArthikaMF/1.0"
            )
        deadline = time.monotonic() + total_timeout

        def check(path: Path) -> None:
            # The public form sends a JSON array mislabeled as text/html.
            # HTML, including challenge/login pages, is never retained.
            inspect_payload(path, "application/json" if tri_form else media)
            try:
                validate(path)
            except (ValueError, RecursionError, OverflowError):
                raise FetchError("INVALID_RESPONSE") from None

        if expected is None or etag is None:
            bound = expected.size if expected else limit
            with self._stream(
                url,
                media,
                headers,
                timeout,
                deadline,
                bound,
                expected=expected,
                body=body,
            ) as chunks:
                blob = self.store.put(chunks, limit=limit, expected=expected, validate=check)
        else:
            key = sha256(f"{url}\0{expected.sha256}\0{expected.size}\0{etag}".encode()).hexdigest()
            partial = self.store.root / f".partial-{key}"
            # Fixed lock stripes keep coordination files bounded. Root is private.
            lock = self.store.root / f".transfer-lock-{key[:2]}"
            with lock.open("ab") as handle:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise FetchError("TRANSFER_BUSY") from None
                blob = self._resume(
                    url, media, headers, timeout, deadline, partial, expected, etag, check
                )
        return FetchReceipt(blob, datetime.now(UTC), host, media)

    def fetch_rbi_public_form(self, url: str, body: str) -> FetchReceipt:
        """Submit to one of the two named public RBI archive forms."""
        if url not in {RBI_REFERENCE_RATE_URL, RBI_POLICY_INDEX_URL}:
            raise FetchError("UNTRUSTED_URL")
        host = _trusted_host(url, self.allowed_hosts)
        if len(body) > 512 * 1024 or not body.isascii():
            raise FetchError("INVALID_REQUEST_BODY")
        headers = {
            "Accept": "text/html",
            "Accept-Encoding": "identity",
            "Content-Type": "application/x-www-form-urlencoded",
            "Referer": url,
        }
        limit = 512 * 1024
        with self._stream(
            url, "text/html", headers, 10, time.monotonic() + 20, limit, body=body
        ) as chunks:
            blob = self.store.put(
                chunks, limit=limit, validate=lambda path: inspect_payload(path, "text/html")
            )
        return FetchReceipt(blob, datetime.now(UTC), host, "text/html")

    def _resume(
        self,
        url: str,
        media: str,
        headers: dict[str, str],
        timeout: float,
        deadline: float,
        partial: Path,
        expected: Blob,
        etag: str,
        validate: Callable[[Path], None],
    ) -> Blob:
        offset = partial.stat().st_size if partial.exists() else 0
        if offset >= expected.size:
            # A complete partial can be left by a crash after downloading the last byte.
            try:
                return self.store.put(file_chunks(partial), expected=expected, validate=validate)
            finally:
                partial.unlink(missing_ok=True)
        if offset:
            headers |= {"Range": f"bytes={offset}-", "If-Range": etag}
        else:
            headers |= {"If-Match": etag}
        try:
            with self._stream(
                url,
                media,
                headers,
                timeout,
                deadline,
                expected.size - offset,
                offset=offset,
                expected=expected,
                etag=etag,
            ) as chunks, partial.open("ab") as writer:
                for chunk in chunks:
                    writer.write(chunk)
            blob = self.store.put(file_chunks(partial), expected=expected, validate=validate)
        except (OSError, ValueError) as exc:
            if not isinstance(exc, FetchError) or not exc.retryable:
                partial.unlink(missing_ok=True)
            raise
        partial.unlink()
        return blob

    @contextmanager
    def _stream(
        self,
        url: str,
        media: str,
        headers: Mapping[str, str],
        timeout: float,
        deadline: float,
        limit: int,
        *,
        offset: int = 0,
        expected: Blob | None = None,
        etag: str | None = None,
        body: str | None = None,
    ) -> Iterator[Iterator[bytes]]:
        try:
            if body is None:
                opened = (
                    https_response(url, headers, timeout, deadline=deadline)
                    if self.open_response is _DEFAULT_HTTP
                    else self.open_response(url, headers, min(timeout, deadline - time.monotonic()))
                )
            else:
                opened = (
                    https_post_response(url, headers, timeout, body, deadline=deadline)
                    if self.open_post_response is _DEFAULT_POST_HTTP
                    else self.open_post_response(
                        url, headers, min(timeout, deadline - time.monotonic()), body
                    )
                )
            with opened as response:
                length = _check_response(response, media, limit, offset, expected, etag)
                yield self._chunks(response, deadline, limit, length)
        except ssl.SSLError:
            raise FetchError("TLS_FAILURE") from None
        except TimeoutError:
            raise FetchError("TRANSFER_TIMEOUT") from None
        except (http.client.HTTPException, ConnectionError, socket.gaierror):
            raise FetchError("TRANSFER_INTERRUPTED") from None
        except ValueError as exc:
            if isinstance(exc, ArtifactError):
                raise
            raise FetchError("INVALID_RESPONSE") from None

    @staticmethod
    def _chunks(
        response: Response, deadline: float, limit: int, expected: int | None
    ) -> Iterator[bytes]:
        size = 0
        while True:
            if time.monotonic() > deadline:
                raise FetchError("TRANSFER_TIMEOUT")
            chunk = response.read1(min(CHUNK, limit - size + 1))
            if time.monotonic() > deadline:
                raise FetchError("TRANSFER_TIMEOUT")
            if not chunk:
                break
            size += len(chunk)
            if size > limit:
                raise FetchError("ARTIFACT_TOO_LARGE")
            if expected is not None and size > expected:
                raise FetchError("CONTENT_LENGTH")
            yield chunk
        if expected is not None and size != expected:
            raise FetchError("TRANSFER_INTERRUPTED")
