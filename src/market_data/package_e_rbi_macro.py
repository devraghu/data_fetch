"""Private candidates from the RBI Handbook and Reference Rate Archive HTML."""

import re
from collections.abc import Iterator
from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlencode, urlsplit

from bs4 import BeautifulSoup, Tag

from market_data.artifacts import BlobStore
from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.contracts_v1 import Document
from market_data.package_e import build_package_e_candidate
from market_data.package_e_macro import POLICY_TASK, WIRE_DECIMAL, _policy_observation
from market_data.transport import (
    RBI_POLICY_INDEX_URL,
    RBI_REFERENCE_RATE_URL,
    Downloader,
    FetchReceipt,
    OpenPostResponse,
    OpenResponse,
    https_post_response,
    https_response,
)

HANDBOOK_SOURCE = "rbi_handbook_table_40_html"
HANDBOOK_MEMBER = "raw/rbi_handbook_table_40.html"
HANDBOOK_HISTORY_START = date(2008, 4, 1)
FX_SOURCE = "rbi_reference_rate_archive_html"
FX_MEMBER = "raw/rbi_reference_rate_archive.html"


class RbiHandbookNoChanges(ValueError):
    """The validated handbook has no effective observations in this window."""

    def __init__(self) -> None:
        super().__init__("RBI_HANDBOOK_NO_CHANGES")
FX_TASK = TaskKey("fx_rates", "rbi", "local_direct")
_HANDBOOK_HEADER = (
    "Effective Date",
    "Bank Rate",
    "Fix Range LAF Rates",
    "Standing Deposit Facility Rate",
    "Marginal Standing Facility Rate",
    "Cash Reserve Ratio",
    "Statutory Liquidity Ratio",
)
_HANDBOOK_RATES = ("bank_rate", "repo", "reverse_repo", "sdf", "msf", "crr", "slr")
_FX_PAIRS = (("USD", "1"), ("GBP", "1"), ("EUR", "1"), ("JPY", "100"))
_FX_HEADER = ("Date", *(f"{base} (INR / {amount} {base})" for base, amount in _FX_PAIRS))
_RBI_FORM_FIELDS = {"__VIEWSTATE", "__VIEWSTATEGENERATOR", "__EVENTVALIDATION"}
_GOVERNOR_STATEMENT = re.compile(r"Governor[’']s Statement\s*[,:\-]\s*(.+)")
_RBI_RELEASE_QUERY = re.compile(r"prid=([1-9][0-9]{0,7})")


def _archive_form_state(raw: bytes, form_id: str, action: str) -> dict[str, str]:
    form = BeautifulSoup(raw, "html.parser").find("form", id=form_id)
    if not isinstance(form, Tag) or form.get("action") != action:
        raise ValueError("RBI_ARCHIVE_FORM")
    hidden: dict[str, str] = {}
    for field in form.find_all("input", type="hidden"):
        name, value = field.get("name"), field.get("value")
        if isinstance(name, str) and name in _RBI_FORM_FIELDS:
            if name in hidden or not isinstance(value, str) or not value:
                raise ValueError("RBI_ARCHIVE_FORM")
            hidden[name] = value
    if not {"__VIEWSTATE", "__EVENTVALIDATION"} <= hidden.keys():
        raise ValueError("RBI_ARCHIVE_FORM")
    return hidden


def _reference_form_body(raw: bytes, window: DateRange) -> str:
    hidden = _archive_form_state(raw, "frmReferenceRateArchive", "./ReferenceRateArchive.aspx")
    return urlencode(
        hidden
        | dict(
            chkUSD="on",
            chkGBP="on",
            chkEURO="on",
            chkYEN="on",
            txtFromDate=window.start.strftime("%d/%m/%Y"),
            txtToDate=window.end.strftime("%d/%m/%Y"),
            btnSubmit=" GO ",
        )
    )


def collect_reference_fx_candidate(
    store: BlobStore,
    *,
    requested: DateRange,
    collector_commit: str,
    registry: Document,
    open_response: OpenResponse = https_response,
    open_post_response: OpenPostResponse = https_post_response,
) -> CandidatePackage:
    """Use RBI's own dated form, keeping only its returned observation page."""
    if (requested.end - requested.start).days >= 30:
        raise ValueError("RBI_FX_WINDOW")
    hosts = frozenset({"www.rbi.org.in"})
    with TemporaryDirectory(dir=store.root) as temporary:
        # The form's hidden state is needed for the request, not market evidence.
        forms = Downloader(BlobStore(Path(temporary)), hosts, open_response=open_response)
        receipt = forms.fetch(
            RBI_REFERENCE_RATE_URL,
            "text/html",
            limit=512 * 1024,
            validate=lambda path: None,
            timeout=10,
            total_timeout=20,
        )
        body = _reference_form_body(forms.store.verify(receipt.blob).read_bytes(), requested)
    downloader = Downloader(store, hosts, open_post_response=open_post_response)
    receipt = downloader.fetch_rbi_public_form(RBI_REFERENCE_RATE_URL, body)
    return build_reference_fx_candidate(
        store.verify(receipt.blob).read_bytes(),
        requested=requested,
        created_at=datetime.now(UTC),
        fetched_at=receipt.fetched_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def collect_policy_index(
    store: BlobStore,
    window: DateRange,
    *,
    open_response: OpenResponse,
    open_post_response: OpenPostResponse,
) -> tuple[FetchReceipt, ...]:
    """Fetch each RBI fiscal-year index intersecting this bounded window."""
    if (window.end - window.start).days >= 30:
        raise ValueError("RBI_POLICY_INDEX_WINDOW")
    hosts = frozenset({"www.rbi.org.in"})
    with TemporaryDirectory(dir=store.root) as temporary:
        forms = Downloader(BlobStore(Path(temporary)), hosts, open_response=open_response)
        receipt = forms.fetch(
            RBI_POLICY_INDEX_URL,
            "text/html",
            limit=512 * 1024,
            validate=lambda path: None,
            timeout=10,
            total_timeout=20,
        )
        state = _archive_form_state(
            forms.store.verify(receipt.blob).read_bytes(), "form1", "./Annualpolicy.aspx"
        )
    index = Downloader(store, hosts, open_post_response=open_post_response)
    years = sorted({day.year + (day.month >= 4) for day in (window.start, window.end)})
    return tuple(
        index.fetch_rbi_public_form(
            RBI_POLICY_INDEX_URL,
            urlencode(state | {"hdnYear": str(year), "UsrFontCntr$btn": ""}),
        )
        for year in years
    )


def discover_policy_notices(raw: bytes, window: DateRange) -> dict[date, int]:
    """Select date-labelled Governor statements; never follow HTML URLs directly."""
    soup = BeautifulSoup(raw, "html.parser")
    if soup.find(id="hdnYear") is None or "Monetary Policy" not in soup.get_text(" ", strip=True):
        raise ValueError("RBI_POLICY_INDEX_FORMAT")
    notices: dict[date, int] = {}
    for link in soup.find_all("a", href=True):
        match = _GOVERNOR_STATEMENT.fullmatch(link.get_text(" ", strip=True))
        if match is None:
            continue
        try:
            day = datetime.strptime(match[1], "%B %d, %Y").date()
        except ValueError:
            # Legacy indexes also include undated addresses and other titles.
            continue
        if not window.start <= day <= window.end:
            continue
        href = link.get("href")
        if not isinstance(href, str):
            raise ValueError("RBI_POLICY_INDEX_LINK")
        target = urlsplit(href)
        query = _RBI_RELEASE_QUERY.fullmatch(target.query)
        if (
            target.netloc.lower() not in {"", "www.rbi.org.in", "rbi.org.in"}
            or target.path.lower().split("/")[-1] != "bs_pressreleasedisplay.aspx"
            or target.fragment
            or query is None
        ):
            raise ValueError("RBI_POLICY_INDEX_LINK")
        document_id = int(query[1])
        if day in notices and notices[day] != document_id:
            raise ValueError("RBI_POLICY_INDEX_AMBIGUOUS")
        notices[day] = document_id
    return notices


def _rows(table: Tag) -> list[tuple[str, ...]]:
    return [
        tuple(
            cell.get_text(" ", strip=True) for cell in row.find_all(["td", "th"], recursive=False)
        )
        for row in table.find_all("tr")
        if row.find_parent("table") is table
    ]


def _tables(raw: bytes) -> Iterator[list[tuple[str, ...]]]:
    if not 0 < len(raw) <= 512 * 1024:
        raise ValueError("RBI_MACRO_HTML_SIZE")
    for table in BeautifulSoup(raw, "html.parser").find_all("table"):
        yield _rows(table)


def _decimal(cell: str, *, positive: bool = False) -> str:
    if WIRE_DECIMAL.fullmatch(cell) is None or Decimal(cell) < 0:
        raise ValueError("RBI_MACRO_RATE")
    if positive and Decimal(cell) == 0:
        raise ValueError("RBI_MACRO_RATE")
    return cell


def build_handbook_candidate(
    raw: bytes,
    *,
    basis: str,
    requested: DateRange,
    created_at: datetime,
    fetched_at: datetime | None,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """Record reported changes only; a dash means no change, not zero or a level."""
    if basis not in {"policy", "reserve_ratio"}:
        raise ValueError("RBI_HANDBOOK_BASIS")
    tables = [rows for rows in _tables(raw) if _HANDBOOK_HEADER in rows]
    if len(tables) != 2 or not any(
        "Indicates no change" in cell for row in tables[1] for cell in row
    ):
        raise ValueError("RBI_HANDBOOK_TABLE")
    evidence = sha256(raw).hexdigest()
    rows: list[Document] = []
    seen = set()
    for table in tables:
        index = table.index(_HANDBOOK_HEADER)
        if table[index - 1 : index + 3] != [
            ("(Per cent)",),
            _HANDBOOK_HEADER,
            ("Repo", "Reverse Repo"),
            tuple(str(n) for n in range(1, 9)),
        ]:
            raise ValueError("RBI_HANDBOOK_HEADER")
        for record in table[index + 3 :]:
            if len(record) == 1 and record[0].startswith(("(Continued)", "Notes")):
                continue
            if len(record) != 8:
                raise ValueError("RBI_HANDBOOK_ROW")
            day = datetime.strptime(record[0], "%d-%m-%Y").date()
            if day in seen:
                raise ValueError("RBI_HANDBOOK_DUPLICATE")
            seen.add(day)
            if requested.start <= day <= requested.end:
                rows.extend(
                    _policy_observation(day, basis, rate, _decimal(cell), evidence)
                    | {"provider_key": "rbi_handbook_table_40", "data_class": "observed"}
                    for rate, cell in zip(_HANDBOOK_RATES, record[1:], strict=True)
                    if cell != "-" and ((rate in {"crr", "slr"}) == (basis == "reserve_ratio"))
                )
    if not rows:
        raise RbiHandbookNoChanges
    return build_package_e_candidate(
        task=POLICY_TASK,
        rows=rows,
        raw_members={HANDBOOK_MEMBER: (raw, "text/html")},
        requested=requested,
        partition_id=f"rbi_handbook_{basis}",
        scope=f"rbi_handbook_{basis}_event_history",
        source_ref=HANDBOOK_SOURCE,
        mapping_version="rbi_handbook_table_40_v1",
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def build_reference_fx_candidate(
    raw: bytes,
    *,
    requested: DateRange,
    created_at: datetime,
    fetched_at: datetime | None,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """Keep each fixing with its native direction and quote quantity."""
    if (requested.end - requested.start).days >= 30:
        raise ValueError("RBI_FX_WINDOW")
    tables = [rows for rows in _tables(raw) if rows and rows[0] == _FX_HEADER]
    if len(tables) != 1:
        raise ValueError("RBI_FX_TABLE")
    evidence = sha256(raw).hexdigest()
    rows = []
    seen = set()
    for record in tables[0][1:]:
        if len(record) != len(_FX_HEADER):
            raise ValueError("RBI_FX_ROW")
        day = datetime.strptime(record[0], "%d/%m/%Y").date()
        if day in seen or not requested.start <= day <= requested.end:
            raise ValueError("RBI_FX_DATE_SCOPE")
        seen.add(day)
        for (base, quantity), cell in zip(_FX_PAIRS, record[1:], strict=True):
            if cell in {"", "-"}:
                continue
            key = f"{base.lower()}_inr_per_{quantity}"
            rows.append(
                dict(
                    schema_version=1,
                    **FX_TASK.fields(),
                    subject=dict(kind="series", namespace="rbi", key=key),
                    provider_key=key,
                    observation_key="reference_fixing",
                    observed=dict(start=day.isoformat(), end=day.isoformat()),
                    frequency="day",
                    unit="quote_per_base",
                    basis="reference",
                    session_timezone="Asia/Kolkata",
                    published_at=None,
                    fetched_at=None,
                    observed_at=None,
                    evidence=evidence,
                    revision=0,
                    revision_status="unknown",
                    data_class="observed",
                    quality="warning",
                    values=dict(
                        base=base,
                        quote="INR",
                        base_quantity=quantity,
                        rate=_decimal(cell, positive=True),
                    ),
                )
            )
    return build_package_e_candidate(
        task=FX_TASK,
        rows=rows,
        raw_members={FX_MEMBER: (raw, "text/html")},
        requested=requested,
        partition_id="rbi_reference_fx",
        scope="rbi_inr_reference_fixings",
        source_ref=FX_SOURCE,
        mapping_version="rbi_reference_archive_html_v1",
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )
