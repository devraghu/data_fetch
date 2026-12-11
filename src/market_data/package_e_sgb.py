"""ING1.30-32 offline SGB readers: audited seeds, exchange UDiFF, RBI pages.

Sovereign Gold Bond collection paths, each bound to retained evidence;
nothing here performs live requests during parsing, persistence, scheduling
or publication:

* :func:`read_sgb_master_seed` / :func:`read_sgb_cashflow_seed` (ING1.30)
  — the audited fork seed CSV schemas ``data/SGB/sgb_master_catalog.csv``
  (19 columns, 67 tranches, issue dates 2015-11-30 to 2024-02-21) and
  ``data/SGB/sgb_cash_flows.csv`` (6 columns, 1,139 rows, 2016-05-30 to
  2032-02-21), both measured by the ING1.02 full audit. The pinned fork
  source ``build_sgb.py`` documents how the catalog was compiled
  (Wikipedia table plus a third-party workbook) and which values it
  computed: maturity as ``issue + 8*365.25`` days, the premature-exit date
  as ``issue + 5*365.25`` days, placeholder symbols
  ``SGB_TR_{sr:03d}``, and redemption amounts falling back to a spot-gold
  constant. Rows are therefore normalized as ``unknown_origin``/
  ``historical_seed`` evidence: the compiled issue terms keep the seed's
  wire values with a provenance caveat in ``terms``, computed dates are
  never presented as official RBI terms, fork placeholder symbols are
  dropped rather than retained as exchange identities, and the fork's
  ``Status``/``Redemption_Price``/return-analytics columns are not mapped
  at all — a maturity date passing never becomes a redeemed status, and
  indicative returns never become realized observations.
  :func:`read_sgb_cashflow_seed` emits only ``scheduled``/``derived`` rows
  whose ``methodology`` ids record the fork's 182-day coupon schedule and
  maturity-principal schedule; confirmed paid cash flows are never claimed
  from a schedule.
* :func:`parse_sgb_udiff_quotes` (ING1.31) — the dated exchange EOD
  UDiFF CSV (34 documented columns ``TradDt .. Rsvd4``) for
  ``sgb_quotes``. The SGB series codes are now **confirmed from retained
  Package D evidence, without any new request**: the retained NSE session
  ZIP for 2026-11-19 (SHA-256
  ``d05c39d1e6510cc2539141e57f3e548617b2892354f5cd765258faccffedaa4d``,
  receipt-matched in the private CAS) contains 41 ``GB``-series rows, all
  SGB* symbols with ``IN0020*`` ISINs, priced and traded; the retained BSE
  UDiFF CSV for the same day (SHA-256
  ``3940d331124bbef106b81a236b81505c0c98a0547b58e6158416d2c5b8c71005``)
  carries its 34 SGB rows under series ``G`` — a series that also holds
  regular government securities, so BSE selection additionally requires
  the documented symbol prefix (``SGB``), provided through the additive
  ``sgb_symbol_prefixes`` parameter and embedded in the mapping version.
  Selection fails closed outside the evidenced selector sets
  (:data:`SGB_EVIDENCED_SELECTION`): NSE accepts series ``GB`` with the
  ``SGB`` prefix optional, BSE accepts series ``G`` only together with the
  ``SGB`` prefix (bare ``G`` carries regular government securities), and
  any other selector set is rejected until new retained exchange evidence
  confirms it; the parser records skipped rows with reasons instead of
  silently dropping them, and a report with no usable close is rejected
  rather than published as an empty success. ``last_trade_date`` stays
  unset because the UDiFF row carries no last-trade timestamp;
  illiquidity remains distinguishable through the row's ``quality`` (a
  session with no/unknown traded volume is a ``warning``, not a silent
  quote). The optional ``source_archive`` parameter of
  :func:`build_sgb_quotes_candidate` retains the original dated NSE UDiFF
  bhavcopy ZIP alongside the CSV report — its single CSV member must be
  byte-identical to the supplied report, and the verifier replays it —
  while a BSE archive stays rejected until one is evidenced (the retained
  BSE session is a plain CSV).
* :func:`parse_rbi_sgb_index` (ING1.30/32) — the RBI issuer index page
  ``https://www.rbi.org.in/scripts/bs_swarnabharat.aspx``, captured under
  operator authorization on 2026-11-26 (174,829 bytes, SHA-256
  ``ea0bb081dec1f5012bbb6e77efee100947a15e6b02ac8030c4584df3a9d98fef``,
  retained privately, never committed). The page is the issuer's dated
  document hub: one outstanding-SGB data-release workbook link, per-tranche
  and per-group scheme notifications
  (``NotificationUser.aspx?Id=...``), premature/final redemption press
  releases (``BS_PressReleaseDisplay.aspx?prid=...``) whose titles carry
  the series and due date, procedural guidelines and scheme PDFs. The
  parser inventories those entries with dates, sections, kinds and
  document ids. A single notification (Id=12569, 2023-12-11, SHA-256
  ``d95b3364cd6c185844405c863436cbfac6b6d6851090533b5c0caa24a482163d``)
  is retained privately; :func:`parse_rbi_sgb_notification` extracts only
  explicit tranche labels, subscription periods and issue dates from RBI
  notification tables or an unambiguous prose declaration. Its linked terms
  PDF and the outstanding-bonds workbook timed out; coupon, ISIN, price,
  maturity and cash-flow schedule remain unavailable.
* :func:`parse_rbi_sgb_press_release` (ING1.32) — one RBI redemption
  press release, evidenced by the authorized 2026-11-22 capture of
  ``BS_PressReleaseDisplay.aspx?prid=63964`` (112,934 bytes, SHA-256
  ``dbf7bdfda348c7dd12a8748c2e3e79035e2626205e73663bab84d12a1bee96ca``,
  retained privately): a dated "Final redemption under Sovereign Gold
  Bond (SGB) Scheme" title naming the series and due date, the issue
  date in the body, the redemption price in INR per unit, and the RBI
  press-release number. :func:`rbi_sgb_event_rows` emits exactly one
  ``announced`` ``sgb_events`` observation per announcement (subject is
  the official RBI tranche identity; ISINs are not stated in the sampled
  release and stay to the alias system) — an announcement is never a
  confirmed payment, and a later revised-price release for the same due
  date arrives as a second distinct announcement, never an overwrite.
  The older pre-2024 title shape seen in the index (series named in a
  trailing parenthesis) is deliberately rejected until one such body is
  sampled; the premature-redemption title shape is evidenced by the
  retained index but its body remains unsampled.

The fork's ``sgb_market_prices.csv`` seed is deliberately not parsed: its
43 rows carry no trade/quote date, the fork hardcoded the exchange and
invented last-traded prices when the workbook had none, so it cannot
become dated quote observations ("filtering an old spreadsheet is not a
successful new quote fetch").

Financial checks are exact at wire scale. Packages are built through the
shared :func:`market_data.package_e.build_package_e_candidate` and verified
by re-deriving normalized bytes from the retained raw member
(:func:`verify_sgb_master_seed_package`,
:func:`verify_sgb_cashflow_seed_package`, :func:`verify_sgb_quotes_package`,
:func:`verify_rbi_sgb_event_candidate`), so normalized-as-raw or
hand-edited rows cannot pass. Coverage stays partial with unknown
universe; nothing claims official terms, confirmed payments, complete
tranche universes or redeemed status.
"""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
from io import BytesIO
from typing import Any
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile

from bs4 import BeautifulSoup

from market_data import contracts_v1 as contract
from market_data.collector import CandidatePackage, DateRange, TaskKey
from market_data.package_e import (
    NORMALIZED_MEMBER,
    PackageEError,
    build_package_e_candidate,
    rows_from_jsonl,
    validate_package_e_rows,
)
from market_data.package_e_institutional import (
    _month,
    _records,
    _seed_decimal,
    _uncovered,
    _utc,
)

Document = contract.Document

# --- Audited seed schemas (ING1.30) -------------------------------------------------

SGB_MASTER_SEED_COLUMNS = (
    "Sr_No",
    "Tranche",
    "Symbol",
    "BSE_Code",
    "ISIN",
    "Issue_Date",
    "Issue_Price",
    "Online_Price",
    "Maturity_Date",
    "Premature_Exit_Date",
    "Coupon_Rate_Pct",
    "Annual_Interest_Per_Gram",
    "Units_Subscribed_Grams",
    "Total_Amount_Cr",
    "Status",
    "Redemption_Price",
    "Secondary_Market_LTP",
    "Capital_Gains_Pct",
    "Total_CAGR_Pct",
)
SGB_CASHFLOW_SEED_COLUMNS = (
    "Symbol",
    "Tranche",
    "ISIN",
    "Payment_Date",
    "Payment_Type",
    "Amount_Per_Gram",
)
SGB_SEED_TASK = TaskKey("sgb_master", "unknown_origin", "historical_seed")
SGB_CASHFLOW_TASK = TaskKey("sgb_cashflows", "unknown_origin", "historical_seed")
SGB_SEED_BYTES_LIMIT = 512 * 1024
SGB_MASTER_RECORD_LIMIT = 512
SGB_CASHFLOW_RECORD_LIMIT = 4_096
SGB_MASTER_MAPPING_VERSION = "fork_sgb_master_columns_v1"
SGB_CASHFLOW_MAPPING_VERSION = "fork_sgb_cash_flows_columns_v1"
SGB_MASTER_SOURCE_REF = "fork_sgb_master_catalog_csv"
SGB_CASHFLOW_SOURCE_REF = "fork_sgb_cash_flows_csv"
SGB_MASTER_RAW_MEMBER = "raw/sgb_master_catalog.csv"
SGB_CASHFLOW_RAW_MEMBER = "raw/sgb_cash_flows.csv"
_SGB_PLACEHOLDER_SYMBOL = re.compile(r"SGB_TR_[0-9]{3}")
_SGB_SEED_TERMS = (
    "fork_compiled_seed_wikipedia_and_workbook; issue_date, issue_price and coupon_percent "
    "are compiled claims; maturity_date and early_redemption_from are fork-computed "
    "approximations of the RBI eight-year tenor and five-year exit window; no RBI "
    "notification evidence retained"
)


def _iso_day(value: str, code: str) -> date:
    text = value.strip()
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", text) is None:
        raise PackageEError(f"{code}: the date is not an ISO calendar date")
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise PackageEError(f"{code}: the date is not a calendar date") from None


def _checked_isin(value: str, code: str) -> str:
    text = value.strip()
    try:
        contract.isin(text)
    except contract.ContractError:
        raise PackageEError(f"{code}: the ISIN is missing or fails its checksum") from None
    return text


def read_sgb_master_seed(raw: bytes) -> tuple[Document, ...]:
    """Normalize the audited SGB master catalog into quarantined tranche rows.

    Identity is the checksum-validated ISIN (a portable, evidence-bearing
    key), never the fork's placeholder symbols or its REDEEMED/ACTIVE
    status projection. The fork's computed maturity and premature-exit dates
    are preserved as compiled approximations with a provenance caveat in
    ``terms``; the fork's status, redemption-price and return-analytics
    columns are not mapped at all.
    """
    records = _records(
        raw,
        SGB_MASTER_SEED_COLUMNS,
        SGB_SEED_BYTES_LIMIT,
        SGB_MASTER_RECORD_LIMIT,
        "SGB_MASTER_SEED",
    )
    evidence = sha256(raw).hexdigest()
    rows: list[Document] = []
    seen: set[str] = set()
    for record in records:
        if len(record) != len(SGB_MASTER_SEED_COLUMNS):
            raise PackageEError("SGB_MASTER_SEED_ROW: a seed row must have exactly the columns")
        if re.fullmatch(r"[0-9]+", record[0].strip()) is None:
            raise PackageEError("SGB_MASTER_SEED_SR: the serial number is a plain integer")
        isin = _checked_isin(record[4], "SGB_MASTER_SEED_ISIN")
        if isin in seen:
            raise PackageEError(f"SGB_MASTER_SEED_DUPLICATE: tranche {isin} appears twice")
        seen.add(isin)
        issue = _iso_day(record[5], "SGB_MASTER_SEED_ISSUE_DATE")
        maturity = _iso_day(record[8], "SGB_MASTER_SEED_MATURITY_DATE")
        if maturity <= issue:
            raise PackageEError(
                f"SGB_MASTER_SEED_MATURITY: tranche {isin} maturity must be after the issue date"
            )
        early: date | None
        if record[9].strip():
            early = _iso_day(record[9], "SGB_MASTER_SEED_EARLY_DATE")
            if early <= issue or early > maturity:
                raise PackageEError(
                    f"SGB_MASTER_SEED_EARLY_REDEMPTION: tranche {isin} exit date must lie within "
                    "(issue, maturity]"
                )
        else:
            early = None
        coupon = _seed_decimal(record[10], "SGB_MASTER_SEED_COUPON")
        issue_price = _seed_decimal(record[6], "SGB_MASTER_SEED_ISSUE_PRICE")
        if Decimal(coupon) < 0:
            raise PackageEError(
                f"SGB_MASTER_SEED_COUPON: tranche {isin} coupon_percent must not be negative"
            )
        if Decimal(issue_price) <= 0:
            raise PackageEError(
                f"SGB_MASTER_SEED_ISSUE_PRICE: tranche {isin} issue_price_inr must be positive"
            )
        symbol = record[2].strip()
        if not symbol or _SGB_PLACEHOLDER_SYMBOL.fullmatch(symbol):
            symbol = ""
        terms = _SGB_SEED_TERMS + (
            "; the seed symbol was a fork placeholder and is not retained"
            if not symbol
            else "; symbol is a fork/workbook exchange mapping, unverified"
        )
        rows.append(
            {
                "schema_version": 1,
                **SGB_SEED_TASK.fields(),
                "frequency": "event",
                "unit": "mixed_disclosure",
                "basis": "issue_terms",
                "subject": {"kind": "tranche", "namespace": "isin", "key": isin},
                "provider_key": "sgb_master_catalog",
                "observation_key": "issue_terms",
                "observed": {"start": issue.isoformat(), "end": issue.isoformat()},
                "session_timezone": None,
                "published_at": None,
                "fetched_at": None,
                "observed_at": None,
                "evidence": evidence,
                "revision": 0,
                "revision_status": "unknown",
                "data_class": "observed",
                "quality": "warning",
                "values": {
                    "isin": isin,
                    "exchange": None,
                    "symbol": symbol or None,
                    "nse_symbol": None,
                    "bse_symbol": None,
                    "issue_date": issue.isoformat(),
                    "maturity_date": maturity.isoformat(),
                    "early_redemption_from": None if early is None else early.isoformat(),
                    "coupon_percent": coupon,
                    "issue_price_inr": issue_price,
                    "terms": terms,
                },
            }
        )
    if not rows:
        raise PackageEError("SGB_MASTER_SEED_EMPTY: the seed carries at least one tranche")
    return tuple(rows)


def read_sgb_cashflow_seed(raw: bytes) -> tuple[Document, ...]:
    """Normalize the audited SGB cash-flow schedule into scheduled, derived rows.

    Every emitted row is a ``scheduled``/``derived`` claim whose methodology
    id records the fork's documented formula (a 182-day coupon cycle; the
    maturity principal schedule). The fork's redemption amounts fall back to
    issue price or a spot-gold constant when unmatured, so no row is ever a
    confirmed paid cash flow, and amounts are preserved exactly as the seed
    states them.
    """
    records = _records(
        raw,
        SGB_CASHFLOW_SEED_COLUMNS,
        SGB_SEED_BYTES_LIMIT,
        SGB_CASHFLOW_RECORD_LIMIT,
        "SGB_CASHFLOW_SEED",
    )
    evidence = sha256(raw).hexdigest()
    rows: list[Document] = []
    seen: set[tuple[str, str]] = set()
    for record in records:
        if len(record) != len(SGB_CASHFLOW_SEED_COLUMNS):
            raise PackageEError("SGB_CASHFLOW_SEED_ROW: a seed row must have exactly the columns")
        isin = _checked_isin(record[2], "SGB_CASHFLOW_SEED_ISIN")
        payment_type = record[4].strip()
        if payment_type not in {"COUPON", "REDEMPTION"}:
            raise PackageEError(
                "SGB_CASHFLOW_SEED_TYPE: a payment type is COUPON or REDEMPTION exactly"
            )
        payment_day = _iso_day(record[3], "SGB_CASHFLOW_SEED_PAYMENT_DATE")
        amount = _seed_decimal(record[5], "SGB_CASHFLOW_SEED_AMOUNT")
        if Decimal(amount) <= 0:
            raise PackageEError(
                f"SGB_CASHFLOW_SEED_AMOUNT: tranche {isin} has a non-positive scheduled amount"
            )
        cashflow_type = payment_type.casefold()
        key = (isin, f"{cashflow_type}:{payment_day.isoformat()}")
        if key in seen:
            raise PackageEError(
                f"SGB_CASHFLOW_SEED_DUPLICATE: tranche {isin} schedules {key[1]} twice"
            )
        seen.add(key)
        rows.append(
            {
                "schema_version": 1,
                **SGB_CASHFLOW_TASK.fields(),
                "frequency": "event",
                "unit": "inr_per_unit",
                "basis": "scheduled",
                "subject": {"kind": "tranche", "namespace": "isin", "key": isin},
                "provider_key": "sgb_cash_flows",
                "observation_key": key[1],
                "observed": {
                    "start": payment_day.isoformat(),
                    "end": payment_day.isoformat(),
                },
                "session_timezone": None,
                "published_at": None,
                "fetched_at": None,
                "observed_at": None,
                "evidence": evidence,
                "revision": 0,
                "revision_status": "unknown",
                "data_class": "derived",
                "quality": "warning",
                "values": {
                    "cashflow_type": cashflow_type,
                    "amount": amount,
                    "methodology": (
                        "fork_half_coupon_182d_v1"
                        if cashflow_type == "coupon"
                        else "fork_maturity_redemption_v1"
                    ),
                },
            }
        )
    if not rows:
        raise PackageEError("SGB_CASHFLOW_SEED_EMPTY: the seed carries at least one cash flow")
    return tuple(rows)


def _seed_builder(
    task: TaskKey,
    rows: Sequence[Document],
    raw: bytes,
    raw_member: str,
    partition_id: str,
    scope: str,
    source_ref: str,
    mapping_version: str,
    *,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    starts = [row["observed"]["start"] for row in rows]
    ends = [row["observed"]["end"] for row in rows]
    requested = DateRange(date.fromisoformat(min(starts)), date.fromisoformat(max(ends)))
    return build_package_e_candidate(
        task=task,
        rows=rows,
        raw_members={raw_member: (raw, "text/csv")},
        requested=requested,
        partition_id=partition_id,
        scope=scope,
        source_ref=source_ref,
        mapping_version=mapping_version,
        fetched_at=None,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def build_sgb_master_seed_candidate(
    raw: bytes,
    *,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """Package the audited master seed as one private, unattributed baseline."""
    return _seed_builder(
        SGB_SEED_TASK,
        read_sgb_master_seed(raw),
        raw,
        SGB_MASTER_RAW_MEMBER,
        "sgb_master_seed",
        "sgb_tranche_issue_terms_seed",
        SGB_MASTER_SOURCE_REF,
        SGB_MASTER_MAPPING_VERSION,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def build_sgb_cashflow_seed_candidate(
    raw: bytes,
    *,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """Package the audited cash-flow seed as one private, unattributed baseline."""
    return _seed_builder(
        SGB_CASHFLOW_TASK,
        read_sgb_cashflow_seed(raw),
        raw,
        SGB_CASHFLOW_RAW_MEMBER,
        "sgb_cashflows_seed",
        "sgb_scheduled_cashflows_seed",
        SGB_CASHFLOW_SOURCE_REF,
        SGB_CASHFLOW_MAPPING_VERSION,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def _verify_seed_package(
    manifest: Document,
    members: Mapping[str, bytes],
    registry: Document,
    *,
    raw_member: str,
    source_ref: str,
    mapping_version: str,
    code: str,
    rebuild: Any,
) -> None:
    if set(members) != {raw_member, NORMALIZED_MEMBER}:
        raise PackageEError(f"{code}_MEMBERS: the package carries exactly raw and normalized")
    if (
        manifest.get("source_ref") != source_ref
        or manifest.get("mapping_version") != mapping_version
    ):
        raise PackageEError(f"{code}_MEMBERS: this is not the audited seed package")
    rows = rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(manifest, rows, registry)
    rebuilt = rebuild(members[raw_member])
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise PackageEError(
            f"{code}_EVIDENCE_MISMATCH: normalized bytes are not the reader's projection of "
            "the retained seed"
        )


def verify_sgb_master_seed_package(
    manifest: Document, members: Mapping[str, bytes], registry: Document
) -> None:
    """Re-derive the master seed package from its retained CSV member."""
    _verify_seed_package(
        manifest,
        members,
        registry,
        raw_member=SGB_MASTER_RAW_MEMBER,
        source_ref=SGB_MASTER_SOURCE_REF,
        mapping_version=SGB_MASTER_MAPPING_VERSION,
        code="SGB_MASTER_SEED",
        rebuild=lambda raw: build_sgb_master_seed_candidate(
            raw,
            created_at=contract.instant(manifest["created_at"]),
            collector_commit=manifest["collector_commit"],
            registry=registry,
        ),
    )


def verify_sgb_cashflow_seed_package(
    manifest: Document, members: Mapping[str, bytes], registry: Document
) -> None:
    """Re-derive the cash-flow seed package from its retained CSV member."""
    _verify_seed_package(
        manifest,
        members,
        registry,
        raw_member=SGB_CASHFLOW_RAW_MEMBER,
        source_ref=SGB_CASHFLOW_SOURCE_REF,
        mapping_version=SGB_CASHFLOW_MAPPING_VERSION,
        code="SGB_CASHFLOW_SEED",
        rebuild=lambda raw: build_sgb_cashflow_seed_candidate(
            raw,
            created_at=contract.instant(manifest["created_at"]),
            collector_commit=manifest["collector_commit"],
            registry=registry,
        ),
    )


# --- Exchange UDiFF EOD quotes (ING1.31) ----------------------------------------------

UDIFF_HEADER = tuple(
    "TradDt BizDt Sgmt Src FinInstrmTp FinInstrmId ISIN TckrSymb SctySrs XpryDt "
    "FininstrmActlXpryDt StrkPric OptnTp FinInstrmNm OpnPric HghPric LwPric ClsPric "
    "LastPric PrvsClsgPric UndrlygPric SttlmPric OpnIntrst ChngInOpnIntrst TtlTradgVol "
    "TtlTrfVal TtlNbOfTxsExctd SsnId NewBrdLotQty Rmks Rsvd1 Rsvd2 Rsvd3 Rsvd4".split()
)
SGB_UDIFF_BYTES_LIMIT = 16 * 1024**2
SGB_UDIFF_RECORD_LIMIT = 32_768
SGB_UDIFF_MAPPING_PREFIX = "udiff_sgb_quotes_"
SGB_UDIFF_ZIP_LIMIT = 16 * 1024**2
UDIFF_TRADING_DATE_CODE = "SGB_UDIFF_TRADING_DATE"


@dataclass(frozen=True, slots=True)
class SgbSelectionEvidence:
    """The selector set one exchange's retained sessions actually evidence.

    Keys are casefolded selector ids. ``prefix_required`` marks exchanges
    whose SGB series also carries non-SGB instruments (BSE series ``G``
    holds regular government securities), where selection on the series
    code alone would silently admit foreign rows.
    """

    series: frozenset[str]
    prefixes: frozenset[str]
    prefix_required: bool


SGB_EVIDENCED_SELECTION: dict[str, SgbSelectionEvidence] = {
    "NSE": SgbSelectionEvidence(frozenset({"gb"}), frozenset({"sgb"}), False),
    "BSE": SgbSelectionEvidence(frozenset({"g"}), frozenset({"sgb"}), True),
}


@dataclass(frozen=True, slots=True)
class SgbEodQuote:
    """One tranche's UDiFF session prices and source-reported liquidity."""

    isin: str
    symbol: str
    close: str
    volume: int | None
    open: str | None
    high: str | None
    low: str | None
    previous_close: str | None
    ltp: str | None
    turnover_inr: str | None


@dataclass(frozen=True, slots=True)
class SgbUdiffReport:
    exchange: str
    day: date
    quotes: tuple[SgbEodQuote, ...]
    skipped: tuple[tuple[str, str], ...]


def nse_udiff_csv_member(raw: bytes) -> bytes:
    """Return the single regular CSV member of a dated NSE UDiFF bhavcopy ZIP.

    The original ZIP stays with the acquiring CAS (it is not a package
    member type); this bounded reader extracts exactly one unencrypted
    ``.csv`` member whose declared size is honored, and rejects any other
    archive shape instead of guessing.
    """
    if type(raw) is not bytes:
        raise PackageEError("SGB_UDIFF_ZIP_INPUT: the archive must be bytes")
    if not 0 < len(raw) <= SGB_UDIFF_ZIP_LIMIT:
        raise PackageEError("SGB_UDIFF_ZIP_SIZE: the archive is empty or exceeds the byte bound")
    try:
        with ZipFile(BytesIO(raw)) as archive:
            members = archive.infolist()
            if len(members) != 1:
                raise PackageEError("SGB_UDIFF_ZIP_SCOPE: the archive holds one CSV member")
            item = members[0]
            if (
                re.fullmatch(r"[A-Za-z0-9_.-]+\.csv", item.filename, re.IGNORECASE) is None
                or item.compress_type not in {ZIP_STORED, ZIP_DEFLATED}
                or item.flag_bits & 1
                or not 0 < item.file_size <= SGB_UDIFF_ZIP_LIMIT
            ):
                raise PackageEError("SGB_UDIFF_ZIP_MEMBER: the member is not a plain bounded CSV")
            with archive.open(item) as stream:
                member = stream.read(SGB_UDIFF_ZIP_LIMIT + 1)
            if len(member) != item.file_size:
                raise PackageEError("SGB_UDIFF_ZIP_SIZE: the member did not match its size")
            return member
    except BadZipFile:
        raise PackageEError("SGB_UDIFF_ZIP_INVALID: the archive is not a bounded ZIP") from None


def _sgb_series(codes: Any) -> frozenset[str]:
    if not isinstance(codes, (set, frozenset)) or not codes:
        raise PackageEError("SGB_UDIFF_SERIES: the SGB series codes are a non-empty set")
    series: set[str] = set()
    for code in codes:
        if (
            not isinstance(code, str)
            # "-" is the mapping-version token separator, and "sym" tokens are
            # reserved for the symbol-prefix encoding, so a series code may
            # never claim either.
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:]{0,31}", code) is None
            or code.casefold().startswith("sym")
        ):
            raise PackageEError("SGB_UDIFF_SERIES: a series code is a portable non-sym id")
        series.add(code.casefold())
    return frozenset(series)


def _sgb_prefixes(codes: Any) -> frozenset[str]:
    if codes is None:
        return frozenset()
    if not isinstance(codes, (set, frozenset)) or not codes:
        raise PackageEError("SGB_UDIFF_PREFIXES: the symbol prefixes are a non-empty set")
    prefixes: set[str] = set()
    for code in codes:
        if (
            not isinstance(code, str)
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:]{0,31}", code) is None
        ):
            raise PackageEError("SGB_UDIFF_PREFIXES: a symbol prefix is a portable id")
        prefixes.add(code.casefold())
    return frozenset(prefixes)


def _sgb_mapping_version(series: frozenset[str], prefixes: frozenset[str]) -> str:
    tokens = sorted(series) + sorted(f"sym{prefix}" for prefix in prefixes)
    version = f"{SGB_UDIFF_MAPPING_PREFIX}{'-'.join(tokens)}_v1"
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", version) is None:
        raise PackageEError("SGB_UDIFF_SERIES: the selection codes left the id range")
    return version


def _require_evidenced_selection(
    exchange: str, series: frozenset[str], prefixes: frozenset[str]
) -> None:
    """Fail closed outside the selector sets the retained sessions evidence.

    The retained NSE cash UDiFF sessions carry their SGB rows in series
    ``GB`` with SGB* symbols throughout, so the prefix is optional there;
    the retained BSE sessions carry SGB rows inside series ``G`` alongside
    regular government securities, so the ``SGB`` prefix is mandatory. Any
    other selector set is rejected until new retained exchange evidence
    confirms it — never silently admitted.
    """
    evidence = SGB_EVIDENCED_SELECTION.get(exchange)
    if evidence is None:
        raise PackageEError("SGB_UDIFF_EXCHANGE: the exchange is NSE or BSE")
    prefix_ok = (
        prefixes == evidence.prefixes if evidence.prefix_required else prefixes <= evidence.prefixes
    )
    if series != evidence.series or not prefix_ok:
        detail = (
            "bare series g also carries regular government securities"
            if evidence.prefix_required
            else "every retained gb row is an SGB symbol"
        )
        raise PackageEError(
            f"SGB_UDIFF_SELECTION: {exchange} SGB quotes need the evidenced selectors "
            f"(series {'/'.join(sorted(evidence.series))}, symbol prefix "
            f"{'/'.join(sorted(evidence.prefixes))} "
            f"{'required' if evidence.prefix_required else 'optional'}): {detail}; other "
            "selectors need new retained exchange evidence"
        )


NSE_SGB_UDIFF_START = date(2024, 7, 8)
NSE_SGB_LEGACY_SOURCE = "nse_cm_legacy_sgb_bhavcopy_csv"
_NSE_LEGACY_COLUMNS = (
    "SYMBOL",
    "SERIES",
    "OPEN",
    "HIGH",
    "LOW",
    "CLOSE",
    "LAST",
    "PREVCLOSE",
    "TOTTRDQTY",
    "TOTTRDVAL",
    "TIMESTAMP",
    "TOTALTRADES",
    "ISIN",
    "",
)
_LEGACY_TO_QUOTE_COLUMNS = {
    "SYMBOL": "TckrSymb",
    "SERIES": "SctySrs",
    "OPEN": "OpnPric",
    "HIGH": "HghPric",
    "LOW": "LwPric",
    "CLOSE": "ClsPric",
    "LAST": "LastPric",
    "PREVCLOSE": "PrvsClsgPric",
    "TOTTRDQTY": "TtlTradgVol",
    "TOTTRDVAL": "TtlTrfVal",
    "ISIN": "ISIN",
}
_NSE_MONTHS = "JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split()


def _legacy_day(value: str) -> date:
    match = re.fullmatch(r"([0-9]{2})-([A-Z]{3})-([0-9]{4})", value.strip())
    if match is None or match[2] not in _NSE_MONTHS:
        raise PackageEError("SGB_LEGACY_SESSION")
    return date(int(match[3]), _NSE_MONTHS.index(match[2]) + 1, int(match[1]))


def parse_nse_legacy_sgb_quotes(raw: bytes) -> SgbUdiffReport:
    """Map native legacy columns into the same ISIN/session validation as UDiFF."""
    records = _quote_csv_records(raw)
    if not records or tuple(field.strip() for field in records[0]) != _NSE_LEGACY_COLUMNS:
        raise PackageEError("SGB_LEGACY_COLUMNS")
    projected = []
    indexes = {name: index for index, name in enumerate(UDIFF_HEADER)}
    for row in records[1:]:
        if not row:
            continue
        if len(row) != len(_NSE_LEGACY_COLUMNS) or row[-1].strip():
            raise PackageEError("SGB_LEGACY_ROW")
        value = dict(zip(_NSE_LEGACY_COLUMNS, row, strict=True))
        day = _legacy_day(value["TIMESTAMP"])
        if day >= NSE_SGB_UDIFF_START:
            raise PackageEError("SGB_LEGACY_SESSION")
        native = {dest: value[src] for src, dest in _LEGACY_TO_QUOTE_COLUMNS.items()}
        native.update(Src="NSE", Sgmt="CM", TradDt=day.isoformat())
        common = [""] * len(UDIFF_HEADER)
        for name, cell in native.items():
            common[indexes[name]] = cell
        projected.append(common)
    return _parse_quote_records(projected, "NSE", frozenset({"gb"}), frozenset())


def _quote_csv_records(raw: bytes) -> list[list[str]]:
    if type(raw) is not bytes or not 0 < len(raw) <= SGB_UDIFF_BYTES_LIMIT:
        raise PackageEError("SGB_UDIFF_SIZE: the report is empty or exceeds the byte bound")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise PackageEError("SGB_UDIFF_DECODE: the report is not valid UTF-8") from None
    try:
        records = list(csv.reader(io.StringIO(text, newline=""), strict=True))
    except csv.Error:
        raise PackageEError("SGB_UDIFF_PARSE: the report is not bounded CSV") from None
    if len(records) > SGB_UDIFF_RECORD_LIMIT:
        raise PackageEError("SGB_UDIFF_RECORD_LIMIT: too many CSV records")
    return records


def parse_sgb_udiff_quotes(
    raw: bytes,
    *,
    exchange: str,
    sgb_series: frozenset[str] | set[str],
    sgb_symbol_prefixes: frozenset[str] | set[str] | None = None,
) -> SgbUdiffReport:
    """Project SGB session closes from one retained dated UDiFF EOD report.

    The 34-column header must match exactly; all rows must share one
    trading date. Rows whose ``SctySrs`` is in the caller's confirmed SGB
    series codes — and, when ``sgb_symbol_prefixes`` is supplied, whose
    ``TckrSymb`` also starts with one of those prefixes — become quote
    observations; the prefix rule is required on exchanges whose SGB
    series also carries regular government securities (BSE series ``G`` in
    the retained 2026-11-19 session) and rows that cannot satisfy the
    selection are simply out of scope. A selected row that cannot yield an
    honest observation (no ISIN, no positive close, unusable volume) is
    reported in ``skipped`` with its symbol and a reason code — never
    silently dropped, repaired or back-filled from a previous day.
    ``last_trade_date`` is left unset because the report carries no
    last-trade timestamp. Optional price/liquidity fields are preserved only
    when the corresponding source field is present and valid; no field is
    back-filled from another price.
    """
    if exchange not in {"NSE", "BSE"}:
        raise PackageEError("SGB_UDIFF_EXCHANGE: the exchange is NSE or BSE")
    series = _sgb_series(sgb_series)
    prefixes = _sgb_prefixes(sgb_symbol_prefixes)
    if type(raw) is not bytes:
        raise PackageEError("SGB_UDIFF_INPUT: the report must be bytes")
    records = _quote_csv_records(raw)
    if not records or tuple(field.strip() for field in records[0]) != UDIFF_HEADER:
        raise PackageEError(
            "SGB_UDIFF_COLUMNS: header names/order do not match the documented UDiFF report"
        )
    return _parse_quote_records(records[1:], exchange, series, prefixes)


def _parse_quote_records(  # noqa: C901 - shared source validation and row dispositions
    records: list[list[str]], exchange: str, series: frozenset[str], prefixes: frozenset[str]
) -> SgbUdiffReport:
    column = {name: index for index, name in enumerate(UDIFF_HEADER)}
    day: date | None = None
    quotes: list[SgbEodQuote] = []
    skipped: list[tuple[str, str]] = []
    isins: set[str] = set()
    for record in records:
        if not record:
            continue
        if len(record) != len(UDIFF_HEADER):
            raise PackageEError("SGB_UDIFF_ROW: a report row must have exactly the columns")
        if (record[column["Src"]].strip(), record[column["Sgmt"]].strip()) != (exchange, "CM"):
            raise PackageEError("SGB_UDIFF_SOURCE: exchange or cash-market segment mismatch")
        row_day = _iso_day(record[column["TradDt"]], UDIFF_TRADING_DATE_CODE)
        if day is None:
            day = row_day
        elif row_day != day:
            raise PackageEError("SGB_UDIFF_SESSION: the report mixes trading dates")
        if record[column["SctySrs"]].strip().casefold() not in series:
            continue
        symbol = record[column["TckrSymb"]].strip()
        if prefixes and not any(symbol.casefold().startswith(prefix) for prefix in prefixes):
            continue
        isin_field = record[column["ISIN"]].strip()
        try:
            isin = _checked_isin(isin_field, "SGB_UDIFF_ISIN")
        except PackageEError:
            skipped.append((symbol or "unknown", "invalid_or_missing_isin"))
            continue
        if isin in isins:
            raise PackageEError(f"SGB_UDIFF_DUPLICATE: tranche {isin} appears twice in the report")
        isins.add(isin)
        close_field = record[column["ClsPric"]].strip()
        if not close_field:
            skipped.append((symbol or isin, "no_close_price"))
            continue
        try:
            close = _seed_decimal(close_field, "SGB_UDIFF_CLOSE")
        except PackageEError:
            skipped.append((symbol or isin, "invalid_close_price"))
            continue
        if Decimal(close) <= 0:
            skipped.append((symbol or isin, "non_positive_close"))
            continue
        volume_field = record[column["TtlTradgVol"]].strip()
        volume: int | None
        if not volume_field:
            volume = None
        elif re.fullmatch(r"[0-9]+", volume_field) is None:
            skipped.append((symbol or isin, "invalid_volume"))
            continue
        else:
            volume = int(volume_field)

        optional_values: dict[str, str | None] = {}
        for output_name, source_name in (
            ("open", "OpnPric"),
            ("high", "HghPric"),
            ("low", "LwPric"),
            ("previous_close", "PrvsClsgPric"),
            ("ltp", "LastPric"),
            ("turnover_inr", "TtlTrfVal"),
        ):
            field = record[column[source_name]].strip()
            if not field:
                optional_values[output_name] = None
                continue
            try:
                value = _seed_decimal(field, f"SGB_UDIFF_{output_name.upper()}")
            except PackageEError:
                skipped.append((symbol or isin, f"invalid_{output_name}"))
                break
            if Decimal(value) < 0 or (output_name != "turnover_inr" and Decimal(value) == 0):
                skipped.append((symbol or isin, f"non_positive_{output_name}"))
                break
            optional_values[output_name] = value
        else:
            quotes.append(
                SgbEodQuote(
                    isin=isin,
                    symbol=symbol,
                    close=close,
                    volume=volume,
                    **optional_values,
                )
            )
    if day is None:
        raise PackageEError("SGB_UDIFF_EMPTY: the report carries no rows")
    quotes.sort(key=lambda quote: quote.isin)
    return SgbUdiffReport(
        exchange=exchange,
        day=day,
        quotes=tuple(quotes),
        skipped=tuple(skipped),
    )


def sgb_quote_rows(
    report: SgbUdiffReport, *, evidence: str, fetched_at: datetime | None
) -> list[Document]:
    """Project one parsed report into portable session quote observations.

    Illiquidity stays distinguishable: a session whose traded volume is
    absent or zero is a ``warning`` observation, not a silent quote, and
    the report itself has already recorded unusable rows as skips.
    """
    fetched = _utc(fetched_at, "SGB_UDIFF_FETCH_TIME")
    day = report.day.isoformat()
    provider = report.exchange.lower()
    return [
        {
            "schema_version": 1,
            "dataset_id": "sgb_quotes",
            "provider_id": provider,
            "acquisition_route": "local_direct",
            "frequency": "session",
            "unit": "inr_per_unit",
            "basis": "eod",
            "subject": {"kind": "tranche", "namespace": "isin", "key": quote.isin},
            "provider_key": quote.symbol or quote.isin,
            "observation_key": "eod_close",
            "observed": {"start": day, "end": day},
            "session_timezone": "Asia/Kolkata",
            "published_at": None,
            "fetched_at": fetched,
            "observed_at": None,
            "evidence": evidence,
            "revision": 0,
            "revision_status": "unknown",
            "data_class": "observed",
            "quality": "warning" if not quote.volume else "passed",
            "values": {
                "exchange": report.exchange,
                "price": quote.close,
                "open": quote.open,
                "high": quote.high,
                "low": quote.low,
                "previous_close": quote.previous_close,
                "ltp": quote.ltp,
                "volume": quote.volume,
                "turnover_inr": quote.turnover_inr,
                "last_trade_date": None,
            },
        }
        for quote in report.quotes
    ]


def build_sgb_quotes_candidate(
    raw: bytes,
    *,
    exchange: str,
    sgb_series: frozenset[str] | set[str],
    requested: DateRange,
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
    sgb_symbol_prefixes: frozenset[str] | set[str] | None = None,
    source_archive: bytes | None = None,
    legacy: bool = False,
) -> CandidatePackage:
    """Build one private local_direct candidate from a retained EOD report.

    The series codes (and optional symbol prefixes) are embedded in the
    mapping version so the package records exactly which rows were treated
    as SGB; requested-but-unvalued calendar days become explicit partition
    ``missing`` entries, never an inferred market closure. Acquisition
    stays with the existing Package D fixed route owners; this builder
    consumes retained report bytes.

    ``source_archive`` optionally retains the original dated NSE UDiFF
    bhavcopy ZIP alongside the CSV report: its single CSV member must be
    byte-identical to ``raw``, so the package carries both the exact
    archive it was acquired from and the report the rows were projected
    from. The ZIP form is evidenced for NSE only (the retained BSE session
    is a plain CSV), so a BSE archive is rejected until one is evidenced.
    Selection fails closed outside the evidenced selector sets
    (:data:`SGB_EVIDENCED_SELECTION`): NSE series ``GB`` with the prefix
    optional, BSE series ``G`` with the ``SGB`` prefix mandatory.
    """
    series = _sgb_series(sgb_series)
    prefixes = _sgb_prefixes(sgb_symbol_prefixes)
    _require_evidenced_selection(exchange, series, prefixes)
    if legacy and (exchange != "NSE" or prefixes):
        raise PackageEError("SGB_LEGACY_SCOPE")
    raw_members: dict[str, tuple[bytes, str]] = {}
    if source_archive is not None:
        if exchange != "NSE":
            raise PackageEError(
                "SGB_UDIFF_ARCHIVE: the ZIP form is evidenced for NSE UDiFF bhavcopies only"
            )
        if type(source_archive) is not bytes:
            raise PackageEError("SGB_UDIFF_ARCHIVE_INPUT: the source archive is bytes")
        if nse_udiff_csv_member(source_archive) != raw:
            raise PackageEError(
                "SGB_UDIFF_ARCHIVE_MISMATCH: the extracted CSV member is not the supplied report"
            )
    report = (
        parse_nse_legacy_sgb_quotes(raw)
        if legacy
        else parse_sgb_udiff_quotes(
            raw, exchange=exchange, sgb_series=series, sgb_symbol_prefixes=prefixes or None
        )
    )
    rows = sgb_quote_rows(report, evidence=sha256(raw).hexdigest(), fetched_at=fetched_at)
    provider = exchange.lower()
    layout = "legacy" if legacy else "udiff"
    raw_members[f"raw/{provider}_{layout}_{report.day:%d%m%Y}.csv"] = (raw, "text/csv")
    if source_archive is not None:
        raw_members[f"raw/{provider}_{layout}_{report.day:%d%m%Y}.zip"] = (
            source_archive,
            "application/zip",
        )
    return build_package_e_candidate(
        task=TaskKey("sgb_quotes", provider, "local_direct"),
        rows=rows,
        raw_members=raw_members,
        requested=requested,
        partition_id=f"{provider}_sgb_quotes_{report.day:%Y%m%d}",
        scope=f"{provider}_cm_sgb_eod_quotes",
        source_ref=NSE_SGB_LEGACY_SOURCE if legacy else f"{provider}_cm_udiff_bhavcopy_csv",
        mapping_version="legacy_nse_sgb_quotes_v1"
        if legacy
        else _sgb_mapping_version(series, prefixes),
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
        missing=_uncovered(requested, {report.day}, "SGB_UDIFF_WINDOW"),
    )


def verify_sgb_quotes_package(
    manifest: Document, members: Mapping[str, bytes], registry: Document
) -> None:
    """Re-derive the quotes package from its retained report member.

    The SGB series codes and symbol prefixes are recovered from the mapping
    version recorded at build time, so a package can always be checked
    against its own retained evidence without out-of-band parameters. When
    the package retains the original NSE UDiFF ZIP, the rebuild replays it
    through ``source_archive``: the extracted CSV must still equal the CSV
    member, and the archive must still be declared in the manifest.
    """
    if manifest.get("provider_id") not in {"nse", "bse"}:
        raise PackageEError("SGB_UDIFF_MEMBERS: this is not an exchange SGB quotes package")
    version = manifest.get("mapping_version")
    legacy = manifest["source_ref"] == NSE_SGB_LEGACY_SOURCE
    if legacy:
        tokens = ["gb"]
    elif isinstance(version, str) and version.startswith(SGB_UDIFF_MAPPING_PREFIX):
        tokens = version[len(SGB_UDIFF_MAPPING_PREFIX) : -3].split("-")
    else:
        raise PackageEError("SGB_UDIFF_MEMBERS: this is not a UDiFF SGB quotes package")
    series = frozenset(token for token in tokens if not token.startswith("sym"))
    prefixes = frozenset(token[3:] for token in tokens if token.startswith("sym"))
    if not series:
        raise PackageEError("SGB_UDIFF_MEMBERS: the mapping version records no series codes")
    declared = {item["path"] for item in manifest["members"]}
    if declared != set(members):
        raise PackageEError(
            "SGB_UDIFF_MEMBERS: the supplied members do not match the declared members"
        )
    exchange = manifest["provider_id"].upper()
    [partition] = manifest["partitions"]
    day = date.fromisoformat(partition["observed_range"]["start"])
    layout = "legacy" if legacy else "udiff"
    raw_member = f"raw/{exchange.lower()}_{layout}_{day:%d%m%Y}.csv"
    archive_member = f"raw/{exchange.lower()}_{layout}_{day:%d%m%Y}.zip"
    source_archive = members.get(archive_member)
    if source_archive is not None:
        if set(members) != {NORMALIZED_MEMBER, raw_member, archive_member}:
            raise PackageEError("SGB_UDIFF_MEMBERS: the retained members do not match the session")
    elif set(members) != {NORMALIZED_MEMBER, raw_member}:
        raise PackageEError("SGB_UDIFF_MEMBERS: the raw member does not match the session")
    rows = rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(manifest, rows, registry)
    requested = DateRange(
        date.fromisoformat(partition["expected_range"]["start"]),
        date.fromisoformat(partition["expected_range"]["end"]),
    )
    rebuilt = build_sgb_quotes_candidate(
        members[raw_member],
        exchange=exchange,
        sgb_series=series,
        requested=requested,
        fetched_at=contract.instant(manifest["fetched_at"]) if manifest["fetched_at"] else None,
        created_at=contract.instant(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
        sgb_symbol_prefixes=prefixes or None,
        source_archive=source_archive,
        legacy=legacy,
    )
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise PackageEError(
            "SGB_UDIFF_EVIDENCE_MISMATCH: normalized bytes are not the parser's projection of "
            "the retained report"
        )


# --- RBI issuer index and redemption announcements (ING1.30/32) ----------------------

RBI_SGB_INDEX_SOURCE_REF = "rbi_bs_swarnabharat_index_html"
RBI_SGB_INDEX_BYTES_LIMIT = 512 * 1024
RBI_SGB_INDEX_ROW_LIMIT = 2_048
RBI_SGB_MASTER_TASK = TaskKey("sgb_master", "rbi", "local_direct")
RBI_SGB_MASTER_SOURCE_REF = "rbi_sgb_scheme_notification_html"
RBI_SGB_MASTER_MAPPING_VERSION = "rbi_sgb_notification_issue_dates_v1"
RBI_SGB_NOTIFICATION_BYTES_LIMIT = 512 * 1024
RBI_SGB_EVENT_TASK = TaskKey("sgb_events", "rbi", "local_direct")
RBI_SGB_EVENT_MAPPING_VERSION = "rbi_sgb_redemption_press_release_v1"
RBI_SGB_EVENT_SOURCE_REF = "rbi_sgb_redemption_press_release_html"
RBI_SGB_PR_BYTES_LIMIT = 512 * 1024

_RBI_ENTRY_DATE = re.compile(r"([A-Z][a-z]{2}) ([0-9]{1,2}), ([0-9]{4}) (.+)")
_RBI_NOTIFICATION_URL = re.compile(r"NotificationUser\.aspx\?Id=([0-9]+)", re.IGNORECASE)
_RBI_PRESS_URL = re.compile(r"BS_PressReleaseDisplay\.aspx\?prid=([0-9]+)", re.IGNORECASE)
_RBI_PR_TITLE = re.compile(
    r"(?P<kind>Final|Premature) redemption under Sovereign Gold Bond \(SGB\) Scheme"
    r" - Redemption Price for (?P<repeat>final|premature) redemption of SGB "
    r"(?P<series>[0-9]{4}-[0-9]{2}) Series[- ]?(?P<roman>[IVX]+)"
    r" due on (?P<due>[A-Z][a-z]+ [0-9]{1,2}, [0-9]{4})"
)
_RBI_PR_DATELINE = re.compile(r"Date : ([A-Z][a-z]{2} [0-9]{1,2}, [0-9]{4})")
_RBI_PR_PRICE = re.compile(r"₹\s?([0-9][0-9,]*)/-")
_RBI_PR_ISSUE = re.compile(r"Issue date ([A-Z][a-z]+ [0-9]{1,2}, [0-9]{4})")
_RBI_PR_NUMBER = re.compile(r"Press Release: ([0-9]{4}-[0-9]{4}/[0-9]+)")
_RBI_PR_GOI = re.compile(r"GOI notification (F\.No\.[0-9()A-Za-z&/.-]+?) dated")


@dataclass(frozen=True, slots=True)
class RbiSgbIndexEntry:
    """One dated document link on the issuer's SGB index page."""

    published: date | None
    section: str
    kind: str  # notification | press_release | data_release | scheme_document | other
    title: str
    url: str
    document_id: str | None


def _rbi_soup(raw: bytes, byte_limit: int, code: str) -> Any:
    if type(raw) is not bytes:
        raise PackageEError(f"{code}_INPUT: the page is bytes")
    if not raw or len(raw) > byte_limit:
        raise PackageEError(f"{code}_SIZE: the page is empty or exceeds the byte bound")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise PackageEError(f"{code}_DECODE: the page is not valid UTF-8") from None
    return BeautifulSoup(text, "html.parser")


def parse_rbi_sgb_index(raw: bytes) -> tuple[RbiSgbIndexEntry, ...]:
    """Inventory the RBI issuer index page without inventing observations.

    Every row with exactly one link becomes an entry with its date (when
    the row carries the documented ``Mon DD, YYYY`` prefix), the current
    section heading, a kind classified from the documented URL shapes, and
    the notification/press-release document id. Linkless rows are section
    headings, not entries. The index names where the official evidence
    lives (per-tranche notification terms, redemption press releases); it
    never becomes tranche or event rows by itself.
    """
    soup = _rbi_soup(raw, RBI_SGB_INDEX_BYTES_LIMIT, "RBI_SGB_INDEX")
    entries: list[RbiSgbIndexEntry] = []
    section = ""
    for table in soup.find_all("table"):
        for row in table.find_all("tr"):
            if len(entries) > RBI_SGB_INDEX_ROW_LIMIT:
                raise PackageEError("RBI_SGB_INDEX_LIMIT: too many index rows")
            links = row.find_all("a", href=True)
            text = " ".join(row.get_text(" ").split())
            if not links:
                if text:
                    section = text
                continue
            if len(links) != 1 or not links[0]["href"].lower().startswith("https://"):
                raise PackageEError("RBI_SGB_INDEX_ROW: an entry row carries one HTTPS link")
            url = links[0]["href"]
            published: date | None = None
            title = text
            match = _RBI_ENTRY_DATE.fullmatch(text)
            if match is not None:
                published = date(
                    int(match.group(3)),
                    _month(match.group(1), "RBI_SGB_INDEX_DATE"),
                    int(match.group(2)),
                )
                title = match.group(4)
            kind = "other"
            document_id: str | None = None
            if (notification := _RBI_NOTIFICATION_URL.search(url)) is not None:
                kind, document_id = "notification", notification.group(1)
            elif (press := _RBI_PRESS_URL.search(url)) is not None:
                kind, document_id = "press_release", press.group(1)
            elif url.casefold().endswith(".xlsx"):
                kind = "data_release"
            elif url.casefold().endswith(".pdf"):
                kind = "scheme_document"
            entries.append(
                RbiSgbIndexEntry(
                    published=published,
                    section=section,
                    kind=kind,
                    title=title,
                    url=url,
                    document_id=document_id,
                )
            )
    if not entries:
        raise PackageEError("RBI_SGB_INDEX_EMPTY: the index carries at least one entry")
    return tuple(entries)


@dataclass(frozen=True, slots=True)
class RbiSgbIssueTranche:
    """Issue facts explicitly listed in one RBI scheme notification."""

    label: str
    issue_date: date
    subscription_period: str


@dataclass(frozen=True, slots=True)
class SgbTermsEvidence:
    """One HTML listing/issuer row keyed by ISIN with field-level provenance."""

    isin: str
    fields: Mapping[str, str]
    provenance: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class SgbTrancheBridge:
    """Visible outcome of attempting an exact official tranche-to-ISIN bridge."""

    tranche: str
    candidate_isins: tuple[str, ...]
    status: str
    evidence: SgbTermsEvidence | None


SGB_TERM_FIELDS = (
    "tranche",
    "issue_date",
    "issue_price_inr",
    "online_issue_price_inr",
    "coupon_percent",
    "coupon_frequency",
    "original_maturity_date",
    "premature_redemption_eligibility",
)
SGB_REQUIRED_TERM_FIELDS = (
    "issue_date",
    "issue_price_inr",
    "coupon_percent",
    "coupon_frequency",
    "original_maturity_date",
    "premature_redemption_eligibility",
)
_SGB_OPTIONAL_TERM_FIELDS = ("tranche", "online_issue_price_inr")
_SGB_TERM_HEADER_MAP = {
    "tranche": ("tranche", "series", "security name", "instrument name"),
    "issue_date": ("issue date", "date of issue", "allotment date"),
    "issue_price_inr": ("issue price", "nominal issue price", "nominal value"),
    "online_issue_price_inr": ("online issue price", "digital issue price"),
    "coupon_percent": ("coupon rate", "coupon", "interest rate"),
    "coupon_frequency": ("coupon frequency", "interest payment frequency", "payment frequency"),
    "original_maturity_date": ("maturity date", "redemption date", "date of redemption"),
    "premature_redemption_eligibility": (
        "premature redemption",
        "early redemption",
        "premature redemption eligibility",
    ),
}
_SGB_ISIN_IN_TEXT = re.compile(r"\bIN[0-9A-Z]{10}\b")


def parse_sgb_listing_notice_html(
    raw: bytes, *, source: str, evidence_ref: str
) -> tuple[SgbTermsEvidence, ...]:
    """Extract explicitly labelled SGB fields from official listing-notice HTML.

    This parser consumes HTML text only. It never follows links or reads
    embedded documents; PDF URLs and anchors are ignored. Tables must contain
    an ISIN column and explicit field labels so a page-layout change cannot
    silently shift values between terms.
    """
    if source not in {"nse_listing_notice_html", "bse_listing_notice_html"}:
        raise PackageEError("SGB_TERMS_SOURCE: only approved official listing HTML is allowed")
    if not evidence_ref.startswith(("https://www.nseindia.com/", "https://www.bseindia.com/")):
        raise PackageEError("SGB_TERMS_EVIDENCE: expected an official exchange HTTPS reference")
    soup = _rbi_soup(raw, RBI_SGB_NOTIFICATION_BYTES_LIMIT, "SGB_TERMS_HTML")
    evidence: list[SgbTermsEvidence] = []
    for table in soup.find_all("table"):
        rows = table.find_all("tr")
        if not rows:
            continue
        header_cells = rows[0].find_all(["th", "td"], recursive=False)
        headers = [" ".join(cell.get_text(" ").split()).casefold() for cell in header_cells]
        if not any("isin" in header for header in headers):
            continue
        indexes: dict[str, int] = {}
        for field, labels in _SGB_TERM_HEADER_MAP.items():
            matches = [
                (len(label), index)
                for index, header in enumerate(headers)
                for label in labels
                if label in header and not (field == "issue_price_inr" and "online" in header)
            ]
            if matches:
                indexes[field] = max(matches)[1]
        isin_index = next(i for i, header in enumerate(headers) if "isin" in header)
        for row in rows[1:]:
            cells = [
                " ".join(cell.get_text(" ").split())
                for cell in row.find_all(["td", "th"], recursive=False)
            ]
            if len(cells) != len(headers):
                continue
            isin_match = _SGB_ISIN_IN_TEXT.search(cells[isin_index])
            if isin_match is None:
                continue
            isin = _checked_isin(isin_match.group(), "SGB_TERMS_ISIN")
            values: dict[str, str] = {}
            refs: dict[str, str] = {}
            for field, index in indexes.items():
                value = cells[index].strip()
                if value:
                    values[field] = value
                    refs[field] = f"{source}:{evidence_ref}"
            evidence.append(SgbTermsEvidence(isin, values, refs))
    if not evidence:
        raise PackageEError("SGB_TERMS_HTML_EMPTY: no labelled ISIN-keyed terms rows found")
    if len(evidence) > SGB_MASTER_RECORD_LIMIT:
        raise PackageEError("SGB_TERMS_HTML_LIMIT: too many rows")
    return tuple(evidence)


def parse_icici_sgb_bond_html(raw: bytes, *, evidence_ref: str) -> SgbTermsEvidence:
    """Parse one ICICI Direct per-ISIN SGB product page as third-party evidence.

    The page is not an issuer record. Values remain attributed to ICICI Direct,
    whose disclaimer disclaims completeness/correctness and restricts
    redistribution; callers must preserve that source caveat. Only explicitly
    labelled page fields are used. In particular, no premature-redemption
    eligibility is inferred from a generic scheme rule.
    """
    if (
        re.fullmatch(
            r"https://www\.icicidirect\.com/fd-and-bonds/[^?#]+/IN[0-9A-Z]{10}",
            evidence_ref,
            re.IGNORECASE,
        )
        is None
    ):
        raise PackageEError("SGB_TERMS_EVIDENCE: expected an ICICI Direct per-ISIN HTTPS page")
    isin = evidence_ref.rsplit("/", 1)[-1].upper()
    _checked_isin(isin, "SGB_TERMS_ISIN")
    soup = _rbi_soup(raw, RBI_SGB_NOTIFICATION_BYTES_LIMIT, "ICICI_SGB_TERMS_HTML")
    body_text = soup.body.get_text(" ", strip=True) if soup.body else ""
    if re.search(rf"\bISIN\s*:\s*{re.escape(isin)}\b", body_text, re.IGNORECASE) is None:
        raise PackageEError("ICICI_SGB_ISIN: page body does not identify the URL ISIN")
    if re.search(r"\bsovereign\s+gold\s+bond", body_text, re.IGNORECASE) is None:
        raise PackageEError("ICICI_SGB_IDENTITY: page body does not identify an SGB")

    labels = {
        "coupon_percent": "coupon rate",
        "issue_price_inr": "issue price",
        "original_maturity_date": "maturity date",
        "coupon_frequency": "coupon frequency",
        "issue_date": "issue date",
    }
    fields: dict[str, str] = {}
    for field, expected_label in labels.items():
        heading = next(
            (
                item
                for item in soup.find_all("h4")
                if " ".join(item.get_text(" ").split()).casefold() == expected_label
            ),
            None,
        )
        if heading is None:
            continue
        field_container = heading.find_parent("div", class_="col-sm-4")
        value_node = (
            None if field_container is None else field_container.find("h5", class_="label_value")
        )
        if value_node is None:
            continue
        value = " ".join(value_node.get_text(" ").split())
        if field == "issue_price_inr":
            match = re.search(r"(?<![0-9])([0-9][0-9,]*(?:\.[0-9]+)?)(?![0-9])", value)
            if match:
                fields[field] = match.group(1).replace(",", "")
        elif field == "coupon_percent":
            match = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*%", value)
            if match:
                fields[field] = match.group(1)
        elif field in {"original_maturity_date", "issue_date"}:
            try:
                fields[field] = datetime.strptime(value, "%d-%b-%Y").date().isoformat()
            except ValueError:
                # A source-layout/date-format change remains an explicit gap.
                continue
        elif value and value not in {"-", "--"}:
            fields[field] = value
    if not fields:
        raise PackageEError("ICICI_SGB_TERMS_EMPTY: no labelled per-ISIN fields found")
    provenance = {
        field: f"icici_direct_html:{evidence_ref}:third_party_unverified_terms" for field in fields
    }
    return SgbTermsEvidence(isin, fields, provenance)


ICICI_SGB_SOURCE = "icici_direct_sgb_issue_html"
ICICI_SGB_MEMBER = "raw/icici_direct_sgb_issue.html"
ICICI_SGB_HOST = "www.icicidirect.com"
ICICI_SGB_LISTING = f"https://{ICICI_SGB_HOST}/fd-and-bonds/sovereign-gold-bonds-listing"
_ICICI_SGB_PATH = re.compile(r"/fd-and-bonds/[a-z0-9-]+/(in[0-9a-z]{10})")
_ICICI_SGB_TASK = TaskKey("sgb_master", "icici_direct", "local_direct")


def icici_sgb_listing_url(raw: bytes, isin: str) -> str:
    """Resolve a listing link by exact ISIN and constrain its HTTPS origin."""
    key = _checked_isin(isin, "SGB_TERMS_ISIN").lower()
    soup = _rbi_soup(raw, 1024 * 1024, "ICICI_SGB_LISTING")
    prefix = f"https://{ICICI_SGB_HOST}"
    paths = set()
    for link in soup.find_all("a", href=True):
        path = str(link["href"]).removeprefix(prefix)
        match = _ICICI_SGB_PATH.fullmatch(path)
        if match is not None and match[1] == key:
            paths.add(path)
    if len(paths) != 1:
        raise PackageEError("ICICI_SGB_LISTING_ISIN_UNRESOLVED")
    return prefix + paths.pop()


def icici_sgb_issue_url(raw: bytes) -> str:
    soup = _rbi_soup(raw, RBI_SGB_NOTIFICATION_BYTES_LIMIT, "ICICI_SGB_TERMS_HTML")
    links = soup.find_all("link", rel="canonical")
    prefix = f"https://{ICICI_SGB_HOST}"
    if len(links) != 1:
        raise PackageEError("ICICI_SGB_CANONICAL_URL")
    url = links[0].get("href")
    if (
        not isinstance(url, str)
        or not url.startswith(prefix)
        or not _ICICI_SGB_PATH.fullmatch(url.removeprefix(prefix))
    ):
        raise PackageEError("ICICI_SGB_CANONICAL_URL")
    return url


def build_icici_sgb_candidate(
    raw: bytes,
    *,
    created_at: datetime,
    fetched_at: datetime | None,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """Retain one broker-reported ISIN term record as unverified evidence."""
    url = icici_sgb_issue_url(raw)
    claim = parse_icici_sgb_bond_html(raw, evidence_ref=url)
    fields = claim.fields
    if "issue_date" not in fields:
        raise PackageEError("ICICI_SGB_ISSUE_DATE_UNAVAILABLE")
    issue = date.fromisoformat(fields["issue_date"])
    terms = "Third-party unverified terms; issue price mode unspecified"
    if "coupon_frequency" in fields:
        terms += f"; coupon frequency: {fields['coupon_frequency']}"
    row = dict(
        schema_version=1,
        **_ICICI_SGB_TASK.fields(),
        frequency="event",
        unit="mixed_disclosure",
        basis="issue_terms",
        subject=dict(kind="tranche", namespace="isin", key=claim.isin),
        provider_key=claim.isin,
        observation_key="issue_terms",
        observed=DateRange(issue, issue).fields(),
        session_timezone=None,
        published_at=None,
        fetched_at=None,
        observed_at=None,
        evidence=sha256(raw).hexdigest(),
        revision=0,
        revision_status="unknown",
        data_class="observed",
        quality="warning",
        values=dict(
            isin=claim.isin,
            exchange=None,
            symbol=None,
            nse_symbol=None,
            bse_symbol=None,
            issue_date=issue.isoformat(),
            maturity_date=fields.get("original_maturity_date"),
            early_redemption_from=None,
            coupon_percent=fields.get("coupon_percent"),
            issue_price_inr=fields.get("issue_price_inr"),
            terms=terms,
        ),
    )
    return build_package_e_candidate(
        task=_ICICI_SGB_TASK,
        rows=[row],
        raw_members={ICICI_SGB_MEMBER: (raw, "text/html")},
        requested=DateRange(issue, issue),
        partition_id=f"icici_sgb_{claim.isin.lower()}",
        scope="icici_sgb_issue_claims",
        source_ref=ICICI_SGB_SOURCE,
        mapping_version="icici_sgb_issue_terms_v1",
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def merge_sgb_terms_crosswalk(
    evidence: Sequence[SgbTermsEvidence],
) -> tuple[Document, ...]:
    """Merge field claims by ISIN without overwriting disagreements."""
    merged: dict[str, dict[str, Any]] = {}
    for item in evidence:
        isin = _checked_isin(item.isin, "SGB_TERMS_ISIN")
        if set(item.provenance) != set(item.fields) or any(
            not isinstance(source, str) or not source.strip() for source in item.provenance.values()
        ):
            raise PackageEError("SGB_TERMS_PROVENANCE: every term claim requires its own source")
        row = merged.setdefault(
            isin,
            {"isin": isin, "fields": {}, "provenance": {}, "conflicts": {}},
        )
        for field, value in item.fields.items():
            if field not in SGB_TERM_FIELDS or not isinstance(value, str) or not value.strip():
                raise PackageEError("SGB_TERMS_FIELD: unsupported or empty term field")
            if field in row["conflicts"]:
                row["conflicts"][field].append(
                    {"value": value.strip(), "source": item.provenance[field]}
                )
                continue
            prior = row["fields"].get(field)
            if prior is None:
                row["fields"][field] = value.strip()
                row["provenance"][field] = [item.provenance[field]]
            elif prior == value.strip():
                row["provenance"][field].append(item.provenance[field])
            else:
                row["conflicts"].setdefault(field, []).extend(
                    [
                        {"value": prior, "sources": row["provenance"][field]},
                        {"value": value.strip(), "source": item.provenance[field]},
                    ]
                )
                row["fields"].pop(field, None)
                row["provenance"].pop(field, None)
    return tuple(merged[key] for key in sorted(merged))


def finalize_sgb_terms_crosswalk(
    isins: Sequence[str], evidence: Sequence[SgbTermsEvidence]
) -> tuple[Document, ...]:
    """Return a complete per-ISIN disposition, including explicit missing fields."""
    valid_isins = tuple(dict.fromkeys(_checked_isin(value, "SGB_TERMS_ISIN") for value in isins))
    if len(valid_isins) != len(isins):
        raise PackageEError("SGB_TERMS_UNIVERSE: duplicate ISIN in requested universe")
    by_isin = {row["isin"]: row for row in merge_sgb_terms_crosswalk(evidence)}
    unknown = set(by_isin) - set(valid_isins)
    if unknown:
        raise PackageEError("SGB_TERMS_UNIVERSE: evidence ISIN is outside the declared universe")
    result = []
    for isin in valid_isins:
        row = by_isin.get(isin, {"isin": isin, "fields": {}, "provenance": {}, "conflicts": {}})
        missing = [
            field
            for field in SGB_REQUIRED_TERM_FIELDS
            if field not in row["fields"] and field not in row["conflicts"]
        ]
        row["missing_fields"] = missing
        row["missing_optional_fields"] = [
            field
            for field in _SGB_OPTIONAL_TERM_FIELDS
            if field not in row["fields"] and field not in row["conflicts"]
        ]
        schedule_missing = [
            field
            for field in SGB_REQUIRED_TERM_FIELDS
            if field not in row["fields"] or field in row["conflicts"]
        ]
        unverified = [
            field
            for field in SGB_REQUIRED_TERM_FIELDS
            if field in row["fields"]
            and all("third_party_unverified_terms" in source for source in row["provenance"][field])
        ]
        row["schedule_core_missing_fields"] = schedule_missing
        row["schedule_core_unverified_fields"] = unverified
        row["schedule_terms_status"] = (
            "incomplete_or_conflicted"
            if schedule_missing
            else "core_terms_unverified"
            if unverified
            else "core_terms_verified_amount_basis_not_assessed"
        )
        row["verification_status"] = (
            "conflicting"
            if row["conflicts"]
            else "unverified"
            if unverified and not missing
            else "complete"
            if not missing
            else "incomplete"
        )
        result.append(row)
    return tuple(result)


def _exact_sgb_tranche_matches(
    tranche: str, listings: Sequence[SgbTermsEvidence]
) -> tuple[str, ...]:
    """Resolve a tranche label only on exact normalized text, never by symbol/date guess."""
    normalized = " ".join(tranche.casefold().split())
    return tuple(
        sorted(
            {
                row.isin
                for row in listings
                if isinstance(row.fields.get("tranche"), str)
                and " ".join(row.fields["tranche"].casefold().split()) == normalized
            }
        )
    )


def rbi_sgb_notification_evidence(
    tranches: Sequence[RbiSgbIssueTranche],
    listings: Sequence[SgbTermsEvidence],
    *,
    evidence_ref: str,
) -> tuple[SgbTrancheBridge, ...]:
    """Attach RBI issue dates and report unmatched/ambiguous tranche bridges."""
    if (
        re.fullmatch(
            r"https://(?:www\.)?rbi\.org\.in/Scripts/NotificationUser\.aspx\?Id=[0-9]{1,8}&Mode=[0-9]",
            evidence_ref,
        )
        is None
    ):
        raise PackageEError("SGB_RBI_EVIDENCE: expected an RBI notification HTML URL")
    output: list[SgbTrancheBridge] = []
    for tranche in tranches:
        matches = _exact_sgb_tranche_matches(tranche.label, listings)
        evidence = (
            SgbTermsEvidence(
                matches[0],
                {"issue_date": tranche.issue_date.isoformat()},
                {"issue_date": f"rbi_notification_html:{evidence_ref}"},
            )
            if len(matches) == 1
            else None
        )
        output.append(
            SgbTrancheBridge(
                tranche=tranche.label,
                candidate_isins=matches,
                status="matched" if evidence else "unmatched" if not matches else "ambiguous",
                evidence=evidence,
            )
        )
    return tuple(output)


_RBI_ISSUE_DATE = re.compile(r"([A-Z][a-z]+) ([0-9]{1,2}), ([0-9]{4})(?:, [A-Z][a-z]+)?")
_RBI_AMENDMENT_NOTICE = re.compile(
    r"\bshift(?:ed)?\s+the\s+(?:issue|issuance)\s+date\b"
    r"|\b(?:issue|issuance)\s+date\s+(?:has been|is)\s+"
    r"(?:changed|revised|shifted|rescheduled|postponed)\b"
    r"|\b(?:issue|issuance|subscription)\s+(?:date|period)\s+"
    r"(?:has been|is)\s+(?:amended|revised|rescheduled|postponed)\b",
    re.I,
)
_RBI_PROSE_LABEL = re.compile(
    r"\bSovereign Gold Bonds,\s*(20[0-9]{2}(?:\s*[-–/]\s*[0-9]{2,4})?)\b",
    re.I,
)
_RBI_PROSE_SUBSCRIPTION = re.compile(
    r"\bwith effect from\s+([A-Z][a-z]+ [0-9]{1,2}, 20[0-9]{2})"
    r"\s+to\s+([A-Z][a-z]+ [0-9]{1,2}, 20[0-9]{2})\b",
    re.I,
)
_RBI_PROSE_ISSUE_DATE = re.compile(
    r"\bDate of issuance shall be\s+([A-Z][a-z]+ [0-9]{1,2}, 20[0-9]{2})\b",
    re.I,
)


def parse_rbi_sgb_notification(raw: bytes) -> tuple[RbiSgbIssueTranche, ...]:
    """Read only explicit tranche labels, subscription periods and issue dates.

    Coupon, price, ISIN, maturity and redemption dates are deliberately not
    inferred from the scheme name or from the linked-but-separate terms PDF.
    """
    soup = _rbi_soup(raw, RBI_SGB_NOTIFICATION_BYTES_LIMIT, "RBI_SGB_NOTIFICATION")
    text = " ".join(soup.get_text(" ").split())
    if _RBI_AMENDMENT_NOTICE.search(text):
        raise PackageEError(
            "RBI_SGB_NOTIFICATION_AMENDMENT: amendment precedence is not established"
        )
    tranches: dict[tuple[str, date], RbiSgbIssueTranche] = {}
    for table in soup.find_all("table"):
        rows = table.find_all("tr", recursive=False)
        header_index: int | None = None
        for index, row in enumerate(rows):
            cells = [
                " ".join(cell.get_text(" ").split()).casefold()
                for cell in row.find_all(["td", "th"], recursive=False)
            ]
            joined = " ".join(cells)
            has_subscription = (
                "date of subscription" in joined or "subscription period" in joined
            )
            has_issuance = "date of issuance" in joined or "date of issue" in joined
            if "tranche" in joined and has_subscription and has_issuance:
                header_index = index
                break
        if header_index is None:
            continue
        for row in rows[header_index + 1 :]:
            cells = [
                " ".join(cell.get_text(" ").split())
                for cell in row.find_all(["td", "th"], recursive=False)
            ]
            if len(cells) != 4 or not cells[0].rstrip(".").isdigit():
                continue
            label = cells[1].strip()
            date_match = _RBI_ISSUE_DATE.search(cells[3])
            if not label or date_match is None:
                raise PackageEError(
                    "RBI_SGB_NOTIFICATION_ROW: issue row has a tranche and explicit issuance date"
                )
            issue_date = _parse_rbi_english_date(
                " ".join(date_match.group(index) for index in (1, 2, 3))
            )
            if issue_date is None:
                raise PackageEError(
                    "RBI_SGB_NOTIFICATION_DATE: issuance date is a calendar date"
                )
            tranche = RbiSgbIssueTranche(label, issue_date, cells[2])
            tranches[(label, issue_date)] = tranche
    if not tranches:
        labels = set(_RBI_PROSE_LABEL.findall(text))
        periods = set(_RBI_PROSE_SUBSCRIPTION.findall(text))
        issue_dates = set(_RBI_PROSE_ISSUE_DATE.findall(text))
        label = max(labels, key=len) if labels else ""
        label_is_unambiguous = bool(label) and all(
            label.startswith(variant) for variant in labels
        )
        if label_is_unambiguous and len(periods) == len(issue_dates) == 1:
            (start_text, end_text), = periods
            (issue_date_text,) = issue_dates
            start = _parse_rbi_english_date(start_text)
            end = _parse_rbi_english_date(end_text)
            issue_date = _parse_rbi_english_date(issue_date_text)
            if start is None or end is None or issue_date is None:
                raise PackageEError(
                    "RBI_SGB_NOTIFICATION_DATE: explicit prose dates are calendar dates"
                )
            if start > end:
                raise PackageEError(
                    "RBI_SGB_NOTIFICATION_PERIOD: explicit subscription period is ordered"
                )
            label = f"Sovereign Gold Bonds, {label}"
            period = f"{start_text} to {end_text}"
            tranches[(label, issue_date)] = RbiSgbIssueTranche(label, issue_date, period)
    if not tranches:
        raise PackageEError(
            "RBI_SGB_NOTIFICATION_EMPTY: no supported tranche issuance data was found"
        )
    if len(tranches) > 64:
        raise PackageEError("RBI_SGB_NOTIFICATION_LIMIT: too many issue rows")
    return tuple(sorted(tranches.values(), key=lambda item: (item.issue_date, item.label)))


def _parse_rbi_english_date(value: str) -> date | None:
    for date_format in ("%B %d %Y", "%b %d %Y", "%B %d, %Y", "%b %d, %Y"):
        try:
            return datetime.strptime(value, date_format).date()
        except ValueError:
            continue
    return None


@dataclass(frozen=True, slots=True)
class RbiSgbIssuePrice:
    """Issue price and subscription period stated in one RBI HTML release."""

    tranche: str
    subscription_period: str
    nominal_price_inr: str
    online_price_inr: str | None
    press_release: str


def rbi_sgb_issue_price_evidence(
    issue: RbiSgbIssuePrice,
    listings: Sequence[SgbTermsEvidence],
    *,
    evidence_ref: str,
) -> SgbTrancheBridge:
    """Attach RBI HTML issue prices and report unmatched/ambiguous exact bridges."""
    if (
        re.fullmatch(
            r"https://(?:www\.)?rbi\.org\.in/Scripts/BS_PressReleaseDisplay\.aspx\?prid=[0-9]{1,8}",
            evidence_ref,
        )
        is None
    ):
        raise PackageEError("SGB_RBI_EVIDENCE: expected an RBI issue-price HTML URL")
    matches = _exact_sgb_tranche_matches(issue.tranche, listings)
    if len(matches) != 1:
        return SgbTrancheBridge(
            issue.tranche,
            matches,
            "unmatched" if not matches else "ambiguous",
            None,
        )
    fields = {"issue_price_inr": issue.nominal_price_inr}
    if issue.online_price_inr is not None:
        fields["online_issue_price_inr"] = issue.online_price_inr
    return SgbTrancheBridge(
        issue.tranche,
        matches,
        "matched",
        SgbTermsEvidence(
            matches[0],
            fields,
            {field: f"rbi_press_release_html:{evidence_ref}" for field in fields},
        ),
    )


_RBI_SGB_ISSUE_TITLE = re.compile(
    r"Sovereign Gold Bond(?: Scheme)?\s+(?P<year>[0-9]{4}-[0-9]{2})"
    r"\s+Series\s*[- ]?\s*(?P<series>[IVXLCDM]+)\s*-\s*Issue Price",
    re.IGNORECASE,
)
_RBI_SGB_SUBSCRIPTION = re.compile(
    r"open for subscription (?:during|from)\s+(?P<period>[A-Za-z]+ [0-9]{1,2}"
    r"\s*(?:[–-]|to)\s*[A-Za-z]*\s*[0-9]{1,2},? [0-9]{4})",
    re.IGNORECASE,
)
_RBI_SGB_NOMINAL_PRICE = re.compile(
    r"(?:nominal value of the bond .*? works out to|issue price .*? fixed at)"
    r"\s*(?:₹|Rs\.?)\s*([0-9,]+)",
    re.IGNORECASE,
)
_RBI_SGB_ONLINE_PRICE = re.compile(
    r"issue price of Gold Bond will be\s*(?:₹|Rs\.?)\s*([0-9,]+)", re.IGNORECASE
)
_RBI_SGB_PRESS_NUMBER = re.compile(r"Press Release:\s*([0-9]{4}-[0-9]{4}/[0-9]+)")


def parse_rbi_sgb_issue_price_html(raw: bytes) -> RbiSgbIssuePrice:
    """Extract RBI tranche price facts from the HTML body, never its PDF link."""
    soup = _rbi_soup(raw, RBI_SGB_PR_BYTES_LIMIT, "RBI_SGB_ISSUE_PRICE")
    lines = [" ".join(line.split()) for line in soup.get_text("\n").splitlines()]
    title = next((line for line in lines if _RBI_SGB_ISSUE_TITLE.fullmatch(line)), None)
    text = " ".join(lines)
    title_match = None if title is None else _RBI_SGB_ISSUE_TITLE.fullmatch(title)
    if title_match is None:
        raise PackageEError("RBI_SGB_ISSUE_PRICE_TITLE: unsupported RBI HTML title")
    subscription = _RBI_SGB_SUBSCRIPTION.search(text)
    nominal = _RBI_SGB_NOMINAL_PRICE.search(text)
    press_number = _RBI_SGB_PRESS_NUMBER.search(text)
    if subscription is None or nominal is None or press_number is None:
        raise PackageEError("RBI_SGB_ISSUE_PRICE_FIELDS: required HTML fields are missing")
    online = _RBI_SGB_ONLINE_PRICE.search(text)
    return RbiSgbIssuePrice(
        tranche=f"{title_match.group('year')} Series {title_match.group('series').upper()}",
        subscription_period=subscription.group("period"),
        nominal_price_inr=nominal.group(1).replace(",", ""),
        online_price_inr=None if online is None else online.group(1).replace(",", ""),
        press_release=press_number.group(1),
    )


def rbi_sgb_notification_rows(
    tranches: Sequence[RbiSgbIssueTranche], *, document_id: str, evidence: str
) -> tuple[Document, ...]:
    """Project explicit issue dates without implying unobserved tranche terms."""
    if re.fullmatch(r"[0-9]{1,8}", document_id) is None or not tranches:
        raise PackageEError("RBI_SGB_NOTIFICATION_ID: a document id and issue rows are required")
    rows: list[Document] = []
    for tranche in tranches:
        normalized_label = re.sub(r"[^A-Za-z0-9_.:-]+", ".", tranche.label).strip(".")
        key = f"{document_id}:{normalized_label}"
        issue = tranche.issue_date.isoformat()
        rows.append(
            {
                "schema_version": 1,
                **RBI_SGB_MASTER_TASK.fields(),
                "frequency": "event",
                "unit": "mixed_disclosure",
                "basis": "issue_terms",
                "subject": {"kind": "tranche", "namespace": "rbi", "key": key},
                "provider_key": key,
                "observation_key": "issue_terms",
                "observed": {"start": issue, "end": issue},
                "session_timezone": None,
                "published_at": None,
                "fetched_at": None,
                "observed_at": None,
                "evidence": evidence,
                "revision": 0,
                "revision_status": "unknown",
                "data_class": "observed",
                "quality": "warning",
                "values": {
                    "isin": None,
                    "exchange": None,
                    "symbol": None,
                    "nse_symbol": None,
                    "bse_symbol": None,
                    "issue_date": issue,
                    "maturity_date": None,
                    "early_redemption_from": None,
                    "coupon_percent": None,
                    "issue_price_inr": None,
                    "terms": (
                        f"RBI notification {document_id}; tranche={tranche.label}; "
                        f"subscription_period={tranche.subscription_period}; other terms not "
                        "present in the sampled notification body"
                    ),
                },
            }
        )
    return tuple(rows)


def build_rbi_sgb_notification_candidate(
    raw: bytes,
    *,
    document_id: str,
    raw_member: str,
    index_raw: bytes | None = None,
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """Build RBI issue-date rows with optional retained index discovery evidence."""
    tranches = parse_rbi_sgb_notification(raw)
    rows = rbi_sgb_notification_rows(
        tranches, document_id=document_id, evidence=sha256(raw).hexdigest()
    )
    starts = [item.issue_date for item in tranches]
    raw_members = {raw_member: (raw, "text/html")}
    if index_raw is not None:
        entries = parse_rbi_sgb_index(index_raw)
        if not any(
            entry.kind == "notification" and entry.document_id == document_id for entry in entries
        ):
            raise PackageEError(
                "RBI_SGB_NOTIFICATION_INDEX: retained RBI index does not identify this notification"
            )
        raw_members["raw/rbi_sgb_index.html"] = (index_raw, "text/html")
    return build_package_e_candidate(
        task=RBI_SGB_MASTER_TASK,
        rows=rows,
        raw_members=raw_members,
        requested=DateRange(min(starts), max(starts)),
        partition_id=f"rbi_sgb_notification_{document_id}",
        scope="rbi_sgb_notification_issue_dates",
        source_ref=RBI_SGB_MASTER_SOURCE_REF,
        mapping_version=RBI_SGB_MASTER_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def verify_rbi_sgb_notification_candidate(
    manifest: Document, members: Mapping[str, bytes], registry: Document
) -> None:
    """Re-derive issue-date rows from their retained RBI notification."""
    if (
        manifest.get("source_ref") != RBI_SGB_MASTER_SOURCE_REF
        or manifest.get("mapping_version") != RBI_SGB_MASTER_MAPPING_VERSION
    ):
        raise PackageEError("RBI_SGB_NOTIFICATION_MEMBERS: not an RBI issue-terms package")
    raw_meta = [item for item in manifest["members"] if item["role"] == "raw"]
    index_meta = [item for item in raw_meta if item["path"] == "raw/rbi_sgb_index.html"]
    notification_meta = [item for item in raw_meta if item not in index_meta]
    if len(notification_meta) != 1 or len(index_meta) > 1:
        raise PackageEError(
            "RBI_SGB_NOTIFICATION_MEMBERS: one notification and optional index are required"
        )
    if any(item["path"] not in members for item in raw_meta):
        raise PackageEError("RBI_SGB_NOTIFICATION_MEMBERS: a raw member is missing")
    if set(members) != {item["path"] for item in raw_meta} | {NORMALIZED_MEMBER}:
        raise PackageEError("RBI_SGB_NOTIFICATION_MEMBERS: unexpected package members")
    normalized = rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(manifest, normalized, registry)
    partitions = manifest.get("partitions", [])
    if len(partitions) != 1:
        raise PackageEError(
            "RBI_SGB_NOTIFICATION_ID: exactly one notification partition is required"
        )
    match = re.fullmatch(r"rbi_sgb_notification_([0-9]{1,8})", partitions[0]["partition_id"])
    if match is None:
        raise PackageEError("RBI_SGB_NOTIFICATION_ID: partition carries its RBI document id")
    fetched_at = (
        None if manifest.get("fetched_at") is None else contract.instant(manifest["fetched_at"])
    )
    rebuilt = build_rbi_sgb_notification_candidate(
        members[notification_meta[0]["path"]],
        document_id=match.group(1),
        raw_member=notification_meta[0]["path"],
        index_raw=members[index_meta[0]["path"]] if index_meta else None,
        fetched_at=fetched_at,
        created_at=contract.instant(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise PackageEError(
            "RBI_SGB_NOTIFICATION_EVIDENCE_MISMATCH: normalized rows differ from retained RBI page"
        )


@dataclass(frozen=True, slots=True)
class RbiSgbRedemptionAnnouncement:
    """One official redemption announcement, exactly as the release states."""

    event_type: str  # final_redemption | premature_redemption
    series_key: str
    series_label: str
    announced_on: date
    due_on: date
    price_per_unit: str
    issue_date: date | None
    press_release: str
    goi_notification: str | None


def _rbi_day(token: str, code: str) -> date:
    match = re.fullmatch(r"([A-Za-z]+) ([0-9]{1,2}), ([0-9]{4})", token)
    if match is None:
        raise PackageEError(f"{code}: the date is a documented Month DD, YYYY form")
    try:
        return date(int(match.group(3)), _month(match.group(1), code), int(match.group(2)))
    except ValueError:
        raise PackageEError(f"{code}: the date is not a calendar date") from None


def parse_rbi_sgb_press_release(raw: bytes) -> RbiSgbRedemptionAnnouncement:
    """Parse one retained RBI SGB redemption press release, strictly.

    The accepted shape is exactly the retained prid=63964 sample: the
    dated title ``{Final|Premature} redemption under Sovereign Gold Bond
    (SGB) Scheme - Redemption Price for {kind} redemption of SGB
    <YYYY-YY> Series <roman> due on <Month DD, YYYY>``, the ``Date :``
    dateline, the per-unit INR price in the documented ``₹NNNNN/-`` form,
    the optional body issue date, the GOI notification reference and the
    ``Press Release:`` number. The older index-title shape that names the
    series in a trailing parenthesis is deliberately rejected until one
    such body is sampled. Nothing here confirms a payment: the release is
    an announcement, and a revised-price release for the same due date is
    a second announcement, never an overwrite.
    """
    soup = _rbi_soup(raw, RBI_SGB_PR_BYTES_LIMIT, "RBI_SGB_PR")
    text = " ".join(soup.get_text(" ").split())
    title = next(
        (
            line.strip()
            for line in soup.get_text("\n").splitlines()
            if _RBI_PR_TITLE.fullmatch(line.strip())
        ),
        None,
    )
    if title is None:
        raise PackageEError(
            "RBI_SGB_PR_TITLE: the release title is not the documented redemption announcement"
        )
    match = _RBI_PR_TITLE.fullmatch(title)
    assert match is not None
    if match.group("repeat") != match.group("kind").casefold():
        raise PackageEError(
            "RBI_SGB_PR_TITLE: the two redemption-kind mentions in the title must agree"
        )
    dateline = _RBI_PR_DATELINE.search(text)
    if dateline is None:
        raise PackageEError("RBI_SGB_PR_DATE: the documented dateline is missing")
    price = _RBI_PR_PRICE.search(text)
    if price is None:
        raise PackageEError("RBI_SGB_PR_PRICE: the documented per-unit price is missing")
    number = _RBI_PR_NUMBER.search(text)
    if number is None:
        raise PackageEError("RBI_SGB_PR_NUMBER: the press-release number is missing")
    issue = _RBI_PR_ISSUE.search(text)
    goi = _RBI_PR_GOI.search(text)
    return RbiSgbRedemptionAnnouncement(
        event_type=f"{match.group('kind').casefold()}_redemption",
        series_key=f"sgb_{match.group('series')}_series_{match.group('roman').casefold()}",
        series_label=f"SGB {match.group('series')} Series-{match.group('roman')}",
        announced_on=_rbi_day(dateline.group(1), "RBI_SGB_PR_DATE"),
        due_on=_rbi_day(match.group("due"), "RBI_SGB_PR_DUE"),
        price_per_unit=price.group(1).replace(",", ""),
        issue_date=None if issue is None else _rbi_day(issue.group(1), "RBI_SGB_PR_ISSUE"),
        press_release=number.group(1),
        goi_notification=None if goi is None else goi.group(1),
    )


def rbi_sgb_event_rows(
    announcement: RbiSgbRedemptionAnnouncement, *, evidence: str, fetched_at: datetime | None = None
) -> list[Document]:
    """Project one announcement into a single ``announced`` event row.

    The subject is the official RBI tranche identity from the release
    itself (the sampled release states no ISIN; linking it to ISIN-keyed
    identities belongs to the alias system, not to this row). The observed
    date is the announcement day; the due date and price ride in the
    values, and the row is never a confirmed payment.
    """
    fetched = _utc(fetched_at, "RBI_SGB_PR_FETCH_TIME")
    return [
        {
            "schema_version": 1,
            **RBI_SGB_EVENT_TASK.fields(),
            "frequency": "event",
            "unit": "inr_per_unit",
            "basis": "announced",
            "subject": {
                "kind": "tranche",
                "namespace": "rbi",
                "key": announcement.series_key,
            },
            "provider_key": f"pr:{announcement.press_release.replace('/', '_')}",
            "observation_key": f"{announcement.event_type}:{announcement.due_on.isoformat()}",
            "observed": {
                "start": announcement.announced_on.isoformat(),
                "end": announcement.announced_on.isoformat(),
            },
            "session_timezone": None,
            "published_at": None,
            "fetched_at": fetched,
            "observed_at": None,
            "evidence": evidence,
            "revision": 0,
            "revision_status": "unknown",
            "data_class": "observed",
            "quality": "passed",
            "values": {
                "event_type": announcement.event_type,
                "redemption_date": announcement.due_on.isoformat(),
                "redemption_price": announcement.price_per_unit,
            },
        }
    ]


def build_rbi_sgb_event_candidate(
    raw: bytes,
    *,
    raw_member: str,
    evidence_media: str,
    fetched_at: datetime | None,
    created_at: datetime,
    collector_commit: str,
    registry: Document,
) -> CandidatePackage:
    """Build one private local_direct candidate from a retained release.

    The evidence member name and media are caller-owned (HTML has no
    package member type yet; the parent owns that policy). Coverage stays
    partial with unknown universe; the release's averaging window, GOI
    notification reference and issue date stay in the retained raw member.
    """
    announcement = parse_rbi_sgb_press_release(raw)
    rows = rbi_sgb_event_rows(announcement, evidence=sha256(raw).hexdigest(), fetched_at=fetched_at)
    return build_package_e_candidate(
        task=RBI_SGB_EVENT_TASK,
        rows=rows,
        raw_members={raw_member: (raw, evidence_media)},
        requested=DateRange(announcement.announced_on, announcement.announced_on),
        partition_id=f"rbi_sgb_events_{announcement.announced_on.isoformat()}",
        scope="rbi_sgb_redemption_announcements",
        source_ref=RBI_SGB_EVENT_SOURCE_REF,
        mapping_version=RBI_SGB_EVENT_MAPPING_VERSION,
        fetched_at=fetched_at,
        created_at=created_at,
        collector_commit=collector_commit,
        registry=registry,
    )


def verify_rbi_sgb_event_candidate(
    manifest: Document, members: Mapping[str, bytes], registry: Document
) -> None:
    """Re-derive the announcement package from its retained raw member."""
    if (
        manifest.get("source_ref") != RBI_SGB_EVENT_SOURCE_REF
        or manifest.get("mapping_version") != RBI_SGB_EVENT_MAPPING_VERSION
    ):
        raise PackageEError("RBI_SGB_PR_MEMBERS: this is not an RBI SGB announcement package")
    raw_meta = [item for item in manifest["members"] if item["role"] != "normalized"]
    if len(raw_meta) != 1 or raw_meta[0]["path"] not in members:
        raise PackageEError("RBI_SGB_PR_MEMBERS: the package carries exactly one raw member")
    rows = rows_from_jsonl(members[NORMALIZED_MEMBER])
    validate_package_e_rows(manifest, rows, registry)
    fetched_at = (
        None if manifest.get("fetched_at") is None else contract.instant(manifest["fetched_at"])
    )
    rebuilt = build_rbi_sgb_event_candidate(
        members[raw_meta[0]["path"]],
        raw_member=raw_meta[0]["path"],
        evidence_media=raw_meta[0]["content_type"],
        fetched_at=fetched_at,
        created_at=contract.instant(manifest["created_at"]),
        collector_commit=manifest["collector_commit"],
        registry=registry,
    )
    if rebuilt.manifest != manifest or rebuilt.members != dict(members):
        raise PackageEError(
            "RBI_SGB_PR_EVIDENCE_MISMATCH: normalized bytes are not the parser's projection "
            "of the retained release"
        )


# --- Blocked native formats -----------------------------------------------------------

UNQUALIFIED_NATIVE_ROUTES: dict[str, str] = {
    "sgb_master_terms": (
        "The retained RBI notification 12569 supports only explicit tranche labels and issue "
        "dates; the linked issue-terms PDF and outstanding-bonds workbook timed out. ISIN, "
        "coupon, price, maturity, cash flows, and rolling/operator-range recovery remain "
        "unqualified. Missing operator/source info: provide accessible retained term artifacts "
        "before extending native sgb_master or sgb_cashflows."
    ),
    "sgb_events_variants": (
        "parse_rbi_sgb_press_release handles the sampled final-redemption shape "
        "(prid=63964, SHA-256 "
        "dbf7bdfda348c7dd12a8748c2e3e79035e2626205e73663bab84d12a1bee96ca) and the "
        "premature-redemption title shape evidenced by the retained index; a premature "
        "release body and the older pre-2024 title shape (series named in a trailing "
        "parenthesis) remain unsampled. Missing operator/source info: one retained sample "
        "of each variant, e.g. BS_PressReleaseDisplay.aspx?prid=63872 (premature) and "
        "prid=57882 (older title shape), before those variants are treated as qualified."
    ),
    "sgb_quotes_series": (
        "SGB series selection is CONFIRMED from already-retained Package D sessions, no new "
        "request: NSE 2026-11-19 UDiFF ZIP SHA-256 "
        "d05c39d1e6510cc2539141e57f3e548617b2892354f5cd765258faccffedaa4d carries 41 "
        "GB-series rows, all SGB* symbols with IN0020* ISINs; BSE 2026-11-19 UDiFF CSV "
        "SHA-256 3940d331124bbef106b81a236b81505c0c98a0547b58e6158416d2c5b8c71005 carries "
        "34 SGB* rows in series G alongside regular government securities, so the BSE "
        "selection must pair series G with the SGB symbol prefix (bare G fails closed). "
        "Builder selection is therefore restricted to those exact evidenced sets. Missing "
        "operator/source info: additional retained exchange sessions — or a retained "
        "bounded sample of the NSE /market-data/sovereign-gold-bond page — before any "
        "other selector set or that page's format can be qualified."
    ),
}
