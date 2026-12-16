Legacy AM mirror: see `docs/README.md`. The ING1.04 collector is separate and
**fixture-only**. It neither changes `am_downloader` nor enables a live route.

### Independent public-source backup samples

The manual-only sample workflow stores separate raw artifacts for the AMFI scheme
master and tier benchmark workbook (Association of Mutual Funds in India), NSE
equity master, corporate actions and index closes (National Stock Exchange of
India), BSE forthcoming actions (BSE Ltd.), NIFTY 50 TRI/NTR (NSE Indices
Ltd.), and Tigzig's daily FPI distribution (NSDL FPI Monitor). The operator
confirms redistribution rights for these exchange and NSE Indices sources.
Retain original provider attribution and source URLs from the receipt. These
bounded artifacts are evidence samples, not production database packages.

### Yahoo Finance FX lanes

`usd_inr`, `eur_inr`, `gbp_inr` and `jpy_inr` use the `yfinance` client with
the explicit symbols `USDINR=X`, `EURINR=X`, `GBPINR=X` and `JPYINR=X`.
Each lane runs in its own workflow process, sleeps two seconds before its one
bounded history request, and retains the returned daily rows plus symbol,
timezone, requested window and fetch time as evidence. The scheduled recovery
window is the approved 60-calendar-day bound. There is no retry, alternate
provider or forward fill. All other Yahoo-backed collection uses the same
two-second request floor: bullion proxy lanes fetch their two chart inputs
through `yfinance` with a pause before each, and the manual Yahoo EOD backup
paces each ticker by two seconds.

### Yahoo Finance NSE/BSE EOD runner

`backup-yahoo-equity-eod.yml` is manual-only; it has no schedule or write
permission. It uses NSE's official `EQUITY_L.csv` or BSE's official
List of Securities Equity CSV. BSE selection is by `Security Code`; the
Yahoo `.BO` ticker is derived from BSE's separate `Security Id` and checked
against the Yahoo chart metadata. The receipt labels BSE's undated export
and retains the original CSV, company, group, and ISIN. The runner fetches
Yahoo chart data sequentially for the requested subset or current universe.
Date windows are inclusive-start/exclusive-end and capped at 30 calendar days.

Direct scripted BSE export access is unqualified. For a bounded backup, use
BSE's List of Securities page to download the active Equity CSV for one
security code. Dispatch `exchange=BSE` with that code in `symbols`, the
base64-encoded original CSV in `bse_export_base64`, and its lowercase SHA-256
in `bse_export_sha256`. For a local run, pass `--exchange BSE --symbols <code>`
and `--bse-master-file <Equity.csv>`. Both are explicit browser-export inputs;
the collector does not switch to them after a failed direct request. Yahoo
history varies by ticker and the receipt leaves coverage unknown.

Packages retain raw Yahoo response bytes, provider-reported OHLC, `Adj Close`,
dividends and splits separately, per-ticker outcomes, hashes and a receipt.
Coverage is always `unknown`; current masters do not discover historical or
inactive listings. Artifacts expire after 30 days and are not a permanent
history archive or a canonical database import. The ArthikaMF operator
confirms prior express permission for automated Yahoo collection and public
redistribution of these packages; attribution remains Yahoo Finance.

## Run the offline collector

Provision Python 3.12 and `uv` 0.7.11. From the collector checkout:

```sh
uv sync --locked --python 3.12 --extra dev --no-install-project
uv build --offline --wheel --no-build-isolation --python .venv/bin/python
uv pip install --offline --no-deps dist/*.whl
```

Only provisioning needs a package index. The installed wheel contains
`market_data`, the pinned-together [v1 validator and registry](schemas/README.md),
and the existing `am_downloader`. From any directory, replacing `REPO` with the
absolute path to this checkout:

```sh
"$REPO/.venv/bin/market-data" --dataset mf_nav --provider mfapi --route local_direct \
  --start 2024-02-27 --end 2024-02-29 --dry-run
"$REPO/.venv/bin/market-data" --dataset mf_nav --provider mfapi --route local_direct \
  --start 2024-02-27 --end 2024-02-29 --fixture "$REPO/tests/fixtures/synthetic-nav-v1.json"
"$REPO/.venv/bin/python" -m pytest "$REPO/tests" -q
```

The fixture uses a real registry tuple **only to test contract shape**. The
collection mode has no live-source adapter. Dry-run validates tuple/date/adapter
support without reading a fixture. Replay requires an explicit synthetic file
(up to 64 KiB and 256 rows), selects the inclusive range, and runs `fetch →
parse → validate → package`. It returns one JSON object on stdout. Exit `0`
means planned or candidate built, `1` means task blocked/failed, and `2` means
invalid request. A successful candidate carries a deterministic manifest and
member hashes; package bytes are available from the Python adapter in memory.
Collection does not write, publish or import. Coverage stays `partial` with no
accepted watermark, and the collector fixture candidate is not eligible for
publication.

The private IBJA bullion PDF collector requires Poppler's `pdftotext` command
on `PATH`; it uses `-layout` and rejects unrecognized report columns rather
than silently changing extraction behavior. Install `poppler-utils` on Ubuntu
or Poppler via the platform package manager before collecting IBJA PDFs. The
manual offline test workflow provisions `poppler-utils`.

The manual-only `.github/workflows/market-data-offline.yml` provisions locked
deps, builds/installs the wheel, then runs tests from outside the checkout
without credentials or network. It does not invoke a source collector or
publisher. Persistent artifact handling and multi-task retry/isolation are later
gates, not this fixture CLI.

### `data` branch runner storage (extracted-only)

The public `data` branch is the authoritative destination for permitted
source-runner extracted data. Raw HTML/PDF/CSV/JSON/XLSX/native provider pages
are never committed to it. Both Stage 1 source lanes and the AM mirror write
immutable compressed JSONL batches:

```text
datasets/<dataset>/<provider>/<route>/<source_ref>/<lane>/<YYYY>/<MM>/<batch-id>/
  manifest.json
  observations.jsonl.gz

arthikamf/am/extracted/<table>/<YYYY>/<MM>/<batch-id>/
  manifest.json
  rows.jsonl.gz
```

Stage 1 manifests use `format="extracted_jsonl_gz_v1"`; AM mirror manifests use
`format="am_extracted_jsonl_gz_v1"`. Each manifest stores file sizes/SHA-256
digests (compressed and uncompressed), row count, observation/request coverage,
source reference, timestamps, mapping/parser versions, rights reference and raw
evidence descriptors (paths, media types, byte sizes and SHA-256 digests). Raw
bytes are retained only as temporary workflow inputs or local private evidence,
never as data-branch files.

Publication computes deltas against the existing batches for that lane/table
and writes only new or semantically changed rows. Time-series rows are keyed by
their logical observation identity and period; snapshot-frequency rows omit the
capture date from the delta key so an unchanged daily snapshot is a no-op and a
changed snapshot emits only changed entities. Changed rows increment
`revision` and use `revision_status="corrected"`. Batches are chained with
`parent_id`/`base_id`/`sequence` metadata. Replaying the same source state
returns `no_change` without a commit. `scripts/publish_data_branch.py` still
scopes each write to one source-owned path, rejects symlinks,
hidden/executable members, files over 90 MiB and trees over 256 MiB, uses
fast-forward pushes and rebases disjoint concurrent updates; same-path
conflicts fail for operator review.

The AM mirror writes extracted `nav`, `fund_performance`, `aum`, `benchmarks`
and `amc` tables as daily deltas under `arthikamf/am/extracted/`. The mirror
workflow no longer publishes `raw/`, `latest/` or `archive/` copies; raw files
exist only in the temporary workspace during extraction. ArthikaMF's consumer
reads the extracted layout.

Git commit IDs and file hashes identify batches, but the branch ref remains
mutable and is not server-enforced immutable storage or a sole backup. Old raw
blobs deleted at the branch tip still remain in Git history; reclaiming clone
size requires separate history-rewrite approval. Verify branch protection,
off-server recovery and repository growth before enabling a new production
source lane. The AM mirror and the publishable-lane `market-data-current.yml`
workflow are scheduled source writers; the other source workflows below remain
manual samples or tests.

### Isolated publisher test

`.github/workflows/market-data-publication-test.yml` is manual-only and has no
schedule. It first runs the offline test suite, then publishes only the fixed
synthetic `mf_nav/mfapi/github` candidate when the operator explicitly confirms
publication on `main`. The write job receives only `contents: write`; source
collectors and production namespace publication are not exposed by this test
command. Its `test` namespace has separate release tags and accepted refs from
production. A local invocation requires `GH_TOKEN` or `GITHUB_TOKEN`:

```sh
market-data publish-test --dataset mf_nav --provider mfapi --route github
```

On 2026-12-03 the authorized publisher test created one synthetic package in
the isolated test namespace: [test prerelease](https://github.com/devraghu/data_fetch/releases/tag/market-data-fc175b710b626ad2d739434a-92157872c64875af6a6693d587449454fc9ba3129b3d89c3be2d9c02b90f3dc0).
It contains no provider data. GitHub reports `immutable: false`, so
it remains a test-only artifact. The test accepted-ref branch was deleted
during the 2026-12-03 development-branch cleanup; its release/tag remains.
Production source collection, bounded recovery and new source schedules are not
enabled by this test.

ArthikaMF's private Package D downloader reuses the bounded HTTPS/CAS
transport from this checkout. NSE/BSE actions GET and Nifty Indices TRI POST
are fixed acquisition routes, not live modes of `market-data`. The NSE action
caller selects `.com` or `.in` explicitly. A TRI caller selects either the
legacy `/Backpage.aspx/getTotalReturnIndexString` route or the current
`/BackPage/getTotalReturnIndexString` form route; only the latter accepts a
`text/html` header with mandatory JSON content validation. No route follows
redirects, retries, switches routes, or grants publication eligibility.

### Package D source attribution and redistribution

The operator confirms they hold permission to publish the Stage 1 source data.
Identify the original provider and source route in each snapshot manifest.
Distinguish derived or provider-adjusted data from exchange observations. This
confirmation is about the operator's publication, not a blanket grant of
rights to downstream users or a license for the data under this repository's
code terms.

| Data | Attribution to retain |
| --- | --- |
| Equity trading reports, masters, symbol changes and corporate actions | [National Stock Exchange of India](https://www.nseindia.com/); credit [NSE Security Master](https://github.com/prathmeshgupta/nse-security-master) separately when using its curated seed. |
| Trading reports, corporate actions and delisting register | [BSE Ltd.](https://www.bseindia.com/), including its [Delisted Companies](https://www.bseindia.com/corporates/delist_comp) export. |
| Upcoming corporate-event observations | [Stock Events](https://stocks.events/data), with exchange references where supplied; not an independent exchange feed. |
| Nifty index price and total-return observations | [NSE Indices Ltd.](https://www.niftyindices.com/reports/historical-data), with the exact series and return basis. |

There is no Package D dataset publication or schedule activation in this
change. The shared `plan_nifty_tri_windows` helper splits explicit inclusive
dates into at most 31 days per request for use by ArthikaMF's local evidence
downloader; this is a conservative client bound, not a provider limit.

### Tigzig/NSDL FPI data permission

The ArthikaMF operator confirms permission to download and retain the
Tigzig-distributed, NSDL-derived FPI data for local use and to publish the
source data and normalized observations in the public
`devraghu/data_fetch` and `devraghu/indian-market-historical-data` repositories.
Attribute Tigzig's distribution and NSDL FPI Monitor as the underlying source.
This notice records the operator's permission for those uses; it is not a
general license grant to downstream users or a license for this repository's
code.

Separately, on 2026-12-11 the operator authorized publishing the original raw
HTML evidence for the direct NSDL FPI lane only: source ref
`nsdl_fpi_yearwise_rpttype6_html` (the Yearwise `RptType=6` report) in
`devraghu/data_fetch`. This does not authorize other NSDL pages/report types,
or publication of this evidence to other repositories. Preserve NSDL
attribution. The permission is not a downstream data license or evidence of
historical completeness.

The operator also approved publication of the exact raw HTML source refs
`rbi_press_release_notice_html` and `rbi_handbook_table_40_html` for provider
`rbi` under `policy_rates`, and
`rbi_sgb_redemption_press_release_html` under `sgb_events`. These grants are
limited to the registered lanes, providers and raw-member role. The scheduled
RBI policy-notice and SGB-event lanes discover dated documents from the
official index pages when `--document-id` is omitted; explicit document
requests still validate the page's own date. The handbook lanes default to
the available 2008-04-01 onward history rather than a recent no-change window.
No other HTML source inherits these grants.

### Local-only source lanes

`bse_corporate_actions`, `trendlyne_profiles`, `trendlyne_ter`,
`trendlyne_holdings`, `nse_equity_eod`, `bse_equity_eod`, `nse_sgb_quotes` and
`investing_10y_page` are local-only lanes. They are excluded from
`market-data-current.yml` and from public publication grants because provider
edge controls may block GitHub-hosted runner egress: BSE's `api.bseindia.com`
returns an Akamai `403 Access Denied`, NSE/BSE archive and bhavcopy routes
intermittently fail from GitHub, Trendlyne returns an AWS WAF CAPTCHA, and the
Investing.com 10-year page returns HTTP 403 from GitHub even with the
Chrome-profile transport, fixed browser navigation headers and a two-second
request pause. Historical NSE data and the Investing.com rolling page remain
available through local collection. Trendlyne and BSE actions remain
local-only by operator decision; no public publication is added for them. BSE
actions remain forthcoming metadata only. The
Trendlyne collector respects `trendlyne.com/robots.txt` (`Crawl-delay: 1`) and
uses the documented Chrome-profile transport; a challenge is reported as
`UPSTREAM_CHALLENGE` and is never solved or bypassed. The paced `fred_cpi`
lane uses the same Chrome-profile transport with fixed browser headers and a
two-second pause before its single bounded CSV request; its default window is
the approved 1957-01-01 through latest-complete-month history so trailing
provider gaps remain explicit missing periods. Run `market-data source`
with `--lane <lane>` and `--output-dir <dir>` to stage a private local snapshot
for direct ingestion by the deployed local scheduler; `--confirm-publication`
is rejected with `SOURCE_LANE_LOCAL_ONLY`. Direct Postgres ingestion is owned
by the deployed local ArthikaMF ingestion path, not by this repository's
public data branch.

The scheduled `market-data-current.yml` workflow covers all **38 publishable
lanes** with **22 source-informed UTC cron triggers** (31 daily, 2 weekly, 5
monthly): a planning job selects only the lanes assigned to the triggering
cron, and manual dispatch still runs every publishable lane sequentially.
Per-lane schedules are code-owned in `src/market_data/source_schedule.py`; the
times are initial source-window estimates (IST is UTC+05:30) and remain subject
to schedule qualification. `sgb_cashflow_seed`, `equity_lifecycle_events`,
`rbi_policy_notice` and `rbi_sgb_event` are included, and the eight local-only
lanes remain excluded. Publication skips a new snapshot when retained raw
evidence, normalized observations and coverage semantics are unchanged; an
updated request window alone is not new data. Existing snapshots are never
rewritten or deleted by the publisher.
