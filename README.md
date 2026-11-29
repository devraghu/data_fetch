Read docs in docs/README.md

### Independent public-source backup samples

The manual sample workflow stores separate raw artifacts for the AMFI scheme
master and tier benchmark workbook (Association of Mutual Funds in India), NSE
equity master, corporate actions and index closes (National Stock Exchange of
India), BSE forthcoming actions (BSE Ltd.), NIFTY 50 TRI/NTR (NSE Indices
Ltd.), and Tigzig's daily FPI distribution (NSDL FPI Monitor). The operator
confirms redistribution rights for these exchange and NSE Indices sources. Retain original provider attribution and source URLs from the receipt.
These bounded artifacts are evidence samples, not production database packages.

### Yahoo Finance NSE/BSE EOD runner

`backup-yahoo-equity-eod.yml` is manual-only; it has no schedule or write
permission. It uses NSE's official `EQUITY_L.csv` or BSE's official
List of Securities Equity CSV. BSE selection is by `Security Code`; the
Yahoo `.BO` ticker is derived from BSE's separate `Security Id` and checked
against the Yahoo chart metadata. The receipt labels BSE's undated export
and retains the original CSV, company, group, and ISIN. The runner fetches
Yahoo chart data sequentially for the requested subset or current universe. Date windows
are inclusive-start/exclusive-end and capped at 30 calendar days.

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

### Tigzig/NSDL FPI data permission

The ArthikaMF operator confirms permission to download and retain the
Tigzig-distributed, NSDL-derived FPI data for local use and to publish the
source data and normalized observations in the public
`devraghu/data_fetch` and `devraghu/indian-market-historical-data` repositories.
Attribute Tigzig's distribution and NSDL FPI Monitor as the underlying source.
This notice records the operator's permission for those uses; it is not a
general license grant to downstream users or a license for this repository's
code.
