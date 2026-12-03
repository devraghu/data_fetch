"""Bounded, summary-only Package C AMFI qualification for an approved runner."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import re
import sys
from collections.abc import Callable
from io import StringIO

from ing1_amfi_aaum_runner import (
    REPOSITORY,
    AaumError,
    download_axis_quarter,
)
from ing1_amfi_aaum_runner import (
    fetch as fetch_aaum,
)
from ing1_amfi_readonly_probe import TARGETS, fetch
from market_data.amfi_nav import parse_navall
from market_data.collector import CollectorError

SCHEME_CODE = "135762"
MAX_SUMMARY_FIELDS = 40
MAX_FIELD_CHARS = 80
_SHA256 = re.compile(r"[0-9a-f]{64}")
Fetch = Callable[[str, str], tuple[dict, bytes | None]]


def _safe_field(value: object) -> str:
    printable = "".join(char if char.isprintable() else " " for char in str(value))
    return " ".join(printable.split())[:MAX_FIELD_CHARS]


def _base_summary(target: str, result: dict, payload: bytes | None) -> dict:
    outcome = result.get("outcome")
    if outcome not in {
        "observed_bytes",
        "transport_error",
        "http_error",
        "unsupported_encoding",
        "outside_byte_limit",
    }:
        outcome = "unavailable"
    summary = {
        "target": target,
        "outcome": outcome,
    }
    status = result.get("status")
    if type(status) is int and 100 <= status <= 599:
        summary["status"] = status
    media = result.get("media")
    if isinstance(media, str):
        summary["media"] = _safe_field(media)
    byte_count = result.get("bytes")
    if type(byte_count) is int and byte_count >= 0:
        summary["bytes"] = byte_count
    digest = result.get("sha256")
    if isinstance(digest, str) and _SHA256.fullmatch(digest):
        summary["sha256"] = digest
    if payload is not None and "sha256" not in summary:
        summary["sha256"] = hashlib.sha256(payload).hexdigest()
    return summary


def summarize_navall(result: dict, payload: bytes | None) -> dict:
    summary = _base_summary("navall", result, payload)
    if payload is None:
        return summary
    try:
        parsed = parse_navall(payload)
    except CollectorError:
        return summary | {"outcome": "invalid_navall"}
    matches = sum(row.code == SCHEME_CODE for row in parsed.rows)
    summary.update(
        {
            "outcome": "summary_observed",
            "physical_lines": len(payload.splitlines()),
            "expected_header": True,
            "requested_scheme_code_match_count": matches,
            "requested_scheme_code_duplicated": SCHEME_CODE in parsed.duplicate_codes,
            "parser_issue_count": sum(parsed.issues.values()),
        }
    )
    return summary


def summarize_scheme_master(result: dict, payload: bytes | None) -> dict:
    summary = _base_summary("scheme_master", result, payload)
    if payload is None:
        return summary
    try:
        rows = list(csv.reader(StringIO(payload.decode("utf-8-sig"), newline=""), strict=True))
    except (UnicodeError, csv.Error):
        return summary | {"outcome": "invalid_csv"}
    if not rows:
        return summary | {"outcome": "empty_csv"}
    code_columns = [
        index
        for index, name in enumerate(rows[0])
        if name.strip().lower().replace("_", " ") in {"amfi code", "scheme code", "code"}
    ]
    match_count = None
    malformed_rows = sum(len(row) != len(rows[0]) for row in rows[1:])
    if len(code_columns) == 1:
        code_index = code_columns[0]
        match_count = sum(
            len(row) == len(rows[0]) and row[code_index].strip() == SCHEME_CODE for row in rows[1:]
        )
    summary.update(
        {
            "outcome": "summary_observed",
            "data_rows": max(0, len(rows) - 1),
            "header_field_count": len(rows[0]),
            "header_fields": [_safe_field(field) for field in rows[0][:MAX_SUMMARY_FIELDS]],
            "header_fields_truncated": len(rows[0]) > MAX_SUMMARY_FIELDS,
            "malformed_row_count": malformed_rows,
            "scheme_code_column_unique": len(code_columns) == 1,
            "requested_scheme_code_match_count": match_count,
        }
    )
    return summary


def qualify(request: Fetch = fetch, aaum_request: Fetch = fetch_aaum) -> list[dict]:
    summaries = []
    for target in ("navall", "scheme_master"):
        result, payload = request(target, TARGETS[target])
        summaries.append(
            summarize_navall(result, payload)
            if target == "navall"
            else summarize_scheme_master(result, payload)
        )
    try:
        retained, summary = download_axis_quarter(aaum_request)
        # Only the code/field-scope summary leaves the parsing routine.
        del retained
        summaries.append(summary)
    except AaumError as exc:
        summaries.append(
            {
                "target": "aaum_scheme_rows",
                "outcome": "failed",
                "reason": str(exc)[:120],
                "scheme_code": SCHEME_CODE,
                "scope": "one_scheme",
            }
        )
    return summaries


def main() -> int:
    if (
        os.environ.get("GITHUB_ACTIONS") != "true"
        or os.environ.get("GITHUB_REPOSITORY") != REPOSITORY
    ):
        print('{"outcome":"approved_github_runner_required"}')
        return 2
    summaries = qualify()
    for summary in summaries:
        print(json.dumps(summary, sort_keys=True), flush=True)
    required = {"navall", "scheme_master", "aaum_scheme_rows"}
    complete_set = (
        len(summaries) == len(required)
        and {summary.get("target") for summary in summaries} == required
    )
    return 0 if complete_set and all(_qualified(summary) for summary in summaries) else 1


def _qualified(summary: dict) -> bool:
    target = summary.get("target")
    if (
        summary.get("outcome") != "summary_observed"
        and summary.get("outcome") != "axis_scheme_values_observed"
    ):
        return False
    if target == "navall":
        return (
            summary.get("expected_header") is True
            and summary.get("requested_scheme_code_match_count") == 1
            and summary.get("requested_scheme_code_duplicated") is False
        )
    if target == "scheme_master":
        return (
            summary.get("scheme_code_column_unique") is True
            and summary.get("requested_scheme_code_match_count") == 1
            and summary.get("malformed_row_count") == 0
        )
    if target == "aaum_scheme_rows":
        return (
            summary.get("outcome") == "axis_scheme_values_observed"
            and summary.get("code_exact_match") is True
            and summary.get("scheme_code") == SCHEME_CODE
        )
    return False


if __name__ == "__main__":
    sys.exit(main())
