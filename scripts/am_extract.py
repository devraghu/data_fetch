#!/usr/bin/env python3
"""Extract compact AM mirror tables from temporary raw files into deltas."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from am_downloader.extracted import (  # noqa: E402
    AmExtractedError,
    append_extracted_snapshot,
    validate_extracted_root,
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        required=True,
        help="Temporary raw mirror snapshot directory (e.g. .am-raw/latest)",
    )
    parser.add_argument(
        "--output",
        required=True,
        help="Published extracted tree root (e.g. publish/arthikamf/am/extracted)",
    )
    parser.add_argument(
        "--snapshot-date",
        help="UTC snapshot date YYYY-MM-DD; defaults to raw metadata fetch date",
    )
    args = parser.parse_args()
    try:
        snapshot_date = (
            date.fromisoformat(args.snapshot_date) if args.snapshot_date else None
        )
        results = append_extracted_snapshot(
            Path(args.input),
            Path(args.output),
            snapshot_date=snapshot_date,
        )
        counts = validate_extracted_root(Path(args.output))
    except (AmExtractedError, ValueError, OSError) as exc:
        print(f"ERROR: {exc.__class__.__name__}: {exc}", file=sys.stderr)
        return 1
    summary = {
        "snapshot_date": snapshot_date.isoformat() if snapshot_date else None,
        "tables": results,
        "extracted_rows": counts,
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
