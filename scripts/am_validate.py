#!/usr/bin/env python3
"""Validate extracted AM mirror batches and reject raw/legacy mirror trees."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from am_downloader.extracted import AmExtractedError, validate_extracted_root  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        required=True,
        help="Published extracted tree root (arthikamf/am/extracted)",
    )
    args = parser.parse_args()
    root = Path(args.input)
    if root.name != "extracted" and not (root / "nav").exists():
        # Allow callers to pass arthikamf/am as well as arthikamf/am/extracted.
        candidate = root / "extracted"
        if candidate.is_dir():
            root = candidate
    legacy = [name for name in ("latest", "archive", "raw") if (root.parent / name).exists()]
    if legacy:
        print(
            "ERROR: legacy raw AM mirror paths are forbidden near extracted data: "
            + ", ".join(legacy),
            file=sys.stderr,
        )
        return 1
    try:
        counts = validate_extracted_root(root)
    except (AmExtractedError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(
        "Validation complete: OK "
        + " ".join(f"{name}={count}" for name, count in sorted(counts.items()))
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
