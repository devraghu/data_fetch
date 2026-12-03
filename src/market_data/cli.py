"""Machine-readable fixture collection. No live mode or implicit fallback."""

import argparse
import json
import os
import re
import sys
import tempfile
from datetime import date
from pathlib import Path
from typing import NoReturn

from market_data import contracts_v1 as contract
from market_data.artifacts import BlobStore
from market_data.collector import Collector, CollectorError, DateRange, TaskKey, load_registry
from market_data.fixture import FIXTURE_TASK, NavFixture
from market_data.github_packages import GitHubPackageError, GitHubPackageRemote
from market_data.packages import PublicationGrant, Publisher, retain_members
from market_data.publication_test import (
    TEST_RIGHTS_REF,
    TEST_SOURCE_REF,
    TEST_TASK,
    build_publication_test_candidate,
)


class UsageError(ValueError):
    """Invalid CLI syntax; never print argparse's potentially sensitive input."""


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        raise UsageError


def parse_day(value: str) -> date:
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise CollectorError("expected ISO date")
    return date.fromisoformat(value)


def emit(result: dict[str, object], exit_code: int) -> int:
    print(json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False))
    return exit_code


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args and args[0] == "publish-test":
        return publish_test(args[1:])
    return collect_fixture(args)


def publish_test(argv: list[str]) -> int:
    parser = Parser(
        prog="market-data publish-test",
        allow_abbrev=False,
        description="Publish only the isolated synthetic test package.",
    )
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--provider", required=True)
    parser.add_argument("--route", required=True)
    try:
        args = parser.parse_args(argv)
    except UsageError:
        return emit(
            {"schema_version": 1, "state": "failed", "stage": "request", "code": "USAGE"},
            2,
        )

    task = TaskKey(args.dataset, args.provider, args.route)
    if task != TEST_TASK:
        return emit(
            {
                "schema_version": 1,
                "task": task.fields(),
                "state": "blocked",
                "stage": "grant",
                "code": "TEST_TASK_REQUIRED",
            },
            1,
        )

    gh_token = os.environ.get("GH_TOKEN")
    github_token = os.environ.get("GITHUB_TOKEN")
    if gh_token and github_token and gh_token != github_token:
        return emit(
            {
                "schema_version": 1,
                "task": task.fields(),
                "state": "blocked",
                "stage": "credentials",
                "code": "CONFLICTING_GITHUB_TOKENS",
            },
            1,
        )
    token = gh_token or github_token
    if not token:
        return emit(
            {
                "schema_version": 1,
                "task": task.fields(),
                "state": "blocked",
                "stage": "credentials",
                "code": "GITHUB_WRITE_TOKEN_REQUIRED",
            },
            1,
        )

    try:
        registry = load_registry()
        candidate = build_publication_test_candidate(registry)
        with tempfile.TemporaryDirectory(prefix="market-data-publication-test-") as root:
            store = BlobStore(Path(root))
            retain_members(store, candidate.manifest, candidate.members)
            remote = GitHubPackageRemote(
                task,
                token=token,
                write=True,
                registry=registry,
                namespace_label="test",
            )
            grant = PublicationGrant(
                remote.repository,
                task,
                TEST_SOURCE_REF,
                TEST_RIGHTS_REF,
            )
            pointer = Publisher(
                remote,
                store,
                registry,
                frozenset({grant}),
            ).publish(task, candidate.manifest)
    except GitHubPackageError as exc:
        result: dict[str, object] = {
            "schema_version": 1,
            "task": task.fields(),
            "state": "failed",
            "stage": "publish",
            "code": str(exc),
        }
        if exc.status is not None:
            result["http_status"] = exc.status
        return emit(result, 1)
    except (ValueError, OSError, RecursionError):
        return emit(
            {
                "schema_version": 1,
                "task": task.fields(),
                "state": "failed",
                "stage": "candidate",
                "code": "INVALID_PUBLICATION_TEST",
            },
            1,
        )

    tag = remote.publication_tag(pointer.snapshot)
    return emit(
        {
            "schema_version": 1,
            "state": "success",
            "task": task.fields(),
            "namespace": "test",
            "repository": remote.repository,
            "snapshot": pointer.snapshot,
            "generation": pointer.generation,
            "accepted_ref": remote.ref,
            "release_tag": tag,
            "release_url": f"https://github.com/{remote.repository}/releases/tag/{tag}",
        },
        0,
    )


def collect_fixture(argv: list[str]) -> int:
    parser = Parser(prog="market-data", allow_abbrev=False, description=__doc__)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--provider", required=True)
    parser.add_argument("--route", required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--fixture", type=Path, help="Replay an explicit synthetic fixture.")
    mode.add_argument("--dry-run", action="store_true", help="Validate only; no fixture read.")
    result: dict[str, object] = {"schema_version": 1}

    try:
        args = parser.parse_args(argv)
        requested = DateRange(parse_day(args.start), parse_day(args.end))
        key = TaskKey(args.dataset, args.provider, args.route)
        registry = load_registry()
        contract.route(registry, key.dataset_id, key.provider_id, key.acquisition_route)
    except UsageError:
        return emit({**result, "state": "failed", "stage": "request", "code": "USAGE"}, 2)
    except (ValueError, OSError):
        return emit({**result, "state": "failed", "stage": "request", "code": "INVALID_REQUEST"}, 2)

    result.update(task=key.fields(), requested=requested.fields())
    if key != FIXTURE_TASK:
        return emit({**result, "state": "blocked", "stage": "request", "code": "NO_ADAPTER"}, 1)
    if args.dry_run:
        return emit({**result, "state": "planned", "stage": "request"}, 0)

    adapter: Collector = NavFixture(args.fixture, registry)
    stage = "fetch"
    try:
        raw = adapter.fetch(requested)
        stage = "parse"
        records = adapter.parse(raw, requested)
        stage = "validate"
        adapter.validate(records)
        if not records:
            return emit(
                {**result, "state": "blocked", "stage": stage, "code": "NO_FIXTURE_OBSERVATIONS"},
                1,
            )
        stage = "package"
        candidate = adapter.package(raw, records, requested)
    except (ValueError, OSError, RecursionError):
        return emit({**result, "state": "failed", "stage": stage, "code": "INVALID_FIXTURE"}, 1)
    return emit(
        {
            **result,
            "state": "success",
            "stage": stage,
            "coverage": "partial",
            "observations": len(records),
            "manifest": candidate.manifest,
        },
        0,
    )


if __name__ == "__main__":
    raise SystemExit(main())
