"""Fixed-lane market-data collection, explicit source publication, and fixtures."""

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
from market_data.package_e_rbi_macro import RbiHandbookNoChanges
from market_data.publication_test import (
    TEST_RIGHTS_REF,
    TEST_SOURCE_REF,
    TEST_TASK,
    build_publication_test_candidate,
)
from market_data.source_publication import (
    SOURCE_LANES,
    SourcePublicationError,
    collect_source,
    collect_source_documents,
    collector_commit,
    default_source_window,
    public_candidate,
    publish_snapshot,
    validate_data_checkout,
    write_snapshot_directory,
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


def _stable_error_code(error: BaseException, fallback: str) -> str:
    match = re.match(r"([A-Z][A-Z0-9_]{0,79})(?::|$)", str(error))
    return match.group(1) if match is not None else fallback


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args and args[0] == "publish-test":
        return publish_test(args[1:])
    if args and args[0] == "source":
        return source(args[1:])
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


def source(argv: list[str]) -> int:  # noqa: C901 - explicit single/discovery requests
    """Collect one fixed source lane; publication needs explicit confirmation."""
    parser = Parser(
        prog="market-data source",
        allow_abbrev=False,
        description=(
            "Collect one reviewed source lane. Use --confirm-publication and a "
            "trusted data-branch checkout to publish."
        ),
    )
    parser.add_argument("--lane", required=True, choices=sorted(SOURCE_LANES))
    parser.add_argument("--start", help="First observation date, YYYY-MM-DD.")
    parser.add_argument("--end", help="Last observation date, YYYY-MM-DD.")
    parser.add_argument("--document-id", type=int)
    parser.add_argument("--dry-run", action="store_true", help="Validate the request only.")
    parser.add_argument("--output-dir", type=Path, help="Retain the prepared snapshot locally.")
    parser.add_argument("--confirm-publication", action="store_true")
    parser.add_argument(
        "--data-repo", type=Path, help="Clean checkout of devraghu/data_fetch:data."
    )

    try:
        args = parser.parse_args(argv)
        if (args.start is None) != (args.end is None):
            raise UsageError
        if args.start is None:
            window = default_source_window(args.lane)
        else:
            window = DateRange(parse_day(args.start), parse_day(args.end))
        lane = SOURCE_LANES[args.lane]
        discover_documents = lane.document_id_required and args.document_id is None
        if lane.document_id_required:
            if args.document_id is not None and (
                type(args.document_id) is not int or not 1 <= args.document_id <= 99_999_999
            ):
                raise UsageError
            if discover_documents and args.output_dir is not None:
                raise UsageError
        elif args.document_id is not None:
            raise UsageError
        if args.confirm_publication != (args.data_repo is not None):
            raise UsageError
        if lane.local_only and args.confirm_publication:
            return emit(
                {
                    "schema_version": 1,
                    "lane": args.lane,
                    "state": "blocked",
                    "stage": "request",
                    "code": "SOURCE_LANE_LOCAL_ONLY",
                },
                2,
            )
        if args.dry_run and (
            args.confirm_publication or args.output_dir is not None
        ):
            raise UsageError
        if args.confirm_publication:
            args.data_repo = validate_data_checkout(args.data_repo)
    except UsageError:
        return emit(
            {"schema_version": 1, "state": "failed", "stage": "request", "code": "USAGE"},
            2,
        )
    except (SourcePublicationError, ValueError, OSError):
        return emit(
            {
                "schema_version": 1,
                "state": "blocked",
                "stage": "request",
                "code": "INVALID_SOURCE_REQUEST",
            },
            2,
        )

    result: dict[str, object] = {
        "schema_version": 1,
        "lane": args.lane,
        "task": SOURCE_LANES[args.lane].task.fields(),
        "requested": window.fields(),
    }
    if discover_documents:
        result["mode"] = "discover"
    if args.dry_run:
        return emit({**result, "state": "planned"}, 0)

    stage = "fetch"
    try:
        registry = load_registry()
        commit = collector_commit()
        if discover_documents:
            with tempfile.TemporaryDirectory(prefix="market-data-source-cas-") as root:
                candidates, missing = collect_source_documents(
                    BlobStore(Path(root)),
                    lane=args.lane,
                    window=window,
                    collector_commit=commit,
                    registry=registry,
                )
            stage = "validate"
            documents: list[dict[str, object]] = []
            for candidate in candidates:
                public = public_candidate(candidate, lane=args.lane, registry=registry)
                document: dict[str, object] = {
                    "source_ref": public.manifest["source_ref"],
                    "rights_ref": public.manifest["rights_ref"],
                    "snapshot": public.manifest["snapshot_id"],
                    "members": len(public.members),
                }
                if args.confirm_publication:
                    stage = "publish"
                    published_path, published_commit, state = publish_snapshot(
                        public,
                        repo=args.data_repo,
                        registry=registry,
                    )
                    stored_snapshot = (
                        published_path.name
                        if published_path.name.startswith("source-")
                        else public.manifest["snapshot_id"]
                    )
                    document.update(
                        snapshot=stored_snapshot,
                        state=state,
                        stage="readback",
                        repository="devraghu/data_fetch",
                        path=(
                            f"datasets/{public.manifest['dataset_id']}/"
                            f"{public.manifest['provider_id']}/"
                            f"{public.manifest['acquisition_route']}/"
                            f"{stored_snapshot}"
                        ),
                        commit=published_commit,
                    )
                else:
                    document["state"] = "prepared"
                documents.append(document)
            missing_dates = [day.isoformat() for day in missing]
            if documents:
                result.update(
                    source_ref=documents[0]["source_ref"],
                    rights_ref=documents[0]["rights_ref"],
                )
            elif len(SOURCE_LANES[args.lane].source_refs) == 1:
                result["source_ref"] = next(iter(SOURCE_LANES[args.lane].source_refs))
            result.update(
                documents=documents,
                collected=len(documents),
                missing_dates=missing_dates,
            )
            if missing_dates:
                return emit(
                    {
                        **result,
                        "state": "failed",
                        "stage": "collect",
                        "code": "SOURCE_DOCUMENTS_INCOMPLETE",
                    },
                    1,
                )
            if not documents:
                return emit(
                    {
                        **result,
                        "state": "no_change",
                        "stage": "collect",
                        "code": "NO_SOURCE_CHANGES",
                    },
                    0,
                )
            if args.confirm_publication:
                state = (
                    "published"
                    if any(item.get("state") == "published" for item in documents)
                    else "no_change"
                )
                return emit(
                    {
                        **result,
                        "state": state,
                        "stage": "readback",
                        "repository": "devraghu/data_fetch",
                    },
                    0,
                )
            return emit({**result, "state": "prepared", "stage": "validate"}, 0)
        with tempfile.TemporaryDirectory(prefix="market-data-source-cas-") as root:
            candidate = collect_source(
                BlobStore(Path(root)),
                lane=args.lane,
                window=window,
                collector_commit=commit,
                registry=registry,
                document_id=args.document_id,
            )
        stage = "validate"
        if lane.local_only:
            from market_data.package_e import verify_package_e_candidate
            from market_data.package_e_run import verify_manual_native

            verify_manual_native(candidate.manifest, candidate.members, registry)
            verify_package_e_candidate(candidate.manifest, candidate.members, registry)
        else:
            candidate = public_candidate(candidate, lane=args.lane, registry=registry)
        result.update(
            source_ref=candidate.manifest["source_ref"],
            rights_ref=candidate.manifest["rights_ref"],
            snapshot=candidate.manifest["snapshot_id"],
            members=len(candidate.members),
        )
        if args.confirm_publication:
            stage = "publish"
            published_path, published_commit, state = publish_snapshot(
                candidate,
                repo=args.data_repo,
                registry=registry,
                output=args.output_dir,
            )
            stored_snapshot = (
                published_path.name
                if published_path.name.startswith("source-")
                else candidate.manifest["snapshot_id"]
            )
            return emit(
                {
                    **result,
                    "snapshot": stored_snapshot,
                    "state": state,
                    "stage": "readback",
                    "repository": "devraghu/data_fetch",
                    "path": (
                        f"datasets/{candidate.manifest['dataset_id']}/"
                        f"{candidate.manifest['provider_id']}/"
                        f"{candidate.manifest['acquisition_route']}/"
                        f"{stored_snapshot}"
                    ),
                    "commit": published_commit,
                },
                0,
            )
        if args.output_dir is not None:
            stage = "stage"
            output = args.output_dir.expanduser().absolute()
            write_snapshot_directory(candidate, output)
            result["staged"] = True
        return emit({**result, "state": "prepared", "stage": stage}, 0)
    except RbiHandbookNoChanges:
        return emit(
            {**result, "state": "unchanged", "stage": "collect", "code": "NO_SOURCE_CHANGES"},
            0,
        )
    except SourcePublicationError as exc:
        code = _stable_error_code(exc, "SOURCE_PUBLICATION_FAILED")
        return emit({**result, "state": "blocked", "stage": stage, "code": code}, 1)
    except (ValueError, OSError, RecursionError) as exc:
        return emit(
            {
                **result,
                "state": "failed",
                "stage": stage,
                "code": _stable_error_code(exc, "SOURCE_OPERATION_FAILED"),
            },
            1,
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
