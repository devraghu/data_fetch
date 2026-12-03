"""Explicit provider calendars, per-task crash-safe checkpoints and bounded retry."""

import fcntl
import math
import random
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import TypeVar

from market_data import contracts_v1 as contract
from market_data.artifacts import file_chunks, replace_checkpoint
from market_data.collector import DateRange, TaskKey
from market_data.packages import encode, metadata, namespace
from market_data.transport import FetchError

T = TypeVar("T")
WINDOW_LIMIT = 3660


class RepairError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class Calendar:
    task: TaskKey
    version: str
    days: Mapping[date, datetime | None]  # None = explicitly closed; absent = unknown.
    overlap: int

    def __post_init__(self) -> None:
        contract.check(self.version, "id")
        if type(self.overlap) is not int or not 0 <= self.overlap <= 256:
            raise RepairError("INVALID_OVERLAP")
        if len(self.days) > WINDOW_LIMIT:
            raise RepairError("CALENDAR_LIMIT")
        if any(
            type(day) is not date or (value is not None and value.utcoffset() is None)
            for day, value in self.days.items()
        ):
            raise RepairError("UNZONED_DEADLINE")
        object.__setattr__(self, "days", MappingProxyType(dict(self.days)))


@dataclass(frozen=True, slots=True)
class RepairPlan:
    due: tuple[date, ...]
    missing: tuple[DateRange, ...]
    unknown: tuple[date, ...]
    queued: tuple[date, ...]
    complete_through: date | None


def plan(
    calendar: Calendar,
    window: DateRange,
    now: datetime,
    accepted: set[date],
    *,
    batch: int,
    manual: bool = False,
    after: date | None = None,
) -> RepairPlan:
    span = (window.end - window.start).days + 1
    if (
        span > WINDOW_LIMIT
        or not 0 < batch <= 256
        or (not manual and batch < calendar.overlap)
        or now.utcoffset() is None
    ):
        raise RepairError("INVALID_REPAIR_BUDGET")
    due, unknown, gaps = [], [], []
    accepted_through = None
    for offset in range(span):
        day = window.start + timedelta(days=offset)
        if day not in calendar.days:
            unknown.append(day)
            continue
        deadline = calendar.days[day]
        if deadline is None or deadline > now:
            continue
        due.append(day)
        if day not in accepted:
            gaps.append(day)
        elif not gaps and not unknown:
            accepted_through = day
    intervals: list[DateRange] = []
    for day in gaps:
        if intervals and (day - intervals[-1].end).days == 1:
            intervals[-1] = DateRange(intervals[-1].start, day)
        else:
            intervals.append(DateRange(day, day))
    queued = _queue(due, gaps, accepted, calendar.overlap, batch, manual, after)
    return RepairPlan(
        tuple(due),
        tuple(intervals),
        tuple(unknown),
        tuple(queued),
        accepted_through,
    )


def _queue(
    due: list[date],
    gaps: list[date],
    accepted: set[date],
    overlap: int,
    batch: int,
    manual: bool,
    after: date | None,
) -> list[date]:
    if manual:
        return [day for day in due if after is None or day > after][:batch]
    active_window = due[-overlap:] if overlap else []
    due_gaps = [day for day in gaps if after is None or day > after]
    revisions = [day for day in active_window if day in accepted and (after is None or day > after)]
    if due_gaps and len(revisions) >= batch:
        raise RepairError("REPAIR_BUDGET_NEEDS_GAP_SLOT")
    return [*due_gaps[: batch - len(revisions)], *revisions]


class Checkpoints:
    """One task lease for both cadences. Hold it through collection and checkpointing."""

    def __init__(self, root: Path):
        self.root = root

    @contextmanager
    def claim(self, task: TaskKey) -> Iterator["Lease"]:
        slot = self.root / namespace(task)
        slot.mkdir(parents=True, exist_ok=True, mode=0o700)
        with (slot / "lease").open("ab") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RepairError("TASK_BUSY") from None
            lease = Lease(task, slot / "repair.json")
            try:
                yield lease
            finally:
                lease.active = False


class Lease:
    def __init__(self, task: TaskKey, path: Path):
        self.task, self.path = task, path
        self.active = True
        self._attempted: RepairPlan | None = None

    def _load(self, calendar: Calendar) -> contract.Document:
        if not self.active or calendar.task != self.task:
            raise RepairError("WRONG_OR_CLOSED_LEASE")
        if not self.path.exists():
            return {"version": calendar.version, "accepted": [], "last_attempt": None}
        state = contract.strict_json(metadata(file_chunks(self.path)))
        contract.shape(
            state,
            version="id",
            accepted=contract.array("date", maximum=WINDOW_LIMIT),
            last_attempt=lambda x: contract.shape(
                x,
                at="utc",
                window=contract.period,
                expected=contract.array("date", maximum=WINDOW_LIMIT),
                unknown=contract.array("date", maximum=WINDOW_LIMIT),
                missing=contract.array(contract.period, maximum=WINDOW_LIMIT),
                queued=contract.array("date", maximum=256),
                accepted_through="date?",
            )
            if x is not None
            else None,
        )
        if state["version"] != calendar.version:
            raise RepairError("CALENDAR_VERSION_CHANGED")
        return state

    def attempt(
        self,
        calendar: Calendar,
        window: DateRange,
        now: datetime,
        *,
        batch: int,
        manual: bool = False,
        after: date | None = None,
    ) -> RepairPlan:
        state = self._load(calendar)
        accepted = {date.fromisoformat(day) for day in state["accepted"]}
        result = plan(calendar, window, now, accepted, batch=batch, manual=manual, after=after)
        self._record(state, window, now, result)
        self._attempted = result
        return result

    def accept(
        self,
        calendar: Calendar,
        window: DateRange,
        successful: set[date],
        *,
        attempted: RepairPlan,
    ) -> RepairPlan:
        state = self._load(calendar)
        previous = state["last_attempt"]
        queued = [day.isoformat() for day in attempted.queued]
        if (
            attempted is not self._attempted
            or previous is None
            or previous["window"] != window.fields()
            or previous["queued"] != queued
            or not successful <= set(attempted.queued)
        ):
            raise RepairError("UNATTEMPTED_PARTITION")
        accepted = {date.fromisoformat(day) for day in state["accepted"]} | successful
        if len(accepted) > WINDOW_LIMIT:
            raise RepairError("CHECKPOINT_LIMIT")
        state["accepted"] = sorted(day.isoformat() for day in accepted)
        at = datetime.fromisoformat(previous["at"])
        # Recompute evidence only; there is no second automatic queue for this attempt.
        result = plan(calendar, window, at, accepted, batch=max(1, len(queued)), manual=True)
        previous["accepted_through"] = (
            result.complete_through.isoformat() if result.complete_through else None
        )
        previous["missing"] = [interval.fields() for interval in result.missing]
        self._write(state)
        self._attempted = None
        return result

    def _record(
        self, state: contract.Document, window: DateRange, now: datetime, result: RepairPlan
    ) -> None:
        state["last_attempt"] = {
            "at": now.astimezone(UTC).isoformat().replace("+00:00", "Z"),
            "window": window.fields(),
            "expected": [day.isoformat() for day in result.due],
            "unknown": [day.isoformat() for day in result.unknown],
            "missing": [interval.fields() for interval in result.missing],
            "queued": [day.isoformat() for day in result.queued],
            "accepted_through": result.complete_through.isoformat()
            if result.complete_through
            else None,
        }
        self._write(state)

    def _write(self, state: contract.Document) -> None:
        replace_checkpoint(self.path, metadata((encode(state),)))


def retry(
    operation: Callable[[], T],
    *,
    attempts: int,
    wait_budget: float,
    sleep: Callable[[float], None] = time.sleep,
    jitter: Callable[[], float] = random.random,
) -> T:
    if not 1 <= attempts <= 8 or not math.isfinite(wait_budget) or not 0 <= wait_budget <= 300:
        raise RepairError("INVALID_RETRY_BUDGET")
    remaining = wait_budget
    for attempt in range(attempts):
        try:
            return operation()
        except FetchError as error:
            if not error.retryable or attempt == attempts - 1:
                raise
            delay = max(float(error.retry_after or 0), 2**attempt + jitter())
            if delay > remaining:
                raise
            remaining -= delay
            sleep(delay)
    raise AssertionError("unreachable")
