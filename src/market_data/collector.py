"""One explicit task per invocation; no scheduling, transport or publication."""

from dataclasses import dataclass
from datetime import date
from importlib.resources import files
from typing import Protocol

from market_data import contracts_v1 as contract

FIXTURE_BYTES_LIMIT = 64 * 1024
FIXTURE_ROWS_LIMIT = 256


class CollectorError(ValueError):
    """An invalid collection request or an unusable fixture."""


def load_registry() -> contract.Document:
    """Load the registry version shipped with the validator, independent of cwd."""
    return contract.strict_json(files("market_data").joinpath("stage1-v1.json").read_bytes())


@dataclass(frozen=True, slots=True)
class TaskKey:
    dataset_id: str
    provider_id: str
    acquisition_route: str

    def fields(self) -> dict[str, str]:
        return {
            "dataset_id": self.dataset_id,
            "provider_id": self.provider_id,
            "acquisition_route": self.acquisition_route,
        }


@dataclass(frozen=True, slots=True)
class DateRange:
    start: date
    end: date

    def __post_init__(self) -> None:
        if self.start > self.end:
            raise CollectorError("inverted date range")

    def fields(self) -> dict[str, str]:
        return {"start": self.start.isoformat(), "end": self.end.isoformat()}


@dataclass(frozen=True, slots=True)
class CandidatePackage:
    manifest: contract.Document
    members: dict[str, bytes]


class Collector(Protocol):
    """Stages invoked in order for one task. No fallback is implied."""

    def fetch(self, requested: DateRange) -> bytes: ...
    def parse(self, raw: bytes, requested: DateRange) -> list[contract.Document]: ...
    def validate(self, records: list[contract.Document]) -> None: ...
    def package(
        self, raw: bytes, records: list[contract.Document], requested: DateRange
    ) -> CandidatePackage: ...
