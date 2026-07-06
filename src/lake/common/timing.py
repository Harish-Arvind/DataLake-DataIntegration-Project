"""Small helpers for measuring elapsed time in milliseconds."""

import time
from collections.abc import Iterator
from contextlib import contextmanager


class Timer:
    """Accumulates named stage durations (ms) for a single request/batch."""

    def __init__(self) -> None:
        self.stages: dict[str, float] = {}

    @contextmanager
    def measure(self, stage: str) -> Iterator[None]:
        start = time.perf_counter()
        try:
            yield
        finally:
            self.stages[stage] = round((time.perf_counter() - start) * 1000, 3)

    @property
    def total_ms(self) -> float:
        return round(sum(self.stages.values()), 3)

    def as_dict(self) -> dict[str, float]:
        return {**self.stages, "total": self.total_ms}
