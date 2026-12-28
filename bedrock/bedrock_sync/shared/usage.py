"""Token counts a source may leave out."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable


def sum_reported(counts: Iterable[int | None]) -> int | None:
    """Sum the reported counts; ``None`` when no call reported one.

    Nebuly reads 0 as a measured zero and null as "not reported".
    """
    reported = [count for count in counts if count is not None]
    return sum(reported) if reported else None
