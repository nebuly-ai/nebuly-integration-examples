"""Separate verified reads from the rest of each OpenAI prompt."""

from dataclasses import dataclass


@dataclass(frozen=True)
class TokenCounts:
    input_tokens: int | None
    reads: int | None
    output: int | None


def remaining_input(
    *,
    total: int | None,
    reads: int | None,
    ordinary: int | None = None,
    partial: bool = False,
) -> int | None:
    """Prefer an explicit complete split, otherwise use a consistent inclusive total."""
    if ordinary is not None and reads is not None and not partial:
        return ordinary
    if total is None or total < (ordinary or 0) + (reads or 0):
        return ordinary
    return total - (reads or 0)
