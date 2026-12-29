"""Keep matched Codex turn counters once across deduplicated response models."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from .token_usage import TokenCounts, remaining_input

if TYPE_CHECKING:
    from collections.abc import Iterable

    from .models import TokenUsage


def _sum_reported(values: Iterable[int | None]) -> int | None:
    reported = [value for value in values if value is not None]
    return sum(reported) if reported else None


@dataclass(frozen=True)
class _Counter:
    """A turn balance belongs to the models with gaps, collectively."""

    reported: dict[str, int | None]
    missing: set[str]
    balance: int | None

    def for_models(self, names: set[str]) -> int | None:
        known = _sum_reported(self.reported.get(name) for name in names)
        if self.balance is not None and self.missing <= names:
            return (known or 0) + self.balance
        return known

    @property
    def ambiguous(self) -> set[str]:
        return (
            self.missing
            if self.balance is not None and len(self.missing) > 1
            else set()
        )


def _counter(values: dict[str, list[int | None]], total: int | None) -> _Counter:
    reported = {name: _sum_reported(items) for name, items in values.items()}
    missing = {name for name, items in values.items() if None in items}
    known = sum(value or 0 for value in reported.values())
    # A conflicting turn must not overwrite a measured count, including zero.
    balance = (
        total - known if missing and total is not None and total >= known else None
    )
    if balance == 0:
        # All counts are non-negative, so each missing share is exactly zero.
        for name in missing:
            reported[name] = reported[name] or 0
        return _Counter(reported, set(), None)
    return _Counter(reported, missing, balance)


def _input(call: TokenUsage) -> int | None:
    return remaining_input(
        ordinary=call.uncached_input_tokens,
        reads=call.cached_input_tokens,
        total=call.input_tokens,
    )


def _inputs_with_reads(calls: list[TokenUsage], extra_reads: int) -> list[int | None]:
    # Only inclusive counts with unknown reads can overlap the recovered reads.
    pending = [c for c in calls if c.cached_input_tokens is None]
    unclassified = sum(
        max(0, (c.input_tokens or 0) - (c.uncached_input_tokens or 0)) for c in pending
    )
    if extra_reads > unclassified:
        # Inconsistent inclusive counts cannot establish an ordinary zero.
        return [
            c.uncached_input_tokens if c.cached_input_tokens is None else _input(c)
            for c in calls
        ]

    values = [_input(c) for c in calls]
    known = (_sum_reported(values) or 0) - extra_reads
    # With both inclusive and exclusive inputs the overlap is only a bound.
    # A matched turn can supply the remaining ordinary input.
    if None in values or any(c.input_tokens is None for c in pending):
        return [known, None]
    return [known]


def _inputs(
    calls: dict[str, list[TokenUsage]], turn: TokenUsage, reads: _Counter
) -> _Counter:
    # Resolve a shared read balance as one group before subtracting any reads.
    pending_names = reads.missing if reads.balance is not None else set()
    inputs = {
        name: [_input(c) for c in group]
        for name, group in calls.items()
        if name not in pending_names
    }
    if reads.balance is not None:
        key = "unknown" if reads.ambiguous else next(iter(pending_names))
        pending = [c for name in pending_names for c in calls[name]]
        inputs.setdefault(key, []).extend(_inputs_with_reads(pending, reads.balance))

    reported_reads = reads.for_models(set(calls))
    partial = turn.cached_input_tokens is None and bool(reads.missing)
    remaining = remaining_input(
        ordinary=turn.uncached_input_tokens,
        reads=reported_reads,
        total=turn.input_tokens,
        partial=partial,
    )
    if (
        partial
        and remaining is not None
        and remaining > (turn.uncached_input_tokens or 0)
    ):
        # An uncached count alone is a lower bound. Without a reliable inclusive
        # count, this model can also own unclassified input from the turn.
        for name in reads.missing:
            if any(_has_unclassified_input(c) for c in calls[name]):
                inputs[name].append(None)
    return _counter(inputs, remaining)


def _has_unclassified_input(call: TokenUsage) -> bool:
    return call.cached_input_tokens is None and (
        call.input_tokens is None
        or call.input_tokens < (call.uncached_input_tokens or 0)
    )


def _single_model_counts(
    calls: list[TokenUsage],
    usage: TokenUsage | None,
) -> TokenCounts:
    reads = _sum_reported(c.cached_input_tokens for c in calls)
    output = _sum_reported(c.output_tokens for c in calls)
    if usage is not None and usage.output_tokens is not None:
        output = usage.output_tokens

    if usage is None or (
        usage.input_tokens is None
        and usage.uncached_input_tokens is None
        and usage.cached_input_tokens is None
    ):
        # Each call may have a different split, even on the same model.
        inputs = _sum_reported(_input(c) for c in calls)
        return TokenCounts(inputs, reads, output)

    # Partial response counts are lower bounds. Only a complete split can
    # replace a reliable turn balance with the explicit ordinary count.
    partial = False
    if usage.cached_input_tokens is not None:
        reads = usage.cached_input_tokens
    else:
        partial = any(c.cached_input_tokens is None for c in calls)
    ordinary = usage.uncached_input_tokens
    if ordinary is None:
        ordinary = _sum_reported(c.uncached_input_tokens for c in calls)
        partial = partial or any(c.uncached_input_tokens is None for c in calls)
    total = usage.input_tokens
    if total is None and all(c.input_tokens is not None for c in calls):
        total = _sum_reported(c.input_tokens for c in calls)
    inputs = remaining_input(
        ordinary=ordinary,
        reads=reads,
        total=total,
        partial=partial,
    )
    return TokenCounts(inputs, reads, output)


def model_counts(
    calls: dict[str, list[TokenUsage]], turn: TokenUsage | None
) -> tuple[dict[str, TokenCounts], set[str]]:
    """Keep distinct models wherever the reported counts determine their shares."""
    if len(calls) <= 1 or turn is None:
        return {
            name: _single_model_counts(group, turn) for name, group in calls.items()
        }, set()

    reads = _counter(
        {name: [c.cached_input_tokens for c in group] for name, group in calls.items()},
        turn.cached_input_tokens,
    )
    outputs = _counter(
        {name: [c.output_tokens for c in group] for name, group in calls.items()},
        turn.output_tokens,
    )
    inputs = _inputs(calls, turn, reads)
    pooled = reads.ambiguous | inputs.ambiguous | outputs.ambiguous
    if pooled and "unknown" in calls:
        pooled.add("unknown")

    result: dict[str, TokenCounts] = {}
    for name in calls:
        model = "unknown" if name in pooled else name
        if model in result:
            continue
        names = pooled | {"unknown"} if name in pooled else {name}
        result[model] = TokenCounts(
            inputs.for_models(names), reads.for_models(names), outputs.for_models(names)
        )
    return result, pooled
