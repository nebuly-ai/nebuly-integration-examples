from __future__ import annotations

import json
from typing import cast

import pytest
from langfuse_sync.converter import (
    convert_observations_to_traces,
    interaction_from_langfuse_trace,
)
from langfuse_sync.models import (
    EmbeddingTrace,
    JsonValue,
    LangfuseObservation,
    LangfuseTrace,
    LLMTrace,
    RetrievalTrace,
)


def test_tag_key_value_parsing() -> None:
    trace: LangfuseTrace = {
        "id": "t1",
        "timestamp": "2026-01-01T00:00:00Z",
        "input": "hi",
        "output": "bye",
        "tags": ["team:Engineering", "beta", "team:Ops"],
    }
    interaction = interaction_from_langfuse_trace(trace, [])
    assert interaction is not None
    assert interaction.tags["team"] == "Engineering, Ops"
    assert interaction.tags["beta"] == "true"


def _minimal_trace(**overrides: object) -> LangfuseTrace:
    base: LangfuseTrace = {
        "id": "t1",
        "timestamp": "2026-01-01T00:00:00Z",
        "input": "hi",
        "output": "bye",
    }
    base.update(overrides)  # type: ignore[typeddict-item]
    return base


def test_metadata_scalar_flattening() -> None:
    trace = _minimal_trace(
        metadata={"tenant": "nebuly", "temperature": 0, "stream": True},
    )
    interaction = interaction_from_langfuse_trace(trace, [])
    assert interaction is not None
    assert interaction.tags["tenant"] == "nebuly"
    assert interaction.tags["temperature"] == "0"
    assert interaction.tags["stream"] == "true"


def test_metadata_nested_flattening() -> None:
    trace = _minimal_trace(
        metadata={"scope": {"attributes": {"public_key": "pk"}}},
    )
    interaction = interaction_from_langfuse_trace(trace, [])
    assert interaction is not None
    assert interaction.tags["scope.attributes.public_key"] == "pk"


def test_metadata_list_handling() -> None:
    trace = _minimal_trace(metadata={"labels": ["a", "b"]})
    interaction = interaction_from_langfuse_trace(trace, [])
    assert interaction is not None
    assert interaction.tags["labels"] == "a, b"

    trace_nested = _minimal_trace(metadata={"items": [{"x": 1}]})
    interaction_nested = interaction_from_langfuse_trace(trace_nested, [])
    assert interaction_nested is not None
    assert interaction_nested.tags["items"] == json.dumps([{"x": 1}])

    empty_cases: tuple[dict[str, JsonValue] | None, ...] = (
        {"empty_list": []},
        {"empty_dict": {}},
        None,
    )
    for empty_meta in empty_cases:
        trace_empty = _minimal_trace(metadata=empty_meta)
        interaction_empty = interaction_from_langfuse_trace(trace_empty, [])
        assert interaction_empty is not None
        assert "empty_list" not in interaction_empty.tags
        assert "empty_dict" not in interaction_empty.tags


def test_metadata_tag_collision_langfuse_wins() -> None:
    trace = _minimal_trace(
        tags=["team:Ops"],
        metadata={"team": "Eng"},
    )
    interaction = interaction_from_langfuse_trace(trace, [])
    assert interaction is not None
    assert interaction.tags["team"] == "Ops"


def test_nested_generation_emitted() -> None:
    observations: list[LangfuseObservation] = [
        {
            "id": "parent",
            "type": "SPAN",
            "startTime": "2026-01-01T00:00:00Z",
            "input": "x",
            "output": "y",
        },
        {
            "id": "child",
            "parentObservationId": "parent",
            "type": "GENERATION",
            "model": "gpt-4",
            "startTime": "2026-01-01T00:00:01Z",
            "input": {"role": "user", "content": "hello"},
            "output": "world",
            "usageDetails": {"input": 3, "output": 2},
            "calculatedTotalCost": 0.000012,
        },
    ]
    traces = convert_observations_to_traces(observations)
    assert len(traces) == 1
    assert isinstance(traces[0], LLMTrace)
    assert traces[0].model == "gpt-4"
    assert traces[0].cost == 12


@pytest.mark.parametrize(
    ("details", "read", "write", "remaining"),
    [
        ({}, None, None, 21),
        (
            {"input_cached_tokens": None, "input_cache_write_tokens": None},
            None,
            None,
            21,
        ),
        ({"input_cached_tokens": 0}, 0, None, 21),
        ({"input_cache_write_tokens": 0}, None, 0, 21),
        ({"input_cached_tokens": 11, "input_cache_write_tokens": 7}, 11, 7, 3),
        ({"input_cache_read": 0, "input_cache_creation": 7}, 0, 7, 3),
        ({"cache_read_input_tokens": 3, "cache_creation_input_tokens": 8}, 3, 8, 3),
        ({"cached_content_token_count": 6, "cache_write_tokens": 9}, 6, 9, 3),
        ({"cache_write_input_tokens": 4}, None, 4, 17),
        ({"input_cache_write": 5}, None, 5, 16),
        ({"input_priority_cache_read": 0}, 0, None, 21),
        ({"input_flex_cache_read": 6}, 6, None, 15),
        ({"input_priority_cache_creation": 7}, None, 7, 14),
        ({"input_flex_cache_creation": 0}, None, 0, 21),
        ({"input_priority_cache_read": 3, "input_cache_read": 4}, None, None, 21),
        ({"input_flex_cache_creation": 2, "input_cache_write": 0}, None, None, 21),
        (
            {"input_priority_cache_creation": 2, "input_cache_creation_1h": 1},
            None,
            None,
            21,
        ),
        (
            {"input_other_cache_read": 9, "input_other_cache_creation": 9},
            None,
            None,
            21,
        ),
        ({"input_cache_write": 3, "cache_write_input_tokens": 3}, None, 3, 18),
        ({"input_cached_tokens": 2, "cache_read_input_tokens": 2}, 2, None, 19),
        (
            {"input_cached_tokens": 0, "input_cache_read": 9, "input_cache_write": 3},
            None,
            3,
            18,
        ),
        (
            {"input_cache_write": 8, "cache_write_tokens": 9, "input_cache_read": 4},
            4,
            None,
            17,
        ),
        ({"input_cached_tokens": True, "input_cache_write_tokens": 5}, None, 5, 16),
        ({"input_cached_tokens": 4, "input_cache_write_tokens": -1}, 4, None, 17),
        (
            {"input_cached_tokens": "12", "input_cache_write_tokens": 7.0},
            None,
            None,
            21,
        ),
        ({"input_cache_creation_5m": 21}, None, None, 21),
        ({"input_cache_creation_5m": 0, "input_cache_creation": 0}, None, 0, 21),
        ({"input_cache_creation_1h": 0, "input_cache_creation": 8}, None, 8, 13),
        ({"input_cache_creation_5m": True, "input_cache_creation": 8}, None, 8, 13),
        ({"input_cache_creation_5m": 1.0, "input_cache_creation": 8}, None, 8, 13),
        ({"input_cache_creation_5m": "1", "input_cache_creation": 8}, None, 8, 13),
        ({"input_cache_creation_5m": -1, "input_cache_creation": 8}, None, 8, 13),
    ],
)
def test_generation_forwards_only_reported_cache_counts(
    details: dict[str, object], read: int | None, write: int | None, remaining: int
) -> None:
    observation = cast(
        LangfuseObservation,
        {
            "type": "GENERATION",
            "model": "example",
            "input": "question",
            "output": "answer",
            "usageDetails": {"input": 3, "output": 2, **details},
            "usage": {"input": 21, "output": 2},
            "calculatedTotalCost": 0,
        },
    )

    [trace] = convert_observations_to_traces([observation])

    assert isinstance(trace, LLMTrace)
    payload = trace.to_dict()
    assert payload["cache_read_input_tokens"] == read
    assert payload["cache_write_input_tokens"] == write
    assert payload["input_tokens"] == remaining
    assert "total_input_tokens" not in payload
    assert payload["output_tokens"] == 2
    assert payload["cost"] == 0


@pytest.mark.parametrize("details", ["invalid", [{"input_cached_tokens": 7}]])
def test_malformed_usage_details_preserve_fallback_usage_and_other_traces(
    details: object,
) -> None:
    malformed = cast(
        LangfuseObservation,
        {
            "type": "GENERATION",
            "usageDetails": details,
            "usage": {"input": 8, "output": 3, "input_cached_tokens": 4},
            "calculatedTotalCost": 0.000012,
        },
    )
    valid: LangfuseObservation = {
        "type": "GENERATION",
        "usageDetails": {"input_cached_tokens": 5},
    }

    first, second = convert_observations_to_traces([malformed, valid])

    assert isinstance(first, LLMTrace)
    assert isinstance(second, LLMTrace)
    payload = first.to_dict()
    assert payload["input_tokens"] == 8
    assert payload["output_tokens"] == 3
    assert payload["cost"] == 12
    assert payload["cache_read_input_tokens"] is None
    assert payload["cache_write_input_tokens"] is None
    assert second.to_dict()["cache_read_input_tokens"] == 5


@pytest.mark.parametrize(
    "lifetime_key",
    [
        "input_cache_creation_5m",
        "input_cache_creation_1h",
        "input_ephemeral_5m_input_tokens",
        "input_ephemeral_1h_input_tokens",
        "input_cache_write_30m_tokens",
        "input_cache_write_12h_tokens",
    ],
)
@pytest.mark.parametrize(
    ("write_key", "remainder"),
    [("input_cache_creation", 0), ("input_cache_write_tokens", 3)],
)
def test_positive_lifetime_writes_make_the_generic_count_ambiguous(
    lifetime_key: str, write_key: str, remainder: int
) -> None:
    observation: LangfuseObservation = {
        "type": "GENERATION",
        "model": "example",
        "usageDetails": {
            "input": 31,
            "output": 2,
            "input_cached_tokens": 9,
            write_key: remainder,
            lifetime_key: 14,
        },
        "calculatedTotalCost": 0.000012,
    }

    [trace] = convert_observations_to_traces([observation])

    assert isinstance(trace, LLMTrace)
    payload = trace.to_dict()
    assert payload["cache_write_input_tokens"] is None
    assert lifetime_key not in payload
    assert payload["cache_read_input_tokens"] == 9
    assert payload["input_tokens"] == 31
    assert payload["output_tokens"] == 2
    assert payload["cost"] == 12


def test_cache_counts_stay_on_the_original_generation() -> None:
    usage: dict[str, int | None] = {
        "input_cached_tokens": 5,
        "input_cache_write_tokens": 0,
    }
    observations: list[LangfuseObservation] = [
        {"type": "GENERATION", "model": "a", "usageDetails": usage},
        {"type": "GENERATION", "model": "b", "usage": {"input": 5}},
        {"type": "EMBEDDING", "model": "c", "usageDetails": usage},
        {"type": "RETRIEVER", "name": "docs", "usageDetails": usage},
    ]

    first, second, embedding, retrieval = convert_observations_to_traces(observations)

    assert isinstance(first, LLMTrace)
    assert isinstance(second, LLMTrace)
    assert first.to_dict()["cache_read_input_tokens"] == 5
    assert first.to_dict()["cache_write_input_tokens"] == 0
    assert second.to_dict()["cache_read_input_tokens"] is None
    assert second.to_dict()["cache_write_input_tokens"] is None
    for trace in (embedding, retrieval):
        assert "cache_read_input_tokens" not in trace.to_dict()
        assert "cache_write_input_tokens" not in trace.to_dict()
        assert "total_input_tokens" not in trace.to_dict()


def test_wrapper_span_skipped_leaf_span_becomes_retrieval() -> None:
    observations: list[LangfuseObservation] = [
        {
            "id": "wrapper",
            "type": "SPAN",
            "startTime": "2026-01-01T00:00:00Z",
            "input": "in",
            "output": "out",
        },
        {
            "id": "child",
            "parentObservationId": "wrapper",
            "type": "GENERATION",
            "model": "gpt-4",
            "startTime": "2026-01-01T00:00:01Z",
            "input": "q",
            "output": "a",
        },
        {
            "id": "leaf",
            "type": "SPAN",
            "name": "lookup",
            "startTime": "2026-01-01T00:00:02Z",
            "input": "query",
            "output": "doc",
        },
    ]
    traces = convert_observations_to_traces(observations)
    kinds = {type(t) for t in traces}
    assert LLMTrace in kinds
    assert RetrievalTrace in kinds
    assert not any(
        isinstance(t, RetrievalTrace) and t.source == "wrapper" for t in traces
    )


def test_embedding_trace_and_usage_fallback() -> None:
    observations: list[LangfuseObservation] = [
        {
            "id": "emb",
            "type": "EMBEDDING",
            "model": "text-embedding-3",
            "startTime": "2026-01-01T00:00:00Z",
            "input": "vec",
            "usage": {"input": 7},
        },
        {
            "id": "gen",
            "type": "GENERATION",
            "model": "gpt-4",
            "startTime": "2026-01-01T00:00:01Z",
            "input": "q",
            "output": "a",
            "usage": {"input": 4, "output": 1},
            "costDetails": {"total": 0.000002},
        },
    ]
    traces = convert_observations_to_traces(observations)
    embedding = next(t for t in traces if isinstance(t, EmbeddingTrace))
    assert embedding.input_tokens == 7
    llm = next(t for t in traces if isinstance(t, LLMTrace))
    assert llm.input_tokens == 4
    assert llm.output_tokens == 1
    assert llm.cost == 2


@pytest.mark.parametrize(
    ("details", "prompt", "expected"),
    [
        ({"input_cache_read": 8500, "input_cache_write": 500}, 10000, 1000),
        ({"input_cache_read": 8500, "input_cache_write": 0}, 8500, 0),
        ({"input": 0, "input_cache_read": 8, "input_cache_write": 0}, 10, 0),
        (
            {
                "input_cache_read": 8500,
                "input_cached_tokens": 8500,
                "input_cache_write": 500,
            },
            10000,
            1000,
        ),
        ({"input_cache_read": 8500}, 10000, 1500),
        ({"input": 1000, "input_cache_read": 8500}, 10000, 1500),
        ({"input_cache_write": 100}, 10000, 9900),
        ({"input_cache_read": 0}, 0, 0),
        ({"input": 0, "input_cache_read": 8}, 10, 2),
        ({"input": 3, "input_cache_read": 8}, 10, 3),
        ({"input_cache_read": 8, "input_cache_write": 4}, 10, None),
        ({"input_cache_read": 8, "input_cached_tokens": 4}, 10, 10),
        (
            {"input_cache_read": 8, "input_cached_tokens": 4, "input_cache_write": 2},
            10,
            8,
        ),
        (
            {
                "input": 200,
                "input_cache_read": 10,
                "input_cache_creation": 0,
                "input_cache_creation_5m": 150,
            },
            360,
            350,
        ),
        ({"input_cache_creation_1h": 20}, None, None),
        ({"input": 0, "input_cache_read": 8}, None, 0),
        ({"input_cache_read": 8}, None, None),
        ({"input_cache_read": 11}, 10, None),
        ({"input": 11}, 10, 11),
        ({"input": 5}, 10, 10),
        ({"input": 0}, 10, 10),
        ({"input": 5}, None, 5),
        ({"input": 5}, -1, 5),
        ({"input": 5, "input_cache_read": 0, "input_cache_write": 0}, 10, 5),
        ({"input": 100, "input_audio_tokens": 50}, 150, 150),
        ({}, 10, 10),
    ],
)
def test_normalize_generation_input(
    details: dict[str, int | None],
    prompt: int | None,
    expected: int | None,
) -> None:
    observation: LangfuseObservation = {
        "type": "GENERATION",
        "model": "a",
        "usageDetails": details,
        "usage": {"output": 100},
        "calculatedTotalCost": 0,
    }
    if prompt is not None:
        observation["usage"]["input"] = prompt
    [trace] = convert_observations_to_traces([observation])
    assert isinstance(trace, LLMTrace)
    payload = trace.to_dict()
    assert payload.get("input_tokens") == expected
    assert "total_input_tokens" not in payload
    assert (payload["output_tokens"], payload["cost"]) == (100, 0)


def _converted_usage(details: dict[str, int], *, prompt: int) -> LLMTrace:
    observation = cast(
        LangfuseObservation,
        {
            "type": "GENERATION",
            "model": "a",
            "usageDetails": details,
            "usage": {"input": prompt},
        },
    )
    [call] = convert_observations_to_traces([observation])
    assert isinstance(call, LLMTrace)
    return call


@pytest.mark.parametrize(
    ("bucket", "count", "ordinary"),
    [
        ("input_text_tokens", 1500, 0),
        ("input_audio_tokens", 200, 1300),
        ("input_audio", 200, 1300),
    ],
)
def test_complete_split_keeps_uncached_buckets(
    bucket: str, count: int, ordinary: int
) -> None:
    """A complete cache split must not drop tokens held in other buckets."""
    details = {
        "input": ordinary,
        bucket: count,
        "input_cached_tokens": 8500,
        "input_cache_write_tokens": 0,
    }

    call = _converted_usage(details, prompt=10000)

    assert call.input_tokens == 1500
    assert call.cache_read_input_tokens == 8500
    assert call.cache_write_input_tokens == 0


@pytest.mark.parametrize(
    ("tier", "ordinary", "prompt"), [("priority", 10000, 20000), ("flex", 0, 10000)]
)
@pytest.mark.parametrize(
    ("reads", "writes", "expected"),
    [(8500, None, 1500), (8500, 0, 1500), (8500, 500, 1000), (0, None, 10000)],
)
def test_service_tier_input_comes_from_the_tier_count(
    tier: str,
    ordinary: int,
    prompt: int,
    reads: int,
    writes: int | None,
    expected: int,
) -> None:
    """Priority repeats the prompt in `input`; flex leaves `input` at zero."""
    details = {
        "input": ordinary,
        f"input_{tier}": 10000 - reads,
        f"input_{tier}_cache_read": reads,
    }
    if writes is not None:
        details[f"input_{tier}_cache_creation"] = writes

    call = _converted_usage(details, prompt=prompt + (writes or 0))

    assert call.input_tokens == expected
    assert call.cache_read_input_tokens == reads
    assert call.cache_write_input_tokens == writes
