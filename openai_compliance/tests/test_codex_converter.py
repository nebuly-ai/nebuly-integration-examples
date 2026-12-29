from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest
from openai_compliance_sync.codex_converter import (
    CodexTurn,
    assemble_codex_turns,
    codex_record_to_payload,
    codex_turn_to_payload,
)
from openai_compliance_sync.entra import EntraDirectory, EntraUser
from openai_compliance_sync.models import (
    Actor,
    CodexAgentRef,
    CodexEventDetails,
    CodexLogRecord,
    CodexTurnClassification,
    CodexTurnPayload,
    CodexTurnRecord,
    TokenUsage,
)

_ENTRA_USER = EntraUser.model_validate(
    {"mail": "dev@company.com", "department": "Platform"}
)


def _ts(hour: int = 9, minute: int = 0) -> datetime:
    return datetime(2025, 6, 15, hour, minute, tzinfo=UTC)


def _log(
    event_id: str,
    event_type: str,
    *,
    session_id: str = "sess-1",
    turn_id: str | None = "turn-1",
    timestamp: datetime | None = None,
    actor: Actor | None = None,
    agent_name: str | None = None,
    **details: object,
) -> CodexLogRecord:
    base: dict[str, Any] = {
        "session_id": session_id,
        "turn_id": turn_id,
    }
    for key, value in details.items():
        base[str(key)] = value
    return CodexLogRecord(
        event_id=event_id,
        event_type=event_type,
        timestamp=timestamp or _ts(),
        actor=actor,
        agent=CodexAgentRef(name=agent_name) if agent_name else None,
        event_details=CodexEventDetails.model_validate(base),
    )


def _assemble(
    events: list[CodexLogRecord], *, now: datetime, idle: int = 30
) -> list[CodexTurn]:
    return assemble_codex_turns(events, now=now, idle_minutes=idle)


def _closed_turn(events: list[CodexLogRecord], index: int = 0) -> CodexTurn:
    turns = _assemble(events, now=_ts(12))
    assert len(turns) > index
    assert turns[index].closed
    return turns[index]


def test_pair_by_turn_id() -> None:
    events = [
        _log("p1", "PROMPT_SENT", turn_id="t1", prompt_text="hi", timestamp=_ts(9)),
        _log(
            "r1",
            "PROMPT_RESPONSE_RECEIVED",
            turn_id="t2",
            timestamp=_ts(9, 1),
            response_text="wrong",
            status="ok",
        ),
        _log(
            "r2",
            "PROMPT_RESPONSE_RECEIVED",
            turn_id="t1",
            timestamp=_ts(9, 2),
            response_text="ok",
            status="ok",
            token_usage=TokenUsage(input_tokens=3, output_tokens=7),
        ),
        _log("u", "PROMPT_SENT", turn_id="t3", prompt_text="next", timestamp=_ts(9, 3)),
    ]
    turn = _closed_turn(events)
    assert turn.turn_id == "t1"
    assert [r.event_id for r in turn.responses] == ["r2"]


def test_fallback_without_turn_id() -> None:
    events = [
        _log("p1", "PROMPT_SENT", turn_id=None, prompt_text="hi", timestamp=_ts(9)),
        _log(
            "r1",
            "PROMPT_RESPONSE_RECEIVED",
            turn_id=None,
            timestamp=_ts(9, 1),
            response_text="ok",
            status="ok",
        ),
        _log(
            "p2", "PROMPT_SENT", turn_id=None, prompt_text="next", timestamp=_ts(9, 5)
        ),
    ]
    turns = _assemble(events, now=_ts(10))
    assert turns[0].responses[0].event_id == "r1"
    assert turns[0].closed is True


def test_multi_response_joined_and_tokens_summed() -> None:
    events = [
        _log("p1", "PROMPT_SENT", prompt_text="q", timestamp=_ts(9)),
        _log(
            "r1",
            "PROMPT_RESPONSE_RECEIVED",
            timestamp=_ts(9, 1),
            response_text="a",
            status="ok",
            token_usage=TokenUsage(input_tokens=1, output_tokens=2),
        ),
        _log(
            "r2",
            "PROMPT_RESPONSE_RECEIVED",
            timestamp=_ts(9, 2),
            response_text="b",
            status="ok",
            token_usage=TokenUsage(input_tokens=4, output_tokens=8),
            model="gpt-codex",
        ),
        _log("p2", "PROMPT_SENT", prompt_text="x", timestamp=_ts(9, 3)),
    ]
    turn = _closed_turn(events)
    payload = codex_turn_to_payload(turn, None, anonymize=False)
    assert payload is not None
    assert payload["interaction"]["output"] == "a\nb"
    llm = payload["traces"][-1]
    assert llm["input_tokens"] == 5
    assert llm["output_tokens"] == 10


def test_error_response_excluded_from_output() -> None:
    events = [
        _log("p1", "PROMPT_SENT", prompt_text="q", timestamp=_ts(9)),
        _log(
            "r-bad",
            "PROMPT_RESPONSE_RECEIVED",
            timestamp=_ts(9, 1),
            response_text="nope",
            status="error",
        ),
        _log(
            "r-good",
            "PROMPT_RESPONSE_RECEIVED",
            timestamp=_ts(9, 2),
            response_text="yes",
            status="ok",
        ),
        _log("p2", "PROMPT_SENT", prompt_text="x", timestamp=_ts(9, 3)),
    ]
    turn = _closed_turn(events)
    payload = codex_turn_to_payload(turn, None, anonymize=False)
    assert payload is not None
    assert payload["interaction"]["output"] == "yes"


def test_open_vs_closed_by_idle_and_next_prompt() -> None:
    events = [
        _log("p1", "PROMPT_SENT", prompt_text="q", timestamp=_ts(9)),
        _log(
            "r1",
            "PROMPT_RESPONSE_RECEIVED",
            timestamp=_ts(9, 1),
            response_text="a",
            status="ok",
        ),
    ]
    open_turn = _assemble(events, now=_ts(9, 5), idle=30)[0]
    assert open_turn.closed is False
    assert codex_turn_to_payload(open_turn, None, anonymize=False) is None

    closed_idle = _assemble(events, now=_ts(10, 0), idle=30)[0]
    assert closed_idle.closed is True

    closed_next = [
        *events,
        _log("p2", "PROMPT_SENT", prompt_text="n", timestamp=_ts(9, 3)),
    ]
    assert _assemble(closed_next, now=_ts(9, 4))[0].closed is True


def test_tool_traces_completed_and_failed() -> None:
    events = [
        _log("p1", "PROMPT_SENT", prompt_text="q", timestamp=_ts(9)),
        _log(
            "t-ok",
            "TOOL_CALL_COMPLETED",
            timestamp=_ts(9, 1),
            tool_name="grep",
            tool_input={"pattern": "foo"},
        ),
        _log(
            "t-bad",
            "TOOL_CALL_FAILED",
            timestamp=_ts(9, 2),
            tool_name="shell",
            tool_input={"cmd": "rm"},
        ),
        _log(
            "r1",
            "PROMPT_RESPONSE_RECEIVED",
            timestamp=_ts(9, 3),
            response_text="done",
            status="ok",
        ),
        _log("p2", "PROMPT_SENT", prompt_text="x", timestamp=_ts(9, 4)),
    ]
    turn = _closed_turn(events)
    payload = codex_turn_to_payload(turn, None, anonymize=False)
    assert payload is not None
    tools = [t for t in payload["traces"] if "model" not in t]
    assert tools[0] == {
        "source": "grep",
        "input": '{"pattern":"foo"}',
        "outputs": [],
    }
    assert tools[1]["outputs"] == ["failed"]


def test_tool_trace_keeps_serialized_string_input_verbatim() -> None:
    events = [
        _log("p1", "PROMPT_SENT", prompt_text="q", timestamp=_ts(9)),
        _log(
            "t-ok",
            "TOOL_CALL_COMPLETED",
            timestamp=_ts(9, 1),
            tool_name="shell",
            tool_input='{"cmd":"ls"}',
        ),
        _log(
            "r1",
            "PROMPT_RESPONSE_RECEIVED",
            timestamp=_ts(9, 2),
            response_text="done",
            status="ok",
        ),
        _log("p2", "PROMPT_SENT", prompt_text="x", timestamp=_ts(9, 3)),
    ]
    payload = codex_turn_to_payload(_closed_turn(events), None, anonymize=False)
    assert payload is not None
    tools = [t for t in payload["traces"] if "model" not in t]
    assert tools == [{"source": "shell", "input": '{"cmd":"ls"}', "outputs": []}]


def test_end_user_and_entra_tags() -> None:
    events = [
        _log(
            "p1",
            "PROMPT_SENT",
            prompt_text="q",
            actor=Actor(user_id="usr-9", user_email="dev@company.com"),
            timestamp=_ts(9),
        ),
        _log(
            "r1",
            "PROMPT_RESPONSE_RECEIVED",
            timestamp=_ts(9, 1),
            response_text="a",
            status="ok",
        ),
        _log("p2", "PROMPT_SENT", prompt_text="x", timestamp=_ts(9, 2)),
    ]
    turn = _closed_turn(events)
    payload = codex_turn_to_payload(
        turn, None, anonymize=False, directory=EntraDirectory([_ENTRA_USER])
    )
    assert payload is not None
    assert payload["interaction"]["end_user"] == "usr-9"
    assert payload["interaction"]["tags"]["department"] == "Platform"


def test_turn_record_cost_and_classification_tags() -> None:
    events = [
        _log("p1", "PROMPT_SENT", prompt_text="q", timestamp=_ts(9)),
        _log(
            "r1",
            "PROMPT_RESPONSE_RECEIVED",
            timestamp=_ts(9, 1),
            response_text="a",
            status="ok",
        ),
        _log("p2", "PROMPT_SENT", prompt_text="x", timestamp=_ts(9, 2)),
    ]
    turn = _closed_turn(events)
    turn_record = CodexTurnRecord(
        event_id="turn-file-1",
        payload=CodexTurnPayload(
            turn_id="turn-1",
            cost_usd=0.01,
            estimated_cost_usd=None,
            token_usage=TokenUsage(
                uncached_input_tokens=5,
                cached_input_tokens=2,
                output_tokens=11,
            ),
            classification=CodexTurnClassification(level_1="code", level_2="debug"),
        ),
    )
    payload = codex_turn_to_payload(turn, turn_record, anonymize=False)
    assert payload is not None
    assert "cost" not in payload["interaction"]
    llm = payload["traces"][-1]
    assert llm["cost"] == 10_000
    assert llm["input_tokens"] == 5
    assert llm["output_tokens"] == 11
    assert llm["cache_read_input_tokens"] == 2
    assert llm["cache_write_input_tokens"] is None
    assert payload["interaction"]["tags"]["codex category"] == "code"


def _response(
    event: str,
    call: str,
    count: int | None,
    *,
    model: str | None = None,
    status: str = "ok",
) -> CodexLogRecord:
    return _log(
        event,
        "PROMPT_RESPONSE_RECEIVED",
        response_text="answer",
        call_id=call,
        status=status,
        model=model,
        token_usage=TokenUsage(input_tokens=20, cached_input_tokens=count),
    )


@pytest.mark.parametrize(("turn_count", "expected"), [(0, 0), (7, 7), (None, 5)])
def test_turn_cache_reads_take_precedence_over_distinct_successful_responses(
    turn_count: int | None, expected: int
) -> None:
    turn = _closed_turn(
        [
            _log("p1", "PROMPT_SENT", prompt_text="question"),
            _response("r1", "a", 2),
            _response("r2", "a", 2),
            _response("r3", "b", 3),
            _response("r4", "c", None),
            _response("r5", "d", 9, status="failed"),
        ]
    )
    record = CodexTurnRecord(
        event_id="turn-file-1",
        payload=CodexTurnPayload(
            turn_id="turn-1",
            cost_usd=0,
            token_usage=TokenUsage(
                input_tokens=13, output_tokens=4, cached_input_tokens=turn_count
            ),
        ),
    )

    payload = codex_turn_to_payload(turn, record, anonymize=False)

    assert payload is not None
    [trace] = payload["traces"]
    assert trace["cache_read_input_tokens"] == expected
    assert trace["cache_write_input_tokens"] is None
    assert trace["input_tokens"] == 13 - expected
    assert "total_input_tokens" not in trace
    assert (trace["output_tokens"], trace["cost"]) == (4, 0)


@pytest.mark.parametrize("raw_cache", ["2", 2.0, "bad"])
def test_explicit_uncached_input_excludes_malformed_cache_counts(
    raw_cache: object,
) -> None:
    turn = _closed_turn(
        [
            _log("p1", "PROMPT_SENT", prompt_text="question"),
            _log("r1", "PROMPT_RESPONSE_RECEIVED", response_text="answer"),
        ]
    )
    usage = TokenUsage.model_validate(
        {"uncached_input_tokens": 5, "cached_input_tokens": raw_cache}
    )
    record = CodexTurnRecord(
        event_id="turn-file-1",
        payload=CodexTurnPayload(turn_id="turn-1", token_usage=usage),
    )

    payload = codex_turn_to_payload(turn, record, anonymize=False)

    assert payload is not None
    [trace] = payload["traces"]
    assert trace["input_tokens"] == 5
    assert trace["cache_read_input_tokens"] is None


def test_response_cache_reads_exclude_other_models_and_conflicting_calls() -> None:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="question"),
            _response("r1", "a", 12, model="other"),
            _response("r2", "b", 1, model="final"),
            _response("r3", "b", 5, model="final"),
            _response("r4", "c", 3, model="final"),
        ]
    )

    payload = codex_turn_to_payload(turn, None, anonymize=False)

    assert payload is not None
    other, final = payload["traces"]
    assert (
        other["model"],
        other["input_tokens"],
        other["cache_read_input_tokens"],
    ) == ("other", 8, 12)
    assert final["model"] == "final"
    assert final["input_tokens"] == 37
    assert final["cache_read_input_tokens"] == 3
    assert "total_input_tokens" not in final


@pytest.mark.parametrize("invalid", [True, -1, 12.0, "12", "bad"])
def test_invalid_response_cache_usage_does_not_reject_the_turn(invalid: object) -> None:
    turn = _closed_turn(
        [
            _log("p1", "PROMPT_SENT", prompt_text="question"),
            _log(
                "r1",
                "PROMPT_RESPONSE_RECEIVED",
                response_text="answer",
                token_usage={"input_tokens": 15, "cached_input_tokens": invalid},
            ),
        ]
    )

    payload = codex_turn_to_payload(turn, None, anonymize=False)

    assert payload is not None
    [trace] = payload["traces"]
    assert trace["input_tokens"] == 15
    assert "total_input_tokens" not in trace
    assert trace["cache_read_input_tokens"] is None
    assert trace["cache_write_input_tokens"] is None


def test_without_turn_record_no_cost_uses_summed_tokens() -> None:
    events = [
        _log("p1", "PROMPT_SENT", prompt_text="q", timestamp=_ts(9)),
        _log(
            "r1",
            "PROMPT_RESPONSE_RECEIVED",
            timestamp=_ts(9, 1),
            response_text="a",
            status="ok",
            token_usage=TokenUsage(input_tokens=2, output_tokens=3),
        ),
        _log("p2", "PROMPT_SENT", prompt_text="x", timestamp=_ts(9, 2)),
    ]
    turn = _closed_turn(events)
    payload = codex_turn_to_payload(turn, None, anonymize=False)
    assert payload is not None
    assert "cost" not in payload["interaction"]
    llm = payload["traces"][-1]
    assert "cost" not in llm
    assert llm["input_tokens"] == 2
    assert llm["output_tokens"] == 3
    assert llm["cache_read_input_tokens"] is None
    assert llm["cache_write_input_tokens"] is None


def test_legacy_codex_record_to_payload() -> None:
    record = CodexLogRecord(
        event_id="legacy-1",
        client_id="client-1",
        timestamp=_ts(),
        event_details=CodexEventDetails(
            detail_type="PROMPT_RESPONSE_RECEIVED",
            session_id="sess-1",
            prompt_text="hello",
            response_text="world",
            status="ok",
            model="gpt-5-codex",
            token_usage=TokenUsage(
                input_tokens=10, output_tokens=20, cached_input_tokens=0
            ),
        ),
    )
    payload = codex_record_to_payload(record, anonymize=False)
    assert payload is not None
    assert payload["interaction"]["conversation_id"] == "sess-1"
    assert payload["traces"][-1]["input_tokens"] == 10
    assert payload["traces"][-1]["cache_read_input_tokens"] == 0


def test_skipped_empty_without_output() -> None:
    events = [
        _log("p1", "PROMPT_SENT", prompt_text="only", timestamp=_ts(9)),
        _log("p2", "PROMPT_SENT", prompt_text="close", timestamp=_ts(9, 2)),
    ]
    turn = _assemble(events, now=_ts(9, 3))[0]
    assert codex_turn_to_payload(turn, None, anonymize=False) is None


@pytest.mark.parametrize(
    ("usage", "expected_input", "reads"),
    [
        ({"input_tokens": 10000, "cached_input_tokens": 8500}, 1500, 8500),
        (
            {"input_tokens": 10, "cached_input_tokens": 10, "uncached_input_tokens": 0},
            0,
            10,
        ),
        (
            {"input_tokens": 10, "cached_input_tokens": 9, "uncached_input_tokens": 0},
            0,
            9,
        ),
        ({"input_tokens": 8, "cached_input_tokens": 9}, None, 9),
        ({"input_tokens": 10, "uncached_input_tokens": 3}, 10, None),
        ({"input_tokens": 2, "uncached_input_tokens": 3}, 3, None),
        ({"uncached_input_tokens": 0}, 0, None),
        ({"input_tokens": 0}, 0, None),
        ({"cached_input_tokens": 9}, None, 9),
        ({"input_tokens": 10}, 10, None),
    ],
)
def test_codex_response_normalizes_input_before_grouping(
    usage: dict[str, int],
    expected_input: int | None,
    reads: int | None,
) -> None:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            *[
                _log(
                    event,
                    "PROMPT_RESPONSE_RECEIVED",
                    response_text="answer",
                    call_id="same",
                    token_usage={**usage, "output_tokens": 4},
                )
                for event in ("r1", "r2")
            ],
        ]
    )
    payload = codex_turn_to_payload(turn, None, anonymize=False)
    assert payload is not None
    [trace] = payload["traces"]
    assert (trace["input_tokens"], trace["cache_read_input_tokens"]) == (
        expected_input,
        reads,
    )
    assert "total_input_tokens" not in trace
    assert trace["output_tokens"] == 4
    assert trace["cache_write_input_tokens"] is None


@pytest.mark.parametrize(
    ("turn_model", "turn_cost", "expected_costs"),
    [
        ("a", 0.04, (40_000, 0)),
        ("b", 0.04, (0, 40_000)),
        ("b", 0.0, (0, 0)),
        ("other", 0.04, (40_000, 0)),
        (None, 0.04, (40_000, 0)),
        ("a", None, (None, None)),
    ],
)
def test_multi_model_turn_uses_response_counts_and_charges_turn_once(
    turn_model: str | None,
    turn_cost: float | None,
    expected_costs: tuple[int | None, int | None],
) -> None:
    """FSTCK-1297: adding a second response to the turn total counted it twice."""
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            *[
                _log(
                    event,
                    "PROMPT_RESPONSE_RECEIVED",
                    response_text="answer",
                    call_id="same",
                    model=model,
                    token_usage=TokenUsage(
                        input_tokens=total,
                        cached_input_tokens=reads,
                        output_tokens=output,
                    ),
                )
                for event, model, total, reads, output in [
                    ("r1", "a", 6000, 2000, 60),
                    ("snapshot", "a", 6000, 2000, 60),
                    ("r2", "b", 4000, 1000, 40),
                ]
            ],
        ]
    )
    record = CodexTurnRecord(
        event_id="turn",
        payload=CodexTurnPayload(
            turn_id="turn-1",
            model=turn_model,
            token_usage=TokenUsage(
                uncached_input_tokens=7000, cached_input_tokens=3000, output_tokens=100
            ),
            cost_usd=turn_cost,
        ),
    )
    payload = codex_turn_to_payload(turn, record, anonymize=False)
    assert payload is not None
    assert [
        (
            t["model"],
            t["input_tokens"],
            t["cache_read_input_tokens"],
            t["output_tokens"],
        )
        for t in payload["traces"]
    ] == [("a", 4000, 2000, 60), ("b", 3000, 1000, 40)]
    assert tuple(t.get("cost") for t in payload["traces"]) == expected_costs
    if turn_cost is None:
        assert all("cost" not in t for t in payload["traces"])


@pytest.mark.parametrize(("cost", "expected"), [(0.04, 40_000), (0.0, 0)])
def test_single_response_model_keeps_turn_usage_and_cost_across_aliases(
    cost: float, expected: int
) -> None:
    """FSTCK-1297: a versioned response model lost the matched turn's cost."""
    model = "gpt-5-codex-2026-01-15"
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            _response("r1", "one", 4, model=model),
            _response("r2", "two", 5, model=model),
            _response("r3", "failed", 6, model="other", status="failed"),
        ]
    )
    record = CodexTurnRecord(
        event_id="turn",
        payload=CodexTurnPayload(
            turn_id="turn-1",
            session_id="sess-1",
            model="gpt-5-codex",
            token_usage=TokenUsage(
                uncached_input_tokens=7000, cached_input_tokens=3000, output_tokens=100
            ),
            cost_usd=cost,
        ),
    )
    payload = codex_turn_to_payload(turn, record, anonymize=False)
    assert payload is not None
    [trace] = payload["traces"]
    assert trace["model"] == model
    assert trace["cost"] == expected
    assert (trace["input_tokens"], trace["cache_read_input_tokens"]) == (7000, 3000)
    assert trace["output_tokens"] == 100


def _multi_model_payload(
    responses: list[tuple[str, TokenUsage | None]],
    *,
    usage: TokenUsage,
    cost: float | None = 0.04,
    model: str = "a",
) -> dict[str, Any]:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            *[
                _log(
                    f"r{i}",
                    "PROMPT_RESPONSE_RECEIVED",
                    response_text=f"answer {i}",
                    call_id=f"call{i}",
                    model=name,
                    token_usage=counters,
                )
                for i, (name, counters) in enumerate(responses)
            ],
        ]
    )
    record = CodexTurnRecord(
        event_id="record",
        payload=CodexTurnPayload(
            turn_id="turn-1",
            session_id="sess-1",
            model=model,
            token_usage=usage,
            cost_usd=cost,
        ),
    )
    payload = codex_turn_to_payload(turn, record, anonymize=False)
    assert payload is not None
    return payload


@pytest.mark.parametrize(
    "second",
    [
        None,
        TokenUsage(input_tokens=4000, output_tokens=40),
        TokenUsage(cached_input_tokens=1000),
        TokenUsage(input_tokens=4000, cached_input_tokens=1000),
        TokenUsage(uncached_input_tokens=3000, output_tokens=40),
    ],
)
@pytest.mark.parametrize("cost", [None, 0.0, 0.04])
def test_only_incomplete_model_gets_the_remaining_turn_counts(
    second: TokenUsage | None, cost: float | None
) -> None:
    """FSTCK-1297: a partial response lost the balance of a matched turn."""
    first = TokenUsage(input_tokens=6000, cached_input_tokens=2000, output_tokens=60)
    payload = _multi_model_payload(
        [("a", first), ("b", second)],
        usage=TokenUsage(
            uncached_input_tokens=7000, cached_input_tokens=3000, output_tokens=100
        ),
        cost=cost,
        model="b",
    )
    traces = payload["traces"]
    assert [
        (
            t["model"],
            t["input_tokens"],
            t["cache_read_input_tokens"],
            t["output_tokens"],
        )
        for t in traces
    ] == [("a", 4000, 2000, 60), ("b", 3000, 1000, 40)]
    if cost is None:
        assert all("cost" not in t for t in traces)
    else:
        assert [t["cost"] for t in traces] == [0, round(cost * 1_000_000)]


@pytest.mark.parametrize("cost", [None, 0.0, 0.04])
@pytest.mark.parametrize("with_inputs", [False, True])
def test_unsplittable_turn_keeps_one_total_without_guessing_model_shares(
    cost: float | None, *, with_inputs: bool
) -> None:
    """FSTCK-1297: the turn's only usable counters were discarded."""
    responses = [
        (
            "a",
            TokenUsage(input_tokens=6000, cached_input_tokens=2000)
            if with_inputs
            else None,
        ),
        (
            "b",
            TokenUsage(input_tokens=4000, cached_input_tokens=1000)
            if with_inputs
            else None,
        ),
    ]
    payload = _multi_model_payload(
        responses,
        usage=TokenUsage(
            uncached_input_tokens=7000, cached_input_tokens=3000, output_tokens=100
        ),
        cost=cost,
    )
    [trace] = payload["traces"]
    assert trace["model"] == "unknown"
    assert payload["interaction"]["tags"]["models"] == "a,b"
    assert trace["output"] == payload["interaction"]["output"] == "answer 0\nanswer 1"
    assert (trace["input_tokens"], trace["cache_read_input_tokens"]) == (7000, 3000)
    assert trace["output_tokens"] == 100
    assert trace["cache_write_input_tokens"] is None
    assert "total_input_tokens" not in trace
    if cost is None:
        assert "cost" not in trace
    else:
        assert trace["cost"] == round(cost * 1_000_000)


@pytest.mark.parametrize(("owner", "costs"), [("a", [40_000, 0]), ("b", [0, 40_000])])
def test_only_unresolved_models_share_the_turn_balance(
    owner: str, costs: list[int]
) -> None:
    first = TokenUsage(input_tokens=6000, cached_input_tokens=2000, output_tokens=60)
    payload = _multi_model_payload(
        [("a", first), ("b", None), ("c", None)],
        usage=TokenUsage(
            input_tokens=10000, cached_input_tokens=3000, output_tokens=100
        ),
        model=owner,
    )
    assert payload["interaction"]["tags"]["models"] == "a,b,c"
    assert [
        (
            t["model"],
            t["input_tokens"],
            t["cache_read_input_tokens"],
            t["output_tokens"],
        )
        for t in payload["traces"]
    ] == [("a", 4000, 2000, 60), ("unknown", 3000, 1000, 40)]
    assert [t["cost"] for t in payload["traces"]] == costs


def test_partial_turn_keeps_reported_zero_and_ignores_too_small_counters() -> None:
    first = TokenUsage(input_tokens=6000, cached_input_tokens=2000, output_tokens=60)
    payload = _multi_model_payload(
        [("a", first), ("b", TokenUsage(cached_input_tokens=0))],
        usage=TokenUsage(
            uncached_input_tokens=3000, cached_input_tokens=3000, output_tokens=100
        ),
    )
    a, b = payload["traces"]
    assert (a["input_tokens"], a["cache_read_input_tokens"], a["output_tokens"]) == (
        4000,
        2000,
        60,
    )
    assert (b["input_tokens"], b["cache_read_input_tokens"], b["output_tokens"]) == (
        None,
        0,
        40,
    )


def test_missing_response_on_the_same_model_keeps_its_share_of_the_turn() -> None:
    first = TokenUsage(input_tokens=6000, cached_input_tokens=2000, output_tokens=60)
    part = TokenUsage(input_tokens=1000, cached_input_tokens=200, output_tokens=20)
    payload = _multi_model_payload(
        [("a", first), ("b", part), ("b", None)],
        usage=TokenUsage(
            input_tokens=10000, cached_input_tokens=3000, output_tokens=100
        ),
    )
    a, b = payload["traces"]
    assert (a["input_tokens"], a["cache_read_input_tokens"], a["output_tokens"]) == (
        4000,
        2000,
        60,
    )
    assert (b["input_tokens"], b["cache_read_input_tokens"], b["output_tokens"]) == (
        3000,
        1000,
        40,
    )


@pytest.mark.parametrize(("total", "expected"), [(None, None), (10000, 3000)])
def test_recovered_reads_exceeding_inclusive_input_do_not_imply_zero(
    total: int | None, expected: int | None
) -> None:
    payload = _multi_model_payload(
        [
            ("a", TokenUsage(input_tokens=6000, cached_input_tokens=2000)),
            ("b", TokenUsage(input_tokens=500)),
        ],
        usage=TokenUsage(input_tokens=total, cached_input_tokens=3000),
    )
    a, b = payload["traces"]
    assert a["input_tokens"] == 4000
    assert b["cache_read_input_tokens"] == 1000
    assert b["input_tokens"] == expected


def test_combined_reads_may_overlap_only_part_of_an_inclusive_prompt() -> None:
    """FSTCK-1297: some recovered reads can belong to the exclusive response."""
    payload = _multi_model_payload(
        [
            ("a", TokenUsage(input_tokens=6000, output_tokens=60)),
            ("b", TokenUsage(uncached_input_tokens=3000, output_tokens=40)),
        ],
        usage=TokenUsage(
            input_tokens=10000, cached_input_tokens=3000, output_tokens=100
        ),
    )
    [trace] = payload["traces"]
    assert (
        trace["model"],
        trace["input_tokens"],
        trace["cache_read_input_tokens"],
    ) == ("unknown", 7000, 3000)


def test_pooled_output_stays_in_response_order_and_preserves_model_names() -> None:
    payload = _multi_model_payload(
        [
            ("a", None),
            (
                "b",
                TokenUsage(input_tokens=200, cached_input_tokens=50, output_tokens=5),
            ),
            ("c", None),
            ("a", None),
        ],
        usage=TokenUsage(input_tokens=1000, cached_input_tokens=300, output_tokens=20),
    )
    pooled, complete = payload["traces"]
    assert pooled["output"] == "answer 0\nanswer 2\nanswer 3"
    assert complete["output"] == "answer 1"
    assert payload["interaction"]["tags"]["models"] == "a,b,c"
    assert (
        pooled["input_tokens"],
        pooled["cache_read_input_tokens"],
        pooled["output_tokens"],
    ) == (550, 250, 15)


@pytest.mark.parametrize(
    ("ordinary", "second"),
    [(1500, TokenUsage(uncached_input_tokens=500)), (None, None)],
)
def test_turn_without_reads_pools_every_possible_owner_of_extra_input(
    ordinary: int | None, second: TokenUsage | None
) -> None:
    payload = _multi_model_payload(
        [("a", TokenUsage(uncached_input_tokens=1000)), ("b", second)],
        usage=TokenUsage(input_tokens=6000, uncached_input_tokens=ordinary),
    )
    [trace] = payload["traces"]
    assert trace["model"] == "unknown"
    assert trace["input_tokens"] == 6000
    assert trace["cache_read_input_tokens"] is None
    assert trace["cost"] == 40_000
    assert payload["interaction"]["tags"]["models"] == "a,b"


@pytest.mark.parametrize(
    ("first", "reads"),
    [
        (TokenUsage(input_tokens=1000), None),
        (TokenUsage(uncached_input_tokens=1000, cached_input_tokens=0), 0),
        (TokenUsage(input_tokens=1000, cached_input_tokens=200), 200),
    ],
)
def test_turn_without_reads_assigns_extra_input_only_to_its_sole_possible_owner(
    first: TokenUsage, reads: int | None
) -> None:
    payload = _multi_model_payload(
        [("a", first), ("b", TokenUsage(uncached_input_tokens=500))],
        usage=TokenUsage(input_tokens=6000, uncached_input_tokens=1500 - (reads or 0)),
    )
    a, b = payload["traces"]
    assert (a["model"], a["input_tokens"], a["cache_read_input_tokens"]) == (
        "a",
        1000 - (reads or 0),
        reads,
    )
    assert (b["model"], b["input_tokens"], b["cache_read_input_tokens"]) == (
        "b",
        5000,
        None,
    )
    assert [a["cost"], b["cost"]] == [40_000, 0]


def test_turn_without_reads_keeps_a_complete_model_out_of_the_shared_balance() -> None:
    payload = _multi_model_payload(
        [
            ("a", TokenUsage(input_tokens=2000, cached_input_tokens=500)),
            ("b", TokenUsage(uncached_input_tokens=1000)),
            ("c", None),
        ],
        usage=TokenUsage(input_tokens=6000),
        model="b",
    )
    a, pooled = payload["traces"]
    assert (a["model"], a["input_tokens"], a["cache_read_input_tokens"]) == (
        "a",
        1500,
        500,
    )
    assert (
        pooled["model"],
        pooled["input_tokens"],
        pooled["cache_read_input_tokens"],
    ) == ("unknown", 4000, None)
    assert [a["cost"], pooled["cost"]] == [0, 40_000]


@pytest.mark.parametrize("total", [None, 900, 1500])
def test_no_extra_inclusive_input_keeps_ordinary_counts_separate(
    total: int | None,
) -> None:
    payload = _multi_model_payload(
        [("a", TokenUsage(uncached_input_tokens=1000)), ("b", None)],
        usage=TokenUsage(input_tokens=total, uncached_input_tokens=1500),
    )
    assert [
        (t["model"], t["input_tokens"], t["cache_read_input_tokens"])
        for t in payload["traces"]
    ] == [("a", 1000, None), ("b", 500, None)]


def test_zero_balance_keeps_individually_resolved_models() -> None:
    payload = _multi_model_payload(
        [
            ("a", TokenUsage(input_tokens=6, output_tokens=4)),
            ("b", TokenUsage(input_tokens=4, output_tokens=1)),
        ],
        usage=TokenUsage(input_tokens=10, cached_input_tokens=0, output_tokens=5),
    )
    assert [
        (t["model"], t["input_tokens"], t["cache_read_input_tokens"])
        for t in payload["traces"]
    ] == [("a", 6, 0), ("b", 4, 0)]


def test_no_turn_counters_leaves_unmeasured_responses_separate() -> None:
    payload = _multi_model_payload(
        [("a", None), ("b", None)],
        usage=TokenUsage(),
        cost=None,
    )
    assert [t["model"] for t in payload["traces"]] == ["a", "b"]
    assert all(t["input_tokens"] is None and "cost" not in t for t in payload["traces"])
    assert "models" not in payload["interaction"]["tags"]


def test_pooled_balance_keeps_an_existing_unnamed_response() -> None:
    payload = _multi_model_payload(
        [
            ("a", TokenUsage(input_tokens=6000, output_tokens=60)),
            ("b", TokenUsage(input_tokens=4000, output_tokens=40)),
            (
                "unknown",
                TokenUsage(input_tokens=100, cached_input_tokens=20, output_tokens=10),
            ),
        ],
        usage=TokenUsage(
            input_tokens=10100, cached_input_tokens=3020, output_tokens=110
        ),
    )
    [trace] = payload["traces"]
    assert (
        trace["input_tokens"],
        trace["cache_read_input_tokens"],
        trace["output_tokens"],
    ) == (7080, 3020, 110)


def test_codex_snapshot_without_counters_does_not_open_a_second_gap() -> None:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            _response("r", "same", 4, model="a"),
            _log(
                "snap",
                "PROMPT_RESPONSE_RECEIVED",
                response_text="first",
                call_id="same",
                model="a",
            ),
            _log(
                "other",
                "PROMPT_RESPONSE_RECEIVED",
                response_text="second",
                call_id="other",
                model="b",
            ),
        ]
    )
    record = CodexTurnRecord(
        event_id="record",
        payload=CodexTurnPayload(
            turn_id="turn-1",
            token_usage=TokenUsage(input_tokens=50, cached_input_tokens=9),
        ),
    )
    payload = codex_turn_to_payload(turn, record, anonymize=False)
    assert payload is not None
    assert [
        (t["model"], t["input_tokens"], t["cache_read_input_tokens"])
        for t in payload["traces"]
    ] == [("a", 16, 4), ("b", 25, 5)]


def test_codex_conflicting_snapshots_preserve_only_reliable_counts() -> None:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            _log(
                "r1",
                "PROMPT_RESPONSE_RECEIVED",
                response_text="answer",
                call_id="a",
                token_usage={
                    "input_tokens": 10,
                    "cached_input_tokens": 4,
                    "output_tokens": 2,
                },
            ),
            _log(
                "r2",
                "PROMPT_RESPONSE_RECEIVED",
                response_text="answer",
                call_id="a",
                token_usage={
                    "input_tokens": 11,
                    "cached_input_tokens": 4,
                    "output_tokens": 2,
                },
            ),
        ]
    )
    payload = codex_turn_to_payload(turn, None, anonymize=False)
    assert payload is not None
    [trace] = payload["traces"]
    assert trace["input_tokens"] is None
    assert "total_input_tokens" not in trace
    assert trace["cache_read_input_tokens"] == 4
    assert trace["output_tokens"] == 2


@pytest.mark.parametrize(
    ("usage", "reads", "ordinary"),
    [
        ({"input_tokens": 20, "cached_input_tokens": 3}, 4, 16),
        (
            {"input_tokens": 20, "cached_input_tokens": 3, "uncached_input_tokens": 0},
            4,
            0,
        ),
        ({"input_tokens": 20, "cached_input_tokens": 3}, 0, 20),
    ],
)
def test_reads_only_turn_preserves_explicit_response_input(
    usage: dict[str, int], reads: int, ordinary: int
) -> None:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            _log(
                "r",
                "PROMPT_RESPONSE_RECEIVED",
                response_text="answer",
                token_usage=usage,
            ),
        ]
    )
    record = CodexTurnRecord(
        event_id="turn",
        payload=CodexTurnPayload(
            turn_id="turn-1", token_usage=TokenUsage(cached_input_tokens=reads)
        ),
    )
    payload = codex_turn_to_payload(turn, record, anonymize=False)
    assert payload is not None
    [trace] = payload["traces"]
    assert trace["input_tokens"] == ordinary
    assert trace["cache_read_input_tokens"] == reads


@pytest.mark.parametrize(
    ("turn_id", "session_id"),
    [
        ("turn-2", None),
        ("turn-1", "other-session"),
    ],
)
def test_unmatched_turn_usage_is_never_assigned_to_a_response_model(
    turn_id: str, session_id: str | None
) -> None:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            _response("r1", "a", 4, model="a"),
            _response("r2", "b", 5, model="b"),
        ]
    )
    record = CodexTurnRecord(
        event_id="turn",
        payload=CodexTurnPayload(
            turn_id=turn_id,
            session_id=session_id,
            model="a",
            token_usage=TokenUsage(input_tokens=999, cached_input_tokens=0),
            cost_usd=1,
        ),
    )
    payload = codex_turn_to_payload(turn, record, anonymize=False)
    assert payload is not None
    assert [
        (trace["input_tokens"], trace["cache_read_input_tokens"])
        for trace in payload["traces"]
    ] == [(16, 4), (15, 5)]
    assert all("cost" not in trace for trace in payload["traces"])


def test_codex_normalizes_each_partial_response_before_summing() -> None:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            _response("r1", "a", 4),
            _log(
                "r2",
                "PROMPT_RESPONSE_RECEIVED",
                response_text="answer",
                token_usage={"input_tokens": 10, "uncached_input_tokens": 2},
            ),
        ]
    )
    payload = codex_turn_to_payload(turn, None, anonymize=False)
    assert payload is not None
    [trace] = payload["traces"]
    assert (trace["input_tokens"], trace["cache_read_input_tokens"]) == (26, 4)
    assert "total_input_tokens" not in trace


def test_codex_unnamed_call_does_not_inherit_an_unrelated_response_model() -> None:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            _response("r1", "one", 4, model="a"),
            _response("r2", "two", 5),
            _response("r3", "three", 6, model="b"),
        ]
    )
    payload = codex_turn_to_payload(turn, None, anonymize=False)
    assert payload is not None
    assert {
        trace["model"]: trace["cache_read_input_tokens"] for trace in payload["traces"]
    } == {"a": 4, "unknown": 5, "b": 6}


def test_codex_matching_turn_preserves_input_when_reads_are_unknown() -> None:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            _log(
                "r",
                "PROMPT_RESPONSE_RECEIVED",
                response_text="answer",
                token_usage={"uncached_input_tokens": 0},
            ),
        ]
    )
    record = CodexTurnRecord(
        event_id="turn",
        payload=CodexTurnPayload(
            turn_id="turn-1", token_usage=TokenUsage(input_tokens=12)
        ),
    )
    payload = codex_turn_to_payload(turn, record, anonymize=False)
    assert payload is not None
    [trace] = payload["traces"]
    assert trace["input_tokens"] == 12
    assert "total_input_tokens" not in trace
    assert trace["cache_read_input_tokens"] is None


@pytest.mark.parametrize(
    ("prompt", "expected_input"),
    [(None, 1000), (9000, 1000), (10000, 1500)],
)
def test_partial_codex_turn_retains_known_input_without_a_usable_prompt(
    prompt: int | None, expected_input: int
) -> None:
    turn = _closed_turn(
        [
            _log("p", "PROMPT_SENT", prompt_text="q"),
            _log(
                "r1",
                "PROMPT_RESPONSE_RECEIVED",
                call_id="a",
                response_text="first",
                token_usage={"uncached_input_tokens": 1000},
            ),
            _log(
                "r2",
                "PROMPT_RESPONSE_RECEIVED",
                call_id="b",
                response_text="second",
                token_usage={"output_tokens": 100},
            ),
        ]
    )
    record = CodexTurnRecord(
        event_id="turn",
        payload=CodexTurnPayload(
            turn_id="turn-1",
            token_usage=TokenUsage(input_tokens=prompt, cached_input_tokens=8500),
        ),
    )

    payload = codex_turn_to_payload(turn, record, anonymize=False)

    assert payload is not None
    [trace] = payload["traces"]
    assert trace["input_tokens"] == expected_input
    assert trace["cache_read_input_tokens"] == 8500
    assert trace["cache_write_input_tokens"] is None
    assert trace["output_tokens"] == 100
    assert "total_input_tokens" not in trace
