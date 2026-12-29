from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING

import pytest
from github_copilot_sync import converter
from github_copilot_sync.conversations import ConversationBuilder
from github_copilot_sync.converter import SkipReason, turn_to_payload
from github_copilot_sync.models import Call, ClosedTurn
from github_copilot_sync.openai_body import parse_call_bodies
from github_copilot_sync.store import Store

if TYPE_CHECKING:
    from pathlib import Path

    from github_copilot_sync.openai_body import ParsedBody


def _wrap(payload: object) -> str:
    return json.dumps(json.dumps(payload))


def _call(
    *,
    user_text: str = "hello",
    assistant_text: str = "world",
    request_ms: int = 1_000,
    response_ms: int = 2_000,
) -> Call:
    request_body = _wrap(
        {
            "model": "gpt-4o",
            "messages": [{"role": "user", "content": user_text}],
        }
    )
    response_body = _wrap(
        {
            "object": "chat.completion",
            "model": "gpt-4o",
            "choices": [
                {
                    "message": {"role": "assistant", "content": assistant_text},
                    "finish_reason": "stop",
                }
            ],
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 5,
            },
        }
    )
    return Call(
        github_request_id="req-1",
        user_id=42,
        endpoint="/enterprises/e/copilot/chat/completions",
        request_body=request_body,
        response_body=response_body,
        request_timestamp_ms=request_ms,
        response_timestamp_ms=response_ms,
        request_event_id="e-req",
        response_event_id="e-resp",
    )


def test_turn_to_payload_builds_llm_trace(tmp_path: Path) -> None:
    store = Store(tmp_path / "db.sqlite")
    builder = ConversationBuilder(
        store, conversation_gap_hours=8, interaction_idle_minutes=30
    )
    closed = builder.add_call(_call())
    closed.extend(builder.close_all_open())
    assert len(closed) == 1
    payload = turn_to_payload(
        closed[0],
        end_user="dev@example.com",
        email="dev@example.com",
        anonymize=False,
        directory=None,
    )
    assert not isinstance(payload, SkipReason)
    assert payload["interaction"]["input"] == "hello"
    assert payload["interaction"]["output"] == "world"
    assert payload["traces"][0]["model"] == "gpt-4o"
    assert payload["traces"][0]["input_tokens"] == 10


def _tool_call_message(tool_id: str, name: str) -> dict[str, object]:
    return {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": tool_id,
                "type": "function",
                "function": {"name": name, "arguments": "{}"},
            }
        ],
    }


def test_tools_from_prior_turn_are_not_reported(tmp_path: Path) -> None:
    messages = [
        {"role": "user", "content": "first question"},
        _tool_call_message("t-old", "old_tool"),
        {"role": "tool", "tool_call_id": "t-old", "content": "old result"},
        {"role": "assistant", "content": "first answer"},
        {"role": "user", "content": "second question"},
        _tool_call_message("t-new", "new_tool"),
        {"role": "tool", "tool_call_id": "t-new", "content": "new result"},
    ]
    call = replace(
        _call(user_text="second question", assistant_text="second answer"),
        request_body=_wrap({"model": "gpt-4o", "messages": messages}),
    )
    store = Store(tmp_path / "db.sqlite")
    builder = ConversationBuilder(
        store, conversation_gap_hours=8, interaction_idle_minutes=30
    )
    builder.add_call(call)
    turn = builder.close_all_open()[0]
    payload = turn_to_payload(
        turn, end_user="u", email=None, anonymize=False, directory=None
    )

    assert not isinstance(payload, SkipReason)
    retrieval = [t["source"] for t in payload["traces"] if "source" in t]
    assert retrieval == ["new_tool"]
    assert payload["interaction"]["tags"]["tools used"] == "new_tool"
    store.close()


def test_turn_without_tools_has_no_tool_tag_despite_history(tmp_path: Path) -> None:
    messages = [
        {"role": "user", "content": "first question"},
        _tool_call_message("t-old", "old_tool"),
        {"role": "tool", "tool_call_id": "t-old", "content": "old result"},
        {"role": "assistant", "content": "first answer"},
        {"role": "user", "content": "second question"},
    ]
    call = replace(
        _call(user_text="second question", assistant_text="second answer"),
        request_body=_wrap({"model": "gpt-4o", "messages": messages}),
    )
    store = Store(tmp_path / "db.sqlite")
    builder = ConversationBuilder(
        store, conversation_gap_hours=8, interaction_idle_minutes=30
    )
    builder.add_call(call)
    turn = builder.close_all_open()[0]
    payload = turn_to_payload(
        turn, end_user="u", email=None, anonymize=False, directory=None
    )

    assert not isinstance(payload, SkipReason)
    assert [t for t in payload["traces"] if "source" in t] == []
    assert "tools used" not in payload["interaction"]["tags"]
    store.close()


def _closed_turn(tmp_path: Path, *calls: Call) -> ClosedTurn:
    store = Store(tmp_path / "db.sqlite")
    builder = ConversationBuilder(
        store, conversation_gap_hours=8, interaction_idle_minutes=30
    )
    for call in calls:
        builder.add_call(call)
    return builder.close_all_open()[0]


def test_each_call_is_parsed_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    turn = _closed_turn(
        tmp_path,
        _call(request_ms=1_000, response_ms=2_000),
        replace(_call(request_ms=3_000, response_ms=4_000), github_request_id="req-2"),
    )
    parse_count = {"n": 0}
    real_parse = parse_call_bodies

    def counting_parse(request_body: str, response_body: str) -> ParsedBody:
        parse_count["n"] += 1
        return real_parse(request_body, response_body)

    monkeypatch.setattr(converter, "parse_call_bodies", counting_parse)

    payload = turn_to_payload(
        turn, end_user="u", email=None, anonymize=False, directory=None
    )

    assert not isinstance(payload, SkipReason)
    assert parse_count["n"] == len(turn.calls)


def test_unparseable_call_is_skipped_in_later_calls(tmp_path: Path) -> None:
    good = _call(request_ms=1_000, response_ms=2_000)
    bad = replace(
        _call(request_ms=3_000, response_ms=4_000),
        github_request_id="req-2",
        request_body="not json",
        response_body="not json",
    )
    turn = replace(_closed_turn(tmp_path, good), calls=(good, bad))

    payload = turn_to_payload(
        turn, end_user="u", email=None, anonymize=False, directory=None
    )

    assert not isinstance(payload, SkipReason)
    assert payload["interaction"]["output"] == "world"
    assert len(payload["traces"]) == 1


def _tool_turn_calls() -> tuple[Call, Call]:
    first_messages = [{"role": "user", "content": "question"}]
    last_messages = [
        {"role": "user", "content": "question"},
        _tool_call_message("t-1", "lookup"),
        {"role": "tool", "tool_call_id": "t-1", "content": "lookup result"},
    ]
    first = replace(
        _call(
            user_text="question",
            assistant_text="intermediate",
            request_ms=1_000,
            response_ms=2_000,
        ),
        request_body=_wrap({"model": "model-a", "messages": first_messages}),
        response_body=_wrap(
            {
                "object": "chat.completion",
                "model": "model-a",
                "choices": [
                    {
                        "message": {"role": "assistant", "content": "intermediate"},
                        "finish_reason": "stop",
                    }
                ],
            }
        ),
    )
    last = replace(
        _call(
            user_text="question",
            assistant_text="final answer",
            request_ms=3_000,
            response_ms=4_000,
        ),
        github_request_id="req-2",
        request_body=_wrap({"model": "model-b", "messages": last_messages}),
        response_body=_wrap(
            {
                "object": "chat.completion",
                "model": "model-b",
                "choices": [
                    {
                        "message": {"role": "assistant", "content": "final answer"},
                        "finish_reason": "stop",
                    }
                ],
            }
        ),
    )
    return first, last


def test_reported_cache_counts_are_grouped_once_per_model(tmp_path: Path) -> None:
    first, last = _tool_turn_calls()

    def with_usage(call: Call, read: int, write: int) -> Call:
        body = json.loads(json.loads(call.response_body))
        body["usage"] = {
            "prompt_tokens": 10,
            "completion_tokens": 3,
            "prompt_tokens_details": {
                "cached_tokens": read,
                "cache_write_tokens": write,
            },
        }
        return replace(call, response_body=_wrap(body))

    middle = replace(
        first,
        github_request_id="req-mid",
        request_timestamp_ms=2100,
        response_timestamp_ms=2900,
    )
    calls = (with_usage(first, 3, 1), with_usage(middle, 5, 2), with_usage(last, 0, 7))
    turn = replace(_closed_turn(tmp_path, first, last), calls=calls)

    payload = turn_to_payload(
        turn, end_user="u", email=None, anonymize=False, directory=None
    )

    assert not isinstance(payload, SkipReason)
    traces = payload["traces"]
    assert {
        trace["model"]: (
            trace["cache_read_input_tokens"],
            trace["cache_write_input_tokens"],
            trace["input_tokens"],
            trace["output_tokens"],
        )
        for trace in traces
        if "model" in trace
    } == {"model-a": (8, 3, 9, 6), "model-b": (0, 7, 3, 3)}
    [tool] = [trace for trace in traces if "source" in trace]
    assert "cache_read_input_tokens" not in tool
    assert "cache_write_input_tokens" not in tool
    assert "total_input_tokens" not in tool


def _usage(**details: int) -> dict[str, object]:
    return {"prompt_tokens": 10, "prompt_tokens_details": details}


@pytest.mark.parametrize(
    ("usages", "expected"),
    [
        ([None, None], (None, None, 0)),
        ([{"prompt_tokens": 10}, None], (None, None, 10)),
        ([_usage(cached_tokens=0), _usage()], (0, None, 20)),
        ([_usage(cached_tokens=4), _usage(cache_write_tokens=1)], (4, 1, 15)),
    ],
)
def test_unreported_cache_counts_are_null(
    tmp_path: Path,
    usages: list[dict[str, object] | None],
    expected: tuple[int | None, int | None, int],
) -> None:
    calls = []
    for index, usage in enumerate(usages):
        call = _call(
            request_ms=1_000 + index * 2_000, response_ms=2_000 + index * 2_000
        )
        body = json.loads(json.loads(call.response_body))
        del body["usage"]
        if usage is not None:
            body["usage"] = usage
        calls.append(
            replace(call, github_request_id=f"req-{index}", response_body=_wrap(body))
        )
    turn = replace(_closed_turn(tmp_path, *calls), calls=tuple(calls))

    payload = turn_to_payload(
        turn, end_user="u", email=None, anonymize=False, directory=None
    )

    assert not isinstance(payload, SkipReason)
    [trace] = payload["traces"]
    assert (
        trace["cache_read_input_tokens"],
        trace["cache_write_input_tokens"],
        trace["input_tokens"],
    ) == expected


def test_out_of_order_calls_match_chronological_result(tmp_path: Path) -> None:
    first, last = _tool_turn_calls()
    turn = _closed_turn(tmp_path, first, last)
    chronological = replace(turn, calls=(first, last))
    reversed_turn = replace(turn, calls=(last, first))

    expected = turn_to_payload(
        chronological, end_user="u", email=None, anonymize=False, directory=None
    )
    payload = turn_to_payload(
        reversed_turn, end_user="u", email=None, anonymize=False, directory=None
    )

    assert not isinstance(expected, SkipReason)
    assert not isinstance(payload, SkipReason)
    assert payload["interaction"]["output"] == "final answer"
    assert payload["interaction"]["tags"]["model"] == "model-b"
    assert [t["source"] for t in payload["traces"] if "source" in t] == ["lookup"]
    assert payload == expected
