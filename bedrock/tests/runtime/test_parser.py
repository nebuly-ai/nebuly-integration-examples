from __future__ import annotations

import json
import logging
from typing import Any

import pytest
from bedrock_sync.runtime.formats import converse
from bedrock_sync.runtime.models import (
    BlockKind,
    Invocation,
    RecordSkip,
    Skipped,
    StopReason,
    join_text,
)
from bedrock_sync.runtime.parser import normalize_model_id, parse_record

from tests.runtime.records import (
    PROFILE_ARN,
    assistant,
    converse_record,
    envelope,
    user,
    with_bodies,
)


def _parse(record: dict[str, Any]) -> Invocation:
    result = parse_record(record, source_key="key")
    assert isinstance(result, Invocation), result
    return result


# --- envelope ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("model_id", "expected"),
    [
        ("global.openai.gpt-6.1-sol", "openai.gpt-6.1-sol"),
        ("eu.anthropic.claude-haiku-5-5", "anthropic.claude-haiku-5-5"),
        (f"{PROFILE_ARN}global.openai.gpt-6.1-sol", "openai.gpt-6.1-sol"),
        ("anthropic.claude-haiku-5-5", "anthropic.claude-haiku-5-5"),
    ],
)
def test_normalize_model_id(model_id: str, expected: str) -> None:
    assert normalize_model_id(model_id) == expected


def test_error_record_is_skipped() -> None:
    record = {**envelope(), "errorCode": "ThrottlingException"}

    result = parse_record(record)

    assert result == Skipped("req-1", RecordSkip.ERROR_RECORD, "ThrottlingException")


@pytest.mark.parametrize(
    "text", [json.loads('"x\\ud800y"'), float("nan")], ids=["surrogate", "nan"]
)
def test_text_that_cannot_be_stored_is_skipped(text: object) -> None:
    # Parsed from valid JSON, yet SQLite and UTF-8 delivery would fail on it.
    record = converse_record([user("hi")], "ok")
    record["input"]["inputBodyJson"]["messages"][0]["content"][0]["text"] = text

    result = parse_record(record)

    assert result == Skipped("req-1", RecordSkip.INVALID_BODY, "invalid JSON text")


def test_body_left_in_s3_is_missing() -> None:
    record = {
        **envelope(),
        "input": {"inputBodyS3Path": "s3://bucket/key", "inputTokenCount": 2},
        "output": {"outputBodyJson": {}, "outputTokenCount": 1},
    }

    result = parse_record(record)

    assert isinstance(result, Skipped)
    assert result.reason is RecordSkip.MISSING_BODY


def test_unknown_native_format_is_unsupported() -> None:
    record = with_bodies(
        envelope(operation="InvokeModel", model_id="meta.llama4"),
        {"prompt": "hi"},
        {"generation": "hello"},
    )

    result = parse_record(record)

    assert isinstance(result, Skipped)
    assert result.reason is RecordSkip.UNSUPPORTED_FORMAT


def test_malformed_converse_body_is_invalid() -> None:
    record = with_bodies(envelope(), {"messages": "oops"}, {"output": {}})

    result = parse_record(record)

    assert isinstance(result, Skipped)
    assert result.reason is RecordSkip.INVALID_BODY


def test_unreadable_record_logs_a_warning_with_its_key(
    caplog: pytest.LogCaptureFixture,
) -> None:
    record = {**envelope(), "input": {"inputBodyS3Path": "s3://bucket/key"}}

    with caplog.at_level(logging.DEBUG, logger="bedrock_sync.runtime.parser"):
        result = parse_record(record, source_key="2026/11/11/10/file.json.gz")

    assert result == Skipped("req-1", RecordSkip.MISSING_BODY, "input, output")
    (log,) = caplog.records
    assert log.levelno == logging.WARNING
    assert "req-1" in log.getMessage()
    assert "2026/11/11/10/file.json.gz" in log.getMessage()


def test_failed_call_is_logged_at_debug_only(caplog: pytest.LogCaptureFixture) -> None:
    record = {**envelope(), "errorCode": "ThrottlingException"}

    with caplog.at_level(logging.DEBUG, logger="bedrock_sync.runtime.parser"):
        parse_record(record, source_key="key")

    assert [r.levelno for r in caplog.records] == [logging.DEBUG]


def test_adapter_bug_skips_the_record_instead_of_crashing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def broken(*_: object) -> None:
        raise RuntimeError("private adapter body")

    monkeypatch.setattr(converse, "parse", broken)

    with caplog.at_level(logging.DEBUG, logger="bedrock_sync.runtime.parser"):
        result = parse_record(converse_record([user("Q")], "A"), source_key="key")

    assert result == Skipped("req-1", RecordSkip.INVALID_BODY, "RuntimeError")
    assert caplog.records[0].levelno == logging.ERROR
    assert "private adapter body" not in caplog.text
    assert "in broken" in caplog.text


def test_malformed_timestamp_is_not_logged(caplog: pytest.LogCaptureFixture) -> None:
    record = converse_record([user("Q")], "A", timestamp="private timestamp")
    assert parse_record(record) == Skipped(
        "req-1", RecordSkip.INVALID_BODY, "invalid timestamp"
    )
    assert "invalid timestamp" in caplog.text
    assert "private timestamp" not in caplog.text


def test_envelope_token_counts_win_and_keep_cache_apart() -> None:
    record = converse_record([user("hi")], "hello")
    record["input"].update(
        inputTokenCount=2, cacheReadInputTokenCount=0, cacheWriteInputTokenCount=27909
    )

    invocation = _parse(record)

    assert invocation.usage.input_tokens == 2
    assert invocation.usage.cache_write_tokens == 27909


def test_request_metadata_as_a_header_json_string() -> None:
    record = converse_record([user("hi")], "hello")
    record["requestMetadata"] = json.dumps({"interaction_id": "i-1", "user_id": "u"})

    assert _parse(record).request_metadata == {"interaction_id": "i-1", "user_id": "u"}


def test_request_metadata_that_is_not_json_is_ignored() -> None:
    record = converse_record([user("hi")], "hello")
    record["requestMetadata"] = "not json"

    assert _parse(record).request_metadata == {}


# --- Converse ---------------------------------------------------------------


def test_converse_text_turn() -> None:
    record = converse_record(
        [user("Q1"), assistant("A1"), user("Q2")],
        "A2",
        system="Be brief.",
        metadata={"session_id": "s-1", "user_id": "u-1"},
    )

    invocation = _parse(record)

    assert invocation.model == "anthropic.claude-haiku-5-5"
    assert invocation.system == "Be brief."
    assert [m.role for m in invocation.messages] == ["user", "assistant", "user"]
    assert join_text(invocation.messages[-1].blocks) == "Q2"
    assert invocation.output_text == "A2"
    assert invocation.stop_reason is StopReason.END_TURN
    assert invocation.latency_ms == 1000
    assert invocation.request_metadata == {"session_id": "s-1", "user_id": "u-1"}
    assert invocation.time_end.isoformat() == "2026-11-11T10:00:01+00:00"


def test_converse_stream_is_logged_already_assembled() -> None:
    record = converse_record([user("Q1")], "A1", operation="ConverseStream")

    invocation = _parse(record)

    assert invocation.output_text == "A1"
    assert invocation.latency_ms == 1000


def test_nova_on_invoke_model_uses_the_converse_adapter() -> None:
    record = with_bodies(
        envelope(operation="InvokeModel", model_id="eu.amazon.nova-lite-v1:0"),
        {
            "schemaVersion": "messages-v1",
            "system": [{"text": "Be brief."}],
            "messages": [user("Q1")],
            "inferenceConfig": {"max_new_tokens": 300},
        },
        {
            "output": {"message": {"role": "assistant", "content": [{"text": "A1"}]}},
            "stopReason": "end_turn",
            "usage": {"inputTokens": 10, "outputTokens": 5},
        },
    )

    invocation = _parse(record)

    assert invocation.model == "amazon.nova-lite-v1:0"
    assert invocation.system == "Be brief."
    assert invocation.output_text == "A1"


def test_converse_tool_round_trip() -> None:
    tool_use = {
        "toolUse": {"toolUseId": "t1", "name": "get_weather", "input": {"city": "Oslo"}}
    }
    first = _parse(converse_record([user("Weather?")], [tool_use], stop="tool_use"))
    second = _parse(
        converse_record(
            [
                user("Weather?"),
                {"role": "assistant", "content": [tool_use]},
                {
                    "role": "user",
                    "content": [
                        {
                            "toolResult": {
                                "toolUseId": "t1",
                                "content": [{"json": {"temp_c": 4}}],
                            }
                        }
                    ],
                },
            ],
            "It is 4 C.",
        )
    )

    assert first.stop_reason is StopReason.TOOL_USE
    (block,) = first.tool_uses
    assert (block.tool_use_id, block.tool_name, block.tool_input) == (
        "t1",
        "get_weather",
        {"city": "Oslo"},
    )
    assert second.messages[-1].tool_result_ids == {"t1"}
    assert second.messages[-1].blocks[0].text == '{"temp_c":4}'


def test_converse_reasoning_is_not_answer_text() -> None:
    answer: list[dict[str, Any]] = [
        {"reasoningContent": {"redactedContent": "xyz"}},
        {"text": "Paris."},
    ]

    invocation = _parse(converse_record([user("Capital of France?")], answer))

    assert invocation.output[0].kind is BlockKind.REASONING
    assert invocation.output_text == "Paris."


# --- Anthropic native -------------------------------------------------------


def _anthropic_record(output_body: object, **body_extra: object) -> dict[str, Any]:
    body = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 512,
        "system": [{"type": "text", "text": "You are terse.", "cache_control": {}}],
        "messages": [{"role": "user", "content": "List files"}],
        **body_extra,
    }
    return with_bodies(
        envelope(
            operation="InvokeModel",
            model_id=f"{PROFILE_ARN}global.anthropic.claude-haiku-5-5",
        ),
        body,
        output_body,
        cache_read=None,
        cache_write=None,
    )


def test_anthropic_message() -> None:
    output = {
        "type": "message",
        "role": "assistant",
        "content": [
            {"type": "thinking", "thinking": "hmm"},
            {"type": "text", "text": "Use ls."},
        ],
        "stop_reason": "end_turn",
        "usage": {
            "input_tokens": 3,
            "output_tokens": 4,
            "cache_read_input_tokens": 100,
            "cache_creation_input_tokens": 7,
        },
    }

    invocation = _parse(_anthropic_record(output))

    assert invocation.system == "You are terse."
    assert join_text(invocation.messages[0].blocks) == "List files"
    assert invocation.output_text == "Use ls."
    # inputTokenCount comes from the envelope, cache counters from the body
    usage = invocation.usage
    assert (usage.input_tokens, usage.cache_read_tokens, usage.cache_write_tokens) == (
        10,
        100,
        7,
    )
    # InvokeModel without streaming logs no latency: the call ends when it starts
    assert invocation.latency_ms is None
    assert invocation.time_end == invocation.timestamp


def test_anthropic_stream_with_tool_use() -> None:
    events = [
        {
            "type": "message_start",
            "message": {"usage": {"input_tokens": 9, "output_tokens": 1}},
        },
        {
            "type": "content_block_start",
            "index": 0,
            "content_block": {"type": "text", "text": ""},
        },
        {
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "Let me "},
        },
        {
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "check."},
        },
        {"type": "content_block_stop", "index": 0},
        {
            "type": "content_block_start",
            "index": 1,
            "content_block": {
                "type": "tool_use",
                "id": "tu1",
                "name": "bash",
                "input": {},
            },
        },
        {
            "type": "content_block_delta",
            "index": 1,
            "delta": {"type": "input_json_delta", "partial_json": '{"cmd": '},
        },
        {
            "type": "content_block_delta",
            "index": 1,
            "delta": {"type": "input_json_delta", "partial_json": '"ls"}'},
        },
        {"type": "content_block_stop", "index": 1},
        {
            "type": "message_delta",
            "delta": {"stop_reason": "tool_use"},
            "usage": {"output_tokens": 20},
        },
        {
            "type": "message_stop",
            "amazon-bedrock-invocationMetrics": {"invocationLatency": 917},
        },
    ]
    record = _anthropic_record(events)
    record["operation"] = "InvokeModelWithResponseStream"

    invocation = _parse(record)

    assert invocation.output_text == "Let me check."
    (tool,) = invocation.tool_uses
    assert (tool.tool_use_id, tool.tool_name, tool.tool_input) == (
        "tu1",
        "bash",
        {"cmd": "ls"},
    )
    assert invocation.stop_reason is StopReason.TOOL_USE
    assert invocation.latency_ms == 917
    assert invocation.usage.output_tokens == 5  # envelope wins over the stream


# --- OpenAI native ----------------------------------------------------------


def _openai_record(
    output_body: object, messages: list[dict[str, Any]]
) -> dict[str, Any]:
    return with_bodies(
        envelope(
            operation="InvokeModel",
            model_id=f"{PROFILE_ARN}global.openai.gpt-6.1-sol",
        ),
        {"messages": messages, "max_completion_tokens": 256},
        output_body,
        cache_read=None,
        cache_write=None,
    )


def test_openai_completion_with_tool_history() -> None:
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": "You are terse."},
        {"role": "user", "content": "Weather in Oslo and Rome?"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "c1",
                    "type": "function",
                    "function": {"name": "weather", "arguments": '{"city": "Oslo"}'},
                },
                {
                    "id": "c2",
                    "type": "function",
                    "function": {"name": "weather", "arguments": '{"city": "Rome"}'},
                },
            ],
        },
        {"role": "tool", "tool_call_id": "c1", "content": "4 C"},
        {"role": "tool", "tool_call_id": "c2", "content": "18 C"},
    ]
    output = {
        "object": "chat.completion",
        "choices": [
            {
                "finish_reason": "stop",
                "message": {"role": "assistant", "content": "Oslo 4 C, Rome 18 C."},
            }
        ],
        "usage": {
            "prompt_tokens": 50,
            "completion_tokens": 9,
            "prompt_tokens_details": {"cached_tokens": 40},
        },
    }

    invocation = _parse(_openai_record(output, messages))

    assert invocation.system == "You are terse."
    assert [m.role for m in invocation.messages] == ["user", "assistant", "user"]
    assert [b.tool_input for b in invocation.messages[1].blocks] == [
        {"city": "Oslo"},
        {"city": "Rome"},
    ]
    assert invocation.messages[2].tool_result_ids == {"c1", "c2"}
    assert invocation.output_text == "Oslo 4 C, Rome 18 C."
    assert invocation.stop_reason is StopReason.END_TURN
    assert invocation.usage.cache_read_tokens == 40  # from the body, split out

    # Without envelope counters the body is used: OpenAI's prompt_tokens
    # include the cached ones, Bedrock's inputTokenCount does not.
    record = _openai_record(output, messages)
    for section in ("input", "output"):
        record[section] = {
            k: v for k, v in record[section].items() if not k.endswith("TokenCount")
        }
    usage = _parse(record).usage
    assert (usage.input_tokens, usage.cache_read_tokens, usage.output_tokens) == (
        10,
        40,
        9,
    )


def test_openai_stream_with_tool_call() -> None:
    def chunk(delta: dict[str, Any], finish: str | None = None) -> dict[str, Any]:
        return {
            "object": "chat.completion.chunk",
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
        }

    chunks = [
        chunk({"role": "assistant", "content": ""}),
        chunk({"content": "Checking"}),
        chunk(
            {
                "tool_calls": [
                    {
                        "index": 0,
                        "id": "c1",
                        "function": {"name": "weather", "arguments": '{"ci'},
                    }
                ]
            }
        ),
        chunk(
            {"tool_calls": [{"index": 0, "function": {"arguments": 'ty": "Oslo"}'}}]}
        ),
        {
            **chunk({}, "tool_calls"),
            "amazon-bedrock-invocationMetrics": {"invocationLatency": 2612},
        },
    ]
    record = _openai_record(chunks, [{"role": "user", "content": "Weather?"}])
    record["operation"] = "InvokeModelWithResponseStream"

    invocation = _parse(record)

    assert invocation.output_text == "Checking"
    (tool,) = invocation.tool_uses
    assert (tool.tool_use_id, tool.tool_input) == ("c1", {"city": "Oslo"})
    assert invocation.stop_reason is StopReason.TOOL_USE
    assert invocation.latency_ms == 2612


def test_record_without_request_id_is_invalid() -> None:
    record = {**envelope(), "requestId": ""}

    result = parse_record(record)

    assert isinstance(result, Skipped)
    assert result.reason is RecordSkip.INVALID_BODY


@pytest.mark.parametrize(
    ("envelope", "ordinary", "reads", "writes"),
    [
        ({"cacheReadInputTokenCount": 0}, 95, 0, 5),
        ({"cacheReadInputTokenCount": 60}, 35, 60, 5),
        ({"cacheWriteInputTokenCount": 0}, 60, 40, 0),
        ({"cacheReadInputTokenCount": 95, "cacheWriteInputTokenCount": 5}, 0, 95, 5),
        ({"cacheReadInputTokenCount": 105}, None, 105, 5),
        ({"inputTokenCount": 0, "cacheReadInputTokenCount": 12}, 0, 12, 5),
        ({"inputTokenCount": 33}, 33, 40, 5),
    ],
)
def test_openai_prompt_uses_resolved_envelope_and_body_counts_once(
    envelope: dict[str, int], ordinary: int | None, reads: int, writes: int
) -> None:
    record = _openai_record(
        {
            "object": "chat.completion",
            "choices": [
                {
                    "finish_reason": "stop",
                    "message": {"role": "assistant", "content": "answer"},
                }
            ],
            "usage": {
                "prompt_tokens": 100,
                "completion_tokens": 11,
                "prompt_tokens_details": {"cached_tokens": 40, "cache_write_tokens": 5},
            },
        },
        [{"role": "user", "content": "question"}],
    )
    record["input"].pop("inputTokenCount", None)
    record["input"].update(envelope)
    record["output"].pop("outputTokenCount", None)
    usage = _parse(record).usage
    assert (
        usage.input_tokens,
        usage.cache_read_tokens,
        usage.cache_write_tokens,
        usage.output_tokens,
    ) == (ordinary, reads, writes, 11)


# --- Unreported cache counts ------------------------------------------------


@pytest.mark.parametrize(
    ("details", "expected", "ordinary"),
    [
        ({}, (None, None), 50),
        ({"cached_tokens": 0}, (0, None), 50),
        ({"cached_tokens": 40}, (40, None), 10),
        ({"cached_tokens": 0, "cache_write_tokens": 0}, (0, 0), 50),
    ],
)
def test_openai_keeps_unreported_cache_counts_apart_from_zero(
    details: dict[str, int], expected: tuple[int | None, int | None], ordinary: int
) -> None:
    output = {
        "object": "chat.completion",
        "choices": [{"message": {"role": "assistant", "content": "A"}}],
        "usage": {"prompt_tokens": 50, "prompt_tokens_details": details},
    }
    record = _openai_record(output, [{"role": "user", "content": "Q"}])
    del record["input"]["inputTokenCount"]

    usage = _parse(record).usage

    assert (usage.cache_read_tokens, usage.cache_write_tokens) == expected
    assert usage.input_tokens == ordinary


@pytest.mark.parametrize(
    ("start", "delta", "expected"),
    [
        ({}, {}, None),
        ({"cache_read_input_tokens": 0}, {}, 0),
        ({}, {"cache_read_input_tokens": 0}, 0),
        ({"cache_read_input_tokens": 100}, {}, 100),
        ({"cache_read_input_tokens": 100}, {"cache_read_input_tokens": 0}, 100),
        ({"cache_read_input_tokens": 0}, {"cache_read_input_tokens": 100}, 100),
    ],
)
def test_anthropic_stream_keeps_unreported_cache_counts_apart_from_zero(
    start: dict[str, int], delta: dict[str, int], expected: int | None
) -> None:
    events = [
        {"type": "message_start", "message": {"usage": {"input_tokens": 9, **start}}},
        {
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn"},
            "usage": {"output_tokens": 20, **delta},
        },
    ]

    usage = _parse(_anthropic_record(events)).usage

    assert usage.cache_read_tokens == expected
    assert usage.cache_write_tokens is None
