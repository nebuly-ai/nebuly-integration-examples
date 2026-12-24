from bedrock_sync.shared.skills import (
    normalize_skill_name,
    send_skill_traces_enabled,
    skill_name_from_tool_input,
    skill_trace_dict,
)


def test_send_skill_traces_disabled_by_default(monkeypatch) -> None:
    monkeypatch.delenv("SEND_SKILL_TRACES", raising=False)
    assert send_skill_traces_enabled() is False


def test_normalize_keeps_colon_in_the_skill_name() -> None:
    assert normalize_skill_name("pkg:weekly") == "pkg:weekly"


def test_normalize_keeps_colon_when_name_has_spaces() -> None:
    assert normalize_skill_name("Research: weekly") == "Research: weekly"


def test_skill_trace_dict() -> None:
    assert skill_trace_dict("alpha") == {"name": "alpha"}


def test_skill_name_from_tool_input_dict() -> None:
    assert skill_name_from_tool_input({"skill": "x:y"}) == "x:y"
