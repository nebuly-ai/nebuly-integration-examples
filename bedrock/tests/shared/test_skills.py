from bedrock_sync.shared.skills import (
    normalize_skill_name,
    skill_name_from_tool_input,
    skill_trace_dict,
)


def test_normalize_strips_plugin_prefix() -> None:
    assert normalize_skill_name("pkg:weekly") == "weekly"


def test_normalize_keeps_colon_when_name_has_spaces() -> None:
    assert normalize_skill_name("Research: weekly") == "Research: weekly"


def test_skill_trace_dict() -> None:
    assert skill_trace_dict("alpha") == {"name": "alpha"}


def test_skill_name_from_tool_input_dict() -> None:
    assert skill_name_from_tool_input({"skill": "x:y"}) == "y"