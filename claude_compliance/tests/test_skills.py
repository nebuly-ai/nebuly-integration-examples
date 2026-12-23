import os

from compliance_sync.skills import (
    normalize_skill_name,
    send_skill_traces_enabled,
    skill_names_from_tool_io,
)


def test_send_skill_traces_disabled_by_default(monkeypatch) -> None:
    monkeypatch.delenv("SEND_SKILL_TRACES", raising=False)
    assert send_skill_traces_enabled() is False


def test_skill_name_from_skill_md_path(monkeypatch) -> None:
    monkeypatch.setenv("SEND_SKILL_TRACES", "true")
    names = skill_names_from_tool_io(
        "read_file",
        '{"path": "/home/user/.claude/skills/weekly-report/SKILL.md"}',
        truncated=False,
    )
    assert names == ["weekly-report"]


def test_normalize_strips_plugin_prefix() -> None:
    assert normalize_skill_name("marketing:brand-voice") == "brand-voice"