from __future__ import annotations

import os

MAX_SKILL_NAME_LEN = 255


def send_skill_traces_enabled() -> bool:
    raw = os.environ.get("SEND_SKILL_TRACES", "false")
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def normalize_skill_name(name: str) -> str | None:
    stripped = name.strip()
    if not stripped or len(stripped) > MAX_SKILL_NAME_LEN:
        return None
    return stripped


def skill_trace_dict(name: str) -> dict[str, str] | None:
    normalized = normalize_skill_name(name)
    if normalized is None:
        return None
    return {"name": normalized}


def skill_name_from_tool_source(source: str) -> str | None:
    if not source.startswith("skill/"):
        return None
    return normalize_skill_name(source.removeprefix("skill/"))
