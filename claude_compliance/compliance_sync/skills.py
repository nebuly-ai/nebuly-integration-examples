from __future__ import annotations

import json
import os
from typing import Any

MAX_SKILL_NAME_LEN = 255


def send_skill_traces_enabled() -> bool:
    raw = os.environ.get("SEND_SKILL_TRACES", "false")
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def normalize_skill_name(name: str) -> str | None:
    stripped = name.strip()
    if not stripped or len(stripped) > MAX_SKILL_NAME_LEN:
        return None
    return stripped


def skill_trace(name: str) -> dict[str, str] | None:
    normalized = normalize_skill_name(name)
    if normalized is None:
        return None
    return {"name": normalized}


def skill_name_from_skill_tool_input(raw_input: str, *, truncated: bool) -> str | None:
    if truncated:
        return None
    try:
        parsed: Any = json.loads(raw_input)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    for key in ("skill", "name"):
        value = parsed.get(key)
        if isinstance(value, str) and value.strip():
            return normalize_skill_name(value)
    return None
