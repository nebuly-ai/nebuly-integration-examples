from __future__ import annotations

import json
import os
from typing import Any

MAX_SKILL_NAME_LEN = 255


def send_skill_traces_enabled() -> bool:
    raw = os.environ.get("SEND_SKILL_TRACES", "false")
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _strip_plugin_prefix_only(stripped: str) -> str:
    if ":" not in stripped:
        return stripped
    before, after = stripped.split(":", 1)
    if " " in before or (after and after[0].isspace()):
        return stripped
    return after.strip()


def normalize_skill_name(name: str, *, strip_plugin_prefix: bool = True) -> str | None:
    stripped = name.strip()
    if strip_plugin_prefix:
        stripped = _strip_plugin_prefix_only(stripped)
    if not stripped or len(stripped) > MAX_SKILL_NAME_LEN:
        return None
    return stripped


def skill_trace_dict(name: str) -> dict[str, str] | None:
    normalized = normalize_skill_name(name)
    if normalized is None:
        return None
    return {"name": normalized}


def skill_name_from_tool_input(tool_input: Any) -> str | None:
    if tool_input is None:
        return None
    if isinstance(tool_input, str):
        try:
            parsed: Any = json.loads(tool_input)
        except json.JSONDecodeError:
            return None
    elif isinstance(tool_input, dict):
        parsed = tool_input
    else:
        return None
    if not isinstance(parsed, dict):
        return None
    for key in ("skill", "name"):
        value = parsed.get(key)
        if isinstance(value, str) and value.strip():
            return normalize_skill_name(value)
    return None