from __future__ import annotations

import json
import os
from typing import Any

MAX_SKILL_NAME_LEN = 255


def send_skill_traces_enabled() -> bool:
    raw = os.environ.get("SEND_SKILL_TRACES", "true")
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


def skill_trace(name: str) -> dict[str, str] | None:
    normalized = normalize_skill_name(name)
    if normalized is None:
        return None
    return {"name": normalized}


def skill_names_from_tags(tags: list[str] | dict[str, str] | None) -> list[str]:
    if not tags:
        return []
    names: list[str] = []
    if isinstance(tags, dict):
        for key, value in tags.items():
            if key == "skill" and value:
                payload = skill_trace(str(value))
                if payload:
                    names.append(payload["name"])
        return names
    for tag in tags:
        if not isinstance(tag, str):
            continue
        text = tag.strip()
        if text.lower().startswith("skill:"):
            payload = skill_trace(text.split(":", 1)[1])
            if payload:
                names.append(payload["name"])
    return names


def skill_name_from_observation_metadata(metadata: Any) -> str | None:
    if not isinstance(metadata, dict):
        return None
    skill = metadata.get("skill")
    if isinstance(skill, str) and skill.strip():
        payload = skill_trace(skill)
        return payload["name"] if payload else None
    return None


def skill_name_from_skill_tool_input(raw_input: Any) -> str | None:
    if raw_input is None:
        return None
    if isinstance(raw_input, str):
        try:
            parsed: Any = json.loads(raw_input)
        except json.JSONDecodeError:
            return None
    else:
        parsed = raw_input
    if not isinstance(parsed, dict):
        return None
    for key in ("skill", "name"):
        value = parsed.get(key)
        if isinstance(value, str) and value.strip():
            payload = skill_trace(value)
            if payload:
                return payload["name"]
    return None