from __future__ import annotations

import json
import os
import re
from typing import Any

_SKILL_MD_PATH = re.compile(r"/skills/([^/]+)/SKILL\.md", re.IGNORECASE)
_WRITE_TOOL_NAMES = frozenset({"write_file", "edit_file", "str_replace_editor"})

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


def skill_trace(name: str) -> dict[str, str] | None:
    normalized = normalize_skill_name(name)
    if normalized is None:
        return None
    return {"name": normalized}


def skill_tool_names() -> frozenset[str]:
    raw = os.environ.get("SKILL_TOOL_NAMES", "")
    return frozenset(part.strip() for part in raw.split(",") if part.strip())


def _name_from_skill_md_path(text: str) -> str | None:
    normalized = text.replace("\\", "/")
    match = _SKILL_MD_PATH.search(normalized)
    if not match:
        return None
    return normalize_skill_name(match.group(1))


def skill_names_from_tool_io(tool_name: str, raw_input: str, *, truncated: bool) -> list[str]:
    if truncated or tool_name in _WRITE_TOOL_NAMES:
        return []
    names: list[str] = []
    path_name = _name_from_skill_md_path(raw_input)
    if path_name:
        names.append(path_name)
    if tool_name in skill_tool_names():
        parsed_name = skill_name_from_skill_tool_input(raw_input, truncated=truncated)
        if parsed_name:
            names.append(parsed_name)
    deduped: list[str] = []
    seen: set[str] = set()
    for name in names:
        if name in seen:
            continue
        seen.add(name)
        deduped.append(name)
    return deduped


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