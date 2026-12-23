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


def skill_trace(name: str) -> dict[str, str] | None:
    normalized = normalize_skill_name(name)
    if normalized is None:
        return None
    return {"name": normalized}


def skill_traces_from_names(names: list[str]) -> list[dict[str, str]]:
    if not send_skill_traces_enabled():
        return []
    traces: list[dict[str, str]] = []
    seen: set[str] = set()
    for name in names:
        payload = skill_trace(name)
        if payload is None:
            continue
        key = payload["name"]
        if key in seen:
            continue
        seen.add(key)
        traces.append(payload)
    return traces