from compliance_sync.skills import normalize_skill_name, send_skill_traces_enabled


def test_send_skill_traces_disabled_by_default(monkeypatch) -> None:
    monkeypatch.delenv("SEND_SKILL_TRACES", raising=False)
    assert send_skill_traces_enabled() is False


def test_normalize_keeps_colon_in_the_skill_name() -> None:
    assert normalize_skill_name("marketing:brand-voice") == "marketing:brand-voice"
