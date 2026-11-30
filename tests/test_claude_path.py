from types import SimpleNamespace

from app import ai, claude
from app.config import settings


class FakeAnthropic:
    def __init__(self, text):
        self.text = text
        self.messages = SimpleNamespace(create=lambda **kw: SimpleNamespace(content=[SimpleNamespace(type="text", text=self.text)]))


def test_industry_classification_uses_claude_when_valid_and_falls_back_when_not(monkeypatch):
    monkeypatch.setattr(settings, "anthropic_api_key", "k")
    monkeypatch.setattr(claude, "_client", lambda: FakeAnthropic("Healthtech"))
    assert ai.classify_industry("Payments startup") == "Healthtech"  # trusted: it is one of the allowed labels
    monkeypatch.setattr(claude, "_client", lambda: FakeAnthropic("I think it is probably blockchain"))
    assert ai.classify_industry("online payment processing") == "Fintech"  # invalid label ignored, rules used
    monkeypatch.setattr(claude, "_client", lambda: FakeAnthropic("A short, neutral summary."))
    assert ai.summarize_company("Acme", "SaaS", 100) == "A short, neutral summary."
