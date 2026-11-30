from .claude import ask_claude

INDUSTRY_KEYWORDS = {
    "SaaS": ("software", "saas", "platform", "cloud", "api"), "Fintech": ("payment", "bank", "fintech", "lending", "insurance"),
    "Healthtech": ("health", "medical", "clinic", "pharma"), "Ecommerce": ("shop", "retail", "ecommerce", "marketplace"),
}
CATEGORY_KEYWORDS = {
    "outreach": ("email_sent", "sequence", "call_made", "linkedin"), "reply": ("reply", "replied", "responded"),
    "meeting": ("meeting", "demo", "call_booked"), "product_usage": ("login", "feature", "usage", "api_call", "signup"),
    "support": ("ticket", "support", "bug"),
}


def classify_industry(text: str | None) -> str | None:
    if not text:
        return None
    ai = ask_claude("Classify the company into exactly one of: SaaS, Fintech, Healthtech, Ecommerce, Other. Reply with the label only.", text, 10)
    if ai and ai.strip() in {*INDUSTRY_KEYWORDS, "Other"}:
        return ai.strip()
    t = text.lower()
    return next((k for k, kws in INDUSTRY_KEYWORDS.items() if any(w in t for w in kws)), "Other")


def categorize_activity(raw_kind: str) -> str:
    k = raw_kind.lower()
    return next((c for c, kws in CATEGORY_KEYWORDS.items() if any(w in k for w in kws)), "other")


def summarize_company(name: str, industry: str | None, employees: int | None, extra: str = "") -> str:
    ai = ask_claude("Write a 2-sentence neutral company summary for a sales team.", f"{name}, {industry}, {employees} employees. {extra}", 150)
    return ai or f"{name} is a {industry or 'company'}" + (f" with about {employees} employees." if employees else ".")
