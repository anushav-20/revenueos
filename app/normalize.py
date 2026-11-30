import re
from urllib.parse import urlparse

_SUFFIXES = {"inc", "llc", "ltd", "corp", "corporation", "co", "company", "gmbh", "plc", "sa", "ag", "pvt", "limited"}


def normalize_name(name: str | None) -> str:
    if not name:
        return ""
    s = re.sub(r"[^\w\s]", " ", name.lower())
    parts = [p for p in s.split() if p not in _SUFFIXES]
    return " ".join(parts)


def normalize_domain(value: str | None) -> str | None:
    if not value:
        return None
    v = value.strip().lower()
    if "://" not in v:
        v = "http://" + v
    host = urlparse(v).netloc.split(":")[0]
    host = host.removeprefix("www.")
    return host or None


def normalize_email(value: str | None) -> str | None:
    if not value:
        return None
    v = value.strip().lower()
    return v if re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", v) else None


def to_int(v):
    try:
        if v is None or v == "":
            return None
        return int(float(str(v).replace(",", "")))
    except (ValueError, TypeError):
        return None


def to_float(v):
    try:
        if v is None or v == "":
            return None
        s = str(v).replace(",", "").replace("$", "").strip().lower()
        mult = 1
        if s.endswith("m"):
            mult, s = 1_000_000, s[:-1]
        elif s.endswith("k"):
            mult, s = 1_000, s[:-1]
        elif s.endswith("b"):
            mult, s = 1_000_000_000, s[:-1]
        return float(s) * mult
    except (ValueError, TypeError):
        return None
