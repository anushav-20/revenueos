import re

from sqlalchemy import select
from sqlalchemy.orm import Session

from .models import Company, Contact

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,}$")
DISPOSABLE = {"mailinator.com", "10minutemail.com", "guerrillamail.com", "tempmail.com"}
COMPANY_FIELDS = ["name", "domain", "industry", "employees", "country", "summary"]
CONTACT_FIELDS = ["name", "email", "title", "company_id"]


def validate_email(e: str | None) -> bool:
    return bool(e and EMAIL_RE.match(e) and e.split("@")[1].lower() not in DISPOSABLE)


def completeness(obj, fields) -> float:
    return sum(getattr(obj, f) not in (None, "") for f in fields) / len(fields)


def score_company(c: Company) -> float:
    return round(100 * (0.8 * completeness(c, COMPANY_FIELDS) + 0.2 * bool(c.field_meta)), 1)


def score_contact(c: Contact) -> float:
    return round(100 * (0.6 * completeness(c, CONTACT_FIELDS) + 0.4 * c.email_valid), 1)


def missing_fields(obj, fields):
    return [f for f in fields if getattr(obj, f) in (None, "")]


def refresh_scores(db: Session):
    for c in db.scalars(select(Company)):
        c.quality_score = score_company(c)
    for c in db.scalars(select(Contact)):
        c.email_valid = validate_email(c.email)
        c.quality_score = score_contact(c)
    db.commit()


def report(db: Session) -> dict:
    companies, contacts = list(db.scalars(select(Company))), list(db.scalars(select(Contact)))
    avg = lambda xs: round(sum(xs) / len(xs), 1) if xs else None
    return {
        "avg_company_quality": avg([c.quality_score for c in companies]),
        "avg_contact_quality": avg([c.quality_score for c in contacts]),
        "invalid_emails": [c.email for c in contacts if c.email and not c.email_valid],
        "incomplete_companies": [{"id": c.id, "missing": missing_fields(c, COMPANY_FIELDS)}
                                 for c in companies if missing_fields(c, COMPANY_FIELDS)],
    }
