from collections import Counter

from sqlalchemy import select
from sqlalchemy.orm import Session

from .models import Activity, Company, Opportunity

STAGES = ["lead", "qualified", "proposal", "won"]


def funnel(db: Session) -> dict:
    opps = list(db.scalars(select(Opportunity)))
    rank = {s: i for i, s in enumerate(STAGES)}
    reached = {s: sum(1 for o in opps if o.stage != "lost" and rank.get(o.stage, 0) >= i or (o.stage == "lost" and i == 0))
               for s, i in rank.items()}
    conv = {f"{a}->{b}": round(reached[b] / reached[a], 3) if reached[a] else None for a, b in zip(STAGES, STAGES[1:])}
    won = [o for o in opps if o.stage == "won"]
    return {"counts": reached, "conversion": conv, "lost": sum(o.stage == "lost" for o in opps),
            "win_rate": round(len(won) / (len(won) + sum(o.stage == "lost" for o in opps)), 3) if (won or any(o.stage == "lost" for o in opps)) else None,
            "revenue": sum(o.amount for o in won),
            "avg_cycle_days": round(sum((o.closed_at - o.created_at).days for o in won if o.closed_at) / len([o for o in won if o.closed_at]), 1) if any(o.closed_at for o in won) else None}


def by_source(db: Session) -> list[dict]:
    stats: dict[str, Counter] = {}
    for o in db.scalars(select(Opportunity)):
        s = stats.setdefault(o.source, Counter())
        s["total"] += 1; s["won"] += o.stage == "won"; s["revenue"] += o.amount if o.stage == "won" else 0
    return [{"source": k, "opportunities": v["total"], "won": v["won"], "revenue": v["revenue"],
             "win_rate": round(v["won"] / v["total"], 3)} for k, v in stats.items()]


def account_engagement(db: Session) -> list[dict]:
    weights = {"meeting": 5, "reply": 4, "product_usage": 2, "outreach": 1, "support": 1, "other": 0}
    scores = Counter()
    for a in db.scalars(select(Activity)):
        if a.company_id:
            scores[a.company_id] += weights.get(a.category, 0)
    return [{"company": db.get(Company, cid).name, "engagement": s} for cid, s in scores.most_common(10)]


def revenue_report(db: Session) -> dict:
    return {"funnel": funnel(db), "by_source": by_source(db), "top_engaged_accounts": account_engagement(db)}
