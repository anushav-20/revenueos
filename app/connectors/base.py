import time
from dataclasses import dataclass, field
from datetime import datetime


class RateLimited(Exception):
    def __init__(self, retry_after: float = 1.0):
        self.retry_after = retry_after


@dataclass
class Record:
    entity: str  # company | contact | opportunity | activity
    external_id: str
    data: dict
    updated_at: datetime | None = None


@dataclass
class Page:
    records: list[Record]
    next_cursor: str | None = None  # None = exhausted
    high_water: str | None = None


class Connector:
    """Subclass and implement fetch(). `priority` decides field-level conflicts (higher wins)."""
    source: str = "base"
    priority: int = 1

    def fetch(self, cursor: str | None, since: str | None) -> Page:
        raise NotImplementedError


class TokenBucket:
    def __init__(self, rate_per_sec: float, burst: int = 5, clock=time.monotonic, sleep=time.sleep):
        self.rate, self.capacity, self.clock, self.sleep = rate_per_sec, burst, clock, sleep
        self.tokens, self.t = float(burst), clock()

    def acquire(self):
        now = self.clock()
        self.tokens = min(self.capacity, self.tokens + (now - self.t) * self.rate)
        self.t = now
        if self.tokens < 1:
            self.sleep((1 - self.tokens) / self.rate)
            self.tokens = 1
        self.tokens -= 1
