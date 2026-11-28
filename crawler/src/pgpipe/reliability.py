"""Pure decision logic for crawl reliability (watchdog + freshness monitor).

No network, no DB: the CLI gathers the numbers, these functions decide.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

HEALTHY_WINDOW_HOURS = 26
DEFAULT_FRESHNESS_MIN = 2000
FRESH_DAYS = 7


def freshness_min_from_env(env: dict | None = None) -> int:
    """FRESHNESS_MIN env var -> int; blank / invalid / negative -> default."""
    raw = (env if env is not None else os.environ).get("FRESHNESS_MIN", "")
    try:
        v = int(str(raw).strip())
    except ValueError:
        return DEFAULT_FRESHNESS_MIN
    return v if v >= 0 else DEFAULT_FRESHNESS_MIN


def watchdog_should_dispatch(healthy_recent: bool, run_active: bool) -> tuple[bool, str]:
    """Dispatch crawl-jobs only when no healthy crawl_run exists in the window
    AND no crawl-jobs run is already queued/in progress (double-run guard)."""
    if healthy_recent:
        return False, "healthy crawl_run in window"
    if run_active:
        return False, "crawl-jobs already queued or in progress"
    return True, "no healthy crawl_run in window and no active run"


@dataclass
class FreshnessResult:
    ok: bool
    fresh_open: int
    minimum: int
    healthy_crawl: bool
    problems: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {"ok": self.ok, "fresh_open_tech_product_7d": self.fresh_open,
                "minimum": self.minimum, "healthy_crawl_26h": self.healthy_crawl,
                "problems": self.problems}


def evaluate_freshness(fresh_open: int, healthy_crawl: bool, minimum: int) -> FreshnessResult:
    problems: list[str] = []
    if fresh_open < minimum:
        problems.append(
            f"only {fresh_open} open tech/product postings posted in the last "
            f"{FRESH_DAYS}d (minimum {minimum})")
    if not healthy_crawl:
        problems.append(f"no healthy crawl_run in the last {HEALTHY_WINDOW_HOURS}h")
    return FreshnessResult(not problems, fresh_open, minimum, healthy_crawl, problems)
