"""pgpipe runtime config — plain env vars, no pydantic, no Redis.

Loads crawler/.env.local then crawler/.env (same files the old CLI used),
without importing src.config (which still carries jobseek's full settings
surface). Everything here is overridable from the environment / CI secrets.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

# crawler/  (this file is crawler/src/pgpipe/config.py)
CRAWLER_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = CRAWLER_ROOT / "data"
SCHEMA_SQL = Path(__file__).resolve().parent / "schema.sql"

load_dotenv(CRAWLER_ROOT / ".env.local")
load_dotenv(CRAWLER_ROOT / ".env")

_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "").strip() or default)
    except ValueError:
        return default


def _float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, "").strip() or default)
    except ValueError:
        return default


def _csv_lower(name: str, default: str) -> tuple[str, ...]:
    raw = os.environ.get(name, "").strip() or default
    return tuple(part.strip().lower() for part in raw.split(",") if part.strip())


# Country codes the pipeline knows (src/pgpipe/country.py). 'other' is never stored.
KNOWN_COUNTRIES = ("US", "IN", "EU")


def parse_country_map(raw: str) -> dict[str, int]:
    """'US=4000,IN=4000,eu=2000' -> {'US': 4000, 'IN': 4000, 'EU': 2000}.
    Unknown codes and malformed / negative parts are ignored."""
    out: dict[str, int] = {}
    for part in (raw or "").split(","):
        key, sep, val = part.partition("=")
        key = key.strip().upper()
        if not sep or key not in KNOWN_COUNTRIES:
            continue
        try:
            n = int(val.strip())
        except ValueError:
            continue
        if n >= 0:
            out[key] = n
    return out


def _country_map(name: str, default: str) -> dict[str, int]:
    raw = os.environ.get(name, "").strip()
    return parse_country_map(raw) if raw else parse_country_map(default)


@dataclass(frozen=True)
class Settings:
    # Supabase Postgres — the ONLY external dependency. No REDIS_URL anymore.
    database_url: str = os.environ.get("LOCAL_DATABASE_URL", "").strip()

    # Dedicated Postgres schema so nothing collides with the shared webapp DB.
    schema: str = (os.environ.get("PGPIPE_SCHEMA", "crawler").strip() or "crawler")

    # Concurrency: how many boards are fetched in parallel (per host still
    # serialised by the politeness gate below). Single process, cron-friendly.
    concurrency: int = _int("PGPIPE_CONCURRENCY", 12)

    # Politeness — min seconds between two requests to the SAME host.
    # ATS API hosts (boards-api.greenhouse.io, api.ashbyhq.com, ...) are shared
    # by many boards, so this throttles the whole provider, not just one board.
    delay_ats_seconds: float = _float("PGPIPE_DELAY_ATS", 0.6)
    delay_other_seconds: float = _float("PGPIPE_DELAY_OTHER", 2.0)
    delay_jitter_seconds: float = _float("PGPIPE_DELAY_JITTER", 0.25)

    # Per-board fetch timeout and attempt cap.
    board_timeout_seconds: float = _float("PGPIPE_BOARD_TIMEOUT", 90.0)
    max_attempts: int = _int("PGPIPE_MAX_ATTEMPTS", 3)
    # Workday boards page sequentially (20/page) behind a global 1s+ gate with
    # 429 back-off, so one board legitimately takes minutes: own, larger budget.
    workday_board_timeout_seconds: float = _float("PGPIPE_WORKDAY_BOARD_TIMEOUT", 600.0)

    # Employers with thousands of jobs read over many pages or one very large feed
    # (Amazon, JPMorgan, EY, the one-country readers): 90 s threw their whole list away.
    slow_monitor_types: tuple[str, ...] = ("amazon", "oracle_hcm", "eightfold", "phenom", "rss")
    slow_board_timeout_seconds: float = _float("PGPIPE_SLOW_BOARD_TIMEOUT", 300.0)

    # Reset 'claimed' queue rows older than this at the start of each run.
    reclaim_after_minutes: int = _int("PGPIPE_RECLAIM_AFTER_MIN", 30)

    # Crawl-budget weighting. Boards whose monitor_type is in
    # `priority_monitor_types` (the big ATS providers) are claimed first for
    # `priority_weight` of the claims in each pass; everything else shares the
    # rest. Both groups keep draining — if one empties, the other takes 100%
    # of the remaining budget, so nothing starves. Set weight to 0 or 1 (or
    # clear the list) to fall back to plain FIFO.
    priority_monitor_types: tuple[str, ...] = _csv_lower(
        "PGPIPE_PRIORITY_MONITORS", "greenhouse,workday"
    )
    priority_weight: float = _float("PGPIPE_PRIORITY_WEIGHT", 0.7)

    # Retention. The board only carries jobs first seen in the last
    # `max_age_days` days — anything older is hard-deleted from Postgres on
    # every crawl pass (and again by the daily cleanup workflow). `close_after
    # _days` still hides postings that vanish from their board inside that
    # window (webapp shows status='open' only).
    per_company_cap: int = _int("PGPIPE_PER_COMPANY_CAP", 400)
    close_after_days: int = _int("PGPIPE_CLOSE_AFTER_DAYS", 2)
    # Write-churn guard: a re-crawled posting whose fields are unchanged only
    # gets last_seen_at bumped when the stored value is older than this many
    # hours (or the row is closed). Retention works in days (close 2d, delete
    # 3d), so 12h loses nothing, and skipping no-op UPDATEs keeps the table
    # from bloating (every UPDATE writes a whole new row version).
    touch_min_hours: int = _int("PGPIPE_TOUCH_MIN_HOURS", 12)
    delete_after_days: int = _int("PGPIPE_DELETE_AFTER_DAYS", 1)
    # Fresh-pool retention: a row is deleted once it has not been seen by a
    # crawl for `retain_days` days (closed/removed jobs vanish), or once its
    # real POSTING date is older than `max_posting_age_days` (also the ingest
    # filter; undated postings are kept). Env: RETAIN_DAYS / MAX_POSTING_AGE_DAYS.
    retain_days: int = int(os.environ.get("RETAIN_DAYS") or os.environ.get("PGPIPE_RETAIN_DAYS") or 3)
    max_posting_age_days: int = int(
        os.environ.get("MAX_POSTING_AGE_DAYS") or os.environ.get("PGPIPE_MAX_POSTING_AGE_DAYS") or 15
    )
    # The all-roles index (what the website lists) may keep a country's postings longer:
    # "IN=60". The crawl sees every one of them open on the employer's own site that day.
    # Postgres (the tech pool) always keeps max_posting_age_days. Env: INDEX_AGE_DAYS.
    index_age_by_country: dict = None  # type: ignore[assignment]  # set in __post_init__

    # Location gate at ingest: only postings classified into these countries
    # (src/pgpipe/country.py: US | IN | EU) are stored. Unclassifiable /
    # 'other' are always dropped. Unknown codes in the env are ignored.
    countries: tuple[str, ...] = tuple(
        c.upper() for c in _csv_lower("PGPIPE_COUNTRIES", "us,in,eu") if c.upper() in KNOWN_COUNTRIES
    )

    # Role gate (ingest + `jobs finalize` / cleanup.enforce_mix): the pool is
    # TECH-ONLY by default — role_family must be 'tech' (src/pgpipe/role_
    # classify.py, aligned with the webapp's strict techTitles.js filter).
    # PRODUCT_SHARE > 0 re-admits product-associated roles capped at that share
    # of stored rows (newest first); 0 (default) drops them. ROLE_FILTER=0
    # disables the role gate entirely.
    role_filter: bool = os.environ.get("ROLE_FILTER", "1").strip().lower() not in ("0", "false", "no")
    product_share: float = _float("PRODUCT_SHARE", 0.0)

    # Per-country pool targets (open rows). COUNTRY_TARGETS are minimums the
    # crawl budget works toward (boards that yield an under-target country are
    # claimed first); a country is never trimmed because ANOTHER country is
    # large. COUNTRY_CEILINGS are optional per-country maxima: only above its
    # own ceiling is a country trimmed (oldest posted_at first). A missing or 0
    # ceiling means "no ceiling"; a ceiling below the target is raised to it.
    country_targets: dict = None  # type: ignore[assignment]  # set in __post_init__
    country_ceilings: dict = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        object.__setattr__(self, "index_age_by_country", _country_map("INDEX_AGE_DAYS", ""))
        targets = _country_map("COUNTRY_TARGETS", "US=4000,IN=4000,EU=2000")
        ceilings = _country_map("COUNTRY_CEILINGS", "US=6000,IN=6000,EU=3000")
        object.__setattr__(self, "country_targets", targets)
        object.__setattr__(self, "country_ceilings", normalize_ceilings(targets, ceilings))

    @property
    def allowed_families(self) -> tuple[str, ...]:
        return ("tech", "product") if self.product_share > 0 else ("tech",)

    # DB size guard: once pg_database_size() exceeds this many MB, ingest stops
    # INSERTing new rows (existing rows still get last_seen_at refreshed).
    max_db_mb: float = _float("MAX_DB_MB", 420.0)

    # asyncpg pool size per process. Workers hold a connection only for the
    # short claim/upsert transactions, so a handful suffices; keeping it small
    # lets 8 matrix shards (+ finalize) stay under Supabase's connection cap.
    # Default 2 (was 5): Supabase's session-mode pooler allows only ~15 clients
    # in total, and 8 shards + linkedin + finalize must all fit under that.
    pool_max: int = _int("PGPIPE_POOL_MAX", 2)

    # Seconds to wait per shard index before connecting (shard i sleeps
    # i * this), so the 8 matrix shards don't all hit the pooler in one burst.
    shard_stagger_seconds: float = _float("PGPIPE_SHARD_STAGGER", 0.0)

    # Per-board paging caps for the rich monitors implemented in pgpipe.
    workday_gap_seconds: float = _float("PGPIPE_WORKDAY_GAP", 1.0)
    # Every Workday request of a process shares one lane (the gap above), so more
    # boards at once are not faster, they only push each other into the timeout.
    workday_max_boards: int = _int("PGPIPE_WORKDAY_MAX_BOARDS", 4)
    workday_max_pages: int = _int("PGPIPE_WORKDAY_MAX_PAGES", 50)
    icims_max_pages: int = _int("PGPIPE_ICIMS_MAX_PAGES", 25)

    worker_id: str = os.environ.get("PGPIPE_WORKER_ID", "").strip() or f"gha-{os.getpid()}"

    # Countries a Workday board is asked for on its own, through the site's location
    # filter, so a large global board cannot push them past the page cap. Empty = off.
    workday_country_pass: tuple[str, ...] = tuple(
        c.upper() for c in _csv_lower("PGPIPE_WORKDAY_COUNTRY_PASS", "in") if c.upper() in KNOWN_COUNTRIES
    )

    def index_age_days(self, country: str | None) -> int:
        """Days an open posting stays in the all-roles index; never below the pool's window."""
        return max(self.max_posting_age_days, self.index_age_by_country.get(country or "", 0))

    def board_timeout_for(self, monitor_type: str | None) -> float:
        if monitor_type == "workday":
            return max(self.board_timeout_seconds, self.workday_board_timeout_seconds)
        if monitor_type in self.slow_monitor_types:
            return max(self.board_timeout_seconds, self.slow_board_timeout_seconds)
        return self.board_timeout_seconds

    def validated_schema(self) -> str:
        if not _IDENT_RE.match(self.schema):
            raise ValueError(
                f"PGPIPE_SCHEMA {self.schema!r} must be a simple lowercase identifier"
            )
        return self.schema

    def require_db(self) -> str:
        if not self.database_url:
            raise SystemExit(
                "LOCAL_DATABASE_URL is not set. Put the Supabase URI in "
                "crawler/.env.local (see .env.local.example) or the CI secret."
            )
        return self.database_url


def normalize_ceilings(targets: dict[str, int], ceilings: dict[str, int]) -> dict[str, int]:
    """Drop 0 ('no ceiling') entries and lift any ceiling below its target."""
    return {cc: max(v, targets.get(cc, 0)) for cc, v in ceilings.items() if v > 0}


settings = Settings()
