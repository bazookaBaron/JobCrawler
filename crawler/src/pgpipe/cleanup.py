"""Retention: close stale postings, cap per company, hard-delete very old rows."""
from __future__ import annotations

import asyncpg

from src.pgpipe.config import settings


# A row may only be aged out by "not seen" when we have positive evidence the
# board was crawled successfully AFTER the row was last seen (otherwise a failed
# / skipped crawl would look like "the job vanished"). Disabled boards (gone, or
# removed from the CSV) and board-less rows (LinkedIn search) can never produce
# that evidence, so they fall back to the plain time rule.
_BOARD_OK = """NOT EXISTS (
    SELECT 1 FROM job_board b
    WHERE b.board_slug = p.board_slug
      AND b.is_enabled
      AND NOT (COALESCE(b.last_success_at > p.last_seen_at, false)
               AND b.consecutive_failures = 0)
)"""


async def crawl_healthy(pool: asyncpg.Pool, hours: int = 24) -> bool:
    """True when at least one crawl_run finished in the last `hours` with
    boards_ok > 0. Guards destructive deletes: if the crawler has been down (or
    every board failed), 'not seen recently' says nothing about the jobs."""
    ok = await pool.fetchval(
        f"""
        SELECT EXISTS (
            SELECT 1 FROM crawl_run
            WHERE COALESCE(finished_at, started_at) > now() - interval '{int(hours)} hours'
              AND COALESCE(boards_ok, 0) > 0
        )
        """
    )
    return bool(ok)


async def close_stale(pool: asyncpg.Pool, days: int | None = None) -> int:
    """Mark postings not seen in `days` as status='closed' - only rows whose
    board has had a successful crawl since the row was last seen. Run at end of each run."""
    d = int(days if days is not None else settings.close_after_days)
    async with pool.acquire() as conn:
        n = await conn.fetchval(
            f"""
            WITH upd AS (
                UPDATE job_posting p
                SET status = 'closed'
                WHERE p.status <> 'closed'
                  AND p.last_seen_at < now() - interval '{d} days'
                  AND {_BOARD_OK}
                RETURNING 1
            )
            SELECT count(*) FROM upd
            """
        )
    return int(n or 0)


async def prune_per_company(pool: asyncpg.Pool, cap: int | None = None) -> int:
    """Keep only the newest `cap` postings per company (by first_seen_at)."""
    c = int(cap if cap is not None else settings.per_company_cap)
    async with pool.acquire() as conn:
        n = await conn.fetchval(
            """
            WITH ranked AS (
                SELECT id, row_number() OVER (
                    PARTITION BY company_slug
                    ORDER BY first_seen_at DESC, id DESC
                ) AS rn
                FROM job_posting
            ),
            del AS (
                DELETE FROM job_posting
                WHERE id IN (SELECT id FROM ranked WHERE rn > $1)
                RETURNING 1
            )
            SELECT count(*) FROM del
            """,
            c,
        )
    return int(n or 0)


async def hard_delete_stale(pool: asyncpg.Pool, days: int | None = None, *, force: bool = False) -> int:
    """DELETE rows not seen by a crawl in `days` days (RETAIN_DAYS, default 3)
    OR older than MAX_POSTING_AGE_DAYS (default 15). A still-open job is re-seen
    daily (last_seen_at = now()) and stays.

    - The "not seen" rule only applies to rows whose board crawled successfully
      after the row's last_seen_at (see _BOARD_OK).
    - The age cap uses the real posted_at for dated postings and first_seen_at
      for undated ones (their posted_at is a synthetic "first crawl" time).
    - Nothing is deleted unless a crawl_run in the last 24h had boards_ok > 0
      (skip with force=True); returns 0 in that case."""
    d = int(days if days is not None else settings.retain_days)
    m = int(settings.max_posting_age_days)
    if not force and not await crawl_healthy(pool):
        return 0
    async with pool.acquire() as conn:
        n = await conn.fetchval(
            f"""
            WITH del AS (
                DELETE FROM job_posting p
                WHERE (p.last_seen_at < now() - interval '{d} days' AND {_BOARD_OK})
                   OR (COALESCE(btrim(p.date_posted), '') <> ''
                       AND p.posted_at < now() - interval '{m} days')
                   OR (COALESCE(btrim(p.date_posted), '') = ''
                       AND p.first_seen_at < now() - interval '{m} days')
                RETURNING 1
            )
            SELECT count(*) FROM del
            """
        )
    return int(n or 0)


# --- role mix / geography enforcement ---------------------------------------
#
# Pool rules (all configurable, see config.py):
#   * role:    tech only (PRODUCT_SHARE=0). PRODUCT_SHARE > 0 re-admits product
#              roles capped at that share of stored rows.
#   * country: only settings.countries (US / IN / EU); 'other' / NULL dropped.
#   * size:    per-country COUNTRY_TARGETS are minimums the crawl works toward
#              (queue boost); COUNTRY_CEILINGS are per-country maxima — a
#              country is trimmed (oldest posted_at first) only above its OWN
#              ceiling, never because another country is large.

_BIG = 10**12


def product_cap(tech: int, share: float | None = None) -> int:
    """Max product rows: product <= share of (tech+product) => tech*s/(1-s).
    share <= 0 -> 0 (product dropped entirely); share >= 1 -> unlimited."""
    s = settings.product_share if share is None else share
    if s <= 0:
        return 0
    if s >= 1:
        return _BIG
    return int(tech * s / (1 - s))


def country_trims(counts: dict[str, int], ceilings: dict[str, int] | None = None) -> dict[str, int]:
    """Rows to delete per country = excess over that country's own ceiling.
    Countries without a ceiling are never trimmed."""
    ceil = settings.country_ceilings if ceilings is None else ceilings
    return {cc: n - ceil[cc] for cc, n in counts.items() if cc in ceil and n > ceil[cc]}


def country_deficits(counts: dict[str, int], targets: dict[str, int] | None = None) -> dict[str, int]:
    """Countries below their target -> how many open rows they are short."""
    tgt = settings.country_targets if targets is None else targets
    return {cc: t - counts.get(cc, 0) for cc, t in tgt.items() if counts.get(cc, 0) < t}


async def reclassify(pool: asyncpg.Pool, only_null: bool = True, batch: int = 2000) -> int:
    """Set role_family / role_category from the title for rows that lack it
    (or, with only_null=False, re-run the classifier over every row and write
    only the rows whose verdict changed — no table-wide UPDATE churn).
    Returns rows updated."""
    from src.pgpipe.role_classify import classify_role

    where = "WHERE role_family IS NULL" if only_null else ""
    rows = await pool.fetch(f"SELECT id, title, department, role_family, role_category FROM job_posting {where}")
    upd = []
    for r in rows:
        fam, cat = classify_role(r["title"], r["department"])
        if only_null or (fam, cat) != (r["role_family"], r["role_category"]):
            upd.append((fam, cat, r["id"]))
    for i in range(0, len(upd), batch):
        async with pool.acquire() as conn:
            await conn.executemany(
                "UPDATE job_posting SET role_family = $1, role_category = $2 WHERE id = $3",
                upd[i:i + batch],
            )
    return len(upd)


async def reclassify_country(pool: asyncpg.Pool) -> int:
    """Re-run the country classifier on rows outside settings.countries (legacy
    'other' rows, many of them European) so enforce_mix keeps the ones that now
    resolve to US / IN / EU. Only changed rows are written."""
    import json

    from src.pgpipe.country import classify_country

    rows = await pool.fetch(
        "SELECT id, location, locations, country FROM job_posting "
        "WHERE country IS NULL OR NOT (country = ANY($1::text[]))",
        list(settings.countries),
    )
    upd = []
    for r in rows:
        locs = r["locations"]
        if isinstance(locs, str):
            try:
                locs = json.loads(locs)
            except ValueError:
                locs = None
        locs = [str(x) for x in locs] if isinstance(locs, list) else None
        c = classify_country(r["location"], locs)
        if c != r["country"] and c in settings.countries:
            upd.append((c, r["id"]))
    if upd:
        async with pool.acquire() as conn:
            await conn.executemany("UPDATE job_posting SET country = $1 WHERE id = $2", upd)
    return len(upd)


async def mix_counts(pool: asyncpg.Pool) -> dict:
    """Row counts: total / tech / product over all rows; per-country (US, IN,
    EU) over OPEN rows — targets and ceilings are about the visible pool."""
    r = await pool.fetchrow(
        """
        SELECT count(*) AS total,
               count(*) FILTER (WHERE status = 'open') AS open,
               count(*) FILTER (WHERE role_family = 'tech') AS tech,
               count(*) FILTER (WHERE role_family = 'product') AS product,
               count(*) FILTER (WHERE status = 'open' AND country = 'US') AS "US",
               count(*) FILTER (WHERE status = 'open' AND country = 'IN') AS "IN",
               count(*) FILTER (WHERE status = 'open' AND country = 'EU') AS "EU",
               count(*) FILTER (WHERE country IS NULL OR country NOT IN ('US','IN','EU')) AS other_country
        FROM job_posting
        """
    )
    return {k: int(v or 0) for k, v in dict(r).items()}


def _country_counts(c: dict) -> dict[str, int]:
    from src.pgpipe.config import KNOWN_COUNTRIES
    return {cc: int(c.get(cc, 0)) for cc in KNOWN_COUNTRIES}


async def enforce_mix(pool: asyncpg.Pool, dry_run: bool = False) -> dict:
    """Drop rows outside the pool rules and trim to the configured mix:
      1. role_family not in settings.allowed_families (tech only by default);
      2. countries outside settings.countries (incl. 'other' / NULL);
      3. product rows beyond product_share (only when PRODUCT_SHARE > 0);
      4. per country, OPEN rows beyond that country's COUNTRY_CEILINGS entry
         (oldest posted_at first). A country below its ceiling is never touched.
    """
    out = {"dropped_role": 0, "dropped_other_country": 0, "trimmed_product": 0,
           "trimmed_country": {}, "before": await mix_counts(pool)}
    cc = list(settings.countries)
    fams = list(settings.allowed_families)
    if settings.role_filter:
        q = "DELETE FROM job_posting WHERE role_family IS NULL OR NOT (role_family = ANY($1::text[]))"
        out["dropped_role"] = await _count_or_delete(pool, q, dry_run, fams)
    q = "DELETE FROM job_posting WHERE country IS NULL OR NOT (country = ANY($1::text[]))"
    out["dropped_other_country"] = await _count_or_delete(pool, q, dry_run, cc)
    if dry_run:
        out["would_trim_country"] = country_trims(_country_counts(out["before"]))
        out["after"] = out["before"]
        return out
    c = await mix_counts(pool)
    if settings.role_filter and "product" in fams:
        pcap = product_cap(c["tech"])
        if c["product"] > pcap:
            out["trimmed_product"] = await _trim(pool, "role_family = 'product'", pcap)
            c = await mix_counts(pool)
    ceilings = settings.country_ceilings
    for code in country_trims(_country_counts(c)):
        # code comes from KNOWN_COUNTRIES (validated), never user text
        out["trimmed_country"][code] = await _trim(
            pool, f"status = 'open' AND country = '{code}'", ceilings[code])
    out["after"] = await mix_counts(pool)
    out["deficits"] = country_deficits(_country_counts(out["after"]))
    return out


async def _count_or_delete(pool, sql: str, dry_run: bool, *args) -> int:
    if dry_run:
        return int(await pool.fetchval(sql.replace("DELETE FROM", "SELECT count(*) FROM", 1), *args) or 0)
    async with pool.acquire() as conn:
        res = await conn.execute(sql, *args)
    return int(res.split()[-1])


async def _trim(pool, cond: str, cap: int) -> int:
    """Keep the `cap` newest rows matching cond; delete the rest."""
    async with pool.acquire() as conn:
        res = await conn.execute(
            f"""
            DELETE FROM job_posting WHERE id IN (
                SELECT id FROM (
                    SELECT id, row_number() OVER (
                        ORDER BY posted_at DESC NULLS LAST, first_seen_at DESC, id DESC) AS rn
                    FROM job_posting WHERE {cond}
                ) x WHERE rn > $1)
            """,
            cap,
        )
    return int(res.split()[-1])


class MixGate:
    """Ingest-side companion to enforce_mix: once a country is at its ceiling
    (or product at its cap), an incoming row is only worth inserting if it is
    newer than the oldest row we would keep (otherwise finalize would delete it
    again — pure churn). Countries below their ceiling always pass. Counts
    refresh at most every `ttl` seconds; finalize remains authoritative.
    `deficits` (countries under target) is exposed for the crawl-budget boost."""

    def __init__(self, pool: asyncpg.Pool, ttl: float = 60.0) -> None:
        self._pool = pool
        self._ttl = ttl
        self._at = -1e9
        self._bound: dict[str, object] = {}
        self.deficits: dict[str, int] = {}

    async def refresh(self) -> None:
        import time
        if time.monotonic() - self._at < self._ttl:
            return
        self._at = time.monotonic()
        c = await mix_counts(self._pool)
        counts = _country_counts(c)
        self.deficits = country_deficits(counts)
        checks: list[tuple[str, str, int, int]] = []
        if "product" in settings.allowed_families:
            checks.append(("product", "role_family = 'product'", product_cap(c["tech"]), c["product"]))
        for code, cap in settings.country_ceilings.items():
            checks.append((code, f"country = '{code}'", cap, counts.get(code, 0)))
        bound: dict[str, object] = {}
        for key, cond, cap, n in checks:
            if n >= cap:
                if cap <= 0:
                    bound[key] = "all"
                else:
                    bound[key] = await self._pool.fetchval(
                        f"SELECT posted_at FROM job_posting WHERE status = 'open' AND {cond} "
                        "ORDER BY posted_at DESC NULLS LAST, first_seen_at DESC, id DESC OFFSET $1 LIMIT 1",
                        cap - 1,
                    )
        self._bound = bound

    def allow(self, role_family: str | None, country: str | None, posted_at) -> bool:
        from datetime import datetime, timezone
        ts = posted_at or datetime.now(timezone.utc)
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        for key in (("product" if role_family == "product" else None), country):
            if key is None or key not in self._bound:
                continue
            b = self._bound[key]
            if b == "all" or (b is not None and ts < b):
                return False
        return True
