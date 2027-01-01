"""Pay stated in the adverts the nightly crawl has just read -> crawler.company_pay.

On in the daily job (PGPIPE_ADVERT_PAY=1); off when unset. No extra request: it uses the descriptions and pay fields that the
board's own list already returned. Same reading rules and same table rows as enrich_adverts.
Only counts are logged; no advert text is kept.
"""
from __future__ import annotations

import os
import sqlite3

import structlog

log = structlog.get_logger()


def enabled() -> bool:
    return os.environ.get("PGPIPE_ADVERT_PAY", "").strip() == "1"


def samples(slug: str, jobs: list) -> list[tuple]:
    """pay_sample rows of one board's DiscoveredJobs."""
    from src.pgpipe import enrich_common as ec
    from src.pgpipe.seniority import seniority_of

    out = []
    for j in jobs:
        countries = ec.countries_of(j.locations or [])
        if not countries or not (j.description or j.base_salary):
            continue
        rows = ec.pay_from_salary_dict(j.base_salary, countries)
        text = ec.html_to_text(j.description) if j.description else ""
        rows = rows or ec.pay_from_text(text, countries)
        if rows:
            band, family, level = ec.yoe_band(text), ec.role_family_all(j.title), seniority_of(j.title)
            out += [(slug, family, c, band, level, cur, round(lo), round(hi), "advert") for c, cur, lo, hi in rows]
    return out


async def record(pool, slug: str, jobs: list) -> None:
    """Best effort: the board's jobs are already saved, so a problem here is only logged."""
    from src.pgpipe import enrich_common as ec
    from src.pgpipe import enrich_load as el
    from src.pgpipe.workday_extras import _NEWER

    try:
        found = samples(slug, jobs)
        if not found:
            return
        con = sqlite3.connect(":memory:")
        try:
            con.executescript(ec.SCHEMA)
            con.executemany("INSERT INTO pay_sample VALUES(?,?,?,?,?,?,?,?,?)", found)
            rows = el.aggregate([con])["company_pay"]
        finally:
            con.close()
        async with pool.acquire() as conn, conn.transaction():
            if await conn.fetchval("select 1 from crawler.company where slug=$1", slug):
                await conn.executemany(el.SQL["company_pay"] + _NEWER.format(t="pay"), rows)
        log.info("advert_pay.saved", rows=len(rows))
    except Exception as exc:  # noqa: BLE001 - only the type: messages can quote a row
        log.warning("advert_pay.failed", error=type(exc).__name__)
