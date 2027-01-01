"""Company facts from a Workday board the nightly crawl has just listed.

Every night, with no extra request: how many recently posted jobs of each role a company has per country
(company_hiring). One night in ROTATION_DAYS per board: up to DETAILS adverts are opened for pay, interview steps
and hiring contacts. They use the crawl's own Workday request gate; the first refusal ends advert reading for this run.

This repository and its logs are public: only counts are logged, never a contact, and nothing is written to disk.
Off with PGPIPE_WORKDAY_EXTRAS=0.
"""
from __future__ import annotations

import asyncio
import os
import sqlite3
import zlib
from datetime import date

import structlog

from src.pgpipe.config import settings
from src.pgpipe.monitors_workday import _base, _cfg, _gate

log = structlog.get_logger()

ROTATION_DAYS, DETAILS, BUDGET_SECONDS = 14, 3, 40.0
_refused = False        # one refusal: no more advert pages in this process

_HIRING = """insert into crawler.company_hiring values ($1,$2,$3,$4,$5,$6)
    on conflict (company_slug,role_family,country) do update set
    open_jobs = case when company_hiring.as_of = excluded.as_of
                     then greatest(company_hiring.open_jobs, excluded.open_jobs) else excluded.open_jobs end,
    levels = excluded.levels, as_of = excluded.as_of"""
# A few adverts must not replace figures drawn from more of them, unless those are old.
_NEWER = " where company_{t}.samples <= excluded.samples or company_{t}.as_of < current_date - 60"


def due(board_slug: str, today: date) -> bool:
    return zlib.crc32(board_slug.encode()) % ROTATION_DAYS == today.toordinal() % ROTATION_DAYS


async def _details(board: dict, jobs: list[dict], http, known: set[str] = frozenset()) -> int:
    """Fill in the text of a few adverts; returns how many were read."""
    global _refused
    from src.pgpipe import enrich_adverts as ea

    tenant, dc, site = _cfg(board)
    prefix, api = f"{_base(tenant, dc)}/{site}", f"{_base(tenant, dc)}/wday/cxs/{tenant}/{site}"
    read = 0
    for j in ea.pick_details(jobs, DETAILS, known):
        if _refused or not (j["url"] or "").startswith(prefix + "/"):
            break
        await _gate.wait(settings.workday_gap_seconds)
        resp = await http.get(api + j["url"][len(prefix):], headers={"Accept": "application/json"})
        if resp.status_code in (401, 403, 429, 503):
            _refused = True
            break
        if resp.status_code == 200:
            ea.apply_detail(j, resp.json().get("jobPostingInfo") or {})
            read += 1
    return read


async def _record(pool, board: dict, found: list, http, guard) -> None:
    from src.pgpipe import enrich_adverts as ea
    from src.pgpipe import enrich_common as ec
    from src.pgpipe import enrich_load as el

    slug = board["company_slug"]
    jobs = [ea.job(j.title, j.locations or [], url=j.url) for j in found]
    if not jobs or (guard and await guard.refresh()):
        return
    read = 0
    if not _refused and due(board["board_slug"], date.today()):
        try:
            # roles whose pay is already known wait, so each turn reads something new
            known = {r["role_family"] for r in await pool.fetch(
                "select distinct role_family from crawler.company_pay where company_slug=$1 and source='advert'"
                " and as_of > current_date - 180", slug)}
            async with asyncio.timeout(BUDGET_SECONDS / 2):
                read = await _details(board, jobs, http, known)
        except Exception as exc:  # noqa: BLE001 - keep the counts; adverts already read stay in `jobs`
            log.warning("workday.adverts_failed", error=type(exc).__name__)
    row = await pool.fetchrow("select name, website from crawler.company where slug=$1", slug)
    if row is None:
        return
    con = sqlite3.connect(":memory:")
    try:
        con.executescript(ec.SCHEMA)
        ea.write(con, board, ea.extract({**board, "company": row["name"], "domain": ec.registrable(row["website"])}, jobs))
        data = el.aggregate([con])
    finally:
        con.close()
    async with pool.acquire() as conn, conn.transaction():
        await conn.executemany(_HIRING, data["company_hiring"])
        for t in ("pay", "interview"):
            await conn.executemany(el.SQL[f"company_{t}"] + _NEWER.format(t=t), data[f"company_{t}"])
        room = ec.MAX_CONTACTS - await conn.fetchval("select count(*) from crawler.company_contact where company_slug=$1", slug)
        contacts = [c for c in data["company_contact"] if c[1]][: max(room, 0)]
        await conn.executemany(el._CONTACT.format(target="(company_slug,email) where email is not null"), contacts)
    log.info("workday.extras", hiring=len(data["company_hiring"]), adverts=read, pay=len(data["company_pay"]),
             interviews=len(data["company_interview"]), contacts=len(contacts))


async def record_extras(pool, board: dict, found: list, http, guard=None) -> None:
    """Best effort: a problem here must never fail the board, whose jobs are already saved."""
    if os.environ.get("PGPIPE_WORKDAY_EXTRAS", "1") == "0":
        return
    try:
        async with asyncio.timeout(BUDGET_SECONDS):
            await _record(pool, board, found, http, guard)
    except Exception as exc:  # noqa: BLE001 - only the type: database messages can quote a contact
        log.warning("workday.extras_failed", error=type(exc).__name__)
