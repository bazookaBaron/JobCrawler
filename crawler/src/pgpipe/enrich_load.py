"""Load local enrichment SQLite files into the crawler.company_* tables.

Usage: python -m src.pgpipe.enrich_load [--dry-run] a.db b.db ...
DSN from LOCAL_DATABASE_URL, or DATABASE_URL in the file named by ENRICH_ENV_FILE.
Prints counts only: contact values must never reach a log.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import statistics
import sys
from collections import Counter, defaultdict
from datetime import date

import asyncpg

from src.pgpipe.enrich_common import hires_for_from_title

MAX_CONTACTS = 10
MAX_DB_MB = int(os.environ.get("MAX_DB_MB", "420"))
KIND_RANK = {"tech_recruiter": 0, "talent": 1, "campus": 2, "hr": 3, "hr_head": 4}

# Annual full-time floors: anything lower is a monthly/hourly figure read as a year, or a stipend.
PAY_FLOOR = {"USD": 15_000, "EUR": 14_000, "GBP": 15_000, "CHF": 40_000, "PLN": 45_000, "CZK": 250_000, "DKK": 250_000,
             "NOK": 300_000, "SEK": 250_000, "RON": 40_000, "HUF": 3_000_000, "INR": 150_000}


def plausible(cur: str, lo: float, hi: float) -> bool:
    if hi > 4 * lo or lo < PAY_FLOOR.get(cur, 0):
        return False
    return cur not in ("USD", "EUR", "GBP", "CHF") or hi <= 1_250_000


def _dsn() -> str:
    if dsn := os.environ.get("LOCAL_DATABASE_URL"):
        return dsn
    with open(os.environ["ENRICH_ENV_FILE"], encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if line.startswith("DATABASE_URL="):
                return line.split("=", 1)[1].strip().strip("'\"")
    raise SystemExit("no database URL")


def _day(v: str | None) -> date | None:
    try:
        return date.fromisoformat((v or "")[:10])
    except ValueError:
        return None


def _open(path) -> tuple[sqlite3.Connection, bool]:
    """A path is opened read-only; an already open connection is used as is and left open."""
    if isinstance(path, sqlite3.Connection):
        return path, False
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True), True


def advert_roles(paths: list) -> dict[tuple[str, str], set[str]]:
    out = defaultdict(set)
    for path in paths:
        db, owned = _open(path)
        if db.execute("select 1 from sqlite_master where name='contact_role'").fetchone():
            for s, e, f in db.execute("select company_slug,email,role_family from contact_role"):
                out[(s, e.lower())].add(f)
        if owned:
            db.close()
    return out


def aggregate(paths: list, role_paths: list = ()) -> dict[str, list[tuple]]:
    contacts: dict[tuple, tuple] = {}
    pay, steps, hiring = defaultdict(list), defaultdict(list), {}
    averages = []
    for path in paths:
        db, owned = _open(path)
        have = {r[0] for r in db.execute("select name from sqlite_master where type='table'")}
        if "contact" in have:
            for r in db.execute("select company_slug,email,name,title,phone,linkedin_url,contact_kind,hr_role,"
                                "country,source,source_url,confidence,seen_at from contact"):
                key = (r[0], (r[1] or r[5] or "").lower())
                old = contacts.get(key)
                if key[1] and (old is None or (r[11] or 0) > (old[11] or 0)):
                    contacts[key] = (r[0], r[1].lower() if r[1] else None, *r[2:12], _day(r[12]))
        if "pay_sample" in have:
            for s, f, c, y, lv, cur, lo, hi, src in db.execute(
                    "select company_slug,role_family,country,yoe_band,level,currency,pay_min,pay_max,source from pay_sample"):
                lo, hi = lo or hi, hi or lo
                if lo and c and cur and plausible(cur, lo, hi):
                    pay[(s, f, c, y or "", lv or "", cur, src)].append((lo, hi))
        if "pay_agg" in have:
            for r in db.execute("select company_slug,role_family,country,yoe_band,level,currency,pay_low,pay_median,"
                                "pay_high,samples,source from pay_agg"):
                if r[6] >= PAY_FLOOR.get(r[5], 0) and r[8] <= 100_000_000:
                    averages.append((*r[:6], *(round(x) for x in r[6:9]), r[9], r[10], date.today()))
        if "interview_sample" in have:
            for s, f, n, st, src in db.execute("select company_slug,role_family,rounds,steps,source from interview_sample"):
                steps[(s, f, src)].append((n, st or ""))
        if "hiring" in have:
            for s, f, c, n, lv in db.execute("select company_slug,role_family,country,open_jobs,levels from hiring"):
                if c:
                    hiring[(s, f, c)] = (n, sorted({x for x in (lv or "").split(",") if x}))
        if owned:
            db.close()
    today = date.today()
    roles = advert_roles([*paths, *role_paths])
    by_co = defaultdict(list)
    for row in contacts.values():
        by_co[row[0]].append(row)
    out_c = []
    for rows in by_co.values():
        rows.sort(key=lambda r: (KIND_RANK.get(r[7], 9), -(r[11] or 0)))
        out_c += [(*r, sorted(set(hires_for_from_title(r[3])) | roles.get((r[0], r[1]), set())) or None)
                  for r in rows[:MAX_CONTACTS]]
    out_p = [(*k[:6], round(min(a for a, _ in v)), round(statistics.median((a + b) / 2 for a, b in v)),
              round(max(b for _, b in v)), len(v), k[6], today) for k, v in pay.items()] + averages
    out_i = []
    for (s, f, src), v in steps.items():
        ns = [n for n, _ in v if n]
        best = Counter(st for _, st in v if st).most_common(1)
        if ns or best:
            out_i.append((s, f, Counter(ns).most_common(1)[0][0] if ns else None,
                          best[0][0].split(",") if best else [], len(v), src, today))
    out_h = [(*k, *v, today) for k, v in hiring.items()]
    return {"company_contact": out_c, "company_pay": out_p, "company_interview": out_i, "company_hiring": out_h}


SQL = {
    "company_pay": """insert into crawler.company_pay values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
        on conflict (company_slug,role_family,country,yoe_band,level,currency,source) do update set
        pay_low=excluded.pay_low,pay_median=excluded.pay_median,pay_high=excluded.pay_high,samples=excluded.samples,as_of=excluded.as_of""",
    "company_interview": """insert into crawler.company_interview values ($1,$2,$3,$4,$5,$6,$7)
        on conflict (company_slug,role_family,source) do update set rounds=excluded.rounds,steps=excluded.steps,
        samples=excluded.samples,as_of=excluded.as_of""",
    "company_hiring": """insert into crawler.company_hiring values ($1,$2,$3,$4,$5,$6)
        on conflict (company_slug,role_family,country) do update set open_jobs=excluded.open_jobs,levels=excluded.levels,as_of=excluded.as_of""",
}
# outreach_status is never overwritten: it holds the owner's own do-not-contact marks.
_CONTACT = """insert into crawler.company_contact (company_slug,email,name,title,phone,linkedin_url,contact_kind,hr_role,
    country,source,source_url,confidence,seen_at,hires_for) values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
    on conflict {target} do update set name=coalesce(excluded.name,company_contact.name),
    title=coalesce(excluded.title,company_contact.title),phone=coalesce(excluded.phone,company_contact.phone),
    confidence=excluded.confidence,seen_at=excluded.seen_at,
    hires_for=coalesce(excluded.hires_for,company_contact.hires_for)"""
_COMPANY_ROLES = """update crawler.company_contact c set company_hires_for=h.f from (
    select company_slug, (array_agg(role_family order by n desc, role_family))[1:5] f from (
      select company_slug, role_family, sum(open_jobs) n from crawler.company_hiring
      where role_family <> 'other' group by 1,2) x group by 1) h
    where h.company_slug=c.company_slug and c.company_hires_for is distinct from h.f"""


async def _run(paths: list[str], dry: bool, role_paths: list[str]) -> None:
    data = aggregate(paths, role_paths)
    conn = await asyncpg.connect(_dsn(), statement_cache_size=0, timeout=30, command_timeout=300)
    try:
        slugs = {r[0] for r in await conn.fetch("select slug from crawler.company")}
        data = {t: [r for r in rows if r[0] in slugs] for t, rows in data.items()}
        counts = {t: len(rows) for t, rows in data.items()}
        size = await conn.fetchval("select pg_database_size(current_database())") / 1e6
        if not dry:
            if size > MAX_DB_MB:
                raise SystemExit("database over size limit; nothing loaded")
            async with conn.transaction():
                c = data["company_contact"]
                await conn.executemany(_CONTACT.format(target="(company_slug,email) where email is not null"), [r for r in c if r[1]])
                await conn.executemany(_CONTACT.format(target="(company_slug,linkedin_url) where email is null"), [r for r in c if not r[1]])
                for t, sql in SQL.items():
                    await conn.executemany(sql, data[t])
                await conn.execute(_COMPANY_ROLES)
        after = await conn.fetchval("select pg_database_size(current_database())") / 1e6
        print(json.dumps({"dry_run": dry, "rows": counts, "db_mb_before": round(size), "db_mb_after": round(after)}))
    finally:
        await conn.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("db", nargs="+")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--roles", nargs="*", default=[], help="DBs read only for advert roles of contacts")
    a = ap.parse_args()
    try:
        asyncio.run(_run(a.db, a.dry_run, a.roles))
    except Exception as exc:  # asyncpg messages can contain row values
        print(f"load failed: {type(exc).__name__}", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
