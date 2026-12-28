"""Weekly history for the /market pages: report_weekly.report -> public.market_past.

The report crawls another sample than the job index (fewer boards, jobs of any age), so
these rows are never joined to market_day / market_week. `rows_of` is pure; `backfill`
does the database work and replaces every week it reads, so a re-run gives the same rows.

`part` says which weeks may be compared; the way jobs were counted changed twice:
  1  up to the week of 9 Nov 2026
  2  from 23 Nov 2026: Workday lists stopped at jobs 15 days old. Greenhouse adverts lost
     their text on 28 Nov, so remote share and pay are left empty for the week of 23 Nov:
     inside a part every column is comparable.
  3  after the fix: weeks whose report says how many jobs each source gave.
The weeks in which the way of counting changed belong to no part and are left out.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta

from src.pgpipe.country import _EU_ISO_ALL
from src.pgpipe.market_roles import match_title

CUT_WEEK = date(2026, 11, 16)  # Workday lists were cut short from 22 Nov 2026
TEXT_LOST_WEEK = date(2026, 11, 23)
MIN_DAYS = 5  # of 7: fewer days give no fair weekly average
MIN_OPEN = 5
MIN_PAY = 30  # adverts that state pay; the site shows no pay below this either
COLS = ("days", "open", "new", "remote_share", "pay_usd_p50", "pay_n", "part")

_READ = """
SELECT week_start, days_covered,
       jsonb_path_exists(coverage, '$.latest.by_monitor.workday.jobs') AS fixed,
       (geography -> 'cross' -> 'profile|country')::text AS roles,
       (geography -> 'country')::text AS countries
FROM report_weekly.report ORDER BY week_start"""


def region(iso: str | None) -> str | None:
    if iso in ("US", "IN"):
        return iso
    return "EU" if iso in _EU_ISO_ALL else None


def parts(weeks: list[tuple[date, bool]]) -> dict[date, int]:
    """(Monday, counted the fixed way) -> part; a week without a part is left out."""
    out: dict[date, int] = {}
    before: bool | None = None
    for week, fixed in sorted(weeks):
        if fixed:
            if before is not False:  # the first fixed week also holds days of the old way
                out[week] = 3
        elif week != CUT_WEEK:
            out[week] = 1 if week < CUT_WEEK else 2
        before = fixed
    return out


def rows_of(week: date, days: int, part: int, roles: list[dict], countries: list[dict]) -> list:
    """One report week -> table rows. Merged cells (Europe, two report roles on one of
    ours) add up; a median cannot be added up, so they carry no pay."""
    cells: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for r in roles:
        where = region(r.get("b"))
        role = match_title(str(r.get("a") or "").replace("-", " ")).role
        if where and role:
            cells[(where, role.slug)].append(r)
    for r in countries:
        where = region(r.get("bucket"))
        if where:
            cells[(where, "*")].append(r)

    text = week != TEXT_LOST_WEEK
    out = []
    for (country, role), group in sorted(cells.items()):
        jobs = sum(r.get("jobs") or 0 for r in group)
        if round(jobs) < MIN_OPEN:
            continue
        remote = pay = n = None
        if text and all(r.get("remote_pct") is not None for r in group):
            remote = round(
                sum(r["remote_pct"] * (r.get("jobs") or 0) for r in group) / jobs / 100, 4
            )
        one = group[0]
        # the whole market mixes every kind of job: its middle pay says nothing
        single = text and role != "*" and country != "EU" and len(group) == 1
        if single and (one.get("salary_n") or 0) >= MIN_PAY and one.get("salary_median_usd"):
            pay, n = round(one["salary_median_usd"]), round(one["salary_n"])
        new = round(sum(r.get("new") or 0 for r in group))
        out.append((week, country, role, days, round(jobs), new, remote, pay, n, part))
    return out


async def backfill(conn, today: date | None = None, dry_run: bool = False) -> dict:
    today = today or datetime.now(UTC).date()
    found = await conn.fetch(_READ)
    part_of = parts([(r["week_start"], r["fixed"]) for r in found])
    rows, used = [], []
    for r in found:
        week = r["week_start"]
        done = week + timedelta(days=7) <= today
        if week not in part_of or not done or r["days_covered"] < MIN_DAYS:
            continue
        used.append(week)
        rows += rows_of(
            week,
            r["days_covered"],
            part_of[week],
            json.loads(r["roles"] or "[]"),
            json.loads(r["countries"] or "[]"),
        )
    summary = {
        "weeks_read": len(found),
        "weeks_used": {str(w): part_of[w] for w in used},
        "rows": len(rows),
        "roles": len({r[2] for r in rows} - {"*"}),
        "with_pay": sum(1 for r in rows if r[7] is not None),
    }
    if dry_run:
        return summary
    if not await conn.fetchval("SELECT to_regclass('public.market_past') IS NOT NULL"):
        print("market-backfill: the table does not exist; nothing written")
        return {**summary, "skipped": "no table"}
    async with conn.transaction():
        await conn.execute(
            "DELETE FROM public.market_past WHERE week = ANY($1::date[])",
            [r["week_start"] for r in found],
        )
        names = ("week", "country", "role", *COLS)
        await conn.execute(
            f"INSERT INTO public.market_past ({', '.join(names)}) SELECT {', '.join(names)}"
            " FROM jsonb_populate_recordset(NULL::public.market_past, $1::text::jsonb)",
            json.dumps([dict(zip(names, r, strict=True)) for r in rows], default=str),
        )
    return {**summary, "written": True}
