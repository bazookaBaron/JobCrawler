"""Weekly report -> market_past rows: what may be compared, what is added up, what stays unknown."""

from __future__ import annotations

import asyncio
import json
from datetime import date, timedelta

from src.pgpipe import market_past as mp

OCT = date(2026, 10, 12)


def cell(a, b, jobs, new=1, remote=20.0, pay=None, n=0):
    return {
        "a": a,
        "b": b,
        "jobs": jobs,
        "new": new,
        "remote_pct": remote,
        "salary_median_usd": pay,
        "salary_n": n,
    }


def rows(roles, week=OCT, countries=()):
    got = mp.rows_of(week, 7, 1, list(roles), list(countries))
    return {(r[1], r[2]): dict(zip(mp.COLS, r[3:], strict=True)) for r in got}


def test_parts_leave_out_the_weeks_where_counting_changed():
    mondays = [date(2026, 11, 9) + timedelta(days=7 * i) for i in range(10)]
    fixed_from = date(2026, 12, 28)
    got = mp.parts([(w, w >= fixed_from) for w in mondays])
    assert got[date(2026, 11, 9)] == 1
    assert mp.CUT_WEEK not in got and fixed_from not in got
    assert got[date(2026, 11, 23)] == got[date(2026, 12, 21)] == 2
    assert got[date(2027, 1, 4)] == got[date(2027, 1, 11)] == 3
    # the old weeks have been deleted: the first one left is an ordinary fixed week
    assert mp.parts([(date(2027, 6, 7), True)]) == {date(2027, 6, 7): 3}


def test_europe_and_merged_roles_add_up_without_pay():
    got = rows(
        [
            cell("data-analyst", "DE", 30, new=3, remote=10.0, pay=70000, n=90),
            cell("data-analyst", "GB", 10, new=2, remote=50.0, pay=80000, n=90),
            cell("data-analyst", "CA", 500),
            cell("machine-learning-engineer", "US", 40, pay=200000, n=50),
            cell("ml-engineer", "US", 60, pay=100000, n=50),
        ]
    )
    assert got[("EU", "data-analyst")] == {
        "days": 7,
        "open": 40,
        "new": 5,
        "remote_share": 0.2,
        "pay_usd_p50": None,
        "pay_n": None,
        "part": 1,
    }
    ml = got[("US", "machine-learning-engineer")]
    assert ml["open"] == 100 and ml["pay_usd_p50"] is None
    assert len(got) == 2


def test_pay_needs_enough_readings_and_unknown_stays_empty():
    got = rows(
        [
            cell("data-analyst", "US", 300, pay=90000, n=30),
            cell("software-engineer", "US", 300, pay=90000, n=29, remote=None),
            cell("product-manager", "US", 4),
            cell("other", "US", 900),
        ]
    )
    assert (got[("US", "data-analyst")]["pay_usd_p50"], got[("US", "data-analyst")]["pay_n"]) == (
        90000,
        30,
    )
    se = got[("US", "software-engineer")]
    assert se["pay_usd_p50"] is None and se["remote_share"] is None
    assert set(got) == {("US", "data-analyst"), ("US", "software-engineer")}


def test_week_with_mixed_text_has_counts_only():
    got = rows([cell("data-analyst", "US", 300, pay=90000, n=80)], week=mp.TEXT_LOST_WEEK)
    r = got[("US", "data-analyst")]
    assert r["open"] == 300 and r["remote_share"] is None and r["pay_usd_p50"] is None


def test_whole_market_row_per_country():
    c = [
        {
            "bucket": b,
            "jobs": j,
            "new": 2,
            "remote_pct": 5.0,
            "salary_n": 900,
            "salary_median_usd": 60000,
        }
        for b, j in (("US", 1000), ("FR", 200), ("PL", 100))
    ]
    got = rows([], countries=c)
    assert got[("US", "*")]["open"] == 1000 and got[("US", "*")]["pay_usd_p50"] is None
    assert got[("EU", "*")]["open"] == 300


class FakeConn:
    def __init__(self, found, table=True):
        self.found, self.table, self.calls = found, table, []

    async def fetch(self, sql, *a):
        return self.found

    async def fetchval(self, sql, *a):
        return self.table

    async def execute(self, sql, *a):
        self.calls.append(("execute", a))

    def transaction(self):
        class T:
            async def __aenter__(self): ...
            async def __aexit__(self, *a): ...

        return T()


def week(day, days=7, fixed=False):
    return {
        "week_start": day,
        "days_covered": days,
        "fixed": fixed,
        "countries": None,
        "roles": json.dumps([cell("data-analyst", "US", 300)]),
    }


def test_backfill_uses_finished_full_weeks_only():
    found = [
        week(date(2026, 10, 5), days=2),
        week(OCT),
        week(mp.CUT_WEEK),
        week(date(2026, 12, 21)),
        week(date(2026, 12, 28)),
    ]
    conn = FakeConn(found)
    got = asyncio.run(mp.backfill(conn, today=date(2026, 12, 28)))
    assert got["weeks_used"] == {"2026-10-12": 1, "2026-12-21": 2} and got["rows"] == 2
    assert conn.calls[0][1][0] == [r["week_start"] for r in found]  # every week read is replaced
    assert [r["week"] for r in json.loads(conn.calls[1][1][0])] == ["2026-10-12", "2026-12-21"]


def test_dry_run_and_missing_table_write_nothing():
    for conn, dry in ((FakeConn([week(OCT)]), True), (FakeConn([week(OCT)], table=False), False)):
        got = asyncio.run(mp.backfill(conn, today=date(2026, 12, 28), dry_run=dry))
        assert got["rows"] == 1 and "written" not in got and conn.calls == []
