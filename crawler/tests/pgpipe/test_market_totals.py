"""Market totals: merged index -> rows of the data contract. No network; the
database is a fake that records the SQL."""

from __future__ import annotations

import asyncio
import gzip
import json
import math
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from src.pgpipe import cli
from src.pgpipe import job_index as ji
from src.pgpipe import market_totals as mt

NOW = 1_800_000_000
DAY = 86400
BUILT = datetime.fromtimestamp(NOW, UTC)


def job(
    n,
    title="Software Engineer",
    company="acme",
    country="US",
    board="b1",
    posted=NOW - DAY,
    first=NOW - 2 * DAY,
    facts=None,
    url=None,
):
    return mt.Job(
        url or f"https://x.example/{n}",
        title,
        company,
        company.title(),
        country,
        posted,
        first,
        board,
        dict(facts or {}),
    )


def by_key(rows):
    return {(r["country"], r["role"]): r for r in rows}


def engineers(n, companies=12, **kw):
    return [job(i, company=f"c{i % companies}", **kw) for i in range(n)]


# --- keys, companies, small roles -----------------------------------------------------------


def test_keys_distinct_companies_and_thin_roles():
    jobs = [
        *[job(i, company="acme") for i in range(3)],
        *[job(i + 10, "Senior Software Engineer", "beta") for i in range(3)],
        *[job(i + 20, "Accountant", "acme") for i in range(4)],  # under 5: no daily row
        job(30, "Wizard of Light", "gamma"),  # unmapped: only under '*'
        job(31, "Registered Nurse", "acme", "IN"),
    ]
    t = mt.compute(jobs, None, {"b1"}, BUILT)
    day, now = by_key(t.days), by_key(t.now)
    assert (day["US", "*"]["open"], day["US", "*"]["companies"]) == (11, 3)
    assert (
        day["US", "software-engineer"]["open"],
        day["US", "software-engineer"]["companies"],
    ) == (6, 2)
    assert day["US", "field:software"]["companies"] == 2
    assert ("US", "accountant") not in day and ("US", "accountant") in now
    assert day["US", "field:finance"]["open"] == 4
    assert day["EU", "*"]["open"] == 0 and day["IN", "field:healthcare"]["open"] == 1
    assert (
        t.run["unmapped"] == 1
        and t.run["jobs"] == 12
        and t.unmapped_titles == [("wizard of light", 1)]
    )
    assert (
        now["US", "*"]["kind"] == "all"
        and now["US", "field:software"]["label"] == "Software engineering"
    )
    assert now["US", "software-engineer"]["field"] == "software"


def test_first_run_has_no_comparison():
    t = mt.compute(engineers(10), None, {"b1"}, BUILT)
    assert all((r["new"], r["closed"], r["lfl_now"], r["lfl_prev"]) == (0, 0, 0, 0) for r in t.days)
    assert "new_companies" not in by_key(t.now)["US", "*"]["stats"]
    assert t.intraday is False and t.run["boards_both"] == 0


# --- new / closed / like for like ----------------------------------------------------------


def test_new_closed_and_lfl_ignore_added_failed_and_boardless():
    previous = [
        job(1, board="ok"),
        job(2, board="ok"),
        job(3, board="ok", posted=NOW - 20 * DAY),  # aged out, not closed
        job(4, board="ok", posted=None, first=NOW - 3 * DAY),  # undated, recent: closed
        job(5, board="ok", posted=None, first=NOW - 40 * DAY),  # undated, old: not counted
        job(6, board="down"),
        job(7, board="down"),  # board failed now
        job(8, board=None),  # LinkedIn
    ]
    current = [
        job(1, board="ok"),
        job(9, board="ok", company="fresh"),  # new, and a company new to the role
        job(10, board="added"),
        job(11, board="added"),  # newly added board
        job(6, board="down"),  # carried row
        job(12, board=None),
        job(13, board=None),  # new LinkedIn results
    ]
    t = mt.compute(
        current, previous, {"ok", "added"}, BUILT, datetime.fromtimestamp(NOW - DAY, UTC)
    )
    r = by_key(t.days)["US", "*"]
    assert r["new"] == 1
    assert r["closed"] == 2  # 2 and 4
    assert (r["lfl_now"], r["lfl_prev"]) == (2, 5)  # board "ok" only
    assert t.run["boards_both"] == 1 and t.run["boards_answered"] == 2
    started = by_key(t.now)["US", "software-engineer"]["stats"]["new_companies"]
    assert started == {"n": 1, "top": [{"slug": "fresh", "name": "Fresh", "n": 1}]}


def test_same_day_is_flagged():
    t = mt.compute(engineers(5), engineers(5), {"b1"}, BUILT, BUILT)
    assert t.intraday is True


# --- pay -----------------------------------------------------------------------------------


def pay_jobs(n=40, companies=10, lo=100_000, hi=120_000, cur="USD", **kw):
    return [
        job(
            i,
            company=f"c{i % companies}",
            facts={"p": [lo + i * 100, hi + i * 100, cur], "d": 1},
            **kw,
        )
        for i in range(n)
    ]


def test_pay_passes_the_rules():
    now = by_key(mt.compute(pay_jobs(), None, set(), BUILT).now)["US", "software-engineer"]
    pay = now["stats"]["pay"]
    assert (pay["cur"], pay["n"], pay["companies"]) == ("USD", 40, 10)
    assert pay["p25"] < pay["p50"] < pay["p75"] and now["pay_p50"] == pay["p50"] == 111_950


@pytest.mark.parametrize(
    "jobs",
    [
        pay_jobs(29),  # too few samples
        pay_jobs(40, companies=9),  # too few companies
        pay_jobs(40, cur="EUR"),  # not the main currency
        pay_jobs(40, lo=20, hi=30),  # hourly figures
        pay_jobs(40, lo=50_000, hi=400_000),  # range too wide to mean anything
    ],
    ids=["samples", "companies", "currency", "bounds", "ratio"],
)
def test_thin_or_bad_pay_is_unknown(jobs):
    now = by_key(mt.compute(jobs, None, set(), BUILT).now)["US", "software-engineer"]
    assert now["pay_p50"] is None and "pay" not in now["stats"]


def test_one_dominant_company_is_capped_not_dropped():
    samples = [("big", 200_000 + i) for i in range(500)] + [
        (f"c{i}", 100_000) for i in range(9) for _ in range(5)
    ]
    pay = mt.pay_stats(samples)
    # 45 others: at most 11 of 56 samples (19.6%) may be the big company
    assert pay == {"n": 56, "companies": 10, "p25": 100_000, "p50": 100_000, "p75": 100_000}
    assert pay == mt.pay_stats(samples[::-1])  # deterministic
    # capping leaves fewer than 30 samples -> unknown
    assert mt.pay_stats([("big", 1.0)] * 100 + [(f"c{i}", 1.0) for i in range(9)]) is None


def test_skill_pay_needs_the_same_sample_and_is_left_out_for_fields():
    jobs = pay_jobs(40)
    for j in jobs:
        j.facts["s"] = ["Python"]
    jobs[0].facts["s"] = ["Python", "Rust"]
    now = by_key(mt.compute(jobs, None, set(), BUILT).now)
    top = now["US", "software-engineer"]["stats"]["skills"]
    assert top["n"] == 40 and top["top"][0]["pay_n"] == 40 and top["top"][0]["pay_p50"]
    assert top["top"][1] == {"k": "Rust", "n": 1}
    for key in ("*", "field:software"):
        assert now["US", key]["stats"]["skills"]["top"][0] == {"k": "Python", "n": 40}


# --- contract key names --------------------------------------------------------------------


def test_contract_key_names_and_shares():
    facts = {
        "d": 1,
        "m": "remote",
        "t": "full_time",
        "c": "Austin",
        "y": 1,
        "s": ["Python"],
        "v": 1,
        "g": 1,
        "a": 1,
        "p": [100_000, 120_000, "USD"],
    }
    jobs = [
        job(
            i,
            "Senior Software Engineer" if i % 2 else "Software Engineer",
            f"c{i % 12}",
            facts=facts if i < 30 else {"d": 1, "y": 7, "v": 0},
        )
        for i in range(40)
    ]
    jobs += [job(100 + i, "Backend Engineer") for i in range(5)]
    t = mt.compute(
        jobs,
        [job(999, company="old")],
        {"b1"},
        BUILT,
        datetime.fromtimestamp(NOW - DAY, UTC),
    )
    now = by_key(t.now)["US", "software-engineer"]
    stats = now["stats"]
    assert set(stats) == {
        "levels",
        "exp",
        "modes",
        "types",
        "skills",
        "cities",
        "companies",
        "new_companies",
        "titles",
        "pay",
        "fresh",
        "weekdays",
        "top5_share",
        "visa",
        "degree",
        "ai",
        "related",
    }
    assert set(t.days[0]) == {
        "country",
        "role",
        "open",
        "new",
        "closed",
        "companies",
        "remote",
        "lfl_now",
        "lfl_prev",
    }
    assert set(t.run) == {
        "built_at",
        "boards_answered",
        "boards_both",
        "jobs",
        "unmapped",
        "desc_known",
        "pay_known",
        "level_unknown",
    }
    assert stats["levels"] == [{"k": "senior", "n": 20}, {"k": "unknown", "n": 20}]
    assert stats["exp"] == {
        "n": 40,
        "median": 1,
        "bands": [{"k": "0-2", "n": 30}, {"k": "6-9", "n": 10}],
    }
    assert stats["modes"] == {"remote": 30, "hybrid": 0, "onsite": 0, "unknown": 10}
    assert set(stats["types"]) == {"full_time", "part_time", "contract", "internship", "unknown"}
    assert stats["cities"] == [{"k": "Austin", "n": 30}]
    assert set(stats["companies"][0]) == {"slug", "name", "n"} and len(stats["companies"]) == 12
    assert stats["titles"][0] == {"k": "Senior Software Engineer", "n": 20}
    assert set(stats["pay"]) == {"cur", "n", "companies", "p25", "p50", "p75", "by_exp"}
    assert set(stats["pay"]["by_exp"][0]) == {"k", "n", "p25", "p50", "p75"}
    assert stats["fresh"] == {"known": 40, "d1": 40, "d3": 40, "d7": 40}
    assert sum(stats["weekdays"]) == 40 and len(stats["weekdays"]) == 7
    assert stats["visa"] == {"n": 40, "yes": 30, "no": 10}
    assert stats["degree"] == {"n": 40, "required": 30} and stats["ai"] == {"n": 40, "yes": 30}
    assert stats["related"] == [{"role": "backend-engineer", "label": "Backend Engineer"}]
    assert now["remote_share"] == 0.75 and now["entry_share"] == 0.75


def test_unknown_blocks_are_left_out():
    now = by_key(mt.compute([job(i, posted=None) for i in range(5)], None, set(), BUILT).now)[
        "US", "*"
    ]
    assert set(now["stats"]) == {"levels", "companies", "top5_share", "titles", "groups"}
    assert (now["remote_share"], now["entry_share"], now["pay_cur"]) == (None, None, None)


@pytest.mark.parametrize("stated,share", [(19, None), (20, 0.25), (40, 0.25)])
def test_entry_share_agrees_with_the_years_bars(stated, share):
    jobs = [job(i, facts={"y": 1 if i % 4 == 0 else 5}) for i in range(stated)]
    jobs += [job(100 + i, "Junior Software Engineer") for i in range(30)]  # no years: not counted
    now = by_key(mt.compute(jobs, None, set(), BUILT).now)["US", "software-engineer"]
    exp = now["stats"]["exp"]
    assert exp["n"] == stated and now["entry_share"] == share
    if share is not None:
        assert share == next(b["n"] for b in exp["bands"] if b["k"] == "0-2") / exp["n"]


# --- from a merged work folder -------------------------------------------------------------


def line(url, board="b1", seen=NOW, facts=None, **kw):
    row = {
        "url": url,
        "title": "Software Engineer",
        "company_slug": "acme",
        "location": "Austin, TX",
        "country": "US",
        "source": "greenhouse",
        "posted_at": NOW - DAY,
        "seen": seen,
        "board": board,
        **kw,
    }
    return {**row, "f": facts} if facts else row


def merged(tmp_path: Path, lines, previous=None, now=NOW) -> Path:
    work = tmp_path / "work"
    (work / "shards").mkdir(parents=True, exist_ok=True)
    with gzip.open(work / "shards" / "shard-1-0.jsonl.gz", "wt", encoding="utf-8") as fh:
        fh.writelines(json.dumps(x) + "\n" for x in lines)
    if previous is not None:
        ji.build_sqlite(previous[0], work / "previous.sqlite", previous[1])
    (work / "previous.json").write_text(
        json.dumps({"rows": 1} if previous else None), encoding="utf-8"
    )
    ji.merge(work, {}, now)
    return work


def answered(slug):
    return {"board_slug": slug, "board_url": f"https://b.example/{slug}", "partial": False}


def old_row(url, board="b1"):
    return {
        **{c: None for c in ji._COLS},
        "url": url,
        "title": "Software Engineer",
        "company_slug": "acme",
        "country": "US",
        "posted_at": NOW - 2 * DAY,
        "first_seen": NOW - 2 * DAY,
        "last_seen": NOW - DAY,
        "board_slug": board,
    }


def test_from_a_merged_folder_with_a_previous_index_without_job_facts(tmp_path):
    work = merged(
        tmp_path,
        [line("u1", facts={"d": 1, "m": "remote"}), line("u2"), answered("b1")],
        ([old_row("u2"), old_row("u3"), old_row("u9", "failed")], "2027-01-13T08:00:00Z"),
    )
    con = sqlite3.connect(work / "previous.sqlite")
    assert not con.execute("SELECT 1 FROM sqlite_master WHERE name = 'job_facts'").fetchone()
    con.close()
    t = mt.build(work)
    r = by_key(t.days)["US", "*"]
    assert (r["open"], r["new"], r["closed"], r["remote"], r["lfl_now"], r["lfl_prev"]) == (
        3,
        1,
        1,
        1,
        2,
        2,
    )
    assert t.run["desc_known"] == 1


def test_an_unmerged_folder_is_refused(tmp_path):
    with pytest.raises(ji.JobIndexError):
        mt.build(tmp_path)


# --- writer (fake database) -----------------------------------------------------------------


class _Tx:
    def __init__(self, db):
        self.db = db

    async def __aenter__(self):
        self.db.log.append(("BEGIN", ()))

    async def __aexit__(self, exc_type, *_):
        self.db.log.append(("ROLLBACK" if exc_type else "COMMIT", ()))
        return False


class FakeConn:
    def __init__(self, tables=4, size=1000, recent=(), kept=()):
        self.tables, self.size, self.recent, self.kept = tables, size, list(recent), list(kept)
        self.log: list[tuple[str, tuple]] = []

    def transaction(self):
        return _Tx(self)

    async def fetchval(self, sql, *args):
        return self.tables if "to_regclass(t) IS NOT NULL" in sql else self.size

    async def fetch(self, sql, *args):
        self.log.append((sql, args))
        return self.kept if "new_companies" in sql else self.recent

    async def execute(self, sql, *args):
        self.log.append((sql, args))

    async def executemany(self, sql, rows):
        self.log.append((sql, tuple(rows)))

    def find(self, start):
        return next((sql, args) for sql, args in self.log if sql.strip().startswith(start))


def totals(previous_built=None, previous=None):
    return mt.compute(pay_jobs(), previous, {"b1"}, BUILT, previous_built)


def write(conn, t):
    return asyncio.run(mt.write(conn, t))


def test_missing_tables_write_nothing(capsys):
    conn = FakeConn(tables=0)
    assert write(conn, totals()) == {"skipped": "no tables"} and conn.log == []
    assert "do not exist" in capsys.readouterr().out


def test_write_is_one_transaction_and_schema_qualified(capsys):
    past = {
        "country": "US",
        "role": "*",
        "new7": 7,
        "closed7": 2,
        "days": 4,
        "ratios": 3,
        "log_sum": math.log(1.1),
    }
    conn = FakeConn(recent=[past])
    t = totals()
    out = write(conn, t)
    sqls = [s for s, _ in conn.log]
    assert sqls[0] == "BEGIN" and sqls[-1] == "COMMIT" and sqls.count("BEGIN") == 1
    for sql in sqls[1:-1]:
        assert sql.count("market_") == sql.count("public.market_")
    assert "ON CONFLICT (day) DO UPDATE" in conn.find("INSERT INTO public.market_run")[0]
    assert "new = EXCLUDED.new" in conn.find("INSERT INTO public.market_day")[0]
    deletes = [s for s in sqls if s.startswith("DELETE FROM public.market_day")]
    assert len(deletes) == 2 and sqls.index(deletes[0]) < sqls.index(
        conn.find("INSERT INTO public.market_day")[0]
    )
    assert (
        any("- 399" in s for s in sqls)
        and any("- 44" in s for s in sqls)
        and any("- 203" in s for s in sqls)
    )
    week_pay = conn.find("UPDATE public.market_week")[1]
    assert {r[2] for r in week_pay} == {"*", "field:software", "software-engineer"}
    assert week_pay[0][0].weekday() == 0
    rows = {
        (r[0], r[1]): dict(zip(mt._NOW_COLS, r, strict=True))
        for r in conn.find("INSERT INTO public.market_now")[1]
    }
    all_us = rows["US", "*"]
    assert (all_us["new7"], all_us["closed7"], all_us["change30"]) == (7, 2, 0.1)
    assert (
        rows["IN", "*"]["change30"] is None and json.loads(all_us["stats"])["pay"]["cur"] == "USD"
    )
    assert out["rows_now"] == len(rows) and "::warning::" not in capsys.readouterr().out


def test_same_day_rerun_keeps_the_first_comparison():
    block = {"country": "US", "role": "*", "block": '{"n": 3, "top": []}'}
    conn = FakeConn(kept=[block])
    write(conn, totals(BUILT, pay_jobs()))
    day_sql = conn.find("INSERT INTO public.market_day")[0].split("DO UPDATE SET")[1]
    assert "open = EXCLUDED.open" in day_sql
    for col in ("new", "closed", "lfl_now", "lfl_prev"):
        assert f"{col} = EXCLUDED" not in day_sql
    assert "boards_both = EXCLUDED" not in conn.find("INSERT INTO public.market_run")[0]
    rows = {(r[0], r[1]): r for r in conn.find("INSERT INTO public.market_now")[1]}
    assert json.loads(rows["US", "*"][-1])["new_companies"] == {"n": 3, "top": []}


def test_change30_and_size_warning(capsys):
    assert mt.change30(3, 2, 0.1) is None and mt.change30(4, 0, None) is None
    assert mt.change30(9, 8, math.log(1.2)) == 0.2
    write(FakeConn(size=mt.SIZE_WARN_BYTES + 1), totals())
    assert "::warning::market-totals" in capsys.readouterr().out


# --- command --------------------------------------------------------------------------------


def test_dry_run_prints_counts_and_keeps_titles_local(tmp_path, monkeypatch, capsys):
    async def no_database():
        raise AssertionError("a dry run must not connect")

    monkeypatch.setattr(cli, "connect", no_database)
    work = merged(tmp_path, [line("u1", title="Zebra Whisperer"), answered("b1")])
    titles = tmp_path / "titles.tsv"
    assert asyncio.run(cli._cmd_market_totals(str(work), True, str(titles))) == 0
    out = capsys.readouterr()
    assert json.loads(out.out)["market_totals"]["jobs"] == 1
    assert "zebra" not in (out.out + out.err).lower()
    assert titles.read_text(encoding="utf-8") == "1\tzebra whisperer\n"


def test_failure_is_an_error_line_not_a_traceback(tmp_path, capsys):
    assert asyncio.run(cli._cmd_market_totals(str(tmp_path), True, None)) == 1
    assert capsys.readouterr().err.startswith("::error::market-totals failed: JobIndexError")
