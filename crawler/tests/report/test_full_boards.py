"""The report counts every open job: whole Workday lists, Greenhouse adverts with text,
and a source that shrinks while its boards still answer must not pass unnoticed."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, timedelta

import httpx
import polars as pl
import pytest

from src.core.monitors import DiscoveredJob, greenhouse
from src.pgpipe import monitors_icims, monitors_workday
from src.pgpipe.config import settings
from src.report import build, crawl, state
from src.shared.truncation import truncated_rich_result

DAY = date(2026, 12, 29)
WD_URL = "https://acme.wd5.myworkdayjobs.com/Careers"


def _board(slug: str, monitor: str, url: str = WD_URL) -> dict:
    return {
        "company_slug": slug,
        "board_slug": slug,
        "board_url": url,
        "monitor_type": monitor,
        "monitor_config": {},
    }


def _workday_site(total: int, fresh: int = 20):
    """`fresh` jobs of today, then only jobs older than a month."""

    def handler(request: httpx.Request) -> httpx.Response:
        offset = json.loads(request.content)["offset"]
        rows = [
            {
                "title": f"Role {i}",
                "externalPath": f"/job/Pune/Role-{i}_R{i}",
                "locationsText": "Pune, India",
                "postedOn": "Posted Today" if i < fresh else "Posted 30+ Days Ago",
            }
            for i in range(offset, min(offset + 20, total))
        ]
        return httpx.Response(200, json={"total": total if not offset else 0, "jobPostings": rows})

    return handler


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


@pytest.fixture
def fast(monkeypatch):
    monkeypatch.setattr(
        monitors_workday,
        "settings",
        replace(settings, workday_gap_seconds=0.0, workday_max_pages=50),
    )
    monkeypatch.setattr(monitors_workday, "_RETRY_WAITS", ())


async def test_workday_report_reads_past_the_job_index_window(fast):
    board = {"board_url": WD_URL, "metadata": {}, "board_slug": "x"}
    async with _client(_workday_site(1500)) as http:
        index = await monitors_workday.discover_workday(dict(board), http)
        full = await monitors_workday.discover_workday({**board, "full_list": True}, http)
    assert isinstance(index, list) and len(index) == 40  # stops at the first old page
    assert isinstance(full, list) and len(full) == 1500  # also past the index's 50 pages


async def test_greenhouse_text_only_on_request():
    asked = []

    def handler(request: httpx.Request) -> httpx.Response:
        asked.append(request.url.params["content"])
        return httpx.Response(200, json={"jobs": []})

    board = {"board_url": "https://boards.greenhouse.io/acme", "metadata": {"token": "acme"}}
    async with _client(handler) as http:
        await greenhouse.discover(dict(board), http)
        await greenhouse.discover({**board, "with_text": True}, http)
    assert asked == ["false", "true"]


async def _shard(monkeypatch, tmp_path, boards, discover, **over):
    monkeypatch.setattr(crawl, "load_boards", lambda: boards)
    monkeypatch.setattr(crawl, "_discover", discover)
    monkeypatch.setattr(
        crawl, "report_settings", replace(crawl.report_settings, board_attempts=1, **over)
    )
    summary = await crawl.crawl_shard(0, 1, tmp_path)
    statuses = json.loads((tmp_path / "boards-00.json").read_text(encoding="utf-8"))["boards"]
    return summary, {s["board_slug"]: s for s in statuses}


def _job(i: int, text: str | None = None) -> DiscoveredJob:
    return DiscoveredJob(url=f"https://example.com/{i}", title="Engineer", description=text)


async def test_shard_asks_for_everything_and_marks_cut_lists(monkeypatch, tmp_path):
    seen = {}

    async def discover(monitor, board, http):
        seen[board["board_slug"]] = (board["full_list"], board["with_text"])
        if board["board_slug"] == "broken":
            raise ValueError("no")
        jobs = [_job(1, "<p>We pay well</p>"), _job(2)]
        return truncated_rich_result(jobs) if board["board_slug"] == "cut" else jobs

    boards = [
        _board(s, "workday", f"https://{s}.wd5.myworkdayjobs.com/C") for s in ("cut", "whole")
    ]
    boards.append(_board("broken", "greenhouse", "https://boards.greenhouse.io/broken"))
    summary, st = await _shard(monkeypatch, tmp_path, boards, discover)
    assert set(seen.values()) == {(True, True)} and len(seen) == 3
    assert {s: st[s]["status"] for s in st} == {"cut": "partial", "whole": "ok", "broken": "failed"}
    assert st["cut"]["jobs"] == 2 and st["whole"]["described"] == 1
    assert (summary["boards_ok"], summary["boards_partial"], summary["boards_failed"]) == (1, 1, 1)
    assert summary["jobs"] == 4
    assert crawl._timeout_for("workday") >= settings.workday_board_timeout_seconds
    # jobs missing from a cut list are carried forward, not counted as removed
    assert build.ok_board_hashes(list(st.values())) == {state.board_hash("whole")}


async def test_shard_out_of_time_still_reports(monkeypatch, tmp_path):
    async def discover(monitor, board, http):
        raise AssertionError("must not start")

    _, st = await _shard(
        monkeypatch, tmp_path, [_board("late", "workday")], discover, shard_minutes=0.0
    )
    assert st["late"]["status"] == "failed" and "out of time" in st["late"]["error"]


def _cov(**jobs) -> dict:
    return {
        "coverage_pct": 96.0,
        "by_monitor": {m: {"jobs": j, "described": d} for m, (j, d) in jobs.items()},
    }


def test_shrinking_source_makes_the_day_partial():
    good = _cov(workday=(200_000, 0), greenhouse=(90_000, 88_000), gem=(300, 0))
    build.check_sources(good, None)
    assert good["sources_dropped"] == [] and build.status_for(good) == "ok"

    bad = _cov(workday=(34_000, 0), greenhouse=(90_000, 0), gem=(10, 0))
    build.check_sources(bad, good)
    assert [(d["source"], d["what"]) for d in bad["sources_dropped"]] == [
        ("workday", "jobs"),
        ("greenhouse", "described"),
    ]
    assert build.status_for(bad) == "partial"

    # the next day is still compared with the usual size, not with the bad day
    again = _cov(workday=(34_000, 0), greenhouse=(90_000, 88_000), gem=(10, 0))
    build.check_sources(again, bad)
    assert [d["source"] for d in again["sources_dropped"]] == ["workday"]

    # a row written before these figures existed has nothing to compare with
    old = {"by_monitor": {"workday": {"ok": 398, "failed": 98}}}
    first = _cov(workday=(34_000, 0))
    build.check_sources(first, old)
    assert first["sources_dropped"] == []


def test_old_workday_jobs_coming_back_are_not_new():
    today = (DAY - date(1970, 1, 1)).days
    row = {c: None for c in crawl.SCHEMA}
    row |= {
        "company_slug": "a",
        "profile": "other",
        "job_family": "other",
        "seniority": "mid",
        "employment_type": "full_time",
        "work_mode": "onsite",
        "n_locations": 1,
        "n_countries": 1,
        "sal_source": "none",
        "technologies": [],
        "education": "none_stated",
        "visa": "not_mentioned",
        "equity": False,
        "clearance": False,
        "language": "en",
        "desc_len": 0,
        "title_clean": "x",
    }
    rows = [
        {**row, "job_key": 1, "board_slug": "wd", "source": "workday", "posted_day": today - 40},
        {**row, "job_key": 2, "board_slug": "wd", "source": "workday", "posted_day": today - 1},
        {**row, "job_key": 3, "board_slug": "wd", "source": "workday", "posted_day": None},
        {**row, "job_key": 4, "board_slug": "gh", "source": "greenhouse", "posted_day": today - 40},
    ]
    df = pl.DataFrame(rows, schema=crawl.SCHEMA, orient="row")
    st = [{"board_slug": b, "company_slug": "a", "status": "ok"} for b in ("wd", "gh")]
    boards = [state.board_hash("wd"), state.board_hash("gh")]
    prev = state.compare(None, [9], [boards[0]], [None], set(), today - 1, set(boards)).new_state
    day = build.compute_day(df, st, {"USD": 1.0}, prev, None, DAY)
    assert day["df_unique"] == 4
    assert day["rollup"]["dims"]["source"]["workday"]["n"] == 2
    assert day["rollup"]["dims"]["source"]["greenhouse"]["n"] == 1


def test_icims_report_reads_past_the_window(monkeypatch):
    import asyncio

    old = (DAY - timedelta(days=400)).isoformat()
    pages = {0: 3, 1: 3, 2: 1}

    async def fetch(client, host, pr):
        return f"icims_listingspage {pr}"

    monkeypatch.setattr(monitors_icims, "_fetch_page", fetch)
    monkeypatch.setattr(
        monitors_icims,
        "parse_listing",
        lambda page, host: [
            DiscoveredJob(url=f"https://x/{page[-1]}-{i}", title="t", date_posted=old)
            for i in range(pages[int(page[-1])])
        ],
    )
    monkeypatch.setattr(monitors_icims, "_has_next", lambda page, pr: pr < 2)
    board = {"board_url": "https://careers-x.icims.com/jobs", "metadata": {}, "board_slug": "x"}
    assert len(asyncio.run(monitors_icims.discover_icims(dict(board), None))) == 3
    assert len(asyncio.run(monitors_icims.discover_icims({**board, "full_list": True}, None))) == 7
