"""Regression tests: capped / refused / empty lists, spaced 404s, Workday lane,
multi-location Workday postings, Lever dates, SuccessFactors source name."""
from __future__ import annotations

import asyncio
import json
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from src.core.monitors import BoardGoneError
from src.core.monitors import lever
from src.pgpipe import ingest, queue, runner
from src.pgpipe import monitors_icims as ic
from src.pgpipe import monitors_workday as wd
from src.pgpipe.config import settings
from src.pgpipe.country import classify_country
from src.pgpipe.seniority import seniority_of

# --- Workday ---------------------------------------------------------------------

WD_BOARD = {"board_url": "https://acme.wd5.myworkdayjobs.com/Careers", "metadata": {}, "board_slug": "x"}


def _posting(i, path="/job/Pune/Role-{i}_R{i}", loc="Pune, India", posted="Posted Today"):
    return {"title": f"Role {i}", "externalPath": path.format(i=i), "locationsText": loc, "postedOn": posted}


async def _workday(monkeypatch, handler, **over):
    monkeypatch.setattr(wd, "settings", replace(settings, workday_gap_seconds=0.0, **over))
    monkeypatch.setattr(wd, "_RETRY_WAITS", ())
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        return await wd.discover_workday(WD_BOARD, client)


def _pages(total, bad=None):
    def handler(request):
        offset = json.loads(request.content)["offset"]
        if bad is not None and offset >= bad:
            return httpx.Response(500)
        rows = [_posting(i) for i in range(offset, min(offset + 20, total))]
        return httpx.Response(200, json={"total": total, "jobPostings": rows})
    return handler


async def test_workday_full_list_is_complete(monkeypatch):
    for total in (0, 7, 40):
        res = await _workday(monkeypatch, _pages(total), workday_max_pages=2)
        assert isinstance(res, list) and len(res) == total


async def test_workday_page_cap_is_truncated(monkeypatch):
    res = await _workday(monkeypatch, _pages(100), workday_max_pages=2)
    assert res.truncated and len(res.jobs_by_url) == 40


async def test_workday_error_after_first_page_keeps_what_was_read(monkeypatch):
    res = await _workday(monkeypatch, _pages(100, bad=40))
    assert res.truncated and len(res.jobs_by_url) == 40
    with pytest.raises(httpx.HTTPStatusError):
        await _workday(monkeypatch, _pages(100, bad=0))


async def test_workday_stops_before_the_hard_timeout(monkeypatch):
    async def handler(request):
        if json.loads(request.content)["offset"]:
            await asyncio.sleep(30)
        return _pages(100)(request)

    t0 = time.monotonic()
    res = await _workday(monkeypatch, handler, workday_board_timeout_seconds=46.0)   # 1 s of paging
    assert res.truncated and len(res.jobs_by_url) == 20 and time.monotonic() - t0 < 10


@pytest.mark.parametrize("path, want, country", [
    ("/job/US-CA-Santa-Clara/Engineer_JR1", "US, CA, Santa Clara", "US"),
    ("/job/US-TX-Austin/Engineer_JR1", "US, TX, Austin", "US"),
    ("/job/Plano-TX/Engineer_JR1", "Plano, TX", "US"),
    ("/job/India-Bengaluru/Engineer_JR1", "India Bengaluru", "IN"),
    ("/job/Munich-Germany/Engineer_JR1", "Munich Germany", "EU"),
    ("/job/Toronto-ON/Engineer_JR1", "Toronto, ON", "other"),
])
def test_workday_n_locations_uses_the_path(path, want, country):
    job = wd._parse_posting(_posting(1, path, "3 Locations"), "acme", "wd5", "Careers")
    assert job.locations == [want, "3 Locations"]
    assert classify_country(job.locations[0], job.locations) == country


def test_workday_named_location_is_untouched_and_short_path_is_ignored():
    assert wd._parse_posting(_posting(1), "a", "wd5", "S").locations == ["Pune, India"]
    assert wd._parse_posting(_posting(1, "/job/Role_R1", "2 Locations"), "a", "wd5", "S").locations == ["2 Locations"]


# --- iCIMS -------------------------------------------------------------------------

IC_BOARD = {"board_url": "https://x.icims.com/jobs", "metadata": {}, "board_slug": "x"}


def _card(n, title="2 days ago"):
    return (f'<li class="iCIMS_JobCardItem"><span>Job Locations</span> <span>US-TX-Austin</span>'
            f'<span>Posted Date</span> <span title="{title}">{title}</span>'
            f'<a href="https://x.icims.com/jobs/{n}/role-{n}/job"><h3>Role {n}</h3></a></li>')


def _listing(body, page=1, of=1):
    return f'<div class="iCIMS_ListingsPage">{body}Page {page} of {of}</div>'


async def _icims(handler):
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=True) as client:
        return await ic.discover_icims(IC_BOARD, client)


@pytest.mark.parametrize("resp", [
    httpx.Response(202, text=""), httpx.Response(403, text="no"), httpx.Response(405, text="no"),
    httpx.Response(429), httpx.Response(200, text=""), httpx.Response(200, text="<html>Welcome</html>"),
    httpx.Response(200, text="<title>Just a moment...</title>"),
])
async def test_icims_refusal_is_a_failure_not_an_empty_board(resp):
    with pytest.raises(Exception) as err:
        await _icims(lambda _r: resp)
    assert not isinstance(err.value, (BoardGoneError, AttributeError))


async def test_icims_empty_listing_gone_and_future_dates():
    assert await _icims(lambda _r: httpx.Response(200, text=_listing(""))) == []
    with pytest.raises(BoardGoneError):
        await _icims(lambda _r: httpx.Response(404))
    future = (datetime.now(timezone.utc) + timedelta(days=30)).strftime("%Y-%m-%d")
    assert len(await _icims(lambda _r: httpx.Response(200, text=_listing(_card(1, future))))) == 1


async def test_icims_later_page_blocked_keeps_the_first_as_truncated():
    def handler(request):
        if request.url.params["pr"] == "0":
            return httpx.Response(200, text=_listing(_card(1), 1, 3))
        return httpx.Response(403)

    res = await _icims(handler)
    assert res.truncated and len(res.jobs_by_url) == 1


async def test_icims_page_cap_is_truncated(monkeypatch):
    monkeypatch.setattr(ic, "settings", replace(settings, icims_max_pages=2))

    def handler(request):
        pr = int(request.url.params["pr"])
        return httpx.Response(200, text=_listing(_card(pr), pr + 1, 9))

    res = await _icims(handler)
    assert res.truncated and len(res.jobs_by_url) == 2


@pytest.mark.parametrize("label_first", [True, False])
def test_icims_unknown_layout_reads_every_link(label_first):
    def row(n, loc):
        label = f"<span>Job Locations</span> <span>{loc}</span>"
        link = f'<a href="https://x.icims.com/jobs/{n}/role-{n}/job"><h3>Role {n}</h3></a>'
        return label + link if label_first else link + label

    page = "".join(row(n, loc) for n, loc in ((1, "US-TX-Austin"), (2, "IN-KA-Bangalore"), (3, "UK-London")))
    jobs = ic.parse_listing(page, "x.icims.com")
    assert [(j.title, j.locations) for j in jobs] == [
        ("Role 1", ["Austin, TX, United States"]), ("Role 2", ["Bangalore, India"]), ("Role 3", ["UK-London"])]


# --- Lever, SuccessFactors ------------------------------------------------------------

def test_lever_created_at_is_the_posting_date():
    base = {"hostedUrl": "https://jobs.lever.co/a/1", "text": "Dev"}
    assert lever._parse_job({**base, "createdAt": 1_700_000_000_000}).date_posted == "2023-11-14T22:13:20+00:00"
    for bad in (None, "x", 0, -5, True, 10**30):
        assert lever._parse_job({**base, "createdAt": bad}).date_posted is None


def test_successfactors_source_name():
    assert ingest.source_name("rss", {"preset": "successfactors"}) == "successfactors"
    assert ingest.source_name("rss", {"preset": "teamtailor"}) == "rss"
    assert ingest.source_name("greenhouse", {}) == "greenhouse"


# --- 404 rule (SQL text; there is no Postgres in the tests) -----------------------------

def test_one_404_never_disables_a_board():
    sql = " ".join(ingest._GONE.split())
    assert ingest.GONE_MIN_COUNT >= 3 and ingest.GONE_MIN_HOURS >= 48
    assert "is_enabled=false" not in sql.replace(" ", "")
    assert f"n.cnt >= {ingest.GONE_MIN_COUNT} AND n.since < now() - interval '{ingest.GONE_MIN_HOURS} hours'" in sql


async def test_retry_gone_once_is_bounded_and_one_time():
    class Pool:
        def acquire(self):
            return self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_e):
            return False

        async def fetchval(self, sql, *args):
            self.sql, self.args = " ".join(sql.split()), args
            return 7

    pool = Pool()
    assert await queue.retry_gone_once(pool) == 7
    assert pool.args == (queue.RETRY_GONE_LIMIT,) and "LIMIT $1" in pool.sql
    assert "gone_count = 0 AND origin <> 'csv'" in pool.sql       # picked only while never counted
    assert "SET is_enabled = true, gone_count = 2" in pool.sql    # so it cannot be picked again


# --- Workday lane -------------------------------------------------------------------------

def test_claim_plan_can_leave_workday_out_and_retries_go_last():
    for sql, _params in queue._claim_plan((0, 8), ["US"], skip_workday=True):
        assert "b.monitor_type <> 'workday'" in sql
    for sql, _params in queue._claim_plan(None, None):
        assert "<> 'workday'" not in sql and "ORDER BY q.attempts, q.id" in sql


@pytest.mark.parametrize("fail", [False, True])
async def test_workday_boards_share_a_small_lane_and_nothing_is_skipped(monkeypatch, fail):
    todo = [{"queue_id": i, "attempts": 1, "board_slug": f"b{i}", "board_url": f"https://h{i}.example/",
             "monitor_type": "workday" if i % 2 else "greenhouse"} for i in range(40)]
    running = peak = 0
    done: list[str] = []

    async def claim(_pool, _shard, _boost, *, skip_workday=False):
        await asyncio.sleep(0)
        for i, row in enumerate(todo):
            if not (skip_workday and row["monitor_type"] == "workday"):
                return todo.pop(i)
        return None

    async def crawl(_pool, row, *_a):
        nonlocal running, peak
        is_wd = row["monitor_type"] == "workday"
        running += is_wd
        peak = max(peak, running)
        await asyncio.sleep(0.002)
        running -= is_wd
        done.append(row["board_slug"])
        if fail and is_wd:
            raise RuntimeError("boom")
        return {"upserted": 0, "dropped_nontech": 0, "dropped_country": 0, "suppressed": 0}

    async def nothing(*_a):
        return None

    monkeypatch.setattr(runner.queue, "claim_one", claim)
    monkeypatch.setattr(runner.queue, "finish_ok", nothing)
    monkeypatch.setattr(runner.queue, "finish_err", nothing)
    monkeypatch.setattr(runner, "record_board_failure", nothing)
    monkeypatch.setattr(runner, "crawl_board", crawl)
    stats = {"ok": 0, "failed": 0, "upserted": 0, "dropped_nontech": 0, "dropped_country": 0,
             "suppressed": 0, "errors": []}
    lane = runner.WorkdayLane(3)
    pol = runner.Politeness()
    await asyncio.gather(*[
        runner._worker(f"w{i}", None, None, pol, time.monotonic() + 30, stats, lane=lane) for i in range(12)])
    assert sorted(done) == sorted(f"b{i}" for i in range(40))
    assert peak == 3 and lane._free == 3


# --- seniority ------------------------------------------------------------------------------

@pytest.mark.parametrize("title, want", [
    ("Software Engineer III, Backend", "senior"), ("Software Engineer (III)", "senior"),
    ("Analyst II - Claims", "mid"), ("Software Engineer I", "junior"), ("Staff Engineer", "staff"),
    ("Staff Nurse", "unknown"), ("Associate Director", "unknown"), ("Associate Engineer", "junior"),
])
def test_seniority_punctuated_numerals_and_non_tech_titles(title, want):
    assert seniority_of(title) == want
