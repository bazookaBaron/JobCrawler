"""India supply: index age window per country, Workday country pass, one-country readers."""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from src.core.monitors import DiscoveredJob
from src.pgpipe import ingest
from src.pgpipe import monitors_country as mc
from src.pgpipe import monitors_workday as wd
from src.pgpipe.config import Settings, settings

NOW = datetime.now(timezone.utc)
BOARD = {"board_slug": "b", "company_slug": "c", "board_url": "https://acme.wd5.myworkdayjobs.com/Careers"}


def _day(n: int) -> str:
    return (NOW - timedelta(days=n)).date().isoformat()


@pytest.fixture
def window():
    old = settings.index_age_by_country
    object.__setattr__(settings, "index_age_by_country", {"IN": 60})
    yield
    object.__setattr__(settings, "index_age_by_country", old)


@pytest.fixture
def no_wait(monkeypatch):
    async def instant(_s):
        return None
    monkeypatch.setattr(mc.asyncio, "sleep", instant)


def test_index_window_reads_env_and_never_goes_below_the_pool(monkeypatch):
    monkeypatch.setenv("INDEX_AGE_DAYS", "IN=60,EU=3")
    s = Settings()
    assert (s.index_age_days("IN"), s.index_age_days("EU"), s.index_age_days("US"), s.index_age_days(None)) == (60, 15, 15, 15)
    monkeypatch.delenv("INDEX_AGE_DAYS")
    assert Settings().index_age_days("IN") == 15
    assert s.board_timeout_for("amazon") == 300.0 and s.board_timeout_for("greenhouse") == s.board_timeout_seconds


# --- Workday -------------------------------------------------------------------------------

FACETS = [{"facetParameter": "jobFamilyGroup", "values": [{"descriptor": "India", "id": "nope", "count": 999}]},
          {"facetParameter": "locationMainGroup", "values": [
              {"facetParameter": "locationCountry", "values": [
                  {"descriptor": "United States of America", "id": "us", "count": 900},
                  {"descriptor": "India", "id": "in", "count": 45}]},
              {"facetParameter": "locations", "values": [{"descriptor": "Pune, India", "id": "pn", "count": 30}]}]}]


def test_country_facet():
    assert wd.country_facet(FACETS, "IN") == {"locationCountry": ["in"]}
    cities = [{"facetParameter": "locations", "values": [
        {"descriptor": "Bengaluru, India", "id": "a", "count": 5}, {"descriptor": "Austin, TX", "id": "b", "count": 9},
        {"descriptor": "Hyderabad, India", "id": "c", "count": 5}]}]
    assert wd.country_facet(cities, "IN") == {"locations": ["a", "c"]}
    assert wd.country_facet([], "IN") is None and wd.country_facet(None, "IN") is None


def _wd(i: int, posted: str, loc: str) -> dict:
    return {"title": f"Role {i}", "externalPath": f"/job/X/Role-{i}_R{i}", "locationsText": loc, "postedOn": posted}


async def test_workday_country_pass_finds_jobs_the_plain_list_never_reaches(window, monkeypatch):
    async def post(client, api, body, headers):
        off = body["offset"]
        if body["appliedFacets"]:
            assert body["appliedFacets"] == {"locationCountry": ["in"]}
            rows = [_wd(1000 + i, "Posted 30+ Days Ago", "3 Locations") for i in range(off, min(off + 20, 45))]
            return httpx.Response(200, json={"total": 45, "jobPostings": rows}, request=httpx.Request("POST", api))
        rows = [_wd(i, "Posted 20 Days Ago", "Austin, TX") for i in range(20)]
        return httpx.Response(200, json={"total": 900, "jobPostings": rows, "facets": FACETS}, request=httpx.Request("POST", api))

    monkeypatch.setattr(wd, "_post", post)
    jobs = await wd.discover_workday(BOARD, None)
    assert isinstance(jobs, list)                          # both lists reached their end: complete
    india = [j for j in jobs if "India" in (j.locations or [])]
    assert len(india) == 45 and len(jobs) == 65


async def test_workday_country_pass_failure_keeps_the_rest_and_marks_it_cut(window, monkeypatch):
    async def post(client, api, body, headers):
        if body["appliedFacets"]:
            raise httpx.ReadTimeout("slow")
        rows = [_wd(i, "Posted 20 Days Ago", "Austin, TX") for i in range(20)]
        return httpx.Response(200, json={"total": 900, "jobPostings": rows, "facets": FACETS}, request=httpx.Request("POST", api))

    monkeypatch.setattr(wd, "_post", post)
    got = await wd.discover_workday(BOARD, None)
    assert not isinstance(got, list) and got.truncated and len(got.jobs_by_url) == 20


# --- one-country readers ---------------------------------------------------------------------

def _client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_oracle_reads_only_the_country_and_stops_at_the_window(window, no_wait):
    asked = []

    def handler(req):
        url = str(req.url)
        asked.append(url)
        if "selectedLocationsFacet" not in url:
            return httpx.Response(200, json={"items": [{"TotalJobsCount": 900, "locationsFacet": [
                {"Id": 7, "Name": "India"}, {"Id": 8, "Name": "United States"}]}]})
        assert "selectedLocationsFacet=7" in url
        page = int(url.rsplit("offset=", 1)[1]) // 200
        rows = [{"Id": f"{page}-{i}", "Title": "Analyst", "PrimaryLocation": "Plant 4", "PostedDate": _day(10 if page == 0 else 90)}
                for i in range(200)]
        return httpx.Response(200, json={"items": [{"TotalJobsCount": 800, "requisitionList": rows}]})

    board = {"board_slug": "o", "board_url": "https://abcd.fa.em2.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1",
             "metadata": {"host": "abcd.fa.em2.oraclecloud.com", "site": "CX_1", "country": "IN"}}
    assert mc.reads("oracle_hcm", board) and not mc.reads("oracle_hcm", {"metadata": {}})
    async with _client(handler) as c:
        jobs = await mc.discover_country("oracle_hcm", board, c)
    assert isinstance(jobs, list) and len(jobs) == 400 and len(asked) == 3
    assert jobs[0].locations == ["Plant 4", "India"] and jobs[0].url.endswith("/job/0-0")


async def test_oracle_site_without_the_country_is_empty_not_everything(no_wait):
    def handler(req):
        assert "selectedLocationsFacet" not in str(req.url)
        return httpx.Response(200, json={"items": [{"TotalJobsCount": 9, "locationsFacet": [{"Id": 8, "Name": "Spain"}]}]})

    board = {"board_slug": "o", "board_url": "https://abcd.fa.em2.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1",
             "metadata": {"country": "IN"}}
    async with _client(handler) as c:
        assert await mc.discover_country("oracle_hcm", board, c) == []


async def test_eightfold_keeps_only_the_country(window, no_wait, monkeypatch):
    async def page(host, domain, http, *, offset, location):
        assert (host, domain, location) == ("jobs.acme.com", "acme.com", "India")
        n = 10 if offset == 0 else 3
        return [{"name": "Engineer", "positionUrl": f"/careers/job/{offset + i}", "department": "R&D",
                 "locations": ["Colombo, Sri Lanka"] if i == 0 else ["Bangalore, India"],
                 "postedTs": int((NOW - timedelta(days=20)).timestamp())} for i in range(n)]

    monkeypatch.setattr(mc.pcsx, "_fetch_page", page)
    board = {"board_slug": "e", "board_url": "https://jobs.acme.com/careers", "metadata": {"domain": "acme.com", "country": "IN"}}
    jobs = await mc.discover_country("eightfold", board, None)
    assert len(jobs) == 11 and jobs[0].url == "https://jobs.acme.com/careers/job/1"


async def test_phenom_posts_the_site_filter_and_refuses_an_ignored_one(window, no_wait):
    country = {"v": "India"}

    def handler(req):
        if req.method == "GET":
            return httpx.Response(200, text='<script>{"refNum":"ACMEGLOBAL"}</script>')
        body = json.loads(req.content)
        assert str(req.url) == "https://careers.acme.com/widgets"
        assert body["refNum"] == "ACMEGLOBAL" and body["selected_fields"] == {"country": ["India"]} and body["lang"] == "en_global"
        return httpx.Response(200, json={"refineSearch": {"totalHits": 2, "data": {"jobs": [
            {"title": "HR Partner", "jobSeqNo": "A1", "country": country["v"], "location": "Mumbai, India", "postedDate": _day(3),
             "applyUrl": "https://acme.wd3.myworkdayjobs.com/Ext/job/Mumbai/HR_R1/apply"},
            {"title": "Buyer", "jobSeqNo": "A2", "country": country["v"], "location": "Pune, India", "postedDate": _day(4)}]}}})

    board = {"board_slug": "p", "board_url": "https://careers.acme.com/global/en", "metadata": {"country": "IN"}}
    async with _client(handler) as c:
        jobs = await mc.discover_country("phenom", board, c)
        assert [j.url for j in jobs] == ["https://acme.wd3.myworkdayjobs.com/Ext/job/Mumbai/HR_R1",
                                         "https://careers.acme.com/global/en/job/A2"]
        country["v"] = "Spain"
        with pytest.raises(ValueError, match="ignored"):
            await mc.discover_country("phenom", board, c)


# --- unknown posting dates, one line per repeated opening ---------------------------------


def _merge(tmp_path, lines, previous):
    import gzip

    from src.pgpipe import job_index as ji

    work = tmp_path / "work"
    (work / "shards").mkdir(parents=True)
    with gzip.open(work / "shards" / "s.jsonl.gz", "wt", encoding="utf-8") as fh:
        fh.writelines(json.dumps(x) + "\n" for x in lines)
    if previous is not None:
        ji.build_sqlite(previous, work / "previous.sqlite", "x")
    (work / "previous.json").write_text(json.dumps({"rows": len(previous)} if previous else None))
    ji.merge(work, {}, T)
    con = sqlite3.connect(work / "index.sqlite")
    try:
        before = dict(con.execute("SELECT url, posted_before FROM job_posted_before"))
    except sqlite3.OperationalError:
        before = {}
    con.close()
    return work, before


T = 1_798_800_000


def _job(url, board, **kw):
    return {"url": url, "title": "Technical Lead", "company_slug": "hcl", "location": "IN", "country": "IN",
            "source": "rss", "posted_at": None, "seen": T, "board": board, **kw}


def _old(url, board):
    from src.pgpipe import job_index as ji

    return {**{c: None for c in ji._COLS}, "url": url, "title": "Old", "company_slug": "hcl", "country": "IN",
            "source": "rss", "board_slug": board, "first_seen": T - 86400, "last_seen": T - 86400}


def test_thirty_plus_days_is_a_limit_not_a_date(tmp_path):
    from src.pgpipe import job_index as ji

    w = ji.IndexWriter(tmp_path / "s.jsonl.gz")
    recs = [ingest._to_record("acme", "b", "workday", DiscoveredJob(
        url=f"https://x/{i}", title="Engineer", locations=["Pune, India"], date_posted=d))
        for i, d in enumerate(["Posted 30+ Days Ago", "Posted 3 Days Ago"])]
    w.record_board({"board_slug": "b", "board_url": "https://x"}, recs)
    w.close()
    plus, exact = [x for x in ji.read_shard(w.path) if "url" in x]
    assert plus["posted_at"] is None and plus["seen"] - plus["posted_before"] >= 30 * 86400
    assert exact["posted_at"] and "posted_before" not in exact


def test_first_read_of_a_board_is_not_posted_today(tmp_path):
    lines = [*(_job(f"https://new/{i}", "new") for i in range(3)), _job("https://known/fresh", "known"),
             *(_job(f"https://grown/{i}", "grown") for i in range(30)),
             _job("https://li/1", "li", source="linkedin"),
             *({"board_slug": b, "board_url": b, "partial": False} for b in ("new", "known", "grown"))]
    work, before = _merge(tmp_path, lines, [_old("https://known/1", "known"), _old("https://grown/x", "grown")])
    assert set(before.values()) == {T}
    assert {u.split("/")[2] for u in before} == {"new", "grown"}  # one new job on a known board is new

    from src.pgpipe import search_index as si

    got = si.build(work)
    # 3 new + 1 known + 30 grown are the same job for a reader (LinkedIn too): one line
    assert got["rows"] == 1 and got["hidden_duplicates"] == 34
    con = sqlite3.connect(work / "search.sqlite")
    assert con.execute("SELECT also_n, posted FROM jobs").fetchone() == (34, None)
    con.close()


def test_unknown_dates_stay_out_of_the_posted_filter(tmp_path):
    lines = [_job("https://a/1", "a", title="Accountant", posted_before=T - 31 * 86400),
             _job("https://a/2", "a", title="Recruiter"), _job("https://a/3", "a", title="Cook", posted_at=T - 9),
             {"board_slug": "a", "board_url": "a", "partial": False}]
    work, _ = _merge(tmp_path, lines, [_old("https://z/1", "z")])
    from src.pgpipe import search_index as si

    si.build(work)
    con = sqlite3.connect(work / "search.sqlite")
    rows = {t: (p, b, f) for t, p, b, f in con.execute(
        "SELECT j.title, j.posted, j.posted_before, f.posted FROM jobs j JOIN facet f USING (id)")}
    con.close()
    assert rows["Accountant"] == (None, T - 31 * 86400, T - 31 * 86400)
    assert rows["Recruiter"] == (None, T, 0)
    assert rows["Cook"] == (T - 9, None, T - 9)


def test_bare_country_code_is_cut_from_the_title():
    def title(t, loc):
        return ingest._to_record("h", "b", "rss", DiscoveredJob(url="https://x/1", title=t, locations=[loc]))[5]

    assert title("Technical Lead (IN)", "IN") == "Technical Lead"
    assert title("Technical Lead (IN)", "Pune") == "Technical Lead (IN)"


def test_a_country_filter_does_not_overrule_a_plain_us_or_european_place():
    from src.pgpipe.country import classify_country
    from src.pgpipe.monitors_country import in_country

    said = lambda locs: classify_country(None, in_country(locs, "IN"))  # noqa: E731
    assert said(["US, IN, Indianapolis"]) == "US"          # Indiana, which the employer's own filter calls India
    assert said(["Berlin, Germany"]) == "EU"
    assert said(["Plant 7"]) == said([]) == said(["Pune"]) == "IN"
    assert said(["US, CA, Santa Clara", "3 Locations"]) == "IN"   # open in several places, India among them
