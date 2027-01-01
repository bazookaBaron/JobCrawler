"""All-roles job index: shard writer, crawl hook, merge rules, release publishing.
No network (httpx.MockTransport plays GitHub), no DB (fake pool)."""

from __future__ import annotations

import gzip
import hashlib
import json
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import yaml

from src.core.monitor import MonitorResult
from src.core.monitors import BoardGoneError, DiscoveredJob
from src.pgpipe import cli, ingest, job_index as ji, linkedin_source as li

NOW = 1_800_000_000
DAY = 86400
TOKEN = "github_pat_SECRETVALUE"


# --- crawl_board hook ----------------------------------------------------------------


class _Ctx:
    def __init__(self, value):
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, *_exc):
        return False


class FakePool:
    """Records every statement crawl_board sends to Postgres."""

    def __init__(self):
        self.calls: list[tuple] = []

    def acquire(self):
        return _Ctx(self)

    def transaction(self):
        return _Ctx(None)

    async def execute(self, sql, *args):
        self.calls.append(("execute", sql, args))

    async def executemany(self, sql, rows):
        self.calls.append(("executemany", sql, tuple(rows)))


BOARD = {"board_slug": "acme-gh", "company_slug": "acme", "monitor_type": "greenhouse",
         "monitor_config": "{}", "board_url": "https://boards.example/acme"}


def _job(n, title, loc="Austin, TX", posted=None, url=None):
    return DiscoveredJob(url=url or f"https://x.example/{n}", title=title, locations=[loc], date_posted=posted)


def _jobs():
    old = (datetime.now(timezone.utc) - timedelta(days=40)).isoformat()
    today = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    return [
        _job(1, "Senior Software Engineer", posted=today),
        _job(2, "Accountant", "Pune, India"),
        _job(3, "Registered Nurse", "Berlin, Germany"),
        _job(4, "Accountant", "Toronto, Canada"),      # other country
        _job(5, "Accountant", posted=old),             # too old
        _job(6, "Accountant", url="ftp://nope/6"),     # bad url
        _job(2, "Accountant", "Pune, India"),          # duplicate url
    ]


async def _crawl(monkeypatch, result, index):
    async def fake(_type, _board, _http):
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(ingest, "_discover", fake)
    pool = FakePool()
    out = await ingest.crawl_board(pool, BOARD, None, index=index)
    return out, pool.calls


async def test_crawl_board_indexes_all_roles_and_leaves_postgres_unchanged(monkeypatch, tmp_path):
    jobs = _jobs()
    off = await _crawl(monkeypatch, jobs, None)
    writer = ji.IndexWriter(tmp_path / "s.jsonl.gz")
    on = await _crawl(monkeypatch, jobs, writer)
    writer.close()

    assert on == off                                          # same counters, same SQL, same rows
    upserts = [rows for kind, _sql, rows in on[1] if kind == "executemany"]
    assert [[r[5] for r in rows] for rows in upserts] == [["Senior Software Engineer"]]

    lines = list(ji.read_shard(writer.path))
    assert [x["title"] for x in lines[:-1]] == ["Senior Software Engineer", "Accountant", "Registered Nurse"]
    assert [x["country"] for x in lines[:-1]] == ["US", "IN", "EU"]
    assert [x["role_family"] for x in lines[:-1]] == ["tech", "other", "other"]
    assert isinstance(lines[0]["posted_at"], int) and lines[1]["posted_at"] is None
    assert lines[-1] == {"board_slug": "acme-gh", "board_url": BOARD["board_url"], "partial": False}
    assert writer.summary() == {"jobs": 3, "boards": 1, "errors": 0}


async def test_index_keeps_an_older_india_job_that_postgres_does_not(monkeypatch, tmp_path):
    old = (datetime.now(timezone.utc) - timedelta(days=40)).isoformat()
    ancient = (datetime.now(timezone.utc) - timedelta(days=70)).isoformat()
    jobs = [_job(1, "Software Engineer", "Pune, India", old), _job(2, "Software Engineer", posted=old),
            _job(3, "Software Engineer", "Pune, India", ancient)]
    before = ingest.settings.index_age_by_country
    object.__setattr__(ingest.settings, "index_age_by_country", {"IN": 60})
    try:
        writer = ji.IndexWriter(tmp_path / "s.jsonl.gz")
        _out, calls = await _crawl(monkeypatch, jobs, writer)
        writer.close()
    finally:
        object.__setattr__(ingest.settings, "index_age_by_country", before)
    assert [x["url"] for x in ji.read_shard(writer.path) if "url" in x] == ["https://x.example/1"]
    assert not [rows for kind, _sql, rows in calls if kind == "executemany" and rows]


async def test_zero_job_gone_and_truncated_boards_are_recorded(monkeypatch, tmp_path):
    writer = ji.IndexWriter(tmp_path / "s.jsonl.gz")
    await _crawl(monkeypatch, [], writer)
    await _crawl(monkeypatch, BoardGoneError("404"), writer)
    job = _job(1, "Chef")
    truncated = MonitorResult(urls={job.url}, jobs_by_url={job.url: job}, truncated=True)
    await _crawl(monkeypatch, truncated, writer)
    writer.close()
    assert [x.get("partial") for x in ji.read_shard(writer.path)] == [False, True, None, True]


async def test_failed_board_is_not_recorded_as_answered(monkeypatch, tmp_path):
    writer = ji.IndexWriter(tmp_path / "s.jsonl.gz")
    with pytest.raises(RuntimeError):
        await _crawl(monkeypatch, RuntimeError("timeout"), writer)
    writer.close()
    assert list(ji.read_shard(writer.path)) == []


async def test_writer_failure_never_reaches_the_crawl(monkeypatch, tmp_path, capsys):
    blocker = tmp_path / "file"
    blocker.write_text("x")
    writer = ji.IndexWriter(blocker / "s.jsonl.gz")            # parent is a file: every write fails
    jobs = _jobs()                                            # one clock reading for both crawls
    out, calls = await _crawl(monkeypatch, jobs, writer)
    writer.record_rows([{"broken": 1}], "linkedin")
    writer.close()
    assert out["upserted"] == 1 and calls == (await _crawl(monkeypatch, jobs, None))[1]
    assert writer.errors == 3 and "crawl continues" in capsys.readouterr().err


async def test_linkedin_feeds_every_role_but_stores_only_tech(monkeypatch, tmp_path):
    def card(i, title):
        return (f'<li><div data-entity-urn="urn:li:jobPosting:{i}"><h3 class="base-search-card__title">{title}</h3>'
                '<h4 class="base-search-card__subtitle">Acme Ltd</h4>'
                '<span class="job-search-card__location">Pune, India</span></div></li>')

    stored = []

    async def store(_pool, rows, _guard):
        stored.extend(r["title"] for r in rows)
        return {"inserted": len(rows), "updated": 0, "suppressed": 0, "new_companies": 0}

    class Gate:
        def __init__(self, _pool):
            pass

        async def refresh(self):
            pass

        def allow(self, *_a):
            return True

    async def no_sleep(_s):
        pass

    monkeypatch.setattr(li, "store_rows", store)
    monkeypatch.setattr(li, "MixGate", Gate)
    page = card(1, "Backend Engineer") + card(2, "Accountant")
    writer = ji.IndexWriter(tmp_path / "s.jsonl.gz")
    results = []
    for index in (None, writer):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(200, text=page))) as c:
            res = await li.run_linkedin(None, queries=("x",), locations=("India",), client=c, sleep=no_sleep,
                                        guard=object(), index=index)
        res.pop("elapsed_s")
        results.append(res)
    writer.close()
    assert results[0] == results[1] and stored == ["Backend Engineer"] * 2
    rows = list(ji.read_shard(writer.path))
    assert [(r["title"], r["company"], r["source"]) for r in rows] == [
        ("Backend Engineer", "Acme Ltd", "linkedin"), ("Accountant", "Acme Ltd", "linkedin")]


def test_cut_off_shard_file_is_still_readable(tmp_path):
    writer = ji.IndexWriter(tmp_path / "s.jsonl.gz")
    for i in range(200):
        writer._write([{"url": f"https://x/{i}", "title": hashlib.sha256(str(i).encode()).hexdigest()}])
    writer.close()
    data = writer.path.read_bytes()
    writer.path.write_bytes(data[: len(data) // 2])
    assert 0 < len(list(ji.read_shard(writer.path))) < 200


# --- merge ----------------------------------------------------------------------------------


def _line(url, board="b1", seen=NOW, **kw):
    return {"url": url, "title": "Accountant", "company_slug": "acme", "location": "Pune", "country": "IN",
            "source": "greenhouse", "external_id": "1", "seniority": "mid", "role_family": "other",
            "posted_at": None, "seen": seen, "board": board, **kw}


def _answered(slug, partial=False):
    return {"board_slug": slug, "board_url": f"https://boards/{slug}", "partial": partial}


def _prev(url, board, last_seen, first_seen=NOW - 10 * DAY):
    return {**{c: None for c in ji._COLS}, "url": url, "title": "Old title", "company_slug": "acme",
            "country": "US", "source": "lever", "board_slug": board, "board_url": "https://old",
            "first_seen": first_seen, "last_seen": last_seen}


def _work(tmp_path: Path, lines, previous=None) -> Path:
    work = tmp_path / "work"
    (work / "shards").mkdir(parents=True)
    with gzip.open(work / "shards" / "shard-1-0.jsonl.gz", "wt", encoding="utf-8") as fh:
        fh.writelines(json.dumps(x) + "\n" for x in lines)
    if previous is not None:
        ji.build_sqlite(previous, work / "previous.sqlite", "x")
    (work / "previous.json").write_text(json.dumps({"rows": len(previous)} if previous is not None else None))
    return work


def _open(work: Path) -> tuple[dict, sqlite3.Connection]:
    manifest = json.loads((work / "out" / "manifest.json").read_text())
    db = work / "check.sqlite"
    db.write_bytes(gzip.decompress((work / "out" / manifest["file"]).read_bytes()))
    return manifest, sqlite3.connect(db)


def test_carry_over_rules(tmp_path):
    work = _work(
        tmp_path,
        [_line("https://x/still-listed", first=1), _answered("b1"), _answered("zero"),
         _line("https://x/new-part", "part"), _answered("part", partial=True)],
        previous=[
            _prev("https://x/still-listed", "b1", NOW - DAY),
            _prev("https://x/closed", "b1", NOW - DAY),              # answered, no longer listed
            _prev("https://x/zero-now", "zero", NOW - DAY),          # answered with zero jobs: kept for now
            _prev("https://x/zero-old", "zero", NOW - 3 * DAY),       # ... but only 3 days
            _prev("https://x/silent-recent", "silent", NOW - 3 * DAY + 60),
            _prev("https://x/silent-old", "silent", NOW - 3 * DAY),
            _prev("https://x/truncated", "part", NOW - DAY),         # truncated list: benefit of the doubt
            _prev("https://x/linkedin", None, NOW - DAY),
        ],
    )
    res = ji.merge(work, {"acme": "Acme Inc"}, NOW)
    _, con = _open(work)
    rows = {r[0]: r[1:] for r in con.execute("SELECT url, first_seen, last_seen, company, board_url FROM jobs")}
    con.close()
    assert set(rows) == {f"https://x/{n}" for n in
                         ("still-listed", "new-part", "silent-recent", "truncated", "linkedin", "zero-now")}
    assert rows["https://x/still-listed"] == (NOW - 10 * DAY, NOW, "Acme Inc", "https://boards/b1")
    assert rows["https://x/silent-recent"][1] == NOW - 3 * DAY + 60  # carried rows keep their age
    assert (res["fresh"], res["carried"], res["dropped"]) == (2, 4, 3)


def test_schema_and_manifest_follow_the_contract(tmp_path):
    work = _work(tmp_path, [_line("https://x/1", title="Chartered Accountant"),
                            _line("https://x/2", title="Nurse", country="US"), _answered("b1")])
    ji.merge(work, {}, NOW)
    m, con = _open(work)
    gz = work / "out" / m["file"]
    assert list(m) == ["schema", "file", "built_at", "rows", "bytes", "sha256",
                       "by_country", "by_source", "by_family"]
    assert re.fullmatch(r"index-\d{8}T\d{4}Z\.sqlite\.gz", m["file"])
    assert (m["schema"], m["rows"], m["bytes"]) == (1, 2, gz.stat().st_size)
    assert m["sha256"] == hashlib.sha256(gz.read_bytes()).hexdigest()
    assert m["by_country"] == {"IN": 1, "US": 1} and m["by_family"] == {"other": 2}
    assert [(r[1], r[2]) for r in con.execute("PRAGMA table_info(jobs)")] == [
        ("id", "INTEGER"), ("url", "TEXT"), ("title", "TEXT"), ("company_slug", "TEXT"), ("company", "TEXT"),
        ("location", "TEXT"), ("country", "TEXT"), ("source", "TEXT"), ("external_id", "TEXT"),
        ("seniority", "TEXT"), ("role_family", "TEXT"), ("posted_at", "INTEGER"), ("first_seen", "INTEGER"),
        ("last_seen", "INTEGER"), ("board_slug", "TEXT"), ("board_url", "TEXT")]
    hits = con.execute("SELECT j.url, j.company FROM jobs_fts f JOIN jobs j ON j.id = f.rowid "
                       "WHERE jobs_fts MATCH 'accountant' AND j.country = 'IN'").fetchall()
    assert hits == [("https://x/1", "acme")]                          # name falls back to the slug
    assert con.execute("SELECT value FROM meta WHERE key='schema'").fetchone() == ("1",)
    con.close()


@pytest.mark.parametrize("fresh, ok", [(59, False), (60, True)])
def test_sixty_percent_guard(tmp_path, fresh, ok):
    work = _work(tmp_path, [*(_line(f"https://x/{i}") for i in range(fresh)), _answered("b1")],
                 previous=[_prev(f"https://old/{i}", "b1", NOW - DAY) for i in range(100)])
    if ok:
        assert ji.merge(work, {}, NOW)["rows"] == 60
    else:
        with pytest.raises(ji.JobIndexError, match="refusing to publish"):
            ji.merge(work, {}, NOW)
    assert (work / "out" / "manifest.json").exists() is ok


def test_merge_needs_a_fetch_and_some_postings(tmp_path):
    work = _work(tmp_path, [_answered("b1")])
    with pytest.raises(ji.JobIndexError, match="no postings"):
        ji.merge(work, {}, NOW)
    (work / "previous.json").unlink()
    with pytest.raises(ji.JobIndexError, match="index-fetch"):         # unknown is not "first run"
        ji.merge(work, {}, NOW)


# --- release ----------------------------------------------------------------------------------


class FakeGitHub:
    def __init__(self, *, private=True, release=True):
        self.private, self.release = private, release
        self.assets: dict[str, dict] = {}
        self.data: dict[int, bytes] = {}
        self.log: list[str] = []
        self.auth_hosts: set[str] = set()
        self.fail: dict[str, int] = {}          # upload name -> how many times to answer 502
        self._id = 0

    def put(self, name, data):
        self._id += 1
        self.assets[name] = {"id": self._id, "name": name, "size": len(data), "state": "uploaded"}
        self.data[self._id] = data
        return self.assets[name]

    def __call__(self, req: httpx.Request) -> httpx.Response:
        if "authorization" in req.headers:
            assert req.headers["authorization"] == f"Bearer {TOKEN}"
            self.auth_hosts.add(req.url.host)
        assert TOKEN not in str(req.url)
        path, method = req.url.path.removeprefix("/repos/o/idx"), req.method
        if req.url.host == "storage.example":
            return httpx.Response(200, content=self.data[int(req.url.path.strip("/"))])
        if req.url.host == "uploads.github.com":
            name = req.url.params["name"]
            if self.fail.get(name, 0):
                self.fail[name] -= 1
                self.put(name, b"half")          # GitHub keeps the broken asset
                return httpx.Response(502)
            assert name not in self.assets, "GitHub answers 422 for a duplicate name"
            self.log.append(f"upload {name}")
            return httpx.Response(201, json=self.put(name, req.content))
        if path == "":
            return httpx.Response(200, json={"private": self.private})
        if path == "/releases/tags/job-index":
            return httpx.Response(200, json={"id": 7}) if self.release else httpx.Response(404)
        if path == "/releases" and method == "POST":
            self.release = True
            self.log.append("create release")
            return httpx.Response(201, json={"id": 7})
        if path == "/releases/7/assets":
            page = int(req.url.params["page"])
            return httpx.Response(200, json=list(self.assets.values())[(page - 1) * 100: page * 100])
        aid = int(path.rsplit("/", 1)[1])
        asset = next(a for a in self.assets.values() if a["id"] == aid)
        if method == "GET":
            return httpx.Response(302, headers={"Location": f"https://storage.example/{aid}"})
        del self.assets[asset["name"]]
        if method == "DELETE":
            self.log.append(f"delete {asset['name']}")
            return httpx.Response(204)
        new = json.loads(req.content)["name"]
        self.log.append(f"rename {asset['name']} {new}")
        self.assets[new] = {**asset, "name": new}
        return httpx.Response(200, json=self.assets[new])


def _store(gh) -> ji.ReleaseStore:
    client = httpx.Client(transport=httpx.MockTransport(gh), follow_redirects=True)
    return ji.ReleaseStore(ji.IndexSettings("o/idx", TOKEN), client, sleep=lambda _s: None)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in ("JOB_INDEX_REPO", "JOB_INDEX_TOKEN", "JOB_INDEX_OUT"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("GITHUB_RUN_ID", "42")


def _full_run(gh, tmp_path, name, lines, now):
    shard = tmp_path / f"{name}.jsonl.gz"
    with gzip.open(shard, "wt") as fh:
        fh.writelines(json.dumps(x) + "\n" for x in lines)
    work = tmp_path / name
    ji.upload_shard(_store(gh), shard, "0")
    fetched = ji.fetch(_store(gh), work)
    ji.merge(work, {}, now)
    return fetched, ji.publish(_store(gh), work)


def test_two_runs_end_to_end_manifest_last(tmp_path):
    gh = FakeGitHub(release=False)
    gh.put("shard-41-3.jsonl.gz", b"left over from a cancelled run")
    first = _full_run(gh, tmp_path, "r1", [_line("https://x/1"), _line("https://x/2", "b2"),
                                           _answered("b1"), _answered("b2")], NOW)
    assert first[0] == {"previous_rows": 0, "shards": 1}
    name1 = first[1]["published"]
    assert gh.log[0] == "create release"
    ups = [x for x in gh.log if x.startswith("upload")]
    assert ups == ["upload shard-42-0.jsonl.gz", f"upload {name1}", "upload manifest.next.json"]
    assert gh.log.index("rename manifest.next.json manifest.json") > gh.log.index(ups[-1])
    assert set(gh.assets) == {name1, "manifest.json"}                   # shard files are gone

    gh.log.clear()
    second = _full_run(gh, tmp_path, "r2", [_line("https://x/1", seen=NOW + DAY), _answered("b1")], NOW + DAY)
    assert second[0]["previous_rows"] == 2 and second[1]["rows"] == 2   # b2 was silent: carried over
    live = json.loads(gh.data[gh.assets["manifest.json"]["id"]])
    assert live["file"] == second[1]["published"] != name1
    swap = [x for x in gh.log if "manifest" in x]
    assert swap == ["upload manifest.next.json", "delete manifest.json", "rename manifest.next.json manifest.json"]
    assert gh.auth_hosts == {"api.github.com", "uploads.github.com"}    # token never sent to storage


def test_failed_index_upload_leaves_the_old_manifest_live(tmp_path):
    gh = FakeGitHub()
    _full_run(gh, tmp_path, "r1", [_line("https://x/1"), _answered("b1")], NOW)
    before = gh.data[gh.assets["manifest.json"]["id"]]
    gh.fail[f"index-{datetime.fromtimestamp(NOW + DAY, timezone.utc):%Y%m%dT%H%MZ}.sqlite.gz"] = 9
    with pytest.raises(ji.JobIndexError, match="HTTP 502") as err:
        _full_run(gh, tmp_path, "r2", [_line("https://x/1"), _answered("b1")], NOW + DAY)
    assert gh.data[gh.assets["manifest.json"]["id"]] == before and TOKEN not in str(err.value)


def test_upload_retry_replaces_half_uploaded_asset():
    gh = FakeGitHub()
    gh.fail["a.bin"] = 1
    _store(gh).upload("a.bin", b"whole")
    assert gh.data[gh.assets["a.bin"]["id"]] == b"whole"


def test_keeps_newest_three_indexes(tmp_path):
    gh = FakeGitHub()
    names = [_full_run(gh, tmp_path, f"r{d}", [_line("https://x/1"), _answered("b1")], NOW + d * DAY)[1]["published"]
             for d in range(5)]
    assert set(gh.assets) == {*names[-3:], "manifest.json"}


def test_fetch_finishes_a_half_done_manifest_swap(tmp_path):
    gh = FakeGitHub()
    _full_run(gh, tmp_path, "r1", [_line("https://x/1"), _answered("b1")], NOW)
    gh.assets["manifest.next.json"] = {**gh.assets.pop("manifest.json"), "name": "manifest.next.json"}
    assert ji.fetch(_store(gh), tmp_path / "w")["previous_rows"] == 1
    assert "manifest.json" in gh.assets


def test_fetch_rejects_a_corrupt_previous_index(tmp_path):
    gh = FakeGitHub()
    name = _full_run(gh, tmp_path, "r1", [_line("https://x/1"), _answered("b1")], NOW)[1]["published"]
    gh.data[gh.assets[name]["id"]] = b"tampered"
    with pytest.raises(ji.JobIndexError, match="sha256"):
        ji.fetch(_store(gh), tmp_path / "w")
    assert not (tmp_path / "w" / "previous.json").exists()              # so merge refuses to run


def test_public_repository_is_refused(tmp_path):
    shard = tmp_path / "s.jsonl.gz"
    shard.write_bytes(b"x")
    gh = FakeGitHub(private=False)
    with pytest.raises(ji.JobIndexError, match="not private"):
        ji.upload_shard(_store(gh), shard, "0")
    assert not gh.assets


# --- switched off ---------------------------------------------------------------------------------


@pytest.mark.parametrize("env", [{}, {"JOB_INDEX_REPO": "o/idx"}, {"JOB_INDEX_TOKEN": TOKEN}])
def test_commands_skip_without_both_settings(monkeypatch, capsys, env):
    for k, v in env.items():
        monkeypatch.setenv(k, v)

    def boom(*_a, **_k):
        raise AssertionError("no request may be made")

    monkeypatch.setattr(ji, "ReleaseStore", boom)
    for cmd in ("index-upload-shard", "index-fetch", "index-publish"):
        assert cli._cmd_index(cmd, work="w", file="f", label="0") == 0
    assert TOKEN not in "".join(capsys.readouterr())


def test_command_errors_are_loud_and_hide_the_token(monkeypatch, capsys):
    monkeypatch.setenv("JOB_INDEX_REPO", "o/idx")
    monkeypatch.setenv("JOB_INDEX_TOKEN", TOKEN)

    def broken(_store, _work):
        raise RuntimeError(f"Bearer {TOKEN}")

    monkeypatch.setattr(ji, "fetch", broken)
    assert cli._cmd_index("index-fetch", work="w") == 1
    err = capsys.readouterr().err
    assert err.startswith("::error::job-index") and TOKEN not in err
    assert TOKEN not in repr(ji.settings_from_env())


@pytest.mark.parametrize("out", [None, "shard.jsonl.gz"])
def test_jobs_run_passes_a_writer_only_when_asked(monkeypatch, tmp_path, capsys, out):
    if out:
        monkeypatch.setenv("JOB_INDEX_OUT", str(tmp_path / out))
    seen = {}

    async def fake_connect():
        async def close():
            pass
        return SimpleNamespace(close=close)

    async def fake_pass(_pool, **kw):
        seen.update(kw)
        return {"boards_attempted": 0, "boards_ok": 0}

    monkeypatch.setattr(cli, "connect", fake_connect)
    monkeypatch.setattr(cli, "run_pass", fake_pass)
    monkeypatch.setattr(sys, "argv", ["jobs", "run", "--minutes", "1", "--no-cleanup"])
    with pytest.raises(SystemExit) as exit_:
        cli.main()
    assert exit_.value.code == 0
    assert (seen["index"] is not None) == bool(out) == ("job_index" in json.loads(capsys.readouterr().out))
    assert bool(list(tmp_path.iterdir())) == bool(out)


def test_workflow_gives_the_token_only_to_index_steps():
    path = Path(__file__).resolve().parents[3] / ".github" / "workflows" / "crawl-jobs.yml"
    text = path.read_text(encoding="utf-8")
    wf = yaml.safe_load(text)
    assert "upload-artifact" not in text                                 # public repo -> public artifacts
    assert [c["cron"] for c in wf[True]["schedule"]] == ["30 7 * * *"]
    holders = {(name, step["name"]) for name, job in wf["jobs"].items() for step in job["steps"]
               if "JOB_INDEX_TOKEN" in step.get("env", {})}
    assert {j for j, _ in holders} == {"crawl", "linkedin", "job-index"} and len(holders) == 6
    assert "JOB_INDEX_TOKEN" not in {**wf["env"], **{k: v for j in wf["jobs"].values() for k, v in j.get("env", {}).items()}}
    for job in ("crawl", "linkedin"):
        step = next(s for s in wf["jobs"][job]["steps"] if "JOB_INDEX_TOKEN" in s.get("env", {}))
        assert step["continue-on-error"] is True and "INDEX_ON == 'true'" in step["if"]
    assert wf["jobs"]["job-index"]["continue-on-error"] is True
    assert "index_on == 'true'" in wf["jobs"]["job-index"]["if"]
    assert wf["jobs"]["finalize"]["needs"] == ["crawl", "linkedin"]      # retention does not wait for the index


# --- market facts (switch MARKET_TOTALS) ------------------------------------------------

_DESC = ("<p>About the role. We use Python and Kubernetes. Bachelor's degree in Computer Science "
         "required. 3+ years of experience. Visa sponsorship is available. Experience with LLMs. "
         "The salary range is $120,000 - $150,000 per year. SECRETWORD</p>")


def _described():
    job = _job(1, "Senior Software Engineer", posted=_jobs()[0].date_posted)
    job.description = _DESC
    job.employment_type = "Full-time"
    job.job_location_type = "Remote"
    return [job]


async def _shard(monkeypatch, tmp_path, name, switch, jobs=None):
    monkeypatch.setenv("MARKET_TOTALS", switch)
    writer = ji.IndexWriter(tmp_path / name)
    out = await _crawl(monkeypatch, jobs or _described(), writer)
    writer.close()
    return out, list(ji.read_shard(writer.path))


async def test_facts_only_with_the_switch_and_no_description_text(monkeypatch, tmp_path):
    jobs = _described()                                        # one posting time for both runs
    off_out, off = await _shard(monkeypatch, tmp_path, "off", "", jobs)
    on_out, on = await _shard(monkeypatch, tmp_path, "on", "1", jobs)
    assert off_out == on_out                                   # Postgres statements untouched
    assert "f" not in off[0]
    facts = on[0].pop("f")
    assert {**on[0], "seen": 0} == {**off[0], "seen": 0}
    assert facts == {"m": "remote", "t": "full_time", "c": "Austin", "p": [120000, 150000, "USD"],
                     "s": ["Python", "Kubernetes"], "d": 1, "y": 3, "v": 1, "g": 1, "a": 1}
    assert "SECRETWORD" not in json.dumps([facts, on])


async def test_a_failing_extractor_gives_no_facts_and_no_failure(monkeypatch, tmp_path):
    from src.pgpipe import job_facts

    def boom(*_):
        raise RuntimeError("bad description")

    monkeypatch.setattr(job_facts, "facts_of", boom)
    out, lines = await _shard(monkeypatch, tmp_path, "boom", "1")
    assert out[0]["upserted"] == 1 and "f" not in lines[0] and lines[-1]["board_slug"] == "acme-gh"


@pytest.mark.parametrize("text,key,value", [
    ("We do not offer visa sponsorship for this position, now or in the future.", "v", 0),
    ("We sponsor local sports teams and community events every year, proudly so.", "v", None),
    ("A bachelor's degree is preferred but not required; we care about what you build.", "g", None),
    ("Candidates must hold a Master's degree in Finance, and write clearly every day.", "g", 1),
    ("Join our friendly team and help customers choose the right coffee every morning.", "a", None),
])
def test_facts_stay_unknown_unless_stated(text, key, value):
    from src.pgpipe.job_facts import facts_of

    job = _job(1, "Clerk")
    job.description = text + " The office is close to the station and the team is friendly."
    assert facts_of(job, "US").get(key) == value


def _jobs_table(work):
    con = sqlite3.connect(work / "index.sqlite")
    try:
        schema = con.execute("SELECT sql FROM sqlite_master WHERE name = 'jobs'").fetchone()[0]
        return schema, con.execute("SELECT * FROM jobs ORDER BY url").fetchall()
    finally:
        con.close()


def _facts_table(work):
    con = sqlite3.connect(work / "index.sqlite")
    try:
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name = 'job_facts'").fetchone():
            return None
        return {u: json.loads(d) for u, d in con.execute("SELECT url, data FROM job_facts")}
    finally:
        con.close()


def test_job_facts_is_an_extra_table_and_the_jobs_table_does_not_change(tmp_path):
    plain = [_line("u1"), _answered("b1")]
    with_facts = [{**_line("u1"), "f": {"d": 1}}, _answered("b1")]
    a = _work(tmp_path / "a", plain)
    b = _work(tmp_path / "b", with_facts)
    ji.merge(a, {}, NOW)
    manifest = ji.merge(b, {}, NOW)
    assert _jobs_table(a) == _jobs_table(b)
    assert _facts_table(a) is None and _facts_table(b) == {"u1": {"d": 1}}
    assert ji.SCHEMA_VERSION == 1 and "boards_answered" in manifest
    saved = json.loads((b / ji.BOARDS_FILE).read_text(encoding="utf-8"))
    assert saved["complete"] == ["b1"] and not (b / "out" / ji.BOARDS_FILE).exists()


def test_facts_follow_carried_rows(tmp_path):
    first = _work(tmp_path / "first", [{**_line("u1", "down"), "f": {"y": 2}}, _answered("down")])
    ji.merge(first, {}, NOW)
    second = _work(tmp_path / "second", [_line("u2", "up", seen=NOW + DAY), _answered("up")])
    (second / "previous.sqlite").write_bytes((first / "index.sqlite").read_bytes())
    (second / "previous.json").write_text(json.dumps({"rows": 1}), encoding="utf-8")
    ji.merge(second, {}, NOW + DAY)
    assert _facts_table(second) == {"u1": {"y": 2}}
    saved = json.loads((second / ji.BOARDS_FILE).read_text(encoding="utf-8"))
    assert saved["complete"] == ["up"]


def test_a_bad_fact_never_fails_the_merge(tmp_path, capsys):
    work = _work(tmp_path, [{**_line("u1"), "f": {"c": "\ud800"}}, _answered("b1")])
    assert ji.merge(work, {}, NOW)["rows"] == 1
    assert _facts_table(work) is None and "job_facts left out" in capsys.readouterr().err


def test_market_totals_step_is_switched_and_after_publish():
    path = Path(__file__).resolve().parents[3] / ".github" / "workflows" / "crawl-jobs.yml"
    wf = yaml.safe_load(path.read_text(encoding="utf-8"))
    steps = wf["jobs"]["job-index"]["steps"]
    names = [s.get("run", "") for s in steps]
    at = next(i for i, r in enumerate(names) if "market-totals" in r)
    assert at > next(i for i, r in enumerate(names) if "index-publish" in r)
    step = steps[at]
    assert step["if"] == "vars.MARKET_TOTALS == '1'" and step["continue-on-error"] is True
    assert "env" not in step
    assert wf["jobs"]["crawl"]["env"]["MARKET_TOTALS"] == "${{ vars.MARKET_TOTALS }}"


def test_fast_windows_find_what_the_full_parsers_find():
    from src.core.experience_extract import extract_experience
    from src.core.technology_resolve import match_technologies
    from src.pgpipe.job_facts import _number_windows, _skills
    from src.report import salary

    filler = "Our team builds friendly products for customers in many places. " * 40
    for stated in ("The salary range is $120,000 - $150,000 per year.",
                   "Gehalt: 55.000 € bis 65.000 € brutto pro Jahr.",
                   "Compensation: USD 90,000 to USD 110,000 annually.",
                   "Salary: £45,000 - £55,000 per annum.",
                   "Minimum 4 years of experience with Go, C++, .NET, Node.js and PL/SQL.",
                   "Mindestens 3 Jahre Berufserfahrung mit SAP und Excel."):
        text = f"{filler}{stated} {filler}"
        pay_text, years_text = _number_windows(text)
        assert salary.normalize(None, pay_text or None) == salary.normalize(None, text), stated
        assert extract_experience(years_text) == extract_experience(text), stated
        assert _skills(text) == match_technologies(text), stated
