"""The public jobs search file: labels, places, duplicates, the file itself, publishing.
No network and no database; GitHub is the fake of test_job_index."""

from __future__ import annotations

import gzip
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

import pytest
import yaml

from src.pgpipe import cli
from src.pgpipe import job_index as ji
from src.pgpipe import search_index as si
from src.pgpipe import search_labels as sl

sys.path.insert(0, str(Path(__file__).parent))
from test_job_index import FakeGitHub, _crawl, _job, _store  # noqa: E402

NOW = 1_800_000_000
DAY = 86400


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in ("JOB_INDEX_REPO", "JOB_INDEX_TOKEN", "JOB_INDEX_OUT", "SEARCH_FILE", "MARKET_TOTALS"):
        monkeypatch.delenv(k, raising=False)


# --- labels -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("title", "field", "level"),
    [
        ("Sales Associate", "retail", None),
        ("Registered Behavior Technician (RBT)", "healthcare", None),
        ("Custodian", "trades", None),
        ("Nurse Recruiter", "hr", None),
        ("Medical Sales Representative", "sales", None),
        ("School Bus Driver", "trades", None),
        ("Health and Safety Manager", "energy", None),
        ("Quality Assurance Technician", "mechanical", None),
        ("Senior Associate, Assurance", "finance", "senior"),
        ("Pflegefachkraft (m/w/d)", "healthcare", None),
        ("Softwareentwickler Java (m/w/d)", "software", None),
        ("Verkäufer (m/w/d)", "retail", None),
        ("Infirmier de nuit H/F", "healthcare", None),
        ("Magazijnmedewerker", "supply_chain", None),
        ("Księgowa / Księgowy", "finance", None),
        ("Dependiente/a", "retail", None),
        ("IN_Manager_Python Developer_Pune", "software", "manager"),
        ("Principal .Net Engineer", "software", "lead"),
        ("Zoo Keeper", None, None),
        ("Senior Engineer", None, "senior"),
        ("Store Manager", "retail", "manager"),
        ("Manager, Engineering", "software", "manager"),
        ("Account Manager", "sales", None),
        ("Product Manager", "product_project", None),
        ("Business Development Manager", "sales", None),
        ("Vice President of Sales", "sales", "director"),
        ("Executive Assistant to the CEO", "operations", None),
        ("Art Director", "design", None),
        ("Senior Living Caregiver", "healthcare", None),
        ("Lead Generation Specialist", None, None),
        ("Praktikum Marketing", "marketing", "entry"),
    ],
)
def test_field_and_level(title, field, level):
    got = sl.labels_of(title)
    assert (got.field, got.level) == (field, level)


def test_department_helps_only_when_the_title_does_not_say():
    assert sl.labels_of("Associate II", "Nursing").field == "healthcare"
    assert sl.labels_of("Associate II", "Operations").field is None  # says nothing
    assert sl.labels_of("Registered Nurse", "Finance").field == "healthcare"


def test_mode_and_type_are_never_guessed():
    assert sl.mode_of("Nurse", "Dallas, TX") is None
    assert sl.mode_of("Engineer (Remote)", "") == "remote"
    assert sl.mode_of("Engineer", "Hybrid - London") == "hybrid"
    assert sl.mode_of("Hybrid Cloud Engineer", "") is None
    assert sl.mode_of("Remote Sensing Analyst", "") is None
    assert sl.type_of("Barista - Part Time") == "part_time"
    assert sl.type_of("Full Time / Part Time Barista") is None
    assert sl.type_of("Travel Nurse (Contract)") == "contract"
    assert sl.type_of("Contract Manager") is None
    assert sl.type_of("Stagiaire Comptabilité") == "internship"


@pytest.mark.parametrize(
    ("raw", "region", "want"),
    [
        ("Berlin, DE", "EU", ("DE", "Berlin", None)),  # not Delaware
        ("München, Bayern", "EU", ("DE", "Munich", None)),
        ("London, United Kingdom", "EU", ("GB", "London", None)),
        ("Warszawa, Polska", "EU", ("PL", "Warsaw", None)),
        ("Poland - Remote", "EU", ("PL", None, None)),
        ("Remote - Europe", "EU", (None, None, None)),
        ("Portland, ME", "US", ("US", "Portland", "ME")),
        ("Bangalore", "IN", ("IN", "Bengaluru", None)),
        ("Remote", "US", ("US", None, None)),
    ],
)
def test_places(raw, region, want):
    p = si.place_of(raw, region)
    assert (p.country, p.city, p.state) == want


# --- building -----------------------------------------------------------------------------


def _line(n, title="Registered Nurse", loc="Dallas, TX", country="US", **kw):
    return {
        "url": f"https://x.example/{n}", "title": title, "company_slug": "acme",
        "location": loc, "country": country, "source": "greenhouse", "external_id": str(n),
        "seniority": None, "role_family": "other", "posted_at": NOW - n * 3600, "seen": NOW,
        "board": "b1", **kw,
    }  # fmt: skip


def _work(tmp_path, lines, name="w", now=NOW):
    """A work folder as `jobs index-merge` leaves it."""
    work = tmp_path / name
    (work / "shards").mkdir(parents=True)
    (work / "previous.json").write_text("null")
    with gzip.open(work / "shards" / "s.jsonl.gz", "wt", encoding="utf-8") as fh:
        board = {"board_slug": "b1", "board_url": "https://x.example/b", "partial": False}
        fh.writelines(json.dumps(x) + "\n" for x in [*lines, board])
    ji.merge(work, {"acme": "Acme Inc"}, now)
    return work


def _rows(work, sql, *args):
    con = sqlite3.connect(work / "search.sqlite")
    try:
        return con.execute(sql, args).fetchall()
    finally:
        con.close()


def _key(n):
    return hashlib.sha256(f"https://x.example/{n}".encode()).hexdigest()[:16]


def test_file_follows_the_contract(tmp_path):
    lines = [
        _line(3, "Senior Nurse Manager", "Berlin, DE", "EU", x={
            "l": ["Berlin, DE", "Paris, France", "Dallas, TX"], "m": "hybrid", "t": "Part-time"}),
        _line(1, f={"p": [90000, 120000, "USD"], "s": ["Epic", "ICU"], "y": 2}),
        _line(2, "SDE II", "Remote - India", "IN", posted_at=None, source="linkedin"),
    ]  # fmt: skip
    work = _work(tmp_path, lines)
    ours = (work / "index.sqlite", work / "out" / "manifest.json")
    before = [p.read_bytes() for p in ours]
    out = si.build(work)
    assert [p.read_bytes() for p in ours] == before  # Auto Apply's file is not touched

    manifest = json.loads((work / si.OUT / si.MANIFEST).read_text())
    data = (work / si.OUT / manifest["file"]).read_bytes()
    assert si._FILE_RE.match(manifest["file"]) and manifest["schema"] == 1
    assert manifest["sha256"] == hashlib.sha256(data).hexdigest() and manifest["bytes"] == len(data)
    assert gzip.decompress(data) == (work / "search.sqlite").read_bytes()
    assert manifest["by_region"] == {"US": 1, "IN": 1, "EU": 1} == {**out["by_region"]}
    assert manifest["by_country"] == {"DE": 1, "IN": 1, "US": 1}
    assert manifest["rows"] == manifest["index_rows"] == 3

    # the undated job sorts by first_seen, which is now: newest first
    jobs = _rows(work, "SELECT id, key, company, city, country, source, posted, pay, years, skills,"
                       " locations FROM jobs ORDER BY id")  # fmt: skip
    assert [j[1] for j in jobs] == [_key(2), _key(1), _key(3)]
    assert jobs[0][2:7] == ("Acme Inc", None, "IN", "linkedin", None)
    assert jobs[1][7:10] == ("[90000,120000,\"USD\"]", 2.0, "Epic, ICU")
    assert jobs[2][3:5] == ("Berlin", "DE")
    assert json.loads(jobs[2][10]) == ["Berlin, DE", "Paris, France", "Dallas, TX"]

    enums = json.loads(_rows(work, "SELECT value FROM meta WHERE key='enums'")[0][0])
    no = {k: {e["slug"]: e["id"] for e in v} for k, v in enums.items()}
    facet = _rows(work, "SELECT country, region, field, role, mode, type, level, posted, has_pay,"
                        " source, job_group FROM facet ORDER BY id")  # fmt: skip
    assert facet[2][:3] == (276, 3, no["field"]["healthcare"])
    assert facet[2][4:7] == (no["mode"]["hybrid"], no["type"]["part_time"], no["level"]["manager"])
    assert facet[1][3] == no["role"]["registered-nurse"] and facet[1][8] == 1
    assert facet[0][7] == NOW and facet[0][9] == no["source"]["linkedin"]
    assert [f[10] for f in facet] == [no["job_group"]["tech"]] + [no["job_group"]["other"]] * 2
    assert {e["slug"]: e["group"] for e in enums["field"]}["finance"] == "corporate"

    def found(q):
        return [r[0] for r in _rows(work, "SELECT rowid FROM fts WHERE fts MATCH ? ORDER BY 1", q)]

    assert found("rn") == [2] and found('"software engineer"') == [1]
    assert found("germany") == [3] and found("paris") == [3] and found("usa") == [2]

    counts = {(s, f, v): n for s, f, v, n in _rows(work, "SELECT * FROM counts")}
    assert counts[0, "total", 0] == 3 and counts[3, "total", 0] == counts[276, "total", 0] == 1
    assert counts[0, "posted", 1] == counts[0, "posted", 7] == 3
    assert counts[0, "field", no["field"]["healthcare"]] == 2
    names = _rows(work, "SELECT kind, slug, main, n FROM suggest WHERE norm LIKE 'nurse%'")
    assert ("role", "registered-nurse", 0, 1) in names
    sql = "SELECT count(*) FROM suggest WHERE kind='city' AND norm='germany'"
    assert _rows(work, sql) == [(0,)]


def test_every_list_page_uses_an_index(tmp_path):
    work = _work(tmp_path, [_line(i) for i in range(1, 9)])
    si.build(work)
    for where in ("country=840", "country=840 AND field=20", "region=3", "region=3 AND field=1",
                  "city=1", "company=1"):  # fmt: skip
        sql = f"EXPLAIN QUERY PLAN SELECT id FROM facet WHERE {where} AND id>5 ORDER BY id LIMIT 25"
        plan = " ".join(r[3] for r in _rows(work, sql))
        assert "USING" in plan and "INDEX" in plan and "TEMP B-TREE" not in plan


def test_duplicates_hide_behind_the_company_board(tmp_path):
    work = _work(tmp_path, [
        _line(1, source="linkedin", posted_at=NOW),
        _line(2, title="REGISTERED  NURSE"),
        _line(3, loc="Dallas, Texas"),
        _line(4, loc="Austin, TX"),
    ])  # fmt: skip
    assert si.build(work)["hidden_duplicates"] == 2
    assert _rows(work, "SELECT key, also_n FROM jobs ORDER BY id") == [(_key(2), 2), (_key(4), 0)]
    assert sorted(_rows(work, "SELECT key, id FROM alias")) == sorted([(_key(1), 1), (_key(3), 1)])


def test_two_urls_with_one_key_fail_the_build(tmp_path, monkeypatch):
    work = _work(tmp_path, [_line(1), _line(2, "Chef")])
    monkeypatch.setattr(si, "key_of", lambda _url: "0" * 16)
    with pytest.raises(si.SearchIndexError, match="share one key"):
        si.build(work)
    assert not (work / si.OUT / si.MANIFEST).exists()


def test_guard_total_and_per_region():
    old = {"rows": 10_000, "by_region": {"US": 8000, "IN": 1900, "EU": 100}}
    si.guard({"rows": 1, "by_region": {}}, None)
    si.guard({"rows": 9000, "by_region": {"US": 7800, "IN": 1200, "EU": 0}}, old)  # EU too small
    with pytest.raises(si.SearchIndexError, match="all has 5000"):
        si.guard({"rows": 5000, "by_region": {"US": 4900, "IN": 1900}}, old)
    with pytest.raises(si.SearchIndexError, match="IN has 900"):
        si.guard({"rows": 9000, "by_region": {"US": 8100, "IN": 900}}, old)


# --- publishing ---------------------------------------------------------------------------


def _run(gh, tmp_path, name, lines, now=NOW):
    work = _work(tmp_path, lines, name, now)
    si.build(work, _store(gh))
    return work, si.publish(_store(gh), work)


def test_publish_is_manifest_last_keeps_three_and_leaves_the_index_alone(tmp_path):
    gh = FakeGitHub()
    gh.put("index-20200101T0000Z.sqlite.gz", b"i")
    gh.put("manifest.json", b"m")
    for day in range(5):
        now = NOW + day * DAY
        _run(gh, tmp_path, f"d{day}", [_line(1, seen=now)], now)
    first = [x for x in gh.log if "search-" in x][:3]
    assert first[0].startswith("upload search-2") and first[1] == f"upload {si.MANIFEST_NEXT}"
    assert first[2] == f"rename {si.MANIFEST_NEXT} {si.MANIFEST}"
    files = sorted(n for n in gh.assets if si._FILE_RE.match(n))
    live = json.loads(gh.data[gh.assets[si.MANIFEST]["id"]])
    assert len(files) == 3 and live["file"] == files[-1]
    assert {"index-20200101T0000Z.sqlite.gz", "manifest.json"} <= set(gh.assets)


def test_index_cleanup_does_not_remove_search_files(tmp_path):
    gh = FakeGitHub()
    work, _ = _run(gh, tmp_path, "a", [_line(1)])
    ji.publish(_store(gh), work)
    assert si.MANIFEST in gh.assets and any(si._FILE_RE.match(n) for n in gh.assets)


def test_a_big_loss_keeps_the_published_file(tmp_path):
    gh = FakeGitHub()
    _run(gh, tmp_path, "a", [_line(i, f"Nurse {i}") for i in range(10)])
    log = list(gh.log)
    work = _work(tmp_path, [_line(1)], "b", NOW + DAY)
    with pytest.raises(si.SearchIndexError, match="refusing"):
        si.build(work, _store(gh))
    with pytest.raises(si.SearchIndexError, match="nothing to publish"):
        si.publish(_store(gh), work)
    assert gh.log == log


def test_carried_over_job_keeps_what_only_the_crawl_knew(tmp_path):
    gh = FakeGitHub()
    x = {"l": ["Dallas, TX", "Austin, TX"], "m": "remote", "t": "contract", "d": "Nursing"}
    _run(gh, tmp_path, "a", [_line(1, "Associate II", x=x)])
    work, _ = _run(gh, tmp_path, "b", [_line(1, "Associate II")], NOW + DAY)
    got = _rows(work, "SELECT locations, mode, type, field > 0 FROM jobs JOIN facet USING(id)")
    assert got == [('["Dallas, TX","Austin, TX"]', 1, 3, 1)]


# --- crawl side and switches ------------------------------------------------------------------


async def test_shard_lines_change_only_with_the_switch(monkeypatch, tmp_path):
    job = _job(1, "Nurse")
    job.locations = [f"Dallas, TX {i}" for i in range(9)]
    job.employment_type, job.job_location_type = "Full-time", "Remote"
    lines = {}
    for switch in ("", "1"):
        monkeypatch.setenv("SEARCH_FILE", switch)
        writer = ji.IndexWriter(tmp_path / f"s{switch}.jsonl.gz")
        await _crawl(monkeypatch, [job], writer)
        writer.close()
        assert writer.errors == 0
        lines[switch] = list(ji.read_shard(writer.path))
    extra = lines["1"][0].pop("x")
    lines["1"][0]["seen"] = lines[""][0]["seen"]
    assert lines["1"] == lines[""]
    assert len(extra["l"]) == si.MAX_PLACES and {"m", "t"} <= set(extra)


async def test_broken_extras_never_lose_a_board(monkeypatch, tmp_path):
    monkeypatch.setenv("SEARCH_FILE", "1")
    monkeypatch.setattr(si, "extras_of", lambda _r: 1 / 0)
    writer = ji.IndexWriter(tmp_path / "s.jsonl.gz")
    await _crawl(monkeypatch, [_job(1, "Nurse")], writer)
    writer.close()
    assert writer.summary() == {"jobs": 1, "boards": 1, "errors": 0}


def test_cli_builds_locally_and_prints_no_job_data(tmp_path, monkeypatch, capsys):
    work = _work(tmp_path, [_line(1, "Secretname Nurse")])
    sample = tmp_path / "sample.tsv"
    argv = ["jobs", "search-build", "--dir", str(work), "--sample-out", str(sample)]
    monkeypatch.setattr(sys, "argv", argv)
    with pytest.raises(SystemExit) as done:
        cli.main()
    text = "".join(capsys.readouterr())
    assert done.value.code in (0, None) and '"rows": 1' in text
    assert "Secretname" not in text and "x.example" not in text and "acme" not in text.lower()
    assert "Secretname Nurse\tDallas, TX\tUS\tDallas\thealthcare" in sample.read_text("utf-8")

    (work / "index.sqlite").write_bytes(b"broken")
    monkeypatch.setattr(sys, "argv", argv[:4])
    with pytest.raises(SystemExit) as failed:
        cli.main()
    assert failed.value.code == 1 and "::error::search-file" in capsys.readouterr().err


def test_workflow_steps_are_on_unless_switched_off_and_cannot_fail_the_crawl():
    path = Path(__file__).resolve().parents[3] / ".github" / "workflows" / "crawl-jobs.yml"
    jobs = yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"]
    steps = jobs["job-index"]["steps"]
    runs = [s.get("run", "") for s in steps]
    published = next(i for i, r in enumerate(runs) if "jobs index-publish" in r)
    ours = [i for i, r in enumerate(runs) if "jobs search-" in r]
    assert len(ours) == 2 and min(ours) > published
    for i in ours:
        assert steps[i]["if"].startswith("(vars.SEARCH_FILE || '1') != '0'")  # unset == '0' on GitHub
        assert steps[i]["continue-on-error"] is True and steps[i]["timeout-minutes"] <= 10
    assert jobs["job-index"]["continue-on-error"] is True
    assert jobs["crawl"]["env"]["SEARCH_FILE"] == "${{ vars.SEARCH_FILE || '1' }}"
