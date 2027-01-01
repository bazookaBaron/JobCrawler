from __future__ import annotations

import asyncio
import json

import pytest
from selectolax.parser import HTMLParser

from src.pgpipe import enrich_india_web as w
from src.pgpipe import enrich_regions as er
from src.pgpipe import leads_balance as lb


@pytest.mark.parametrize("url", ["https://www.acme.co.in/careers", "https://acme.in/about/career.php", "https://careers.acme.in/jobs/",
                                 "https://acme.ac.in/recruitment/", "https://acme.in/work-with-us"])
def test_careers_page(url):
    assert w.career_page(url)


@pytest.mark.parametrize("url", ["https://acme.in/jobs/nurse-pune-12", "https://freejobs.in/careers", "https://x.gov.in/career", "https://acme.com/careers",
                                 "https://acme.in/category/careers/", "https://shop.acme.in/careers", "https://acme.in/careers?id=4", "https://acme.in/"])
def test_not_a_careers_page(url):
    assert w.career_page(url) is None


def test_index_lines():
    line = b'in,acme)/careers 20261201 ' + json.dumps({"url": "https://acme.in/careers", "status": "200", "mime-detected": "text/html"}).encode()
    assert w.index_urls([line, line.replace(b'"200"', b'"404"'), b"junk"]) == [("acme.in", "https://acme.in/careers")]


def test_name_and_sector():
    page = HTMLParser("<title>Careers | Acme Hospitals Pvt Ltd</title>")
    assert w.employer_name(page, "acmehospitals.in") == "Acme Hospitals Pvt Ltd"
    assert w.employer_name(HTMLParser("<title>Home</title>"), "zenith.in") == "Zenith"
    assert w.sector_of("Acme multi-speciality hospital", "patients clinic", "acme.in") == ("hospital", "healthcare")
    assert w.sector_of("", "", "acme.ac.in")[0] == "education"
    assert w.sector_of("Welcome", "hello", "acme.in") == ("unknown", "other")


def test_names_are_tidied_and_say_the_sector():
    assert w.tidy_name("Welcome to Acme Pvt Ltd | Best pumps in India") == "Acme Pvt Ltd"
    assert w.tidy_name("Acme Group \\u2013 Exporters") == "Acme Group"
    assert w.tidy_name("V-Mart Retail Ltd") == "V-Mart Retail Ltd"
    assert w.sector_from_name("Solaris Legal")[0] == "legal"
    assert w.sector_from_name("Acme") is None and w.sector_from_name("Acme Hospital and School") is None


def crawl(monkeypatch, pages):
    class Site:
        def __init__(self, *_): self.robots = {}
        async def page(self, url): return (url, pages[url]) if url in pages else None

    async def yes(*_): return True
    monkeypatch.setattr(w, "Site", Site)
    monkeypatch.setattr(er, "allowed", yes)
    return asyncio.run(w.crawl_employer(None, er.Gate(), {}, "acme.in", ["https://acme.in/careers"]))


def test_crawl(monkeypatch):
    home, jobs = "<title>Acme Steel</title><body>Pune, India</body>", "<p>hr@acme.in, priya@acme.in, jobs@other.in</p>"
    status, _, found, info = crawl(monkeypatch, {"https://acme.in/": home, "https://acme.in/careers": jobs})
    assert (status, found, info["name"]) == ("ok", {"hr@acme.in": "https://acme.in/careers"}, "Acme Steel")
    assert crawl(monkeypatch, {"https://acme.in/careers": jobs})[0] == "not_india"
    assert crawl(monkeypatch, {"https://acme.in/": "<title>Sarkari result</title>", "https://acme.in/careers": jobs})[2] == {}


def test_loader_uses_the_company_we_already_have():
    state = lb.State({"acme": {"name": "Acme", "domain": "acme.com", "jobs": {}, "shared": 0, "family": "", "checked": False}}, [], set())
    con = er.open_out(":memory:")
    con.execute(w.SCHEMA)
    con.execute("insert into employer values('acme.in','Acme','manufacturing','manufacturing')")
    er.save(con, er.target("acme-in", "Acme", "acme.in", "IN", "manufacturing", origin="web_index"), "hr@acme.com", "https://acme.in/careers", "website", True)
    er.save(con, er.target("new-in", "New", "new.in", "IN", "other", origin="web_index"), "hr@new.in", "https://new.in/careers", "website", True)
    report, _, add, new = lb.summary(state, lb.read_leads(con))
    assert [x["company_slug"] for x in add] == ["acme", "new-in"] and [c["slug"] for c in new] == ["new-in"]
    assert report["add_by_sector"] == {"manufacturing": 1} and report["add_by_region"] == {"IN": 2}


def test_verify_drops_what_the_page_no_longer_shows(monkeypatch):
    class Site:
        def __init__(self, *_): self.robots = {}
        async def page(self, url):
            return (url, "<p>Write to hr@acme.in</p><p>Report any suspicious mail to careers@acme.in</p>") if "acme" in url else None

    async def yes(*_): return True
    monkeypatch.setattr(er, "Site", Site)
    monkeypatch.setattr(er, "allowed", yes)
    con = er.open_out(":memory:")
    for dom, box in (("acme.in", "hr"), ("acme.in", "careers"), ("acme.in", "jobs"), ("down.in", "hr")):
        er.save(con, er.target(dom, dom, dom, "IN", origin="web_index"), f"{box}@{dom}", f"https://{dom}/careers", "website", True)
    assert asyncio.run(er.verify(con, 1)) == {"confirmed": 1, "removed": 2, "unreadable": 1, "left": 0}
    assert {r[0] for r in con.execute("select email from lead")} == {"hr@acme.in", "hr@down.in"}
