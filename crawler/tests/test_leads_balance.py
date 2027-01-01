from __future__ import annotations

import asyncio
import json
from datetime import date

import pytest

from src.pgpipe import enrich_regions as er
from src.pgpipe import lead_region as lr
from src.pgpipe import leads_balance as lb


@pytest.mark.parametrize("local", ["careers", "hr", "hrd", "hr.india", "careers-mumbai", "recruitment", "talent.acquisition", "human.resources",
                                   "bewerbung", "acme.careers", "join.us", "hrindia"])
def test_role_mailboxes(local):
    assert er.is_shared_mailbox(local, "acme")


@pytest.mark.parametrize("local", ["priya.hr", "john.smith", "hr.priya", "info", "sales", "privacy.hr", "director.hr", "contact", "noreply.jobs", ""])
def test_people_and_other_mailboxes_are_refused(local):
    assert not er.is_shared_mailbox(local, "acme")


def test_page_reader():
    html = """<html><head><title>Acme</title></head><body>
      <p>Send your CV to <a href="mailto:Careers@acme.co.in?subject=CV">us</a> or hr [at] acme.co.in</p>
      <div>Priya Rao, HR Manager <a href="mailto:priya.rao@acme.co.in">mail</a></div>
      <p>jobs@parentgroup.com</p><p>For disability accommodation write to recruitment@acme.co.in</p></body></html>"""
    assert er.shared_from_html(html, "acme.co.in") == ["careers@acme.co.in", "hr@acme.co.in"]
    assert "jobs@parentgroup.com" in er.shared_from_html(html, "acme.co.in", careers=True)
    assert er.shared_from_html("<body>hr@gmail.com careers@greenhouse.io</body>", "acme.com", careers=True) == []


def test_advert_reader_keeps_only_the_companys_own_mailbox():
    raw = "<p>Mail careers@acme.com or jobs@other-agency.com.</p><p>Beware of fraud: we never write from hr@acme.com</p>"
    assert er.shared_from_advert(raw, "acme.com", "acme", "Acme") == ["careers@acme.com"]


def test_links_name_and_workday_address():
    html = '<a href="/careers">Careers</a><a href="/contact">Contact</a><a href="/blog/careers">x</a><a href="https://else.com/jobs">Jobs</a>'
    assert er.pick(html, "https://acme.com/", "acme.com") == ["https://acme.com/careers", "https://acme.com/contact"]
    assert er.names_company("<title>Apollo Hospitals | Home</title>", "Apollo Hospitals", "apollohospitals.com")
    assert not er.names_company("<title>Domain for sale</title>", "Apollo Hospitals", "apollohospitals.com")
    assert er.workday_api("https://acme.wd3.myworkdayjobs.com/en-US/Ext/job/Pune/Nurse_R1") == \
        "https://acme.wd3.myworkdayjobs.com/wday/cxs/acme/Ext/job/Pune/Nurse_R1"
    assert er.workday_api("https://acme.com/job/1") is None


def test_mx():
    assert er.mx_ok({"Status": 0, "Answer": [{"type": 15, "data": "10 mx.acme.com."}]}) is True
    assert er.mx_ok({"Status": 0, "Answer": [{"type": 15, "data": "0 ."}]}) is False
    assert er.mx_ok({"Status": 3}) is False
    assert er.mx_ok({"Status": 2}) is None


def state():
    def co(name, domain, us, ind, eu, shared=0):
        return {"name": name, "domain": domain, "jobs": {"US": us, "IN": ind, "EU": eu}, "shared": shared, "family": "sales", "checked": False}
    cos = {"local": co("Local", "local.in", 0, 9, 0), "big": co("Big", "big.com", 90, 30, 0), "small": co("Small", "small.in", 0, 2, 0),
           "has": co("Has", "has.in", 0, 50, 0, 1), "nodomain": co("No", "", 0, 9, 0), "usco": co("Us", "usco.com", 20, 0, 0)}
    def ct(i, slug, email, country=None, kind="shared"):
        return {"id": i, "slug": slug, "country": country, "regions": None, "kind": kind, "source": "website", "n": 1, "ev": lr.Evidence(email=email)}
    return lb.State(cos, [ct(1, "usco", "hr@usco.com"), ct(2, "has", "hr@has.in", "IN"), ct(3, "big", "hr@big.com"), ct(4, "usco", "jobs@usco.com", "US"),
                          ct(5, "nodomain", None)], {lb.key_hash("has", "hr@has.in")})


EMPLOYERS = [{"region": "IN", "family": "healthcare", "domain": "clinic.in", "name": "Clinic"},
             {"region": "IN", "family": "sales", "domain": "other.in", "name": "Local"},
             {"region": "EU", "family": "legal", "domain": "law.de", "name": "Law"}]


def test_plan_puts_local_employers_first():
    todo = lb.plan(state(), "IN", EMPLOYERS)
    assert [t["slug"] for t in todo] == ["local", "small", "clinic", "local-in", "big"]
    due = [d for d in range(1, 31) if any(t["slug"] == "clinic" for t in lb.plan(state(), "IN", EMPLOYERS, date(2026, 6, d)))]
    assert len(due) == 1


def test_split_and_region_behind():
    s = state()
    fixed = lb.resolve_unknown(s)
    assert {(r["id"], r["country"], r["how"]) for r in fixed} == {(1, "US", "open_jobs"), (3, None, "open_jobs_multi"), (5, "IN", "open_jobs")}
    counts = lb.split(s, fixed)
    assert (counts["US"]["total"], counts["IN"]["total"], counts["EU"]["total"], counts["multi"]["total"]) == (2, 2, 0, 1)
    assert lb.behind(counts) == "EU"
    assert lb.reach(s, fixed) == {"US": 3, "IN": 3}


def test_loader_dry_run():
    s, con = state(), er.open_out(":memory:")
    new = er.target("clinic", "Clinic", "clinic.in", "IN", "healthcare", origin="employer_list")
    old = er.target("has", "Has", "has.in", "IN", "sales", 0, 50, 0)
    er.save(con, new, "careers@clinic.in", "https://clinic.in/careers", "website", True)
    er.save(con, new, "jobs@clinic.in", "https://clinic.in/careers", "website", False)
    er.save(con, new, "hr@clinic.in", "https://clinic.in/careers", "website", None)
    er.save(con, old, "hr@has.in", "https://has.in/", "website", True)
    er.save(con, er.target("gone", "Gone", "gone.in"), "hr@gone.in", "https://gone.in/", "website", True)
    report, _, add, companies = lb.summary(s, lb.read_leads(con))
    assert [x["email"] for x in add] == ["careers@clinic.in"] and [c["slug"] for c in companies] == ["clinic"]
    assert add[0]["country"] == "IN" and add[0]["source_url"] and add[0]["seen_at"]
    assert report["left_out"] == {"domain takes no mail or not verified": 2, "already stored": 1, "company gone": 1}
    assert report["after_load"]["IN"]["shared"] == report["after_country_fix"]["IN"]["shared"] + 1
    assert "@" not in json.dumps(report)


def test_crawl_with_a_fake_site(monkeypatch):
    pages = {"https://acme.in/": '<title>Acme</title><a href="/careers">Careers</a>', "https://acme.in/careers": "<p>careers@acme.in</p>"}

    class Site:
        def __init__(self, *_): self.robots = {"https://acme.in": type("R", (), {"crawl_delay": lambda *_: 4})()}
        async def allowed(self, url): return True
        async def page(self, url): return (url, pages[url]) if url in pages else None

    monkeypatch.setattr(er, "Site", Site)
    gate = er.Gate()
    status, n, found = asyncio.run(er.crawl_site(None, gate, {}, "Acme", "acme.in", True))
    assert (status, found) == ("ok", {"careers@acme.in": "https://acme.in/careers"})
    assert dict(gate._keys("acme.in"))["acme.in"] == 4


def test_nightly_is_off_by_default(monkeypatch):
    monkeypatch.delenv("LEADS_BALANCE", raising=False)
    args = type("A", (), {"cmd": "nightly", "max_minutes": 1, "write": True})()
    assert "off" in asyncio.run(lb._main(args))


def test_employer_list_is_clean():
    rows = lb.read_employers()
    assert len({r["domain"] for r in rows}) == len(rows)
    assert {r["region"] for r in rows} == {"IN", "EU"} and "@" not in lb.EMPLOYERS.read_text(encoding="utf-8")
