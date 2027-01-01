"""Nightly Workday extras: counts from the list, a few adverts on rotation, and nothing private in the logs."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import date, timedelta

import httpx
import structlog

from src.core.monitors import DiscoveredJob
from src.pgpipe import workday_extras as wx

BOARD = {"board_slug": "acme-careers", "company_slug": "acme", "metadata": {},
         "board_url": "https://acme.wd5.myworkdayjobs.com/Careers"}
JOBS = [DiscoveredJob(url=f"https://acme.wd5.myworkdayjobs.com/Careers/job/Austin-TX/x_{i}", title=t, locations=["Austin, TX"])
        for i, t in enumerate(["Software Engineer", "Senior Software Engineer", "Registered Nurse", "Accountant"])]
TEXT = ("<p>The pay range for this role is $120,000 - $150,000 per year.</p>"
        "<p>Questions? Contact our recruiter at jane.roe@acme.com</p>")


class Conn:
    def __init__(self, contacts=0):
        self.rows, self.contacts = {}, contacts

    @asynccontextmanager
    async def transaction(self):
        yield

    async def executemany(self, sql, rows):
        self.rows[sql.split("crawler.")[1].split()[0]] = list(rows)

    async def fetchval(self, *_):
        return self.contacts


class Pool:
    known = ()          # role families whose pay is stored already

    def __init__(self, conn):
        self.conn = conn

    async def fetch(self, *_):
        return [{"role_family": f} for f in self.known]

    async def fetchrow(self, *_):
        return {"name": "Acme", "website": "https://acme.com"}

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


def go(monkeypatch, status=200, due=True, contacts=0, conn=None, jobs=JOBS):
    monkeypatch.setattr(wx, "_refused", False)
    monkeypatch.setattr(wx, "due", lambda *_: due)
    monkeypatch.setattr(wx.settings.__class__, "workday_gap_seconds", 0.0, raising=False)
    calls, conn = [], conn or Conn(contacts)

    def reply(req):
        calls.append(str(req.url))
        return httpx.Response(status, json={"jobPostingInfo": {"jobDescription": TEXT, "location": "Austin, TX"}})

    async def main():
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as http:
            await wx.record_extras(Pool(conn), BOARD, jobs, http)
    with structlog.testing.capture_logs() as logs:
        asyncio.run(main())
    return conn, calls, logs


def test_counts_every_role_without_a_request(monkeypatch):
    conn, calls, _ = go(monkeypatch, due=False)
    assert calls == []
    got = {(r[1], r[2]): r[3] for r in conn.rows["company_hiring"]}
    assert got[("software", "US")] == 2 and got[("healthcare", "US")] == 1
    assert conn.rows["company_pay"] == [] and conn.rows["company_contact"] == []


def test_adverts_on_rotation_and_private_logs(monkeypatch):
    conn, calls, logs = go(monkeypatch)
    assert len(calls) == wx.DETAILS
    assert calls[0].startswith("https://acme.wd5.myworkdayjobs.com/wday/cxs/acme/Careers/job/Austin-TX/")
    assert conn.rows["company_pay"][0][5:9] == ("USD", 120000, 135000, 150000)
    assert [c[1] for c in conn.rows["company_contact"]] == ["jane.roe@acme.com"]
    assert "jane" not in str(logs).lower() and "@" not in str(logs)


def test_first_refusal_ends_advert_reading(monkeypatch):
    conn, calls, _ = go(monkeypatch, status=429)
    assert len(calls) == 1 and wx._refused
    assert conn.rows["company_hiring"]


def test_full_company_gets_no_more_contacts(monkeypatch):
    conn, *_ = go(monkeypatch, contacts=10)
    assert conn.rows["company_contact"] == []


def test_database_error_is_contained_and_not_quoted(monkeypatch):
    class Bad(Conn):
        async def executemany(self, sql, rows):
            raise RuntimeError("duplicate (jane.roe@acme.com)")
    _, _, logs = go(monkeypatch, conn=Bad())
    assert logs[-1]["event"] == "workday.extras_failed" and "jane" not in str(logs)


def test_each_board_is_due_once_per_rotation():
    start = date(2027, 1, 1)
    for slug in ("a", "acme-careers", "z9"):
        assert sum(wx.due(slug, start + timedelta(days=d)) for d in range(wx.ROTATION_DAYS)) == 1


def test_off_switch(monkeypatch):
    monkeypatch.setenv("PGPIPE_WORKDAY_EXTRAS", "0")
    conn, calls, _ = go(monkeypatch)
    assert not calls and not conn.rows


def test_roles_without_pay_are_read_first(monkeypatch):
    monkeypatch.setattr(wx, "DETAILS", 1)
    monkeypatch.setattr(Pool, "known", ("software", "healthcare"))
    _, calls, _ = go(monkeypatch)
    assert len(calls) == 1 and calls[0].endswith("x_3")       # the accountant
