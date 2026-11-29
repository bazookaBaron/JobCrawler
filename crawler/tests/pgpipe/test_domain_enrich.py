"""domain_enrich: pure helpers + mocked HTTP (no network, no DB)."""
from __future__ import annotations

import asyncio
import time

import httpx
import pytest

from src.pgpipe import domain_enrich as de


@pytest.mark.parametrize("host,expect", [
    ("careers.abnormal.ai", "abnormal.ai"),
    ("www.example.co.in", "example.co.in"),
    ("jobs.sub.acme.com", "acme.com"),
    ("acme.com", "acme.com"),
    ("localhost", None),
])
def test_registrable_domain(host, expect):
    assert de.registrable_domain(host) == expect


@pytest.mark.parametrize("host,ats", [
    ("abb.wd3.myworkdayjobs.com", True),
    ("careers-acadiahealthcare.icims.com", True),
    ("boards.greenhouse.io", True),
    ("jobs.lever.co", True),
    ("algoworks.keka.com", True),
    ("in.linkedin.com", True),
    ("abnormal.ai", False),
    ("careers.abnormal.ai", False),
])
def test_is_ats_host(host, ats):
    assert de.is_ats_host(host) is ats


def test_clean_company_domain():
    assert de.clean_company_domain("https://careers.abnormal.ai/jobs/123") == "abnormal.ai"
    assert de.clean_company_domain("https://boards.greenhouse.io/x/jobs/1") is None
    assert de.clean_company_domain("https://www.acme.co.in/careers") == "acme.co.in"


def test_tenant_from_host():
    assert de.tenant_from_host("careers-acadiahealthcare.icims.com") == "acadiahealthcare"
    assert de.tenant_from_host("algoworks.keka.com") == "algoworks"
    assert de.tenant_from_host("abb.wd3.myworkdayjobs.com") == "abb"
    assert de.tenant_from_host("boards.greenhouse.io") is None


def test_main_token_and_suffixes():
    assert de.main_token("Acme Technologies Pvt Ltd") == "acme"
    assert de.main_token("The Walt Disney Company") == "walt"
    assert de.strip_suffixes(["acme", "labs", "inc"]) == ["acme"]


def test_guess_candidates_order_and_variants():
    c = de.guess_candidates("Acme Labs Inc", "acme-labs", ["acme"])
    doms = [d for d, _ in c]
    assert doms[0] == "acmelabsinc.com"
    assert "acme-labs-inc.com" in doms and "acmelabs.com" in doms and not any(d.endswith(".io") for d in doms)
    assert "acme.in" in doms and "acme.tech" not in doms          # suffix-stripped variant
    assert ("acme.com", "guess_name") in c
    assert len(doms) == len(set(doms))
    assert not any(d.endswith("greenhouse.io") for d in doms)


def test_guess_tenant_method():
    c = de.guess_candidates("Zzz", "zzz", ["acadiahealthcare"])
    assert ("acadiahealthcare.com", "guess_tenant") in c


def test_build_candidates_prefers_job_host():
    ctx = de.CompanyCtx("abnormal", "Abnormal Security", urls=[
        "https://boards.greenhouse.io/abnormal/jobs/1",
        "https://careers.abnormal.ai/jobs/2",
        "https://careers-abnormal.icims.com/jobs/3",
    ], board_slugs=["abnormal"])
    c = de.build_candidates(ctx)
    assert c[0] == ("abnormal.ai", "job_host")
    assert ("abnormalsecurity.com", "guess_name") in c
    assert ("abnormal.com", "guess_tenant") in c or ("abnormal.com", "guess_slug") in c


@pytest.mark.parametrize("name,title,site,expect", [
    ("Acme Technologies", "Acme | Home", None, True),
    ("Acme Technologies", "Welcome", "ACME Inc.", True),
    ("Acme Technologies", "Totally Other Co", None, False),
    ("Acme Technologies", None, None, False),
    ("Wo Co", "Wo something", None, False),      # no token >= 3 chars
])
def test_title_matches(name, title, site, expect):
    assert de.title_matches(name, title, site) is expect


@pytest.mark.parametrize("title,expect", [
    ("acme.com - Domain For Sale", True),
    ("Buy this domain", True),
    ("Parked free, courtesy of GoDaddy", True),
    ("HugeDomains.com", True),
    ("Sedo Domain Parking", True),
    ("Acme | Home", False),
])
def test_is_parked(title, expect):
    assert de.is_parked(title) is expect


def page(title, extra=""):
    return f"<html><head><title>{title}</title>{extra}</head><body>hi</body></html>"


def test_evaluate_accepts_match_and_icon():
    html = page("Acme - Home", '<link rel="apple-touch-icon" href="/i.png"><meta property="og:site_name" content="Acme">')
    v = de.evaluate_page("acme.com", "Acme Technologies", "https://www.acme.com/", 200, html)
    assert v.ok and v.domain == "acme.com" and v.icon == "https://www.acme.com/i.png"


def test_evaluate_rejects_parked_mismatch_errors():
    assert de.evaluate_page("acme.com", "Acme", "https://acme.com/", 200, page("acme.com is for sale | Domain For Sale")).reason == "parked"
    assert de.evaluate_page("acme.com", "Acme", "https://acme.com/", 200, page("Something else")).reason == "title_mismatch"
    assert de.evaluate_page("acme.com", "Acme", "https://other.org/", 200, page("Acme")).reason == "domain_mismatch"
    assert de.evaluate_page("acme.com", "Acme", "https://acme.com/", 404, page("Acme")).reason == "http_404"
    assert de.evaluate_page("acme.com", "Acme", "https://acme.greenhouse.io/", 200, page("Acme")).reason == "redirected_to_ats"


def test_evaluate_redirect_containing_token():
    v = de.evaluate_page("acme.io", "Acme", "https://acmecorp.com/", 200, page("Acme Corp"))
    assert v.ok and v.domain == "acmecorp.com"


def test_trusted_job_host_needs_only_reachability():
    v = de.evaluate_page("abnormal.ai", "Abnormal Security", "https://abnormal.ai/", 200, page("Totally different"), trusted=True)
    assert v.ok and v.domain == "abnormal.ai"
    assert not de.evaluate_page("abnormal.ai", "X", "https://abnormal.ai/", 200, page("Domain for sale"), trusted=True).ok


def test_safe_icon():
    assert de.safe_icon("https://acme.com/a.png", "acme.com")
    assert de.safe_icon("https://d1.cloudfront.net/a.png", "acme.com")
    assert de.safe_icon("http://acme.com/a.png", "acme.com") is None
    assert de.safe_icon("https://evil.com/a.png", "acme.com") is None
    assert de.safe_icon("https://u:p@acme.com/a.png", "acme.com") is None


async def _resolve(handler, ctx):
    transport = httpx.MockTransport(handler)
    budget = de.Budget(50, time.monotonic() + 60)
    async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
        res = await de.resolve_company(client, asyncio.Semaphore(3), budget, ctx)
    return res, budget


def test_resolve_company_mocked_http():
    def handler(req: httpx.Request) -> httpx.Response:
        host = req.url.host
        if host == "acme.com":
            return httpx.Response(200, html=page("Acme Home"))
        if host == "acmelabs.com":
            return httpx.Response(200, html=page("acmelabs.com - Domain For Sale"))
        raise httpx.ConnectError("nope")

    ctx = de.CompanyCtx("acme-labs", "Acme Labs")
    (v, method), budget = asyncio.run(_resolve(handler, ctx))
    assert v and v.domain == "acme.com" and method == "guess_name"
    assert budget.used >= 2


def test_resolve_company_none_and_budget():
    def handler(req):
        raise httpx.ConnectError("down")

    (v, method), budget = asyncio.run(_resolve(handler, de.CompanyCtx("zed", "Zed Co")))
    assert v is None and method is None and budget.used > 0

    transport = httpx.MockTransport(handler)

    async def go():
        b = de.Budget(0, time.monotonic() + 60)
        async with httpx.AsyncClient(transport=transport) as client:
            return await de.resolve_company(client, asyncio.Semaphore(1), b, de.CompanyCtx("zed", "Zed Co"))
    assert asyncio.run(go()) == (None, None)
