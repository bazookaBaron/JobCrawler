import asyncio

import httpx

from src.pgpipe import enrich_gfg as g
from src.pgpipe.enrich_workday import Lanes

IDX = g.index([("acme", "Acme Technologies"), ("acme-bank", "Acme Bank"), ("x1", "Twin"), ("x2", "Twin"),
               ("tcs", "Tata Consultancy Services")])


def test_company_needs_a_clean_name_boundary():
    assert g.company_of("acme-interview-experience-set-4-on-campus", IDX) == "acme"
    assert g.company_of("acme-bank-interview-experience-for-sde-2", IDX) == "acme-bank"
    assert g.company_of("acme-motors-interview-experience", IDX) is None
    assert g.company_of("twin-interview-experience", IDX) is None
    assert g.company_of("tcs-ninja-interview", IDX) == "tcs"


def test_rounds():
    assert g.rounds_of("Round 1: online test\nRound 2: technical interview\nRound 3: HR round")[0] == 3
    assert g.rounds_of("There were four rounds in total.")[0] == 4
    assert g.rounds_of("I enjoyed it")[0] is None


def test_steps_come_from_round_headings_only():
    text = "Title Round\nWe talked about system design trends for hours and hours in the prose of this long article text.\nRound 1: Online Assessment\nRound 2: Technical Interview"
    assert g.rounds_of(text) == (2, ["online_test", "technical"])


def test_refusal_pauses_only_that_lane_and_doubles():
    async def go():
        gate, hits = Lanes(0, 0), []

        def answer(req):
            hits.append(req.url.host)
            return httpx.Response(429 if ".wd1." in req.url.host else 200, json={})

        async with httpx.AsyncClient(transport=httpx.MockTransport(answer),
                                     event_hooks={"request": [gate.before], "response": [gate.after]}) as c:
            await c.get("https://a.wd1.myworkdayjobs.com/x")
            for u in ("https://b.wd1.myworkdayjobs.com/x", "https://c.wd5.myworkdayjobs.com/x"):
                try:
                    await c.get(u)
                except httpx.RequestError:
                    pass
        assert hits == ["a.wd1.myworkdayjobs.com", "c.wd5.myworkdayjobs.com"]
        assert [gate.rest("wd1") for _ in range(4)] == [1800, 3600, 7200, 7200]
    asyncio.run(go())


def test_recruitment_in_a_title_is_not_an_hr_job():
    assert g.family_of("adobe-recruitment-process") == "software"
    assert g.family_of("amazon-interview-experience-off-campus-recruitment-drive") == "software"
    assert g.family_of("aon-hewitt-interview-experience-for-hr-admin-executive-full-time") == "hr"
