"""Estimates and nightly advert pay. Invented data only."""
from __future__ import annotations

import asyncio
from datetime import date

from src.core.monitors import DiscoveredJob
from src.pgpipe import advert_pay
from src.pgpipe import pay_estimate as pe


def row(slug, pay, role="software", level="mid", source="advert", country="US", cur="USD"):
    return (slug, role, country, level, cur, pay, pay, source)


PEERS = [row(f"c{i}", 100_000 + i * 1_000) for i in range(10)]


def test_needs_enough_companies_not_enough_adverts():
    assert pe.Market(PEERS[:7]).estimate("new", "software", "US") is None
    assert pe.Market(PEERS[:7] + PEERS[:7] * 5).estimate("new", "software", "US") is None
    e = pe.Market(PEERS).estimate("new", "software", "US", "mid")
    assert (e.source, e.companies, e.basis) == ("estimate", 10, "level")
    assert e.low <= e.median <= e.high and 100_000 <= e.median <= 110_000


def test_one_big_employer_counts_once_and_never_for_itself():
    big = [row("big", 400_000)] * 500
    e = pe.Market(PEERS + big).estimate("new", "software", "US")
    assert e.companies == 11 and e.median < 120_000
    assert pe.Market(PEERS + big).estimate("big", "software", "US").companies == 10


def test_only_real_figures_in_home_currency():
    other = [row("a", 9, source="6figr"), row("b", 9, source="estimate"), row("c", 9, cur="EUR"), row("d", 9, level="intern")]
    assert pe.Market(PEERS + other).estimate("new", "software", "US").companies == 10


def test_company_type_and_own_pay_level_are_used():
    types = {f"c{i}": "service" for i in range(8)} | {f"p{i}": "product" for i in range(8)} | {"x": "product"}
    rows = [row(f"c{i}", 80_000) for i in range(8)] + [row(f"p{i}", 160_000) for i in range(8)]
    assert pe.Market(rows, types).estimate("x", "software", "US", "mid").median == 160_000
    sales = [row(f"c{i}", 100_000, role="sales") for i in range(10)]
    plain = pe.Market(PEERS + sales).estimate("rich", "software", "US").median
    assert pe.Market(PEERS + sales + [row("rich", 200_000, role="sales")]).estimate("rich", "software", "US").median > plain


def test_written_rows_leave_out_india_and_mixed_roles():
    inr = [row(f"i{i}", 1_500_000, country="IN", cur="INR") for i in range(10)]
    market = pe.Market(PEERS + inr + [row(f"o{i}", 90_000, role="other") for i in range(9)])
    rows = pe.for_pairs(market, [("x", "software", "US"), ("x", "software", "IN"), ("x", "other", "US")], date(2027, 1, 1))
    assert [r[:4] for r in rows] == [("x", "software", "US", "USD")]


def test_error_test_never_sees_the_hidden_company():
    r = pe.hide_and_guess(PEERS * 3, new_company=True)
    (errors,) = r["errors"].values()
    assert len(errors) == 10 and pe.summary(errors)["typical_error"] < 0.1


JOBS = [DiscoveredJob(url="https://x.example/1", title="Accountant", locations=["Pune, India"],
                      description="<p>Salary: ₹8 - 12 LPA. 3+ years of experience.</p>"),
        DiscoveredJob(url="https://x.example/2", title="Accountant", locations=["Pune, India"], description="<p>Nice team</p>")]


class Pool:
    """Just enough of an asyncpg pool."""

    def __init__(self, fail=False):
        self.rows, self.fail = [], fail

    def acquire(self):
        return self

    def transaction(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def fetchval(self, *a):
        if self.fail:
            raise RuntimeError("row values")
        return 1

    async def executemany(self, sql, rows):
        self.rows += rows


def test_nightly_advert_pay(monkeypatch):
    monkeypatch.delenv("PGPIPE_ADVERT_PAY", raising=False)
    assert not advert_pay.enabled()
    pool = Pool()
    asyncio.run(advert_pay.record(pool, "acme", JOBS))
    (r,) = pool.rows
    assert r[:3] == ("acme", "finance", "IN") and r[5:11] == ("INR", 800_000, 1_000_000, 1_200_000, 1, "advert")
    asyncio.run(advert_pay.record(Pool(fail=True), "acme", JOBS))      # must not raise
