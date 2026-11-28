"""Watchdog decision + freshness evaluation + linkedin rotation (pure, no DB/network)."""
from __future__ import annotations

import pytest

from src.pgpipe import cli, linkedin_source as li, reliability as r


@pytest.mark.parametrize("healthy,active,expect", [
    (True, False, False),
    (True, True, False),
    (False, True, False),   # double-run guard
    (False, False, True),
])
def test_watchdog_decision(healthy, active, expect):
    dispatch, why = r.watchdog_should_dispatch(healthy, active)
    assert dispatch is expect and why


def test_freshness_ok():
    res = r.evaluate_freshness(2500, True, 2000)
    assert res.ok and res.problems == []
    assert res.as_dict()["fresh_open_tech_product_7d"] == 2500


def test_freshness_boundary_is_inclusive():
    assert r.evaluate_freshness(2000, True, 2000).ok
    assert not r.evaluate_freshness(1999, True, 2000).ok


def test_freshness_low_supply_and_no_crawl_report_both():
    res = r.evaluate_freshness(10, False, 2000)
    assert not res.ok and len(res.problems) == 2


def test_freshness_min_env():
    assert r.freshness_min_from_env({}) == 2000
    assert r.freshness_min_from_env({"FRESHNESS_MIN": "500"}) == 500
    assert r.freshness_min_from_env({"FRESHNESS_MIN": "abc"}) == 2000
    assert r.freshness_min_from_env({"FRESHNESS_MIN": "-5"}) == 2000
    assert r.freshness_min_from_env({"FRESHNESS_MIN": ""}) == 2000


class _Pool:
    def __init__(self, healthy: bool, fresh: int):
        self.healthy, self.fresh = healthy, fresh

    async def fetchval(self, sql, *a):
        if "crawl_run" in sql:
            return self.healthy
        return self.fresh

    async def close(self):
        pass


@pytest.mark.parametrize("healthy,fresh,rc", [(True, 3000, 0), (True, 100, 1), (False, 3000, 1)])
async def test_freshness_command_exit_code(monkeypatch, capsys, healthy, fresh, rc):
    async def fake_connect():
        return _Pool(healthy, fresh)
    monkeypatch.setattr(cli, "connect", fake_connect)
    monkeypatch.delenv("FRESHNESS_MIN", raising=False)
    assert await cli._cmd_freshness() == rc
    assert '"fresh_open_tech_product_7d"' in capsys.readouterr().out


async def test_watchdog_command_writes_output(monkeypatch, tmp_path):
    async def fake_connect():
        return _Pool(False, 0)
    out = tmp_path / "out"
    monkeypatch.setattr(cli, "connect", fake_connect)
    monkeypatch.setenv("GITHUB_OUTPUT", str(out))
    assert await cli._cmd_watchdog(False) == 0
    assert out.read_text() == "dispatch=true\n"
    assert await cli._cmd_watchdog(True) == 0
    assert out.read_text().endswith("dispatch=false\n")


def test_rotate_queries_daily_and_stable():
    qs = tuple(f"q{i}" for i in range(10))
    a, b = li.rotate_queries(qs, 100), li.rotate_queries(qs, 101)
    assert sorted(a) == sorted(qs) and a != b
    assert li.rotate_queries(qs, 100) == a
    assert li.rotate_queries((), 5) == ()


def test_linkedin_state_counts_codes_and_new_queries():
    st = li.LinkedInState()
    st.refused(429); st.refused(999)
    assert st.refusals_by_code == {429: 1, 999: 1} and not st.dead
    st.refused(429)
    assert st.dead
    assert len(set(li.QUERIES)) == len(li.QUERIES)
