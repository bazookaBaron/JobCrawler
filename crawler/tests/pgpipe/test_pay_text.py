"""Stated pay: single figures, Indian wording and the market facts. Invented data only."""
from __future__ import annotations

import pytest

from src.core.monitors import DiscoveredJob
from src.pgpipe import enrich_common as ec
from src.pgpipe.job_facts import facts_of


@pytest.mark.parametrize(("text", "country", "low", "high"), [
    ("Annual Base Salary: ₹17,93,000", "IN", 1_793_000, 1_793_000),
    ("Compensation - INR 3.30 LPA", "IN", 330_000, 330_000),
    ("CTC: 30,000 per month + incentives", "IN", 360_000, 360_000),
    ("CTC: 25,000–30,000 per month", "IN", 300_000, 360_000),
    ("Salary: ₹27,000/month + Incentives", "IN", 324_000, 324_000),
    ("Base salary of 85 lakh INR", "IN", 8_500_000, 8_500_000),
    ("CTC 1.2 - 1.5 crore INR", "IN", 12_000_000, 15_000_000),
    ("The base salary for this position is $125,000 annually.", "US", 125_000, 125_000),
    ("Salary range: $180,000 - $230,000 + equity + benefits", "US", 180_000, 230_000),
    ("Poland base salary range: zł 272,000 - zł 408,000", "EU", 272_000, 408_000),
])
def test_stated_pay(text, country, low, high):
    assert [(round(r[2]), round(r[3])) for r in ec.pay_from_text(text, {country})] == [(low, high)]


@pytest.mark.parametrize(("text", "country"), [
    ("Group medical insurance of INR 500,000 for employees", "IN"),
    ("Salary plus health insurance: ₹5 lakhs top-up", "IN"),
    ("Medical coverage of up to ₹2 lakh per annum", "IN"),
    ("Closing annual contracts worth ₹1 crore or more", "IN"),
    ("Stipend: ₹15,000 per month", "IN"),
    ("Salary: up to ₹12 LPA", "IN"),
    ("CTC: 30,000 per month", "US"),
    ("Salary: $75,000+", "US"),
    ("The minimum base salary for this role is $120,000", "US"),
    ("On-target earnings: $250,000", "US"),
    ("Compensation: $200,000 OTE", "US"),
    ("Salary: $2026", "US"),
])
def test_not_stated_pay(text, country):
    assert ec.pay_from_text(text, {country}) == []


def test_bare_figures_need_a_job_only_in_india():
    assert ec.pay_from_text("CTC: 25,000–30,000 per month", {"IN", "US"}) == []


def test_market_facts_read_rupees():
    def job(pay):
        return DiscoveredJob(url="https://x.example/1", title="Accountant", locations=["Pune, India"],
                             description=f"<p>{'We keep books for small shops. ' * 5}{pay}</p>")

    assert facts_of(job("Salary: ₹8 - 12 LPA"), "IN")["p"] == [800_000, 1_200_000, "INR"]
    assert "p" not in facts_of(job("Health insurance of ₹5,00,000 for family"), "IN")
