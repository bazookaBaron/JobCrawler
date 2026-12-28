"""Invented data only."""
from __future__ import annotations

import pytest

from src.pgpipe import enrich_common as ec
from src.pgpipe.enrich_adverts import extract, pick_details
from src.pgpipe.enrich_sites import extract_page


@pytest.mark.parametrize("title,fam", [
    ("Senior Software Engineer", "software"), ("Data Scientist", "data_ai"), ("Site Reliability Engineer", "devops_cloud"),
    ("Technical Recruiter", "hr"), ("Account Executive", "sales"), ("Registered Nurse", "healthcare"), ("Zookeeper", "other")])
def test_role_family(title, fam):
    assert ec.role_family_all(title) == fam


@pytest.mark.parametrize("text,band", [
    ("5+ years of experience in Java", "3-5"), ("6-9 years relevant experience", "6-9"),
    ("Minimum 2 years experience", "0-2"), ("10+ yrs of experience", "10+"),
    ("We have 20 years of experience serving clients", None), ("Applicants must be 18 years old", None),
    ("For 5 years running we won awards", None)])
def test_yoe(text, band):
    assert ec.yoe_band(text) == band


@pytest.mark.parametrize("text,country,expected", [
    ("Salary range: $120,000 - $150,000 per year", "US", ("USD", 120000, 150000)),
    ("The base pay is $45 - $55 per hour", "US", ("USD", 93600, 114400)),
    ("Compensation: $90k–$110k", "US", ("USD", 90000, 110000)),
    ("CTC: 12-18 LPA", "IN", ("INR", 1200000, 1800000)),
    ("Salary ₹12,00,000 - ₹18,00,000", "IN", ("INR", 1200000, 1800000)),
    ("Gehalt: 55.000 € - 70.000 € brutto", "EU", ("EUR", 55000, 70000)),
    ("Salary €4.500,00 - €5.500,00 per month", "EU", ("EUR", 54000, 66000)),
    ("Salary: 20.000 - 25.000 EUR", "EU", ("EUR", 20000, 25000)),
    ("Salary range £50-60k", "EU", ("GBP", 50000, 60000)),
])
def test_pay(text, country, expected):
    rows = ec.pay_from_text(text, {country})
    assert [(r[1], round(r[2]), round(r[3])) for r in rows] == [expected]


@pytest.mark.parametrize("text", [
    "We offer a 401k match on pay between $20,000 - $30,000",
    "We raised $20M - $30M in funding", "Salary aside, we manage $1,000,000 - $2,000,000 in assets",
    "Annual revenue grew from $1M to $1.5M", "Annual learning budget $1,000 - $2,000",
    "Salary range CA$100,000 - CA$120,000", "Salary 100,000 - 120,000 with no currency",
    "Salary: $100,000 - $120,000 CAD", "Equity grant of $50,000 - $80,000 on top of pay"])
def test_pay_false_positives(text):
    assert ec.pay_from_text(text, {"US"}) == []


def test_pay_country_must_match_currency():
    assert ec.pay_from_text("Salary: $100,000 - $120,000", {"IN", "EU"}) == []


def test_structured_pay():
    comp = {"summaryComponents": [{"compensationType": "Salary", "interval": "1 YEAR", "currencyCode": "USD", "minValue": 100000, "maxValue": 130000},
                                  {"compensationType": "EquityCashValue", "interval": "1 YEAR", "currencyCode": "USD", "minValue": 1, "maxValue": 2}]}
    assert ec.pay_from_ashby(comp, {"US"}) == [("US", "USD", 100000, 130000)]
    assert ec.pay_from_greenhouse([{"min_cents": 4000, "max_cents": 5000, "currency_type": "USD"}], {"US"}) == [("US", "USD", 83200, 104000)]


def test_interview():
    rounds, steps = ec.interview_from_text("About us\nOur Interview Process\n• Recruiter screen\n• Technical interview\n• Final round with the CTO\nBenefits\n• Lunch")
    assert rounds == 3 and steps == ["recruiter_screen", "technical", "final"]
    rounds, steps = ec.interview_from_text("The interview process consists of a phone screen and an onsite, 2 rounds in total.")
    assert rounds == 2 and "phone_screen" in steps


@pytest.mark.parametrize("text", [
    "Responsibilities\n• Conduct interviews\n• Design interview panels\n• Meet each hiring manager",
    "You will manage the interview process, including phone screens and panel interviews.",
    "What to expect\nYou will build APIs and give a presentation."])
def test_interview_false_positives(text):
    assert ec.interview_from_text(text) is None


def test_contacts():
    found, domains = ec.contacts_from_text(
        "Send CVs to careers [at] acme [dot] com. Recruiter: Ada Example, Talent Partner, ada.example@acme.com", "acme", "Acme Inc")
    assert {c["contact_kind"] for c in found} == {"shared", "personal"} and domains == {"acme.com"}


@pytest.mark.parametrize("text", [
    "Email noreply@acme.com about hiring", "Need help? accommodation@acme.com (talent team)", "logo careers@2x.png",
    "privacy@acme.com handles recruiting data", "Talent questions: bob@gmail.com", "careers@greenhouse.io",
    "Write to info@acme.com about hiring", "jobs@example.com",
    "Recruiting scams: verify with our talent team at pat.lee@acme.com", "Recruiting: acme@acme.com"])
def test_contact_false_positives(text):
    assert ec.contacts_from_text(text, "acme", "Acme")[0] == []


def test_site_page():
    html = """<div><h3>Grace Example</h3><p>Head of Talent</p><a href="https://linkedin.com/in/grace-example?x=1">in</a></div>
    <div><h3>Bob Example</h3><p>Software Engineer</p><a href="https://linkedin.com/in/bob-example">in</a></div>
    <a href="mailto:jobs@acme.com?subject=x">apply</a><a href="mailto:jobs@other.com">x</a>"""
    got = extract_page(html, "https://acme.com/team", "acme.com")
    assert sorted(c["email"] or c["linkedin_url"] for c in got) == ["https://www.linkedin.com/in/grace-example", "jobs@acme.com"]


def test_extract_board_and_db(tmp_path):
    board = {"company_slug": "acme", "company": "Acme", "domain": "", "board_url": "u"}
    j = {"title": "Software Engineer", "locations": ["Austin, TX"], "dept": None, "url": "https://x", "comp": None,
         "ranges": None, "salary": None, "html": "<p>3+ years experience. Salary $100,000 - $120,000. jobs@acme.com</p>"}
    facts = extract(board, [j])
    assert facts["pay"][0][3] == "3-5" and len(facts["contacts"]) == 1
    con = ec.open_db(str(tmp_path / "t.db"))
    ec.add_contact(con, "acme", facts["contacts"][0])
    ec.add_contact(con, "acme", facts["contacts"][0])
    assert con.execute("select count(*) from contact").fetchone()[0] == 1
    assert pick_details([j, j | {"title": "Sales Manager"}, j], 2)[1]["title"] == "Sales Manager"


@pytest.mark.parametrize("host,out", [("careers.acme.co.uk", "acme.co.uk"), ("https://www.acme.io/x", "acme.io")])
def test_registrable(host, out):
    assert ec.registrable(host) == out
