"""Invented data only."""
import sqlite3

from src.pgpipe import enrich_lca as lca

COMPANIES = [
    ("zorblat", "Zorblat Widgets", "zorblatwidgets.example"),
    ("open", "Open", "open.example"),
    ("twin-a", "Twin Harbor", "twinharbor.example"),
    ("twin-b", "Twin Harbor", "harbortwin.example"),
]


def row(**kw):
    base = {
        "EMPLOYER_NAME": "Zorblat Widgets, Inc.", "TRADE_NAME_DBA": "", "EMPLOYER_CITY": "Nowhere",
        "CASE_STATUS": "Certified", "FULL_TIME_POSITION": "Y", "WAGE_UNIT_OF_PAY": "Hour",
        "WAGE_RATE_OF_PAY_FROM": 50.0, "WAGE_RATE_OF_PAY_TO": "", "PW_WAGE_LEVEL": "II",
        "SOC_CODE": "15-1252.00", "SOC_TITLE": "Software Developers", "JOB_TITLE": "Engineer",
        "DECISION_DATE": "2026-01-02",
        "EMPLOYER_POC_EMAIL": "Pat.Doe@zorblatwidgets.example", "EMPLOYER_POC_FIRST_NAME": "PAT",
        "EMPLOYER_POC_LAST_NAME": "DOE", "EMPLOYER_POC_JOB_TITLE": "HR Manager",
        "AGENT_ATTORNEY_EMAIL_ADDRESS": "a@somefirm.example",
    }
    return {**base, **kw}


def test_norm_and_matching_is_conservative():
    assert lca.norm("The Zorblat Widgets, L.L.C.") == "zorblat widgets"
    m = lca.Matcher(COMPANIES)
    assert m.match("Zorblat Widgets Corp", "", "") == ("zorblat", "name")
    assert m.match("Open Inc", "", "other.example") == (None, "")
    assert m.match("Open Inc", "", "open.example") == ("open", "name")
    assert m.match("Twin Harbor LLC", "", "") == (None, "")
    assert m.match("Twin Harbor LLC", "", "harbortwin.example") == ("twin-b", "name")
    assert m.match("Zorblat Widgets Services LLC", "", "zorblatwidgets.example") == ("zorblat", "domain")
    assert m.match("Unrelated Staffing", "", "zorblatwidgets.example") == (None, "")
    assert m.match("Zorblat Widgets", "", "gmail.com") == ("zorblat", "name")


def test_pay_contacts_domain_and_db(tmp_path):
    contacts, pays, domains, _ = lca.process([row(), row(CASE_STATUS="Denied")], COMPANIES)
    assert pays == [("zorblat", "software", "US", None, "L2", "USD", 104000.0, 104000.0, "lca")]
    assert domains == [("zorblat", "zorblatwidgets.example", "lca")]
    (c,) = contacts
    assert (c["name"], c["hr_role"], c["contact_kind"]) == ("Pat Doe", "hr", "personal")
    lca.write_db(tmp_path / "x.db", contacts, pays, domains)
    with sqlite3.connect(tmp_path / "x.db") as db:
        assert db.execute("select count(*) from contact").fetchone() == (1,)


def test_contact_filters_and_limits():
    def found(**kw):
        return lca.process([row(**kw)], COMPANIES)[0]

    assert not found(EMPLOYER_POC_JOB_TITLE="Chief Financial Officer")
    assert not found(AGENT_ATTORNEY_EMAIL_ADDRESS="x@zorblatwidgets.example")
    assert not found(EMPLOYER_POC_EMAIL="pat@gmail.com")
    (box,) = found(EMPLOYER_POC_EMAIL="careers@zorblatwidgets.example", EMPLOYER_POC_JOB_TITLE="CEO")
    assert box["contact_kind"] == "shared" and box["name"] is None
    many = [row(EMPLOYER_POC_EMAIL=f"p{i}@zorblatwidgets.example") for i in range(12)]
    assert len(lca.process(many, COMPANIES)[0]) == 10


def test_implausible_pay_and_roles():
    assert lca.pay_of(row(WAGE_UNIT_OF_PAY="Year", WAGE_RATE_OF_PAY_FROM=50)) is None
    assert lca.role_family("15-1299.08", "", "Cloud Architect") == "devops_cloud"
    assert lca.role_family("13-2051", "", "Analyst") == "finance"


def perm(**kw):
    """A PERM row as read_xlsx returns it: LCA names, no wage level."""
    r = row(FULL_TIME_POSITION="Yes", WAGE_UNIT_OF_PAY="Year", WAGE_RATE_OF_PAY_FROM=120000, PERM=True, **kw)
    del r["PW_WAGE_LEVEL"]
    return r


def test_several_files_count_a_case_once_and_perm_gives_pay_only():
    files = {"q1": [row(CASE_NUMBER="I-1"), row(CASE_NUMBER="I-2")], "q2": [row(CASE_NUMBER="I-2")],
             "perm": [perm(CASE_NUMBER="G-1")]}
    total, contacts, pays, _, _ = lca.read_files(files, COMPANIES, read=files.get)
    assert total == 3
    assert [(p[4], p[8]) for p in pays] == [("L2", "lca"), ("L2", "lca"), (None, "perm")]
    assert len(contacts) == 1
    assert lca.process([perm()], COMPANIES, "perm")[0] == []


def test_perm_header():
    assert lca.is_perm(["CASE_NUMBER", "JOB_OPP_WAGE_FROM"]) and not lca.is_perm(["WAGE_RATE_OF_PAY_FROM"])
