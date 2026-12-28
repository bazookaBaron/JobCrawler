from __future__ import annotations

import sqlite3

from src.pgpipe import enrich_adverts as ea
from src.pgpipe import enrich_common as ec
from src.pgpipe import enrich_load as el


def test_title_roles_only_when_stated():
    f = ec.hires_for_from_title
    assert "software" in f("Senior Technical Recruiter") and "data_ai" in f("Tech Recruiter")
    assert f("Director of Physician Recruitment") == ["healthcare"]
    assert f("GTM Recruiter") == ["sales"]
    for t in ("Head of Talent", "HR Manager", "Recruiting Operations Partner", "Software Engineer",
              "Talent Mobility Partner", "Recruiting Manager", None):
        assert f(t) == []


def test_advert_role_reaches_loader(tmp_path):
    board = {"company_slug": "acme", "company": "Acme", "domain": "acme.example", "board_url": "https://b.example/acme"}
    html = "<p>To apply, email our recruiting team at careers@acme.example</p>"
    jobs = [ea.job("Accountant", ["New York, NY"], html=html), ea.job("Backend Engineer", ["Austin, TX"], html=html)]
    facts = ea.extract({**board, "domain": "acme.com"}, [{**j, "html": html.replace("acme.example", "acme.com")} for j in jobs])
    db = str(tmp_path / "a.db")
    con = ec.open_db(db)
    ea.write(con, board, facts)
    con.close()
    rows = el.aggregate([db])["company_contact"]
    assert len(rows) == 1 and rows[0][-1] == ["finance", "software"]
    assert sqlite3.connect(db).execute("select count(*) from contact_role").fetchone()[0] == 2


def test_implausible_pay_is_dropped():
    assert el.plausible("USD", 120_000, 160_000) and el.plausible("INR", 1_200_000, 2_000_000)
    assert not el.plausible("PLN", 11_000, 15_000)      # monthly read as annual
    assert not el.plausible("USD", 20_000, 200_000)
    assert not el.plausible("USD", 1_000_000, 2_000_000)
