"""US / India / Europe tech-only pool: EU detection, strict tech titles,
per-country targets + ceilings, and the queue's country-deficit boost."""
from datetime import datetime, timedelta, timezone

import pytest

from src.pgpipe import queue
from src.pgpipe.cleanup import MixGate, country_deficits, country_trims
from src.pgpipe.config import normalize_ceilings, parse_country_map, settings
from src.pgpipe.country import classify_country
from src.pgpipe.ingest import keep_country, keep_role
from src.pgpipe.role_classify import classify_role
from src.pgpipe.tech_filter import is_tech_title


# --- EU detection --------------------------------------------------------------

@pytest.mark.parametrize("loc, want", [
    ("London, England, United Kingdom", "EU"),
    ("London", "EU"),
    ("London, UK", "EU"),
    ("Berlin, DE", "EU"),                       # DE next to a European city = Germany
    ("Munich, Bavaria", "EU"),
    ("Amsterdam, North Holland, Netherlands", "EU"),
    ("Dublin, Ireland", "EU"),
    ("Lyon, FR", "EU"),                         # ISO segment
    ("Zurich, CH", "EU"),                       # Switzerland is in scope
    ("Oslo, Norway", "EU"),
    ("Warsaw, Poland", "EU"),
    ("Kraków", "EU"),
    ("Remote - Europe", "EU"),
    ("EMEA Remote", "EU"),
    ("Remote (EU)", "EU"),
    ("Hagen, DE, 58099", "EU"),                 # German PLZ
    ("Valletta, Malta", "EU"),
    # US look-alikes stay US
    ("Dublin, OH", "US"),
    ("Paris, TX", "US"),
    ("Athens, GA", "US"),
    ("Cambridge, MA", "US"),
    ("Wilmington, DE, 19801-1234", "US"),       # ZIP+4 -> Delaware
    ("Helena, MT, 59601", "US"),                # 5 digits after MT -> Montana
    ("Wilmington, DE", "US"),
    # India first, unchanged
    ("Pune, IN, 411001", "IN"),
    ("Bengaluru, Karnataka, India", "IN"),
    # out of scope
    ("Toronto, Ontario, Canada", "other"),
    ("Singapore", "other"),
    ("Kyiv, Ukraine", "other"),
    ("Remote", "other"),
])
def test_eu_detection(loc, want):
    assert classify_country(loc) == want


def test_multi_location_precedence_in_us_eu():
    assert classify_country("London", ["London", "Pune, India"]) == "IN"
    assert classify_country("Berlin, Germany", ["Berlin, Germany", "New York, NY"]) == "US"
    assert classify_country("Remote", ["Remote", "Lisbon, Portugal"]) == "EU"
    assert classify_country("Toronto, Canada", ["Toronto, Canada", "Singapore"]) == "other"


def test_country_gate_drops_other():
    assert settings.countries == ("US", "IN", "EU")
    assert keep_country("EU") and not keep_country("other") and not keep_country(None)


# --- tech-only -------------------------------------------------------------------

@pytest.mark.parametrize("title, tech", [
    ("Senior Software Engineer", True),
    ("Backend Developer (Go)", True),
    ("SDE II", True),
    ("Machine Learning Scientist", True),
    ("Site Reliability Engineer", True),
    ("Staff Data Engineer", True),
    ("Product Security Engineer", True),
    ("Software Development Engineer II, Tax Services", True),   # strong word beats soft "tax"
    ("Engineering Manager", True),
    ("Member of Technical Staff", True),
    ("Product Manager", False),
    ("Technical Program Manager", False),
    ("Salesforce Developer", False),            # low-code / packaged app
    ("Business Analyst - Customer Platform", False),
    ("Data Analyst", False),
    ("Sales Engineer", False),
    ("Customer Success Engineer", False),
    ("Mechanical Engineer", False),
    ("Technical Writer", False),
    ("Recruiter, Engineering", False),
    ("Tax Analyst", False),
    ("Account Executive", False),
    ("", False),
])
def test_strict_tech_title(title, tech):
    assert is_tech_title(title) is tech
    fam = classify_role(title)[0]
    assert (fam == "tech") is tech, (title, fam)
    assert keep_role(fam) is tech               # product / other dropped at ingest


def test_tech_only_by_default():
    assert settings.product_share == 0
    assert settings.allowed_families == ("tech",)


# --- per-country targets / ceilings ---------------------------------------------

def test_parse_country_map():
    assert parse_country_map("US=4000, in=4000,EU=2000") == {"US": 4000, "IN": 4000, "EU": 2000}
    assert parse_country_map("US=x,FR=10,IN=-1,EU=5") == {"EU": 5}       # junk ignored
    assert parse_country_map("") == {}
    assert normalize_ceilings({"US": 4000}, {"US": 3000, "IN": 0, "EU": 3000}) == {"US": 4000, "EU": 3000}


def test_defaults():
    assert settings.country_targets == {"US": 4000, "IN": 4000, "EU": 2000}
    assert settings.country_ceilings == {"US": 6000, "IN": 6000, "EU": 3000}


def test_trim_only_above_own_ceiling():
    ceil = {"US": 6000, "IN": 6000, "EU": 3000}
    # India huge, US small: only India is trimmed, and only down to ITS ceiling
    assert country_trims({"US": 1200, "IN": 9000, "EU": 500}, ceil) == {"IN": 3000}
    # everything under its ceiling: nothing trimmed (no cross-country ratio)
    assert country_trims({"US": 5999, "IN": 6000, "EU": 2999}, ceil) == {}
    # no ceiling configured for a country -> never trimmed
    assert country_trims({"US": 50000, "EU": 4000}, {"EU": 3000}) == {"EU": 1000}


def test_deficits():
    tgt = {"US": 4000, "IN": 4000, "EU": 2000}
    assert country_deficits({"US": 1500, "IN": 7000, "EU": 2000}, tgt) == {"US": 2500}
    assert country_deficits({}, tgt) == tgt


def test_gate_per_country_ceiling():
    g = MixGate(None)
    now = datetime.now(timezone.utc)
    g._bound = {"IN": now - timedelta(days=2)}    # India at its ceiling
    assert g.allow("tech", "US", now - timedelta(days=9))   # US under ceiling: always in
    assert g.allow("tech", "IN", now)                       # newer than India's kept boundary
    assert not g.allow("tech", "IN", now - timedelta(days=5))  # older: finalize would trim it


# --- crawl budget: country-deficit boost -----------------------------------------

def test_claim_plan_boost(monkeypatch):
    sql_plain = queue._claim_plan(None, None)
    assert all("country_yield" not in sql for sql, _ in sql_plain)
    plan = queue._claim_plan((0, 8), ["US", "XX"])
    for sql, params in plan:
        assert "country_yield" in sql and "ORDER BY (b.country_yield IS NULL" in sql
        assert params[-1] == ["US"]                          # unknown codes dropped
        assert "$2::text[]" in sql                           # $1 = priority monitor list
    from dataclasses import replace
    monkeypatch.setattr(queue, "settings", replace(settings, priority_monitor_types=()))
    (sql, params), = queue._claim_plan(None, ["EU", "IN"])
    assert "$1::text[]" in sql and params == [["EU", "IN"]]
