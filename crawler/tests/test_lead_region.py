from __future__ import annotations

import pytest

from src.pgpipe.lead_region import (
    Evidence,
    jobs_region,
    mailbox_region,
    phone_region,
    resolve,
    tld_region,
)


@pytest.mark.parametrize("host,want", [("acme.co.in", "IN"), ("acme.de", "EU"), ("acme.co.uk", "EU"), ("acme.com.au", "other"),
                                       ("acme.com", None), ("acme.io", None), ("acme.ai", None), ("", None)])
def test_tld(host, want):
    assert tld_region(host) == want


@pytest.mark.parametrize("email,want", [("careers.india@acme.com", "IN"), ("hr-uk@acme.com", "EU"), ("careersindia@acme.com", "IN"),
                                        ("careers@acme.com", None), ("join.us@acme.com", None), ("work-with-us@acme.com", None),
                                        ("jobs.usa@acme.com", "US"), ("hr.india.uk@acme.com", None)])
def test_mailbox(email, want):
    assert mailbox_region(email) == want


@pytest.mark.parametrize("phone,want", [("+91 98765 43210", "IN"), ("+44 20 7946 0000", "EU"), ("0049 30 123456", "EU"),
                                        ("+1 212 555 0100", None), ("020 7946 0000", None), ("+91 123", None), (None, None)])
def test_phone(phone, want):
    assert phone_region(phone) == want


def test_jobs():
    assert jobs_region({"US": 0, "IN": 2}).country is None                      # too few to say
    assert jobs_region({"IN": 9, "US": 1}).country == "IN"
    many = jobs_region({"US": 50, "IN": 30, "EU": 1})
    assert many.country is None and many.regions == ("US", "IN") and many.how == "open_jobs_multi"


def test_order_of_evidence():
    jobs = {"US": 40, "IN": 40}
    assert resolve(Evidence(email="hr.india@acme.com", open_jobs=jobs)).how == "mailbox_name"
    assert resolve(Evidence(email="hr@acme.com", advert_locations=["Pune, India"], open_jobs=jobs)).how == "advert_location"
    assert resolve(Evidence(email="hr@acme.in", open_jobs=jobs)).country == "IN"
    assert resolve(Evidence(email="hr@acme.com", open_jobs=jobs)).regions == ("US", "IN")


def test_no_guess_on_weak_or_conflicting_evidence():
    assert resolve(Evidence(email="hr@acme.com")).how == "none"
    assert resolve(Evidence(email="hr@acme.com.au", open_jobs={"IN": 40})).how == "foreign_domain"
    assert resolve(Evidence(email="hr@acme.in", open_jobs={"US": 40})).how == "conflict"
    assert resolve(Evidence(email="hr@acme.in", site_domain="acme.de")).how == "conflict"
    two = resolve(Evidence(email="hr@acme.com", advert_locations=["Pune, India", "Berlin, Germany"]))
    assert two.country is None
