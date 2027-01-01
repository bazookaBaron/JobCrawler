"""Which region (US / IN / EU) a hiring contact belongs to, from evidence already held.

Never a guess: weak or conflicting evidence gives no single region. A company that really hires in several of the
regions gets `regions` with all of them and `country` None. `how` records the rule that decided.
"""
from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field

from src.pgpipe.country import classify_country

REGIONS = ("US", "IN", "EU")
EU_TLDS = frozenset(["at", "be", "bg", "hr", "cy", "cz", "dk", "ee", "fi", "fr", "de", "gr", "hu", "ie", "it", "lv", "lt", "lu", "mt", "nl", "pl", "pt", "ro", "sk", "si", "es", "se", "uk", "ch", "no", "is", "eu"])
# Country endings widely sold as plain brand endings say nothing about a country.
GENERIC_CC = frozenset(["ai", "io", "co", "me", "tv", "cc", "ly", "gg", "so", "fm", "to", "sh", "ws", "vc", "gl", "la", "im"])
MIN_JOBS, SOLE_SHARE, MULTI_SHARE = 3, 0.9, 0.1

_WORD = {"IN": r"india|ind|in|bharat|mumbai|pune|delhi|bangalore|bengaluru|hyderabad|chennai|noida|gurgaon|gurugram|kolkata",
         "EU": r"uk|emea|europe|eu|germany|deutschland|france|ireland|poland|spain|italy|nl|netherlands|london|berlin",
         "US": r"us|usa|unitedstates"}
_MAILBOX = {r: re.compile(rf"(?:^|[._+-])(?:{w})(?:$|[._+-])|^(?:careers?|jobs?|hr|recruitment|hiring|talent)(?:{w})$", re.I)
            for r, w in _WORD.items()}
_EU_DIAL = ("30", "31", "32", "33", "34", "36", "39", "40", "41", "43", "44", "45", "46", "47", "48", "49",
            "350", "351", "352", "353", "354", "356", "357", "358", "359", "370", "371", "372", "385", "386", "420", "421")


@dataclass(frozen=True)
class Region:
    country: str | None = None
    regions: tuple[str, ...] = ()
    how: str = "none"


@dataclass
class Evidence:
    email: str | None = None
    phone: str | None = None
    advert_locations: list[str] = field(default_factory=list)
    open_jobs: dict[str, int] = field(default_factory=dict)      # region -> open jobs of the company
    site_domain: str | None = None
    employer_region: str | None = None                            # curated employer list only


def tld_region(host: str | None) -> str | None:
    """'US'/'IN'/'EU', 'other' for another country's ending, None when the ending names no country."""
    tld = (host or "").lower().rstrip(".").rsplit(".", 1)[-1]
    if tld in ("us", "in"):
        return tld.upper()
    if tld in EU_TLDS:
        return "EU"
    return "other" if len(tld) == 2 and tld.isalpha() and tld not in GENERIC_CC else None


def mailbox_region(email: str | None) -> str | None:
    local = re.sub(r"(join|with|about|contact)[._+-]?us\b", "", (email or "").split("@")[0], flags=re.I)
    hits = [r for r, rx in _MAILBOX.items() if rx.search(local)]
    return hits[0] if len(hits) == 1 else None


def phone_region(phone: str | None) -> str | None:
    """+1 is shared by the US, Canada and the Caribbean, so it decides nothing."""
    digits = re.sub(r"[^\d+]", "", phone or "")
    if digits.startswith("00"):
        digits = "+" + digits[2:]
    if not digits.startswith("+"):
        return None
    if digits.startswith("+91"):
        return "IN" if len(digits) == 13 else None
    return "EU" if digits[1:].startswith(_EU_DIAL) else None


def jobs_region(open_jobs: dict[str, int]) -> Region:
    jobs = Counter({r: n for r, n in open_jobs.items() if r in REGIONS and n > 0})
    total = sum(jobs.values())
    if total < MIN_JOBS:
        return Region()
    top, n = jobs.most_common(1)[0]
    if n >= SOLE_SHARE * total:
        return Region(top, (top,), "open_jobs")
    many = tuple(r for r in REGIONS if jobs[r] >= max(2, MULTI_SHARE * total))
    return Region(None, many, "open_jobs_multi") if len(many) > 1 else Region()


def resolve(e: Evidence) -> Region:
    """Strongest evidence first: what the address itself says, then the advert, the domain, then where the company hires."""
    for how, r in (("mailbox_name", mailbox_region(e.email)), ("phone_prefix", phone_region(e.phone))):
        if r:
            return Region(r, (r,), how)
    places = {classify_country(x) for x in e.advert_locations if x} - {None}
    if len(places) == 1 and (p := next(iter(places))) in REGIONS:
        return Region(p, (p,), "advert_location")
    jobs = jobs_region(e.open_jobs)
    hosts = [(e.email or "").rpartition("@")[2], e.site_domain]
    tlds = {r for h in hosts if h and (r := tld_region(h))}
    if tlds == {"other"}:
        return Region(None, (), "foreign_domain")
    if len(tlds) == 1:
        t = next(iter(tlds))
        # A national domain of a company that only hires elsewhere is a contradiction, not proof.
        if jobs.regions and t not in jobs.regions:
            return Region(None, (), "conflict")
        return Region(t, (t,), "domain_tld")
    if len(tlds) > 1:
        return Region(None, (), "conflict")
    if e.employer_region in REGIONS:
        return Region(e.employer_region, (e.employer_region,), "employer_list")
    return jobs
