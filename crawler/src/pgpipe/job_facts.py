"""Compact facts of one posting for the daily market totals (switch: MARKET_TOTALS=1).

The description is read here, in memory, and thrown away: only the short values
below ever reach the shard file and the index. An unknown value is left out.

    m  remote | hybrid | onsite         y  minimum years of experience asked
    t  full_time | part_time |          p  [yearly low, yearly high, currency]
       contract | internship            s  technologies (at most 15)
    c  city                             v  visa sponsorship: 1 offered, 0 refused
    g  1 = a degree is asked            a  1 = AI skills are asked
    d  1 = a description could be read
"""

from __future__ import annotations

import csv
import functools
import html
import os
import re

from src.core.experience_extract import extract_experience
from src.core.monitors import DiscoveredJob
from src.core.technology_resolve import _load_patterns_with_keywords, match_technologies
from src.pgpipe.enrich_common import pay_from_text
from src.report import classify, derive, geo, salary
from src.shared.constants import get_data_dir

MAX_DESC = 30_000  # characters of the raw description that are read
MIN_DESC = 80  # shorter text is a teaser, not a description
MAX_SKILLS = 15

_TYPES = {
    "full_time": "full_time",
    "part_time": "part_time",
    "contract": "contract",
    "temporary": "contract",
    "internship": "internship",
}
# The parsers above are too slow for whole adverts, so each one only reads short
# windows around the words or numbers it could possibly match.
MAX_WINDOWS = 6_000
_WORD = re.compile(r"\w+")
_TAG = re.compile(r"<[^>]+>")
_NUMBER = re.compile(r"\d[\d.,'\u2019]*")
_CUR = r"(?:EUR|USD|GBP|CHF|PLN|CZK|SEK|DKK|HUF|RON|BGN|[Ee]uros?|Euro)"
_MONEY_BEFORE = re.compile(rf"(?:[$€£]|\b{_CUR})\s{{0,3}}$")
_MONEY_AFTER = re.compile(
    rf"\s{{0,3}}(?:[kK]\b\s{{0,2}})?(?:[$€£]|{_CUR}\b|zł|Kč|kr\b|Ft\b|lei\b|лв)"
)
# Indian pay is written "₹12 - 18 LPA", "INR 12,00,000", "Rs. 50,000 per month", "CTC: 8-10 lakhs"
_INR_BEFORE = re.compile(r"(?:₹|\bINR|\bRs\.?|\b(?:CTC|[Ss]alary)\s{0,2}[:–-])\s{0,3}$")
_INR_AFTER = re.compile(r"\s{0,3}(?:₹|INR\b|LPA\b|la(?:kh|c)s?\b|cr(?:ores?)?\b)", re.I)
_YEARS = re.compile(
    r"year|month|jahr|\bans?\b|\bann[oi]|año|jaar|\bår\b|monat|mois|mes[ei]|maand|måned", re.I
)
_VISA_WORD = re.compile(
    r"visa|immigration|work (?:permit|authori[sz]ation)|h-?1b|sponsorship", re.I
)
_DEGREE_OPTIONAL = re.compile(
    r"preferred|a plus|nice[- ]to[- ]have|desirable|not (?:be )?required|no degree|or equivalent|"
    r"equivalent (?:practical |work |professional )?experience",
    re.I,
)
_DEGREE = re.compile(
    r"\b(?:ph\.?\s?d|doctorate|doctoral degree|master'?s|m\.sc|msc|mba|master of|"
    r"bachelor'?s?|b\.sc|bsc|"
    r"b\.tech|btech|b\.e\.|undergraduate degree|ba/bs|bs/ba|b\.s\. degree|"
    r"(?:four|4)[- ]year degree|"
    r"college degree)",
    re.I,
)
_AI = re.compile(
    r"\b(?:generative ai|gen ?ai|large language models?|prompt engineering|machine learning|"
    r"deep learning|langchain|ai[- ]assisted|ai tools|ai/ml|(?:experience|proficiency|skills?) "
    r"(?:in|with) (?:ai|artificial intelligence))\b|(?-i:\bLLMs?\b)",
    re.I,
)


def enabled() -> bool:
    return os.environ.get("MARKET_TOTALS", "").strip() == "1"


@functools.cache
def _skill_names() -> dict[str, str]:
    with (get_data_dir() / "technologies.csv").open(encoding="utf-8", newline="") as fh:
        return {r["slug"]: r["name"] for r in csv.DictReader(fh)}


def _windows(text: str, positions: list[int], radius: int) -> str:
    """The merged neighbourhoods of `positions`, at most MAX_WINDOWS characters."""
    spans: list[list[int]] = []
    for i in sorted(positions):
        if spans and i - radius <= spans[-1][1]:
            spans[-1][1] = i + radius
        else:
            spans.append([max(0, i - radius), i + radius])
    return " | ".join(text[a:b] for a, b in spans)[:MAX_WINDOWS]


def _positions(low: str, words: tuple[str, ...]) -> list[int]:
    out: list[int] = []
    for word in words:
        i = low.find(word)
        while i >= 0:
            out.append(i)
            i = low.find(word, i + len(word))
    return out


def _indian_pay(text: str) -> tuple[float, float] | None:
    """Yearly rupee pay stated in the text. The shared parser does not know rupees."""
    spots = [
        m.start()
        for m in _NUMBER.finditer(text)
        if _INR_AFTER.match(text, m.end())
        or _INR_BEFORE.search(text, max(0, m.start() - 12), m.start())
    ]
    if not spots:
        return None
    found = pay_from_text(_windows(text, spots, 200), {"IN"})
    return (found[0][2], found[0][3]) if found else None


def _number_windows(text: str) -> tuple[str, str]:
    """(where pay could be stated, where years of experience could be stated)."""
    money: list[int] = []
    years: list[int] = []
    for m in _NUMBER.finditer(text):
        a, b = m.span()
        if _MONEY_AFTER.match(text, b) or _MONEY_BEFORE.search(text, max(0, a - 8), a):
            money.append(a)
        if _YEARS.search(text, max(0, a - 30), b + 30):
            years.append(a)
    return _windows(text, money, 300), _windows(text, years, 200)


@functools.cache
def _keywords() -> list[tuple]:
    """(slug, pattern, ((keyword, its first word), ...)) from the technology taxonomy."""
    return [
        (slug, pattern, tuple((k, _WORD.search(k)[0]) for k in keywords if _WORD.search(k)))
        for slug, pattern, keywords in _load_patterns_with_keywords()
    ]


def _skills(text: str) -> list[str]:
    """match_technologies' own patterns, tried only where a keyword occurs
    (the same matches, many times faster on long adverts)."""
    low = text.lower()
    if len(low) != len(text):  # a rare letter changes length: offsets would be off
        return match_technologies(text)
    words = set(_WORD.findall(low))  # a keyword can only match if its first word is one
    found = []
    for slug, pattern, keywords in _keywords():
        for keyword, first in keywords:
            if first not in words:
                continue
            i = low.find(keyword)
            while i >= 0 and not pattern.search(text, i, i + len(keyword) + 2):
                i = low.find(keyword, i + 1)
            if i >= 0:
                found.append(slug)
                break
    return found


_DEGREE_WORDS = (
    "degree",
    "bachelor",
    "master",
    "phd",
    "ph.d",
    "ph. d",
    "doctorate",
    "bsc",
    "b.sc",
    "msc",
    "m.sc",
    "mba",
    "m.eng",
    "btech",
    "b.tech",
    "b.e.",
    "ba/bs",
    "bs/ba",
)
_AI_WORDS = (
    "generative ai",
    "gen ai",
    "genai",
    "language model",
    "prompt engineering",
    "machine learning",
    "deep learning",
    "langchain",
    "llm",
    "ai-assisted",
    "ai assisted",
    "ai tools",
    "ai/ml",
    " ai",
    "artificial intelligence",
)


def _degree_asked(text: str) -> bool:
    if classify.classify_education(text) not in ("bachelor", "master", "phd"):
        return False
    return any(
        not _DEGREE_OPTIONAL.search(text[max(0, m.start() - 60) : m.end() + 100])
        for m in _DEGREE.finditer(text)
    )


def _group(iso: str | None) -> str | None:
    if iso is None:
        return None
    return iso if iso in ("US", "IN") else "EU"


def facts_of(job: DiscoveredJob, country: str) -> dict:
    """`country` is the record's US | IN | EU. May raise: the caller then keeps no facts."""
    raw = (job.description or "")[:MAX_DESC]
    # derive._text's result; split/join is several times faster than a whitespace regex
    text = " ".join(html.unescape(_TAG.sub(" ", raw)).split())
    places = [geo.resolve(loc) for loc in (job.locations or [])[:5]]
    out: dict = {}

    mode = derive._work_mode(job, places)
    if mode != "unspecified":
        out["m"] = mode
    kind = _TYPES.get(derive._employment(job.employment_type))
    if kind:
        out["t"] = kind
    city = next((p.city for p in places if p.city and _group(p.country) == country), None)
    if city:
        out["c"] = city

    base = job.base_salary if isinstance(job.base_salary, dict) else None
    pay_text, years_text = _number_windows(text)
    lo, hi, currency, _unit, _source = salary.normalize(base, pay_text or None)
    if lo is not None:
        out["p"] = [round(lo), round(hi), currency]
    elif country == "IN" and (rupees := _indian_pay(text)):
        out["p"] = [round(rupees[0]), round(rupees[1]), "INR"]

    described = len(text) >= MIN_DESC
    skills = _skills(f"{job.title or ''}\n{text}")
    if skills:
        names = _skill_names()
        out["s"] = [names.get(s, s) for s in skills[:MAX_SKILLS]]
    if not described:
        return out
    out["d"] = 1
    if years_text:
        exp = extract_experience(years_text)
        if exp is not None:
            out["y"] = int(exp.min_years) if exp.min_years == int(exp.min_years) else exp.min_years
    low = text.lower()
    visa_text = _windows(text, _positions(low, ("sponsor", "visa", "immigration")), 200)
    if visa_text:
        visa = classify.classify_visa(visa_text)
        if visa == "not_offered":
            out["v"] = 0
        elif visa == "offered" and _VISA_WORD.search(text):  # "we sponsor local events" is no visa
            out["v"] = 1
    degree_text = _windows(text, _positions(low, _DEGREE_WORDS), 150)
    if degree_text and _degree_asked(degree_text):
        out["g"] = 1
    ai_text = _windows(text, _positions(low, _AI_WORDS), 60)
    if ai_text and _AI.search(ai_text):
        out["a"] = 1
    return out
