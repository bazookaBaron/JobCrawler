"""Shared parsers, SQLite schema and politeness for lead/pay enrichment.

Stores extracted facts only. Never log contact values.
"""
from __future__ import annotations

import asyncio
import html as _html
import re
import sqlite3
from datetime import UTC, datetime
from urllib.parse import urlparse

import httpx

from src.pgpipe.country import classify_country
from src.pgpipe.role_classify import classify_role
from src.pgpipe.search_labels import field_of

USER_AGENT = "JobCrawlerEnrich/1.0"
KEEP_COUNTRIES = ("US", "IN", "EU")


def now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


# ---------------------------------------------------------------- role family
def _r(p: str) -> re.Pattern[str]:
    return re.compile(p, re.I)


_TECH_FAMILIES = [
    ("data_ai", _r(r"\b(data|machine learning|ml|ai|analytics|deep learning|nlp|llm|computer vision)\b")),
    ("security", _r(r"\b(security|cyber\w*|infosec|appsec|soc analyst)\b")),
    ("devops_cloud", _r(r"\b(devops|sre|site reliability|cloud|infrastructure|platform|kubernetes|network|systems? admin\w*)\b")),
    ("qa", _r(r"\b(qa|sdet|quality assurance|test(ing)? (engineer|automation)|software test\w*)\b")),
    ("hardware", _r(r"\b(hardware|firmware|embedded|asic|fpga|silicon|rtl|vlsi)\b")),
]
_FAMILY_RULES = [
    ("it_support", _r(r"\b(it (support|help ?desk|technician|administrator)|help ?desk|desktop support|service desk)\b")),
    ("hr", _r(r"\b(recruit\w*|talent|human resources|hr|people (partner|operations|ops|team|business)|head of people)\b")),
    ("legal", _r(r"\b(legal|counsel|attorney|lawyer|paralegal|compliance)\b")),
    ("customer_support", _r(r"\b(customer (support|service|success|care|experience)|support (specialist|agent|representative|engineer)|technical support|call cent(er|re))\b")),
    ("marketing", _r(r"\b(marketing|brand|content|seo|communications|social media|public relations|copywriter|growth)\b")),
    ("sales", _r(r"\b(sales|account (executive|manager|director)|business development|bdr|sdr|partnerships?|revenue|pre-?sales|solutions? (engineer|consultant))\b")),
    ("design", _r(r"\b(designer|design (lead|manager|director)|ux|ui/ux|user research\w*|illustrator|animator)\b")),
    ("product", _r(r"\b(product (manager|owner|management|lead|director|analyst)|head of product|(technical )?program manager|scrum master)\b")),
    ("finance", _r(r"\b(financ\w*|account(ant|ing)|controller|audit\w*|tax|treasury|payroll|fp&a|underwrit\w*|actuar\w*|accounts (payable|receivable))\b")),
    ("healthcare", _r(r"\b(nurse|nursing|physician|clinical|therapist|pharmac\w*|medical|dental|veterinar\w*|caregiver|clinician|psycholog\w*|radiolog\w*)\b")),
    ("science_research", _r(r"\b(scientist|research\w*|chemist|biolog\w*|laboratory|lab technician|physicist)\b")),
    ("manufacturing", _r(r"\b(manufactur\w*|production|assembl\w*|machinist|welder|technician|mechanical|electrical|quality (inspector|engineer)|plant|maintenance|fabricat\w*)\b")),
    ("operations", _r(r"\b(operations|supply chain|logistics|warehouse|procurement|project manager|driver|facilities|buyer|planner|dispatcher|fulfil?lment)\b")),
    ("admin", _r(r"\b(admin\w*|assistant|receptionist|office (manager|coordinator)|secretary|data entry|clerk)\b")),
]
_DEV = _r(r"\b(software|developer|programmer|sde|swe|full[- ]?stack|back[- ]?end|front[- ]?end|web|mobile|ios|android|engineer(ing)? manager)\b")


# a field of the job labels -> the family names the site already knows
_FIELD_FAMILY = {
    "software": "software", "erp_crm": "software", "data_ai": "data_ai", "qa": "qa",
    "devops_it": "devops_cloud", "security": "security", "product_project": "product",
    "design": "design", "marketing": "marketing", "content": "marketing", "sales": "sales",
    "finance": "finance", "banking": "finance", "hr": "hr", "legal": "legal",
    "support": "customer_support", "operations": "operations", "supply_chain": "operations",
    "healthcare": "healthcare", "pharma": "science_research", "mechanical": "manufacturing",
}  # fmt: skip


def role_family_all(title: str | None, dept: str | None = None) -> str:
    t = (title or "").strip()
    if not t:
        return "other"
    family, _ = classify_role(t, dept)
    if family == "tech":
        for name, rx in _TECH_FAMILIES:
            if rx.search(t):
                return name
        return "software"
    for name, rx in _FAMILY_RULES:
        if rx.search(t):
            return name
    for name, rx in _TECH_FAMILIES:
        if name != "data_ai" and rx.search(t):
            return name
    if _DEV.search(t):
        return "software"
    field = field_of(t)
    if field in _FIELD_FAMILY:
        return _FIELD_FAMILY[field]
    for name, rx in _FAMILY_RULES:
        if dept and rx.search(dept):
            return name
    return "other"


_RECRUITS = re.compile(r"\brecruit|\btalent (acquisition|partner|sourc)|\bsourcer\b|\bhiring\b", re.I)
_HIRES_RULES = (
    (re.compile(r"\b(technical|tech|technology|it) (senior |lead |principal )?(recruit|talent|sourc|hiring)", re.I),
     ("software", "data_ai", "devops_cloud", "security", "qa")),
    (re.compile(r"\b(software|engineering|r&d)\b", re.I), ("software",)),
    (re.compile(r"\b(data|machine learning|ml|ai)\b", re.I), ("data_ai",)),
    (re.compile(r"\b(cyber ?security|information security)\b", re.I), ("security",)),
    (re.compile(r"\b(hardware|semiconductor|silicon)\b", re.I), ("hardware",)),
    (re.compile(r"\b(sales|gtm|go[- ]to[- ]market)\b", re.I), ("sales",)),
    (re.compile(r"\b(finance|accounting)\b", re.I), ("finance",)),
    (re.compile(r"\bmarketing\b", re.I), ("marketing",)),
    (re.compile(r"\blegal\b", re.I), ("legal",)),
    (re.compile(r"\b(physicians?|clinical|nurs(e|es|ing)|healthcare|medical)\b", re.I), ("healthcare",)),
    (re.compile(r"\bmanufacturing\b", re.I), ("manufacturing",)),
)


def hires_for_from_title(title: str | None) -> list[str]:
    """Role families a recruiter's own title names. Empty when it names none."""
    if not title or not _RECRUITS.search(title):
        return []
    return sorted({f for rx, fams in _HIRES_RULES if rx.search(title) for f in fams})


# ---------------------------------------------------------------- text / country
def html_to_text(raw: str | None) -> str:
    """HTML (possibly entity-escaped) -> text keeping line breaks and bullets."""
    if not raw:
        return ""
    s = raw
    if "<" not in s[:2000] and "&lt;" in s:
        s = _html.unescape(s)
    s = re.sub(r"(?is)<(script|style|svg|noscript)\b.*?</\1\s*>", " ", s)
    s = re.sub(r"(?i)<li\b[^>]*>", "\n• ", s)
    s = re.sub(r"(?i)</li\s*>", "", s)
    s = re.sub(r"(?i)<(/?(p|div|h[1-6]|ul|ol|tr|section|article|header|footer)|br)\b[^>]*>", "\n", s)
    s = re.sub(r"<[^>]+>", " ", s)
    s = _html.unescape(s).replace("\xa0", " ")
    s = re.sub(r"[ \t\r\f]+", " ", s)
    s = re.sub(r"\n\s*•\s*\n\s*", "\n• ", s)
    return re.sub(r"\n\s*\n+", "\n", s).strip()


def countries_of(locations: list[str] | None) -> set[str]:
    out = set()
    for loc in locations or []:
        c = classify_country(loc) if loc else None
        if c in KEEP_COUNTRIES:
            out.add(c)
    return out


# ---------------------------------------------------------------- experience
_YOE = re.compile(
    r"(?<![\d.])(\d{1,2})\s*(?:\+|(?:-|–|—|to)\s*\d{1,2}\s*\+?)?\s*(?:years?|yrs?\.?)(?!\s*(?:old|of age|ago))",
    re.I,
)


def yoe_band(text: str) -> str | None:
    for m in _YOE.finditer(text or ""):
        after = text[m.end(): m.end() + 90].split("\n")[0]
        before = text[max(0, m.start() - 60): m.start()].split("\n")[-1]
        if not re.search(r"experience|exp\b", after, re.I) and not re.search(r"experience\s*(required|:|of)?\s*(at least|minimum( of)?)?\s*$", before, re.I):
            continue
        if re.search(r"\b(we|our|company|founded|team has|brings?)\b[^.]{0,30}$", before, re.I):
            continue
        n = int(m.group(1))
        if n > 20:
            continue
        return "0-2" if n <= 2 else "3-5" if n <= 5 else "6-9" if n <= 9 else "10+"
    return None


# ---------------------------------------------------------------- pay
_SYM = {"$": "USD", "us$": "USD", "usd": "USD", "€": "EUR", "eur": "EUR", "£": "GBP", "gbp": "GBP",
        "₹": "INR", "inr": "INR", "rs": "INR", "rs.": "INR", "chf": "CHF", "sek": "SEK", "nok": "NOK",
        "dkk": "DKK", "pln": "PLN", "zł": "PLN", "czk": "CZK", "ron": "RON",
        "ca$": "CAD", "c$": "CAD", "cad": "CAD", "a$": "AUD", "au$": "AUD", "aud": "AUD",
        "s$": "SGD", "sgd": "SGD", "nz$": "NZD", "hk$": "HKD", "mx$": "MXN", "r$": "BRL"}
_EU_CUR = {"EUR", "GBP", "CHF", "SEK", "NOK", "DKK", "PLN", "CZK", "RON"}


def currency_country(cur: str) -> str | None:
    return "US" if cur == "USD" else "IN" if cur == "INR" else "EU" if cur in _EU_CUR else None


_CUR = r"(?:(?<![A-Za-z])(?:US\$|CA\$|C\$|AU\$|A\$|S\$|NZ\$|HK\$|MX\$|R\$|USD|EUR|GBP|INR|CHF|SEK|NOK|DKK|PLN|zł|CZK|RON|CAD|AUD|SGD|Rs\.?)|[$€£₹])"
_NUM = r"\d{1,3}(?:[,. ]\d{2,3})*(?:[.,]\d{1,2})?(?!\d)|\d+(?:[.,]\d+)?"
_UNIT = r"(?:\s?(?:k|K|M|LPA|lpa|lakhs?|lacs?|L|crores?|Cr)(?![A-Za-z]))"
_CODE = r"(?:\s?(?:USD|EUR|GBP|INR|CHF|SEK|NOK|DKK|PLN|zł|CZK|RON|CAD|AUD|SGD|€|£|₹)(?![A-Za-z]))"
_RANGE = re.compile(
    rf"(?P<c1>{_CUR})?\s?(?P<n1>{_NUM})(?P<u1>{_UNIT})?(?P<k1>{_CODE})?"
    rf"(?:\s?(?:/|per\s)\s?(?:year|yr|annum|hour|hr|month))?"
    rf"\s*(?:-|–|—|−|\bto\b|\band\b|\bbis\b|\bà\b)\s*"
    rf"(?P<c2>{_CUR})?\s?(?P<n2>{_NUM})(?P<u2>{_UNIT})?(?P<k2>{_CODE})?"
)
_PAY_CTX = re.compile(
    r"salary|compensation|\bpay\b|base|\bOTE\b|wage|\bCTC\b|stipend|annual|per year|per annum|per hour|per month|"
    r"hourly|/\s?(hr|hour|yr|year|month)|p\.a\.|\bLPA\b|gross|remuneration|gehalt|brutto|salaire|salario|\brange\b|earn", re.I)
_BAD_BEFORE = re.compile(
    r"401\s?\(?k|funding|raised|revenue|\bARR\b|valuation|series [a-h]\b|bonus of|sign[- ]?on|referral|equity|stock|"
    r"\bRSU|budget|allowance|reimburs|assets|portfolio|deals?\b|quota|contracts?\s+(of|worth)|saving|market|insur\w*|coverage|mediclaim", re.I)
_BAD_AFTER = re.compile(
    r"^\W{0,3}(\w+\s){0,2}(in )?(funding|revenue|ARR|valuation|bonus|sign|equity|stock|RSU|budget|allowance|stipend for|401|assets|million|billion|customers|users|employees|deal|insurance|coverage|medical|health|accident|top-?up)", re.I)
# "$180,000 - $230,000 + equity + benefits": the extra comes on top, the figure itself is pay
_ADDED_ON = re.compile(r"^[\s).,;*]*(\+|&|•|/|plus\b|and\b|with\b|in addition|as well as)", re.I)


_SINGLE = re.compile(rf"(?<![\d.,])(?P<c>{_CUR})?\s?(?P<n>{_NUM})(?P<u>{_UNIT})?(?P<k>{_CODE})?")
_LABEL = (r"(?:(?:base|annual|yearly|monthly|starting|fixed|gross|cash|full[- ]time|estimated|anticipated|hourly)\s+)*"
          r"(?:salary|pay|pay rate|wage|compensation|CTC|remuneration|package|gehalt|salaire)")
_LABEL_BEFORE = re.compile(
    rf"\b{_LABEL}\b(?:\s*\([^)]{{0,30}}\))?(?:\s+(?:for|of|at)\s+(?:this|the|our|commencement)[\w ]{{0,40}}?)?"
    rf"\s*(?::|-|–|—|=|\bis\b|\bof\b)?\s*(?:approximately|approx\.?|around|about|~)?\s*$", re.I)
_LABEL_AFTER = re.compile(
    r"^\W{0,2}(?:USD |EUR |GBP |INR )?(?:per year |annually |annual |yearly |gross )?(?:base\s+(?:salary|pay)|annual salary|salary)\b", re.I)
_CTC_BEFORE = re.compile(r"\b(?:CTC|salary|in[- ]hand)\s*(?:range)?\s*(?::|-|–)\s*$", re.I)
_LIMIT_BEFORE = re.compile(r"\b(?:up to|upto|from|starting at|starts? at|minimum|at least|over|above|more than|max\w*|under|below|as low as)\W*$", re.I)
_NOT_BASE = re.compile(r"\b(?:OTE|on[- ]target|total|variable|commission|incentive|average|client|hours?)\b", re.I)


def _not_pay_after(after: str) -> bool:
    return bool(_BAD_AFTER.search(after.split("\n")[0])) and not _ADDED_ON.match(after)


def parse_number(s: str) -> float:
    s = s.replace(" ", "")
    if re.fullmatch(r"\d{1,3}(\.\d{3})+(,\d{1,2})?", s):        # 20.000 / 45.000,50
        return float(s.replace(".", "").replace(",", "."))
    if re.fullmatch(r"\d+,\d{1,2}", s):                          # 45,50 / 1,5
        return float(s.replace(",", "."))
    return float(s.replace(",", ""))


def _mult(unit: str | None) -> float:
    u = (unit or "").strip()
    if not u:
        return 1
    if u in ("k", "K"):
        return 1e3
    if u == "M":
        return 1e6
    if u.lower().startswith("cr"):
        return 1e7
    return 1e5


def plausible(cur: str, lo: float, hi: float) -> bool:
    low, high = (1e5, 1e8) if cur == "INR" else (1e4, 2e6)
    return low <= lo <= hi <= high and hi <= lo * 5


def annualise(value: float, period: str) -> float:
    return value * {"hour": 2080, "month": 12}.get(period, 1)


def _period(after: str, before: str) -> str:
    near = after[:40].lower()
    if re.search(r"^\W{0,3}(\w+\W+){0,2}?(per hour|an hour|/\s?h(ou)?r\b|hourly|/\s?h\b)", near) or re.search(r"hourly[^.\n]{0,40}$", before, re.I):
        return "hour"
    if re.search(r"^\W{0,3}(\w+\W+){0,2}?(per month|a month|/\s?mo(nth)?\b|monthly|pro monat|par mois|\bpm\b)", near) or re.search(r"monthly[^.\n]{0,40}$", before, re.I):
        return "month"
    return "year"


def pay_from_text(text: str, countries: set[str]) -> list[tuple[str, str, float, float]]:
    """[(country, currency, annual_min, annual_max)] one per country."""
    out: dict[str, tuple[str, str, float, float]] = {}
    for m in _RANGE.finditer(text or ""):
        g = m.groupdict()
        raw_cur = g["c1"] or g["c2"] or (g["k1"] or "").strip() or (g["k2"] or "").strip()
        unit = g["u1"] or g["u2"]
        lakh = bool(unit) and _mult(unit) >= 1e5 and unit.strip() != "M"
        code = (g["k2"] or g["k1"] or "").strip()
        tail = re.match(r"\s?\(?(USD|CAD|AUD|SGD|NZD|HKD|MXN|EUR|GBP|INR)\b", text[m.end():])
        if tail:
            code = tail.group(1)
        if code and raw_cur in ("$", ""):
            raw_cur = code
        cur = _SYM.get(raw_cur.lower()) if raw_cur else None
        if not cur and lakh and unit.strip() != "L":
            cur = "INR"
        before = text[max(0, m.start() - 160): m.start()]
        if not cur and countries == {"IN"} and _CTC_BEFORE.search(before):
            cur = "INR"              # "CTC: 25,000 - 30,000 per month" on a job only in India
        if not cur:
            continue
        country = currency_country(cur)
        if country not in countries:
            continue
        after = text[m.end(): m.end() + 60]
        sentence_before = re.split(r"[\n•]|(?<=[a-z])\.\s", before)[-1]
        if _BAD_BEFORE.search(sentence_before[-60:]) or _not_pay_after(after):
            continue
        if not (_PAY_CTX.search(before) or _PAY_CTX.search(after[:40]) or lakh and cur == "INR"):
            continue
        u1 = g["u1"] or (g["u2"] if parse_number(g["n1"]) < 1000 else None)
        lo = parse_number(g["n1"]) * _mult(u1)
        hi = parse_number(g["n2"]) * _mult(g["u2"])
        period = _period(after, sentence_before)
        lo, hi = annualise(lo, period), annualise(hi, period)
        if not plausible(cur, lo, hi):
            continue
        old = out.get(country)
        if old and re.search(r"\b(OTE|on[- ]target( earnings)?|total (cash|comp\w*))\b[^\d]{0,20}$", before, re.I):
            continue                 # base already taken
        if old is None:
            out[country] = (country, cur, lo, hi)
        elif old[1] == cur:          # location / level tiers: widen
            out[country] = (country, cur, min(lo, old[2]), max(hi, old[3]))
    for country, cur, value in _single_pay(text or "", countries):
        if country not in out:
            out[country] = (country, cur, value, value)
    return [v for v in out.values() if plausible(v[1], v[2], v[3])]


def _single_pay(text: str, countries: set[str]) -> list[tuple[str, str, float]]:
    """One stated figure ("Base salary: $145,000", "CTC - INR 3.30 LPA"). A floor or a cap
    ("from", "up to", "$75,000+"), on-target or total figures and stipends are not pay and are left out."""
    out: dict[str, tuple[str, str, float]] = {}
    for m in _SINGLE.finditer(text):
        raw_cur = m["c"] or (m["k"] or "").strip()
        code = (m["k"] or "").strip()
        if code and raw_cur == "$":
            raw_cur = code
        unit = (m["u"] or "").strip()
        lpa = unit.lower() == "lpa"
        cur = _SYM.get(raw_cur.lower()) if raw_cur else None
        before = re.split(r"[\n•]|(?<=[a-z])\.\s", text[max(0, m.start() - 120): m.start()])[-1]
        after = text[m.end(): m.end() + 60].split("\n")[0]
        if not cur and (lpa or countries == {"IN"} and _CTC_BEFORE.search(before)):
            cur = "INR"
        country = currency_country(cur) if cur else None
        if country not in countries or country in out:
            continue
        if not (_LABEL_BEFORE.search(before) or _LABEL_AFTER.search(after) or lpa):
            continue
        if (_LIMIT_BEFORE.search(before) or _NOT_BASE.search(before[-50:]) or _BAD_BEFORE.search(before[-60:])
                or re.search(r"\bminimum\b", before[-60:], re.I) or re.match(r"\+|\s?(?:-|–|—|to)\s?[$€£₹\d]|\s?(OTE|on[- ]target|total)\b", after, re.I) or _not_pay_after(after)):
            continue
        value = annualise(parse_number(m["n"]) * _mult(unit), _period(after, before))
        if plausible(cur, value, value):
            out[country] = (country, cur, value)
    return list(out.values())


def _structured(items, countries: set[str]) -> list[tuple[str, str, float, float]]:
    """items: (currency, min, max, period)"""
    out: dict[str, tuple[str, str, float, float]] = {}
    for cur, lo, hi, period in items:
        cur = (cur or "").upper()
        country = currency_country(cur)
        if country not in countries or lo is None and hi is None:
            continue
        lo = float(lo if lo is not None else hi)
        hi = float(hi if hi is not None else lo)
        lo, hi = annualise(lo, period), annualise(hi, period)
        if not plausible(cur, lo, hi):
            continue
        old = out.get(country)
        out[country] = (country, cur, min(lo, old[2]), max(hi, old[3])) if old and old[1] == cur else (old or (country, cur, lo, hi))
    return list(out.values())


def pay_from_ashby(comp: dict | None, countries: set[str]):
    items = []
    for c in (comp or {}).get("summaryComponents") or []:
        if c.get("compensationType") != "Salary":
            continue
        iv = str(c.get("interval") or "").upper()
        period = "hour" if "HOUR" in iv else "month" if "MONTH" in iv else "year" if "YEAR" in iv else None
        if period:
            items.append((c.get("currencyCode"), c.get("minValue"), c.get("maxValue"), period))
    return _structured(items, countries)


def pay_from_greenhouse(ranges: list | None, countries: set[str]):
    items = []
    for r in ranges or []:
        lo, hi = r.get("min_cents"), r.get("max_cents")
        if not lo or not hi:
            continue
        lo, hi = lo / 100, hi / 100
        label = f"{r.get('title') or ''} {html_to_text(r.get('blurb'))[:300]}".lower()
        if re.search(r"bonus|equity|stock|commission only", str(r.get("title") or ""), re.I):
            continue
        title = str(r.get("title") or "").lower()
        if hi < 500:
            period = "hour"
        elif "month" in title or (hi < 50000 and "month" in label):
            period = "month"
        else:
            period = "year"
        items.append((r.get("currency_type"), lo, hi, period))
    return _structured(items, countries)


def pay_from_salary_dict(s: dict | None, countries: set[str]):
    """Repo monitors' base_salary {currency,min,max,unit}."""
    if not isinstance(s, dict):
        return []
    unit = str(s.get("unit") or "").lower()
    period = "hour" if "hour" in unit else "month" if "month" in unit else "year" if ("year" in unit or "annual" in unit) else None
    return _structured([(s.get("currency"), s.get("min"), s.get("max"), period)], countries) if period else []


# ---------------------------------------------------------------- domains
_SECOND = {"co", "com", "org", "net", "ac", "gov", "edu", "gen", "firm", "ind"}
NEVER_HOSTS = {"google.com", "bing.com", "linkedin.com", "glassdoor.com", "glassdoor.co.in", "levels.fyi",
               "ambitionbox.com", "indeed.com"}
_BLOCKED = NEVER_HOSTS | set(["greenhouse.io", "greenhouse.com", "ashbyhq.com", "lever.co", "myworkdayjobs.com", "workday.com", "workable.com", "recruitee.com", "keka.com", "manatal.com", "careers-page.com", "bamboohr.com", "pinpointhq.com", "smartrecruiters.com", "icims.com", "personio.com", "personio.de", "teamtailor.com", "breezy.hr", "jobvite.com", "oraclecloud.com", "successfactors.com", "taleo.net", "rippling.com", "gem.com", "facebook.com", "twitter.com", "x.com", "instagram.com", "youtube.com", "youtu.be", "tiktok.com", "github.com", "medium.com", "whatsapp.com", "t.me", "wa.me", "reddit.com", "vimeo.com", "threads.net", "bsky.app", "pinterest.com", "wellfound.com", "angel.co", "crunchbase.com", "cloudfront.net", "cloudflare.com", "amazonaws.com", "googleusercontent.com", "gstatic.com", "googleapis.com", "akamaihd.net", "wp.com", "jsdelivr.net", "unpkg.com", "bit.ly", "goo.gl", "notion.so", "notion.site", "calendly.com", "typeform.com", "forms.gle", "wordpress.com", "wixsite.com", "squarespace.com", "webflow.io", "sentry.io", "wixpress.com", "gmail.com", "yahoo.com", "outlook.com", "hotmail.com", "icloud.com", "proton.me", "protonmail.com", "aol.com", "live.com", "example.com", "example.org", "domain.com", "company.com", "email.com", "yourcompany.com", "sentry.wixpress.com", "test.com"])


def registrable(host_or_url: str | None) -> str | None:
    s = (host_or_url or "").strip().lower()
    if not s:
        return None
    if "//" in s:
        s = urlparse(s).hostname or ""
    s = s.split("/")[0].split(":")[0].strip(".")
    parts = s.split(".")
    if len(parts) < 2 or not parts[-1].isalpha():
        return None
    n = 3 if len(parts) > 2 and len(parts[-1]) == 2 and parts[-2] in _SECOND else 2
    return ".".join(parts[-n:])


def blocked_domain(domain: str | None) -> bool:
    return not domain or domain in _BLOCKED or domain.startswith("google.") or "cdn" in domain.split(".")[0]


def _norm_name(s: str) -> str:
    s = re.sub(r"\b(inc|llc|ltd|limited|gmbh|corp|corporation|co|company|pvt|private|plc|ag|sa|bv|technologies|technology|holdings|group)\b\.?", " ", s.lower())
    return re.sub(r"[^a-z0-9]", "", s)


def domain_matches_company(domain: str | None, slug: str, name: str) -> bool:
    if blocked_domain(domain):
        return False
    label = domain.split(".")[0].replace("-", "")
    keys = {_norm_name(name), re.sub(r"[^a-z0-9]", "", slug.lower()), re.sub(r"[^a-z0-9]", "", name.lower())}
    for k in keys:
        if len(k) >= 2 and (label == k or len(k) >= 4 and label in {k + x for x in ("hq", "labs", "tech", "ai", "app", "inc", "io", "group")}
                            or len(label) >= 4 and k in {label + x for x in ("hq", "labs", "tech", "ai", "inc", "io")}):
            return True
    return False


# ---------------------------------------------------------------- contacts
_EMAIL = re.compile(r"(?<![\w.+-])([A-Za-z0-9][A-Za-z0-9._%+-]{0,63}@(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,24})(?![\w-])")
_OBF_AT = re.compile(r"\s*[\[\(\{]\s*at\s*[\]\)\}]\s*", re.I)
_OBF_DOT = re.compile(r"\s*[\[\(\{]\s*(dot|punkt)\s*[\]\)\}]\s*", re.I)
_HR_LOCAL = re.compile(r"^(careers?|jobs?|hr|hrd|humanresources|recruit\w*|talent\w*|people\w*|hiring|campus\w*|bewerbung\w*|karriere|rrhh|recrutement|apply|resumes?|joinus|join)$")
_BAD_LOCAL = re.compile(r"accom|accessib|disab|^ada$|^eeo|privacy|^dpo|gdpr|dataprotection|legal|press|^media$|sales|support|noreply|no-reply|donotreply|do-not-reply|"
                        r"unsubscribe|security|fraud|verify|verification|phishing|abuse|compliance|billing|invoice|webmaster|postmaster|^example|your\.?name|^name$|^email$|firstname|john\.doe|jane\.doe", re.I)
_GENERIC_LOCAL = {"info", "contact", "hello", "admin", "team", "office", "mail", "enquiries", "inquiries", "enquiry", "help", "hi", "marketing", "service", "general"}
_FILE_EXT = re.compile(r"\.(png|jpe?g|gif|svg|webp|avif|ico|css|js|pdf|mp4|woff2?)$", re.I)
HR_TITLE = re.compile(r"recruit(er|ers|ing|ment)|talent (acquisition|partner|team|lead|manager|specialist|director|sourcer)|(head|director|vp|vice president|manager) of (talent|people|hr|human resources)|"
                      r"human resources|\bHR\b|people (partner|operations|ops|lead|team|manager|director|&)|chief people|head of people|\bCHRO\b", re.I)
_PHONE = re.compile(r"(?<![\w.])\+\d[\d ()./-]{7,18}\d(?![\w])")
_NAME_TITLE = re.compile(r"([A-ZÀ-Ý][a-zà-ÿ'-]+(?: [A-ZÀ-Ý][a-zà-ÿ'-]+){1,2})\s*(?:,|\||–|—|-|\(|\n)\s*((?:[A-Z][\w&]* ){0,3}(?:Recruiter|Talent[\w &]{0,30}|HR[\w &]{0,25}|Human Resources[\w ]{0,20}|People[\w &]{0,25}|Head of People))")


def deobfuscate(text: str) -> str:
    return _OBF_DOT.sub(".", _OBF_AT.sub("@", text))


def hr_role_of(title: str | None, local: str = "") -> str:
    t = f"{title or ''} {local}".lower()
    if re.search(r"campus|university|early career|graduate recruit", t):
        return "campus"
    if re.search(r"tech(nical)? (recruit|talent|sourcer)", t):
        return "tech_recruiter"
    if re.search(r"(head|director|vp|vice president) of (hr|human|people|talent)|chief people|chro|(hr|people|talent) (head|director)", t):
        return "hr_head"
    if re.search(r"talent|recruit", t):
        return "talent"
    if re.search(r"\bhr|human resources|people|rrhh", t):
        return "hr"
    return "other"


def classify_email(email: str, context: str, company_match: bool) -> dict | None:
    """One candidate -> contact dict (without provenance) or None."""
    email = email.strip(".-").lower()
    local, _, dom = email.partition("@")
    domain = registrable(dom)
    if (not domain or blocked_domain(domain) or _FILE_EXT.search(email) or _BAD_LOCAL.search(local)
            or re.fullmatch(r"[0-9a-f]{16,}", local) or re.search(r"\dx\.", dom)):
        return None
    tokens = [t for t in re.split(r"[._+-]", local) if t]
    title_m = HR_TITLE.search(context or "")
    name = title = None
    nm = _NAME_TITLE.search(context or "")
    if nm and any(t in local for t in nm.group(1).lower().split() if len(t) > 2):
        name, title = nm.group(1), nm.group(2).strip()
    if any(_HR_LOCAL.match(t) for t in tokens) or _HR_LOCAL.match("".join(tokens)):
        kind, conf, role = "shared", 90 if company_match else 50, hr_role_of(None, " ".join(tokens))
    else:
        if local in _GENERIC_LOCAL or not company_match or not title_m:
            return None
        if local.replace("-", "") == domain.split(".")[0].replace("-", ""):      # brand mailbox, not a person
            return None
        if re.search(r"accommodat|accessib|disabilit|privacy|data protection|fraud|scam|phishing|authentic|\bdelete\b|withdraw", context or "", re.I):
            return None
        kind, conf, role = "personal", 80 if title else 55, hr_role_of(title or title_m.group(0))
    return {"email": email, "name": name if kind == "personal" else None, "title": title if kind == "personal" else None,
            "contact_kind": kind, "hr_role": role, "confidence": conf}


def contacts_from_text(text: str, slug: str, name: str, known_domain: str | None = None) -> tuple[list[dict], set[str]]:
    """-> (contacts, company-matching domains seen in e-mails)."""
    text = deobfuscate(text or "")
    out: dict[str, dict] = {}
    domains: set[str] = set()
    for m in _EMAIL.finditer(text):
        dom = registrable(m.group(1).split("@")[1])
        if domain_matches_company(dom, slug, name):
            domains.add(dom)
        match = dom is not None and (dom == registrable(known_domain) or domain_matches_company(dom, slug, name))
        context = text[max(0, m.start() - 160): m.end() + 80]
        c = classify_email(m.group(1), context, match)
        if c:
            if c["contact_kind"] == "personal":
                p = _PHONE.search(text[m.end(): m.end() + 60])
                c["phone"] = p.group(0) if p else None
            out.setdefault(c["email"], c)
    return list(out.values()), domains


# ---------------------------------------------------------------- interview steps
_PHRASE = r"(interview(ing)? process|hiring process|recruit(ment|ing) process|selection process|interview (stages|steps|journey|loop)|hiring (stages|steps|journey))"
_HEAD = re.compile(rf"^\W{{0,4}}((our|the|your|a look at (our|the))\s+)?([\w-]+\s)?({_PHRASE}|our process|what to expect( (in|from|during) (the|our) (interview|hiring|process)[\w ]*)?)\b[^.]{{0,30}}$", re.I)
_INLINE = re.compile(rf"\b(our|the)\s+{_PHRASE}\s*(is|consists|includes|involves|typically|usually|will|looks|has|:)", re.I)
_DUTY = re.compile(r"\b(manage|own|lead|coordinate|drive|design|improve|support|run|oversee|optimi[sz]e|conduct|schedul|facilitat|streamlin|end-to-end|partner|ensur|you will|you'll be)\w*", re.I)
_END_HEAD = re.compile(r"^(benefits|perks|about|requirements|what we offer|qualifications|responsibilities|equal|compensation|salary|why |who |location|our values|privacy|eeo|diversity)", re.I)
_STEPS = [
    ("recruiter_screen", r"recruiter (screen|call|chat|interview|conversation)|(screen(ing)?|call|chat|conversation|interview) with (a |an |our |the )?(recruiter|recruiting|talent|people)|(talent( acquisition)?|hr|people) (screen|call|interview|round)|meet (with )?(our |the )?(recruiting|talent) team"),
    ("phone_screen", r"phone (screen|interview|call)|telephone interview|screening call|intro(ductory)? (phone |video )?(call|chat)"),
    ("online_test", r"online (test|assessment)|coding (test|challenge|assessment)|hackerrank|codility|codesignal|aptitude test|skills? assessment"),
    ("take_home", r"take[- ]home|(home|written|technical) assignment|case study|work sample"),
    ("technical", r"technical ([\w-]+ )?(interview|round|screen|deep[- ]dive|discussion|assessment|call)s?|(live |pair )?(coding|programming) (interview|round|session|exercise)|pair programming"),
    ("system_design", r"(system|architecture) design (interview|round|session|exercise)?"),
    ("panel", r"panel (interview|round|presentation)|(interview|skills) panel"),
    ("onsite", r"on[- ]?site (interview|round|loop|visit|day)|(virtual|final) on[- ]?site|in[- ]person (interview|round)"),
    ("hiring_manager", r"hiring manager|manager (interview|round|call|chat)"),
    ("behavioural", r"behaviou?ral|(culture|values)([- ](fit|add))? (interview|round|chat|conversation)"),
    ("presentation", r"presentation"),
    ("final", r"final (on[- ]?site|interview|round|stage|conversation|chat|step)"),
]
_STEPS_RX = [(c, re.compile(p, re.I)) for c, p in _STEPS]
_NUMW = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7}
_ROUNDS = re.compile(r"\b([1-7]|one|two|three|four|five|six|seven)[- ](?:(?:interview|main|short|simple)\s)?(?:rounds?|stages?|steps?)\b(?: (?:of )?interviews?)?", re.I)
_ITEM = re.compile(r"^\s*(•|\d[.)]|(step|stage|round)\s*\d)", re.I)


def interview_from_text(text: str) -> tuple[int | None, list[str]] | None:
    lines = (text or "").split("\n")
    passage: list[str] = []
    for i, line in enumerate(lines):
        line = line.strip()
        head = len(line) <= 70 and _HEAD.match(line)
        inline = _INLINE.search(line)
        if inline and _DUTY.search(line[:inline.start()][-60:]):
            inline = None
        if not (head or inline):
            continue
        passage = [line[inline.start():]] if inline and not head else []
        size = sum(map(len, passage))
        for nxt in lines[i + 1: i + 16]:
            s = nxt.strip()
            if _END_HEAD.match(s) and len(s) < 60 or size > 1200:
                break
            passage.append(s[:600])
            size += len(s)
        break
    if not passage:
        return None
    body = "\n".join(passage)
    found: list[tuple[int, str]] = []
    for code, rx in _STEPS_RX:
        m = rx.search(body)
        if m:
            found.append((m.start(), code))
    rounds = None
    m = _ROUNDS.search(body)
    if m:
        w = m.group(1).lower()
        rounds = _NUMW.get(w) or int(w)
    else:
        block: list[str] = []
        for s in passage:
            if _ITEM.match(s):
                block.append(s)
            elif block and len(s) > 60:
                continue          # description under a numbered step
            elif block:
                break
        hits = [s for s in block if any(rx.search(s) for _, rx in _STEPS_RX)]
        if 2 <= len(block) <= 8 and len(hits) >= max(2, len(block) - 1):
            rounds = len(block)
    codes = [c for _, c in sorted(found)]
    if len(codes) < 2 and not (rounds and re.search(r"interview", body, re.I)):
        return None
    return rounds, codes


# ---------------------------------------------------------------- storage
SCHEMA = """
CREATE TABLE IF NOT EXISTS contact(company_slug TEXT NOT NULL, email TEXT, name TEXT, title TEXT, phone TEXT, linkedin_url TEXT,
  contact_kind TEXT, hr_role TEXT, country TEXT, source TEXT, source_url TEXT, confidence INT, seen_at TEXT);
CREATE TABLE IF NOT EXISTS contact_role(company_slug TEXT NOT NULL, email TEXT NOT NULL, role_family TEXT NOT NULL,
  PRIMARY KEY(company_slug,email,role_family));
CREATE UNIQUE INDEX IF NOT EXISTS contact_email ON contact(company_slug,email) WHERE email IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS contact_li ON contact(company_slug,linkedin_url) WHERE email IS NULL;
CREATE TABLE IF NOT EXISTS pay_sample(company_slug TEXT, role_family TEXT, country TEXT, yoe_band TEXT, level TEXT, currency TEXT,
  pay_min REAL, pay_max REAL, source TEXT);
CREATE TABLE IF NOT EXISTS interview_sample(company_slug TEXT, role_family TEXT, rounds INT, steps TEXT, source TEXT);
CREATE TABLE IF NOT EXISTS hiring(company_slug TEXT, role_family TEXT, country TEXT, open_jobs INT, levels TEXT,
  PRIMARY KEY(company_slug,role_family,country));
CREATE TABLE IF NOT EXISTS company_domain(company_slug TEXT, domain TEXT, how TEXT, PRIMARY KEY(company_slug,domain));
CREATE TABLE IF NOT EXISTS done(key TEXT PRIMARY KEY, status TEXT, at TEXT);
"""
MAX_CONTACTS = 10


def open_db(path: str) -> sqlite3.Connection:
    con = sqlite3.connect(path, timeout=60)
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript(SCHEMA)
    return con


def add_contact(con: sqlite3.Connection, slug: str, c: dict) -> None:
    cols = ("email", "name", "title", "phone", "linkedin_url", "contact_kind", "hr_role", "country", "source", "source_url", "confidence")
    key, val = ("email", c.get("email")) if c.get("email") else ("linkedin_url", c.get("linkedin_url"))
    old = con.execute(f"SELECT rowid,confidence FROM contact WHERE company_slug=? AND {key}=?", (slug, val)).fetchone()
    if old:
        if c.get("confidence", 0) <= old[1]:
            return
        con.execute("DELETE FROM contact WHERE rowid=?", (old[0],))
    elif con.execute("SELECT count(*) FROM contact WHERE company_slug=?", (slug,)).fetchone()[0] >= MAX_CONTACTS:
        return
    con.execute(f"INSERT INTO contact(company_slug,{','.join(cols)},seen_at) VALUES({','.join('?' * (len(cols) + 2))})",
                (slug, *[c.get(k) for k in cols], now()))


def add_hiring(con: sqlite3.Connection, slug: str, family: str, country: str, n: int, levels: set[str]) -> None:
    old = con.execute("SELECT open_jobs,levels FROM hiring WHERE company_slug=? AND role_family=? AND country=?",
                      (slug, family, country)).fetchone()
    if old:
        n += old[0]
        levels = levels | set(filter(None, (old[1] or "").split(",")))
    con.execute("INSERT OR REPLACE INTO hiring VALUES(?,?,?,?,?)", (slug, family, country, n, ",".join(sorted(levels))))


# ---------------------------------------------------------------- politeness
class HostGate:
    """Minimum gap between request starts per host (and across all Workday hosts);
    backs a host off after 429/503."""

    def __init__(self, host_gap: float = 1.0, workday_gap: float = 0.35) -> None:
        self.host_gap, self.workday_gap = host_gap, workday_gap
        self.next: dict[str, float] = {}
        self.penalty: dict[str, float] = {}
        self.requests = 0
        self.refused = 0
        self.streak: dict[str, int] = {}   # consecutive refusals per Workday shard

    @staticmethod
    def shard(host: str) -> str | None:
        """Workday data-centre shard ('wd5'); refusals and back-off are tracked per shard."""
        m = re.search(r"\.(wd\d+)\.myworkdayjobs\.com$", host)
        return m.group(1) if m else None

    def _keys(self, host: str) -> list[tuple[str, float]]:
        keys = [(host, self.host_gap)]
        if self.shard(host):
            keys += [("*workday", self.workday_gap), (self.shard(host), 0.0)]
        return keys

    async def wait(self, host: str) -> None:
        loop = asyncio.get_running_loop()
        keys = self._keys(host)
        while True:
            t = loop.time()
            due = max(self.next.get(k, 0) for k, _ in keys)
            if due <= t:
                for k, gap in keys:
                    self.next[k] = t + gap
                self.requests += 1
                return
            await asyncio.sleep(due - t)

    def note(self, host: str, status: int, retry_after: str | None = None) -> None:
        shard = self.shard(host)
        if shard:
            self.streak[shard] = self.streak.get(shard, 0) + 1 if status in (429, 503) else 0
        if status not in (429, 503):
            for k, _ in self._keys(host):
                self.penalty.pop(k, None)
            return
        self.refused += 1
        for k in [k for k, _ in self._keys(host) if k != "*workday"]:
            self.penalty[k] = min(max(self.penalty.get(k, 5) * 2, 10), 120)
            try:
                wait = min(float(retry_after), 300)
            except (TypeError, ValueError):
                wait = self.penalty[k]
            self.next[k] = max(self.next.get(k, 0), asyncio.get_running_loop().time() + wait)

    def client(self, timeout: float = 30.0, **kw) -> httpx.AsyncClient:
        async def before(req: httpx.Request) -> None:
            await self.wait(req.url.host)

        async def after(resp: httpx.Response) -> None:
            self.note(resp.request.url.host, resp.status_code, resp.headers.get("Retry-After"))

        kw.setdefault("follow_redirects", True)
        return httpx.AsyncClient(timeout=httpx.Timeout(timeout, pool=None), headers={"User-Agent": USER_AGENT},
                                 event_hooks={"request": [before], "response": [after]}, **kw)
