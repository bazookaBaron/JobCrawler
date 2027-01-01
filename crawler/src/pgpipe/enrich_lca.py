"""US Department of Labor disclosure files -> contact, pay_sample and company_domain (local SQLite).

    uv run --no-sync --with python-calamine python -m src.pgpipe.enrich_lca --pay-only \\
        --xlsx LCA_Q1.xlsx LCA_Q2.xlsx LCA_Q3.xlsx LCA_Q4.xlsx PERM_Q4.xlsx --out filings.db

Each LCA file holds one quarter of decisions only, so a full year needs all four. The PERM
(green card) file covers the whole year; its rows get source 'perm' and give pay, never contacts.
Prints counts only, never names, emails or phones.
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import re
import sqlite3
import time
import unicodedata

DATA = "C:/Repos/wt/jc-leads-data"
XLSX = DATA + "/lca_raw/LCA_Disclosure_Data_FY2026_Q4.xlsx"
SOURCE_URL = "https://www.dol.gov/agencies/eta/foreign-labor/performance"

SUFFIXES = {"inc", "incorporated", "llc", "llp", "lp", "pllc", "pc", "corp", "corporation",
            "co", "company", "ltd", "limited", "plc", "gmbh", "pvt"}
# trailing words that a domain label commonly omits ("Acme Technologies" -> acme.com)
DESCRIPTORS = {"technologies", "technology", "tech", "labs", "software", "systems",
               "solutions", "group", "holdings", "usa", "us", "america", "ai"}
FREE_MAIL = {"gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "live.com", "aol.com",
             "icloud.com", "me.com", "msn.com", "protonmail.com", "proton.me", "ymail.com",
             "rediffmail.com", "comcast.net", "mail.com", "zoho.com", "gmx.com"}
LAW_LABEL = re.compile(r"law|legal|immigra|visa|attorney|fragomen|esquire|counsel")
EMAIL_RE = re.compile(r"^[a-z0-9._%+'-]+@[a-z0-9-]+(\.[a-z0-9-]+)+$")

HR_TITLE = re.compile(r"\b(hr|h\.r\.|hris|hrbp|chro|human resources?|human capital|recruit\w*|"
                      r"talent|people|immigration|mobility)\b", re.I)
NOT_HR_TITLE = re.compile(r"\b(attorney|counsel|paralegal|legal|law|lawyer|sales)\b", re.I)
HR_BOXES = {"hr", "careers", "career", "jobs", "recruiting", "recruitment", "recruiter",
            "talent", "people", "hiring", "campus", "humanresources", "talentacquisition",
            "peopleops", "hrteam", "hrdept", "staffing"}
BAD_BOX = re.compile(r"accommodat|disabilit|privacy|dpo|legal|press|sales|support|no-?reply|example|^test$")
SHARED_WORDS = HR_BOXES | {"immigration", "mobility", "global", "visa", "visas", "team", "us",
                           "usa", "admin", "info", "lca", "h1b", "h1", "ops", "operations",
                           "services", "compliance", "office", "dept", "contact", "hris",
                           "hrimmigration", "usimmigration", "immigrationteam", "globalmobility"}
UNIT = {"year": 1, "hour": 2080, "week": 52, "bi-weekly": 26, "month": 12}
# PERM column -> the LCA column it stands for
PERM = {"CASE_NUMBER": "CASE_NUMBER", "CASE_STATUS": "CASE_STATUS", "DECISION_DATE": "DECISION_DATE",
        "EMP_BUSINESS_NAME": "EMPLOYER_NAME", "EMP_TRADE_NAME": "TRADE_NAME_DBA",
        "EMP_POC_EMAIL": "EMPLOYER_POC_EMAIL", "ATTY_AG_EMAIL": "AGENT_ATTORNEY_EMAIL_ADDRESS",
        "PWD_SOC_CODE": "SOC_CODE", "PWD_SOC_TITLE": "SOC_TITLE", "JOB_TITLE": "JOB_TITLE",
        "JOB_OPP_WAGE_FROM": "WAGE_RATE_OF_PAY_FROM", "JOB_OPP_WAGE_TO": "WAGE_RATE_OF_PAY_TO",
        "JOB_OPP_WAGE_PER": "WAGE_UNIT_OF_PAY", "OTHER_REQ_IS_FULLTIME_EMP": "FULL_TIME_POSITION"}
LEVELS = {"I": "L1", "II": "L2", "III": "L3", "IV": "L4"}

SCHEMA = """
CREATE TABLE contact(company_slug TEXT, email TEXT, name TEXT, title TEXT, phone TEXT,
  linkedin_url TEXT, contact_kind TEXT, hr_role TEXT, country TEXT, source TEXT,
  source_url TEXT, confidence INTEGER, seen_at TEXT);
CREATE UNIQUE INDEX contact_email ON contact(company_slug, email) WHERE email IS NOT NULL;
CREATE UNIQUE INDEX contact_li ON contact(company_slug, linkedin_url) WHERE email IS NULL;
CREATE TABLE pay_sample(company_slug TEXT, role_family TEXT, country TEXT, yoe_band TEXT,
  level TEXT, currency TEXT, pay_min REAL, pay_max REAL, source TEXT);
CREATE TABLE interview_sample(company_slug TEXT, role_family TEXT, rounds INTEGER,
  steps TEXT, source TEXT);
CREATE TABLE hiring(company_slug TEXT, role_family TEXT, country TEXT, open_jobs INTEGER,
  levels TEXT);
CREATE TABLE company_domain(company_slug TEXT, domain TEXT, how TEXT,
  PRIMARY KEY(company_slug, domain));
"""


def text(v) -> str:
    s = "" if v is None else str(v).strip()
    return "" if s.upper() in ("N/A", "NA", "NONE") else s


def norm(name) -> str:
    s = unicodedata.normalize("NFKD", text(name)).encode("ascii", "ignore").decode().lower()
    s = s.replace("&", " and ").replace(".com", " com")
    s = re.sub(r"(?<=\b[a-z])\.(?=[a-z]\b)", "", s)  # l.l.c. -> llc
    s = re.sub(r"['.]", "", s)
    toks = re.sub(r"[^a-z0-9]+", " ", s).split()
    while len(toks) > 1 and toks[-1] in SUFFIXES:
        toks.pop()
    if len(toks) > 1 and toks[0] == "the":
        toks.pop(0)
    return " ".join(toks)


def registrable(domain) -> str:
    d = text(domain).lower().split("//")[-1].split("/")[0].strip(". ")
    d = d[4:] if d.startswith("www.") else d
    p = d.split(".")
    if len(p) < 2:
        return ""
    n = 3 if len(p) > 2 and len(p[-1]) == 2 and p[-2] in ("co", "com", "ac", "net", "org") else 2
    return ".".join(p[-n:])


def email_parts(v) -> tuple[str, str]:
    """(email, registrable domain), both '' when not a usable address."""
    e = text(v).lower()
    if not EMAIL_RE.match(e):
        return "", ""
    return e, registrable(e.split("@")[1])


def label(domain: str) -> str:
    return domain.split(".")[0].replace("-", "")


def core_names(key: str) -> set[str]:
    """Squashed forms a company's own domain label may take."""
    toks = key.split()
    out = {"".join(toks)}
    while len(toks) > 1 and toks[-1] in DESCRIPTORS:
        toks.pop()
        out.add("".join(toks))
    return out


def related(domain: str, key: str) -> bool:
    """Looser test, only used for contacts of an already matched company."""
    lab, sq = label(domain), key.replace(" ", "")
    if lab in core_names(key):
        return True
    if min(len(lab), len(sq)) >= 4 and (sq.startswith(lab) or lab.startswith(sq)):
        return True
    toks = key.split()
    return len(toks) >= 3 and lab == "".join(t[0] for t in toks)


class Matcher:
    def __init__(self, companies, employer_keys=(), law_domains=frozenset()):
        """companies: (slug, name, domain). employer_keys: normalised employer names,
        used to tell which single words are too common to identify a company."""
        self.law = law_domains
        self.info = {}
        self.by_key = collections.defaultdict(set)
        self.by_domain = collections.defaultdict(set)
        for slug, name, domain in companies:
            key, dom = norm(name), registrable(domain)
            if not key:
                continue
            self.info[slug] = (key, dom)
            self.by_key[key].add(slug)
            if dom:
                self.by_domain[dom].add(slug)
        self.freq = collections.Counter()
        for key in set(employer_keys) | set(self.by_key):
            self.freq.update(set(key.split()))

    def usable(self, domain: str) -> bool:
        return bool(domain) and domain not in FREE_MAIL and domain not in self.law \
            and (domain in self.by_domain or not LAW_LABEL.search(label(domain)))

    def generic(self, key: str) -> bool:
        return " " not in key and (len(key) <= 6 or self.freq[key] >= 5)

    def fits(self, slug: str, domain: str) -> bool:
        """Does an exact name hit survive the email-domain evidence?"""
        key, known = self.info[slug]
        usable = self.usable(domain)
        if usable and domain == known:
            return True
        if self.generic(key) or len(key) < 4:
            return False
        labelled = usable and label(domain) in core_names(key)
        if " " not in key:
            return labelled
        # multi-word exact name: reject only a clearly different company domain
        return labelled or not (known and usable and not related(domain, key))

    def match(self, employer, dba, domain) -> tuple[str | None, str]:
        """-> (slug, 'name'|'domain') or (None, '')."""
        keys = [k for k in (norm(employer), norm(dba)) if k]
        usable = self.usable(domain)
        named = set().union(*(self.by_key.get(k, ()) for k in keys)) if keys else set()
        if named:
            decided = {s for s in named if usable and self.info[s][1] == domain}
            if len(decided) == 1:
                return decided.pop(), "name"
            if len(named) == 1:
                slug = next(iter(named))
                if self.fits(slug, domain):
                    return slug, "name"
            return None, ""
        owners = self.by_domain.get(domain, set()) if usable else set()
        if len(owners) == 1:
            slug = next(iter(owners))
            key = self.info[slug][0]
            # the employer name must also look like the company, at a word boundary
            forms = {key} | ({label(domain)} if len(label(domain)) >= 4 else set())
            if len(key) >= 3 and any(k == f or k.startswith(f + " ") for k in keys for f in forms):
                return slug, "domain"
        return None, ""


def role_family(soc, soc_title, job_title) -> str:
    code, t = text(soc)[:7], f"{text(job_title)}".lower()
    if re.search(r"\bproduct (manager|management|owner)\b", t):
        return "product"
    major = code[:2]
    if major == "15" or code in ("11-3021", "11-9041"):
        rules = (
            ("security", r"secur|cyber"),
            ("qa", r"\bqa\b|\bsdet\b|quality assur|\btest(ing)?\b"),
            ("devops_cloud", r"devops|\bsre\b|site reliab|cloud|infrastructure|platform eng"),
            ("data_ai", r"\bdata\b|machine learning|\bml\b|\bai\b|analytics|scientist"),
            ("design", r"\bux\b|\bui/ux\b|designer"),
        )
        for fam, rx in rules:
            if re.search(rx, t):
                return fam
        by_code = {"15-1212": "security", "15-1253": "qa", "15-1255": "design",
                   "15-1241": "devops_cloud", "15-1244": "devops_cloud",
                   "15-1231": "it_support", "15-1232": "it_support",
                   "15-1221": "data_ai", "15-1242": "data_ai", "15-1243": "data_ai"}
        if code in by_code:
            return by_code[code]
        if major == "15":
            return "data_ai" if code.startswith("15-20") else "software"
        return "software" if code == "11-3021" else "other"
    for prefix, fam in (
        ("17-2061", "hardware"), ("17-207", "hardware"), ("17-2141", "hardware"),
        ("17-2112", "manufacturing"), ("17-2", "other"),
        ("11-2021", "marketing"), ("11-2011", "marketing"), ("13-1161", "marketing"),
        ("27-303", "marketing"), ("11-2022", "sales"), ("41", "sales"),
        ("11-3031", "finance"), ("13-2", "finance"), ("11-3121", "hr"), ("13-1071", "hr"),
        ("13-1111", "operations"), ("13-108", "operations"), ("11-1021", "operations"),
        ("11-3071", "operations"), ("23", "legal"), ("29", "healthcare"), ("31", "healthcare"),
        ("11-9111", "healthcare"), ("19", "science_research"), ("11-9121", "science_research"),
        ("27-1", "design"), ("43-4051", "customer_support"), ("43-6", "admin"),
        ("51", "manufacturing"),
    ):
        if code.startswith(prefix):
            return fam
    return "other"


def number(v) -> float | None:
    try:
        return float(str(v).replace(",", "").replace("$", ""))
    except ValueError:
        return None


def pay_of(row) -> tuple[float, float] | None:
    if text(row.get("CASE_STATUS")).lower() not in ("certified", "certified-expired") \
            or text(row.get("FULL_TIME_POSITION")).upper() not in ("Y", "YES"):
        return None
    mult = UNIT.get(text(row.get("WAGE_UNIT_OF_PAY")).lower())
    lo = number(row.get("WAGE_RATE_OF_PAY_FROM"))
    if not mult or lo is None or not 20_000 <= lo * mult <= 2_000_000:
        return None
    lo *= mult
    hi = (number(row.get("WAGE_RATE_OF_PAY_TO")) or 0) * mult
    return lo, hi if lo <= hi <= 2_000_000 else lo


def hr_role(title: str, box: str) -> str:
    t = title.lower()
    if re.search(r"campus|university", t) or "campus" in box:
        return "campus"
    if re.search(r"tech\w* (recruit|talent)", t):
        return "tech_recruiter"
    if re.search(r"recruit|talent", t):
        return "talent"
    if re.search(r"chro|((chief|head|vp|vice president|director)\b.*\b(hr|human|people))|"
                 r"((hr|human resources|people) (director|head))", t):
        return "hr_head"
    if HR_TITLE.search(t) or re.search(r"\bhr\b|human|people", box):
        return "hr"
    return "talent" if re.search(r"recruit|talent|careers?|jobs|hiring", box) else "other"


def contact_of(row, matcher: Matcher, slug: str, agent_emails: set[str]) -> dict | None:
    email, domain = email_parts(row.get("EMPLOYER_POC_EMAIL"))
    if not email or not matcher.usable(domain) or BAD_BOX.search(email.split("@")[0]):
        return None
    agent, agent_domain = email_parts(row.get("AGENT_ATTORNEY_EMAIL_ADDRESS"))
    if email in agent_emails or (agent and domain == agent_domain):
        return None
    key, known = matcher.info[slug]
    if domain != known and not related(domain, key):
        return None
    title = text(row.get("EMPLOYER_POC_JOB_TITLE"))
    box = email.split("@")[0]
    words = [w for w in re.split(r"[^a-z0-9]+", box) if w]
    hr_box = box.replace(".", "").replace("-", "").replace("_", "") in HR_BOXES \
        or any(w in HR_BOXES - {"people"} for w in words)
    if NOT_HR_TITLE.search(title) or not (HR_TITLE.search(title) or hr_box):
        return None
    shared = bool(words) and all(w in SHARED_WORDS for w in words)
    name = " ".join(p for p in (text(row.get("EMPLOYER_POC_FIRST_NAME")),
                                text(row.get("EMPLOYER_POC_LAST_NAME"))) if p)
    if name.isupper() or name.islower():
        name = name.title()
    phone = text(row.get("EMPLOYER_POC_PHONE"))
    ext = text(row.get("EMPLOYER_POC_PHONE_EXT"))
    if phone and ext:
        phone += " ext " + ext
    confidence = 90 if domain == known else 75
    if not HR_TITLE.search(title):
        confidence -= 10
    seen = row.get("DECISION_DATE")
    return {
        "company_slug": slug, "email": email, "name": None if shared else name or None,
        "title": title or None, "phone": phone or None, "linkedin_url": None,
        "contact_kind": "shared" if shared else "personal", "hr_role": hr_role(title, box),
        "country": "US", "source": "lca", "source_url": SOURCE_URL, "confidence": confidence,
        "seen_at": seen.isoformat()[:10] if isinstance(seen, (dt.date, dt.datetime))
        else text(seen)[:10] or None,
    }


def law_domains_of(rows) -> frozenset[str]:
    """Agent domains serving many distinct employer domains are law firms."""
    seen = collections.defaultdict(set)
    for r in rows:
        agent = email_parts(r.get("AGENT_ATTORNEY_EMAIL_ADDRESS"))[1]
        if agent:
            seen[agent].add(norm(r.get("EMPLOYER_NAME")).split(" ")[0])
    return frozenset(d for d, employers in seen.items() if len(employers) >= 4)


def process(rows: list[dict], companies, source: str = "lca"):
    """-> (contacts, pay rows, domains, matches {(employer, dba, domain): (slug, how, city)})."""
    agent_emails = {email_parts(r.get("AGENT_ATTORNEY_EMAIL_ADDRESS"))[0] for r in rows} - {""}
    matcher = Matcher(companies, (norm(r.get("EMPLOYER_NAME")) for r in rows), law_domains_of(rows))
    cache, matches, contacts, pays, domains = {}, {}, {}, [], set()
    for r in rows:
        domain = email_parts(r.get("EMPLOYER_POC_EMAIL"))[1]
        k = (text(r.get("EMPLOYER_NAME")), text(r.get("TRADE_NAME_DBA")), domain)
        if k not in cache:
            cache[k] = matcher.match(*k)
        slug, how = cache[k]
        if not slug:
            continue
        matches[k] = (slug, how, text(r.get("EMPLOYER_CITY")))
        pay = pay_of(r)
        if pay:
            pays.append((slug, role_family(r.get("SOC_CODE"), r.get("SOC_TITLE"), r.get("JOB_TITLE")),
                         "US", None, LEVELS.get(text(r.get("PW_WAGE_LEVEL")).upper()), "USD",
                         pay[0], pay[1], source))
        if how == "name" and matcher.usable(domain) and label(domain) in core_names(matcher.info[slug][0]):
            domains.add((slug, domain, "lca"))
        c = contact_of(r, matcher, slug, agent_emails) if source == "lca" else None
        if c:
            old = contacts.get((slug, c["email"]))
            if not old or (c["seen_at"] or "") > (old["seen_at"] or ""):
                contacts[(slug, c["email"])] = c
    per_company = collections.defaultdict(list)
    for c in contacts.values():
        per_company[c["company_slug"]].append(c)
    kept = [c for cs in per_company.values()
            for c in sorted(cs, key=lambda c: c["seen_at"] or "", reverse=True)[:10]]
    return kept, pays, sorted(domains), matches


def write_db(path, contacts, pays, domains):
    db = sqlite3.connect(path)
    for table in ("contact", "pay_sample", "interview_sample", "hiring", "company_domain"):
        db.execute(f"DROP TABLE IF EXISTS {table}")
    db.executescript(SCHEMA)
    cols = ("company_slug", "email", "name", "title", "phone", "linkedin_url", "contact_kind",
            "hr_role", "country", "source", "source_url", "confidence", "seen_at")
    db.executemany(f"INSERT INTO contact VALUES({','.join('?' * len(cols))})",
                   [tuple(c[k] for k in cols) for c in contacts])
    db.executemany("INSERT INTO pay_sample VALUES(?,?,?,?,?,?,?,?,?)", pays)
    db.executemany("INSERT INTO company_domain VALUES(?,?,?)", domains)
    db.commit()
    db.close()


def read_tsv(path):
    with open(path, encoding="utf-8") as f:
        return [line.rstrip("\n").split("\t") for line in f if line.strip()]


def is_perm(header) -> bool:
    return "JOB_OPP_WAGE_FROM" in header


def unseen(rows: list[dict], seen: set[str]) -> list[dict]:
    """Rows whose case was not in an earlier file; `seen` is updated."""
    out = []
    for r in rows:
        case = text(r.get("CASE_NUMBER"))
        if case and case in seen:
            continue
        seen.add(case)
        out.append(r)
    return out


def read_files(paths, companies, read=None):
    """process() per file (one in memory at a time), each case counted once."""
    contacts, pays, domains, matches, seen, total = {}, [], set(), {}, set(), 0
    for path in paths:
        rows = unseen((read or read_xlsx)(path), seen)
        total += len(rows)
        source = "perm" if rows and rows[0].get("PERM") else "lca"
        c, p, d, m = process(rows, companies, source)
        for x in c:
            old = contacts.get((x["company_slug"], x["email"]))
            if not old or (x["seen_at"] or "") > (old["seen_at"] or ""):
                contacts[(x["company_slug"], x["email"])] = x
        pays += p
        domains |= set(d)
        matches.update(m)
    return total, list(contacts.values()), pays, sorted(domains), matches


def read_xlsx(path) -> list[dict]:
    from python_calamine import CalamineWorkbook

    it = CalamineWorkbook.from_path(path).get_sheet_by_index(0).iter_rows()
    header = [str(h).strip() for h in next(it)]
    if is_perm(header):
        keep = [(i, PERM[h]) for i, h in enumerate(header) if h in PERM]
        return [{"PERM": True, **{h: r[i] for i, h in keep}} for r in it]
    keep = [(i, h) for i, h in enumerate(header) if h.startswith((
        "CASE_NUMBER", "CASE_STATUS", "DECISION_DATE", "JOB_TITLE", "SOC_", "FULL_TIME", "EMPLOYER_",
        "TRADE_NAME", "AGENT_ATTORNEY_EMAIL", "WAGE_", "PW_WAGE_LEVEL"))]
    return [{h: r[i] for i, h in keep} for r in it]


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--xlsx", nargs="+", default=[XLSX], help="one or more LCA or PERM files")
    ap.add_argument("--data", default=DATA)
    ap.add_argument("--companies", help="slug, name, domain per line (default: companies.tsv in --data)")
    ap.add_argument("--out", help="SQLite file to write (default: lca.db in --data)")
    ap.add_argument("--pay-only", action="store_true", help="store no contacts")
    a = ap.parse_args(argv)
    started = time.time()
    companies = [r[:3] for r in read_tsv(a.companies or a.data + "/companies.tsv") if len(r) >= 3]
    boards = {r[0] for r in read_tsv(a.data + "/boards.tsv")}
    total, contacts, pays, domains, matches = read_files(a.xlsx, companies)
    if a.pay_only:
        contacts = []
    write_db(a.out or a.data + "/lca.db", contacts, pays, domains)
    slugs = {m[0] for m in matches.values()}
    print("rows", total)
    print("companies matched", len(slugs), "in boards", len(slugs & boards),
          "by domain only", len(slugs - {m[0] for m in matches.values() if m[1] == "name"}))
    print("pay samples", len(pays), dict(collections.Counter(p[1] for p in pays).most_common()))
    print("contacts", len(contacts), "companies", len({c["company_slug"] for c in contacts}),
          dict(collections.Counter(c["contact_kind"] for c in contacts)))
    print("company_domain", len(domains), "runtime_s", round(time.time() - started, 1))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # never echo row data
        raise SystemExit(f"error: {type(exc).__name__}")
