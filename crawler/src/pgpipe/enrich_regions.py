"""Shared hiring mailboxes for the region that is behind: India first, then Europe. All professions.

    python -m src.pgpipe.enrich_regions sites   --targets targets.tsv --out leads.db --max-minutes 30
    python -m src.pgpipe.enrich_regions adverts --adverts adverts.tsv --out leads.db --max-minutes 8
    python -m src.pgpipe.enrich_regions verify  --out leads.db --max-minutes 15

targets.tsv: slug, name, domain, region, family, us, in, eu, origin('company'|'employer_list'). No header.
adverts.tsv: slug, name, domain, url, us, in, eu (public Workday advert addresses). No header.

Rules: role mailboxes only (careers@, hr@ ...), never a named person; only addresses seen on a page or advert, stored
with its address and date; robots.txt and Crawl-delay obeyed; a refusal (401/403/429/503) ends that site; no login, no
proxy, no bot-check workaround. This repository and its logs are public: counts only, never a contact.
"""
from __future__ import annotations

import argparse
import asyncio
import collections
import csv
import json
import logging
import re
import sqlite3
import time
from urllib.parse import unquote, urljoin, urlparse

import httpx
from selectolax.parser import HTMLParser

from src.pgpipe import enrich_common as ec
from src.pgpipe import lead_region as lr
from src.pgpipe.enrich_sites import _LINK_KINDS, Site, Skip

CONCURRENCY, HOST_GAP, MAX_PAGES, MAX_DELAY, SITE_SECONDS = 40, 1.5, 7, 10.0, 90
MAX_PER_COMPANY = 3
SCHEMA = """
CREATE TABLE IF NOT EXISTS lead(company_slug TEXT, company TEXT, domain TEXT, origin TEXT, family TEXT, email TEXT, hr_role TEXT,
  country TEXT, regions TEXT, country_how TEXT, source TEXT, source_url TEXT, seen_at TEXT, mx INT, confidence INT,
  PRIMARY KEY(company_slug,email));
CREATE TABLE IF NOT EXISTS visited(key TEXT PRIMARY KEY, region TEXT, status TEXT, pages INT, at TEXT);
"""

# ---------------------------------------------------------------- is this address a role mailbox?
_HR = (r"careers?|jobs?|hr|hrd|hrdesk|hrteam|hrdept|humanresources?|recruit|recruiting|recruiters?|recruitments?|recruitmentteam|"
       r"talent|talentacquisition|hiring|vacanc(?:y|ies)|resumes?|cv|cvs|joinus|workwithus|walkin|walkins|"
       r"bewerbung(?:en)?|karriere|personal(?:abteilung)?|ausbildung|rekrutacja|kariera|praca|rekrytering|rekruttering|jobb|"
       r"recrutement|emploi|carrieres?|rh|rrhh|empleo|seleccion|lavoraconnoi|selezione|vacatures?|werkenbij|recrutamento|emprego")
_HR_WORDS = re.compile(rf"^(?:{_HR})$", re.I)
_FILLER = (r"india|ind|in|uk|us|usa|eu|emea|europe|global|group|corporate|corp|head|ho|office|team|dept|department|desk|cell|"
           r"admin|info|contact|mail|apply|application|applications|online|central|campus|fresher|freshers|intern|interns|internships?|"
           r"mumbai|pune|delhi|bangalore|bengaluru|hyderabad|chennai|noida|gurgaon|gurugram|kolkata|ahmedabad|kochi|jaipur|"
           r"london|berlin|paris|dublin|de|fr|nl|es|it|pl|people|acquisition|human|resources?|the|my|our|and|with|us|join|work|at|"
           r"nurse|nursing|medical|doctors?|teachers?|faculty|engineering|it|sales|retail|plant|\d{1,2}")
_FILLER_WORDS = re.compile(rf"^(?:{_FILLER})$", re.I)
_JOINED = re.compile(rf"^(?:{_HR})(?:{_FILLER})$|^(?:{_FILLER})(?:{_HR})$", re.I)
_NOT_HIRING = re.compile(r"accommodat|accessib|disabilit|privacy|data protection|datenschutz|fraud|scam|phishing|fake|imposter|impersonat|suspicious|do not respond|report (?:it|this|any)|"
                         r"\bdelete\b|withdraw|grievance|harassment|unsubscribe|job alert", re.I)


def is_shared_mailbox(local: str, brand: str = "") -> bool:
    """Every part of the name must be a hiring, place or brand word: 'hr.india' yes, 'priya.hr' no."""
    parts = [p for p in re.split(r"[._+-]", local.lower()) if p]
    if not parts or len(local) > 40 or ec._BAD_LOCAL.search(local):
        return False
    brand = re.sub(r"[^a-z0-9]", "", brand.lower())
    if ("human" in parts and "resources" in parts) or ("join" in parts and "us" in parts) or ("work" in parts and "with" in parts):
        hiring = True
    else:
        hiring = any(_HR_WORDS.match(p) or _JOINED.match(p) for p in parts)
    return hiring and all(_HR_WORDS.match(p) or _JOINED.match(p) or _FILLER_WORDS.match(p) or (len(brand) > 1 and p == brand)
                          for p in parts)


def brand_of(domain: str) -> str:
    return re.sub(r"[^a-z0-9]", "", domain.split(".")[0].lower())


def same_company(email_domain: str | None, domain: str) -> bool:
    """acme.com, acme.in and acmepharma.com are one brand; a shared host or another brand is not."""
    if not email_domain or ec.blocked_domain(email_domain):
        return False
    a, b = brand_of(email_domain), brand_of(domain)
    return email_domain == domain or min(len(a), len(b)) >= 4 and (a.startswith(b) or b.startswith(a))


def _near(text: str, start: int, end: int) -> str:
    """The line holding the address, and the short heading or lead-in above it."""
    left = text.rfind("\n", 0, start) + 1
    right = text.find("\n", end)
    line = text[max(left, start - 200): min(right if right > 0 else len(text), end + 80)]
    above = text[:max(left - 1, 0)].rsplit("\n", 1)[-1]
    return f"{above}\n{line}" if len(above) < 60 or above.rstrip().endswith(":") else line


def shared_from_html(html: str, domain: str, careers: bool = False) -> list[str]:
    """Role mailboxes shown on one page of `domain`. The company's own careers page may name its parent group's mailbox."""
    tree = HTMLParser(html)
    found: list[tuple[str, str]] = []
    for s in tree.css('script[type="application/ld+json"]'):
        found += [(m.group(1), "") for m in ec._EMAIL.finditer(s.text() or "")]
    tree.strip_tags(["script", "style", "noscript", "svg", "template"])
    for a in tree.css('a[href^="mailto:"]'):
        addrs = unquote((a.attributes.get("href") or "")[7:]).split("?")[0]
        near = a.parent.text(separator=" ", strip=True)[:300] if a.parent else ""
        found += [(x.strip(), near) for x in re.split(r"[,;]", addrs)]
    text = ec.deobfuscate(tree.body.text(separator="\n", strip=True) if tree.body else "")
    found += [(m.group(1), _near(text, m.start(), m.end())) for m in ec._EMAIL.finditer(text)]
    return _keep(found, domain, careers)


def shared_from_advert(raw: str, domain: str | None, slug: str, name: str) -> list[str]:
    text = ec.deobfuscate(ec.html_to_text(raw))
    found = [(m.group(1), _near(text, m.start(), m.end())) for m in ec._EMAIL.finditer(text)]
    out = []
    for email, near in found:
        d = ec.registrable(email.split("@")[1])
        if d and (domain and same_company(d, domain) or ec.domain_matches_company(d, slug, name)):
            out += _keep([(email, near)], d)
    return list(dict.fromkeys(out))


def _keep(found: list[tuple[str, str]], domain: str, any_brand: bool = False) -> list[str]:
    ok, bad = {}, set()
    for email, near in found:
        email = email.strip().strip(".-").lower()
        if not ec._EMAIL.fullmatch(email) or ec._FILE_EXT.search(email):
            continue
        local, _, host = email.partition("@")
        dom = ec.registrable(host)
        if not (same_company(dom, domain) or any_brand and not ec.blocked_domain(dom)) or not is_shared_mailbox(local, brand_of(dom)):
            continue
        if _NOT_HIRING.search(near):
            bad.add(email)
        else:
            ok[email] = None
    return [e for e in ok if e not in bad]


def pick(html: str, base: str, domain: str, kinds=(0, 1), per: int = 3) -> list[str]:
    """Same-site career links, then contact links. News, files and single adverts are left out."""
    found: dict[str, int] = {}
    for a in HTMLParser(html).css("a[href]"):
        href = (a.attributes.get("href") or "").strip()
        if not href or href.startswith(("mailto:", "tel:", "#", "javascript:")):
            continue
        try:
            url = urljoin(base, href).split("#")[0]
            u = urlparse(url)
            host = u.hostname or ""
        except ValueError:
            continue
        if u.scheme not in ("http", "https") or ec.registrable(host) != domain or url.rstrip("/") == base.rstrip("/"):
            continue
        if re.search(r"\.(pdf|png|jpe?g|zip|docx?|xlsx?)$", u.path, re.I) or re.search(r"/(blogs?|news|press|articles?|products?)/", u.path, re.I):
            continue
        hay = f"{host.split('.')[0]} {u.path} {a.text(strip=True)[:60]}"
        for k in kinds:
            if _LINK_KINDS[k].search(hay):
                found[url] = min(k, found.get(url, 9))
                break
    out: list[str] = []
    for k in kinds:
        out += sorted((u for u, v in found.items() if v == k), key=len)[:per]
    return out


_LEGAL = re.compile(r"\b(inc|ltd|limited|llc|llp|pvt|private|corp|corporation|gmbh|plc|ag|sa|bv|se|group|the|company|co|india|of|and)\b\.?", re.I)


def names_company(html: str, name: str, domain: str) -> bool:
    """The page must name the employer, so that a wrong or resold domain is never credited to it."""
    words = [w for w in re.findall(r"[a-z0-9]+", _LEGAL.sub(" ", name.lower())) if len(w) > 1]
    if not words:
        return False
    tree = HTMLParser(html)
    t = tree.css_first("title")
    metas = [m.attributes.get("content") or "" for m in tree.css("meta[property='og:site_name'],meta[property='og:title'],meta[name='description']")]
    head = " ".join([t.text() if t else "", *metas]).lower()
    flat = re.sub(r"[^a-z0-9]", "", head)
    return "".join(words) in flat or (len(words) > 1 and all(w in head for w in words[:2])) or \
        (words[0] in head and brand_of(domain).startswith(words[0]))


# ---------------------------------------------------------------- network
class Gate(ec.HostGate):
    """The shared gate plus each site's own Crawl-delay."""

    def __init__(self, **kw) -> None:
        super().__init__(host_gap=HOST_GAP, **kw)
        self.delay: dict[str, float] = {}

    def _keys(self, host: str):
        return [(k, max(gap, self.delay.get(k, 0)) if k == host else gap) for k, gap in super()._keys(host)]


async def allowed(site: Site, gate: Gate, url: str) -> bool:
    if not await site.allowed(url):
        return False
    u = urlparse(url)
    delay = site.robots[f"{u.scheme}://{u.netloc}"].crawl_delay(ec.USER_AGENT)
    if delay:
        if float(delay) > MAX_DELAY:
            return False
        gate.delay[u.hostname or ""] = float(delay)
    return True


async def crawl_site(client, gate: Gate, dns: dict, name: str, domain: str, check_name: bool) -> tuple[str, int, dict[str, str]]:
    """-> (status, pages read, {mailbox: page address})"""
    site, home = Site(client, domain, dns), None
    out: dict[str, str] = {}
    for start in (f"https://{domain}/", f"https://www.{domain}/"):
        try:
            if await allowed(site, gate, start) and (home := await site.page(start)):
                break
        except Skip as exc:
            return str(exc) or "refused", 0, out
        except Exception:
            continue
    if not home:
        return "unreached", 0, out
    base, html = home
    if check_name and not names_company(html, name, domain):
        return "name_mismatch", 1, out
    out |= dict.fromkeys(shared_from_html(html, domain), base)
    queue = pick(html, base, domain)
    have = " ".join(queue)
    queue += [urljoin(base, g) for g, rx in (("/careers", 0), ("/contact-us", 1)) if not _LINK_KINDS[rx].search(have)]
    seen, pages, status = {base.rstrip("/")}, 1, "ok"
    while queue and pages < MAX_PAGES and len(out) < MAX_PER_COMPANY:
        url = queue.pop(0)
        if url.rstrip("/") in seen:
            continue
        seen.add(url.rstrip("/"))
        try:
            got = await site.page(url)
        except Skip as exc:
            status = str(exc) or "refused"
            break
        except Exception:
            continue
        pages += 1
        if not got:
            continue
        for e in shared_from_html(got[1], domain, careers=bool(_LINK_KINDS[0].search(urlparse(got[0]).path))):
            out.setdefault(e, got[0])
        if _LINK_KINDS[0].search(got[0]):              # one level below the careers page
            queue += [u for u in pick(got[1], got[0], domain, kinds=(0,), per=2) if u.rstrip("/") not in seen]
    return status, pages, dict(list(out.items())[:MAX_PER_COMPANY])


async def takes_mail(client, domain: str, cache: dict) -> bool | None:
    """MX lookup over DNS-over-HTTPS. None = no answer, so not verified. An MX of '.' means 'no mail'."""
    if domain not in cache:
        cache[domain] = None
        for _ in range(2):
            try:
                r = await client.get("https://cloudflare-dns.com/dns-query", params={"name": domain, "type": "MX"},
                                     headers={"Accept": "application/dns-json"})
                data = r.json()
            except (httpx.HTTPError, ValueError):
                continue
            cache[domain] = mx_ok(data)
            if cache[domain] is not None:
                break
    return cache[domain]


def mx_ok(data: dict) -> bool | None:
    if data.get("Status") not in (0, 3):
        return None
    hosts = [str(a.get("data", "")).split()[-1:] for a in data.get("Answer") or [] if a.get("type") == 15]
    return any(h and h[0] != "." for h in hosts)


# ---------------------------------------------------------------- storage / runs
def open_out(path: str) -> sqlite3.Connection:
    con = sqlite3.connect(path, timeout=60)
    if path != ":memory:":
        con.execute("PRAGMA journal_mode=WAL")
    con.executescript(SCHEMA)
    return con


def save(con, t: dict, email: str, url: str, source: str, mx: bool | None, locations: list[str] = ()) -> None:
    r = lr.resolve(lr.Evidence(email=email, advert_locations=list(locations), site_domain=t["domain"], open_jobs=t["jobs"],
                               employer_region=t["region"] if t["origin"] == "employer_list" else None))
    con.execute("INSERT OR IGNORE INTO lead VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (t["slug"], t["name"], t["domain"], t["origin"], t["family"] or None, email, ec.hr_role_of(None, email.split("@")[0]),
                 r.country, ",".join(r.regions) or None, r.how, source, url, ec.now(), None if mx is None else int(mx),
                 90 if source == "website" else 80))


def _rows(path: str) -> list[list[str]]:
    with open(path, encoding="utf-8") as f:
        return [r for r in csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE) if r]


def target(slug, name, domain, region="", family="", us=0, ind=0, eu=0, origin="company") -> dict:
    return {"slug": slug, "name": name, "domain": ec.registrable(domain) or "", "region": region, "family": family, "origin": origin,
            "jobs": {"US": int(us or 0), "IN": int(ind or 0), "EU": int(eu or 0)}}


async def run_sites(targets: list[dict], con, max_minutes: float) -> dict:
    """In the given order; stops starting new sites when the time is up. Resumable."""
    done = {r[0] for r in con.execute("SELECT key FROM visited")}
    todo = collections.deque(t for t in targets if t["domain"] and t["domain"] not in done and not ec.blocked_domain(t["domain"]))
    gate, dns, mx, stats = Gate(), {}, {}, collections.Counter()
    started, end = time.monotonic(), time.monotonic() + max_minutes * 60
    async with gate.client(timeout=12.0, follow_redirects=False, trust_env=False,
                           limits=httpx.Limits(max_connections=None, max_keepalive_connections=20)) as client, \
            httpx.AsyncClient(timeout=10.0, headers={"User-Agent": ec.USER_AGENT}) as doh:
        async def worker() -> None:
            while todo and time.monotonic() < end:
                t = todo.popleft()
                try:
                    status, pages, found = await asyncio.wait_for(
                        crawl_site(client, gate, dns, t["name"], t["domain"], t["origin"] == "employer_list"), SITE_SECONDS)
                except Exception as exc:  # noqa: BLE001 - the type only: messages can hold page text
                    status, pages, found = f"err_{type(exc).__name__}", 0, {}
                checked = [(e, u, await takes_mail(doh, e.split("@")[1], mx)) for e, u in found.items()]
                with con:
                    for e, u, ok in checked:
                        save(con, t, e, u, "website", ok)
                    con.execute("INSERT OR REPLACE INTO visited VALUES(?,?,?,?,?)", (t["domain"], t["region"], status, pages, ec.now()))
                stats[status] += 1
                stats["sites"] += 1
                stats["mailboxes"] += len(checked)
                if stats["sites"] % 200 == 0:
                    print(f"progress {stats['sites']} mailboxes {stats['mailboxes']}", flush=True)

        await asyncio.gather(*(worker() for _ in range(CONCURRENCY)))
    return {**stats, "left": len(todo), "requests": gate.requests, "seconds": round(time.monotonic() - started)}


async def verify(con, max_minutes: float) -> dict:
    """Read each stored source page once more; a mailbox the page no longer shows, or shows for something else, is removed."""
    con.execute("CREATE TABLE IF NOT EXISTS verified(company_slug TEXT, email TEXT, PRIMARY KEY(company_slug,email))")
    rows = con.execute("""SELECT l.company_slug, l.email, l.domain, l.source_url, l.origin FROM lead l LEFT JOIN verified v USING(company_slug,email)
                          WHERE l.source='website' AND v.email IS NULL""").fetchall()
    todo, gate, dns, stats, end = collections.deque(rows), Gate(), {}, collections.Counter(), time.monotonic() + max_minutes * 60
    async with gate.client(timeout=15.0, follow_redirects=False, trust_env=False) as client:
        async def worker() -> None:
            while todo and time.monotonic() < end:
                slug, email, domain, url, origin = todo.popleft()
                site = Site(client, domain, dns)
                try:
                    got = await site.page(url) if await allowed(site, gate, url) else None
                except Exception:  # noqa: BLE001
                    got = None
                if not got:
                    stats["unreadable"] += 1
                    continue
                careers = origin != "web_index" and bool(_LINK_KINDS[0].search(urlparse(got[0]).path))
                ok = email in shared_from_html(got[1], domain, careers)
                stats["confirmed" if ok else "removed"] += 1
                with con:
                    if ok:
                        con.execute("INSERT OR IGNORE INTO verified VALUES(?,?)", (slug, email))
                    else:
                        con.execute("DELETE FROM lead WHERE company_slug=? AND email=?", (slug, email))

        await asyncio.gather(*(worker() for _ in range(CONCURRENCY)))
    return {**stats, "left": len(todo)}


_WD = re.compile(r"^https://([\w-]+)\.(wd\d+)\.myworkdayjobs\.com/(?:[a-z]{2}-[A-Z]{2}/)?([^/]+)(/job/.+)$")


def workday_api(url: str) -> str | None:
    m = _WD.match(url)
    return f"https://{m[1]}.{m[2]}.myworkdayjobs.com/wday/cxs/{m[1]}/{m[3]}{m[4]}" if m else None


async def run_adverts(rows: list[tuple[dict, str]], con, max_minutes: float) -> dict:
    """Mailboxes written inside adverts the crawl already lists. The first few refusals end the run."""
    done = {r[0] for r in con.execute("SELECT key FROM visited")}
    todo = collections.deque((t, u) for t, u in rows if u not in done)
    gate, mx, stats, sites = Gate(workday_gap=0.5), {}, collections.Counter(), {}
    end = time.monotonic() + max_minutes * 60
    async with gate.client(timeout=20.0, trust_env=False) as client, \
            httpx.AsyncClient(timeout=10.0, headers={"User-Agent": ec.USER_AGENT}) as doh:
        async def worker() -> None:
            while todo and time.monotonic() < end and gate.refused < 5:
                t, url = todo.popleft()
                api, host = workday_api(url), urlparse(url).hostname or ""
                site = sites.setdefault(host, Site(client, "myworkdayjobs.com", {}))
                try:
                    if not api or not await allowed(site, gate, url) or not await allowed(site, gate, api):
                        status, info = "disallowed", {}
                    else:
                        r = await client.get(api, headers={"Accept": "application/json"})
                        status, info = str(r.status_code), (r.json().get("jobPostingInfo") or {}) if r.status_code == 200 else {}
                except Exception as exc:  # noqa: BLE001
                    status, info = f"err_{type(exc).__name__}", {}
                country = (info.get("country") or {}).get("descriptor")
                places = [f"{x}, {country}" if country else x for x in [info.get("location"), *(info.get("additionalLocations") or [])] if x]
                found = shared_from_advert(info.get("jobDescription") or "", t["domain"], t["slug"], t["name"])
                checked = [(e, await takes_mail(doh, e.split("@")[1], mx)) for e in found[:MAX_PER_COMPANY]]
                with con:
                    for e, ok in checked:
                        save(con, t, e, url, "advert", ok, places)
                    con.execute("INSERT OR REPLACE INTO visited VALUES(?,?,?,?,?)", (url, t["region"], status, 1, ec.now()))
                stats[status] += 1
                stats["mailboxes"] += len(checked)

        await asyncio.gather(*(worker() for _ in range(6)))
    return {**stats, "left": len(todo), "requests": gate.requests, "refused": gate.refused}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["sites", "adverts", "verify"])
    ap.add_argument("--targets")
    ap.add_argument("--adverts")
    ap.add_argument("--out", required=True)
    ap.add_argument("--max-minutes", type=float, default=30)
    a = ap.parse_args()
    logging.disable(logging.CRITICAL)
    con = open_out(a.out)
    if a.what == "sites":
        res = asyncio.run(run_sites([target(*r) for r in _rows(a.targets)], con, a.max_minutes))
    elif a.what == "verify":
        res = asyncio.run(verify(con, a.max_minutes))
    else:
        rows = [(target(r[0], r[1], r[2], "", "", *r[4:7]), r[3]) for r in _rows(a.adverts)]
        res = asyncio.run(run_adverts(rows, con, a.max_minutes))
    print(json.dumps(res))


if __name__ == "__main__":
    main()
