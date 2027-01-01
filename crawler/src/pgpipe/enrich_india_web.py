"""Indian employers found in Common Crawl's public index: .in sites that have a careers page.

    python -m src.pgpipe.enrich_india_web scan  --out sites.tsv [--crawl CC-MAIN-2026-51]
    python -m src.pgpipe.enrich_india_web crawl --sites sites.tsv --out leads.db --max-minutes 30 [--shard 0/3]

`scan` reads the .in range of the index files that Common Crawl publishes for download (about 2 GB streamed, only
addresses of careers pages kept). `crawl` then reads each employer's own live home, careers and contact page under the
rules of enrich_regions: role mailboxes on the employer's own domain only, never a named person, robots.txt obeyed, a
refusal ends the site. Job boards, exam and news sites are left out, and a page must place the employer in India.
Output is counts only.
"""
from __future__ import annotations

import argparse
import asyncio
import collections
import concurrent.futures
import json
import logging
import re
import time
import zlib
from urllib.parse import urlparse

import httpx
from selectolax.parser import HTMLParser

from src.pgpipe import enrich_common as ec
from src.pgpipe import enrich_regions as er
from src.pgpipe.enrich_sites import _LINK_KINDS, Site, Skip

CC = "https://data.commoncrawl.org/cc-index/collections/{}/indexes/"
MAX_PAGES, SITE_SECONDS = 6, 75
SCHEMA = "CREATE TABLE IF NOT EXISTS employer(domain TEXT PRIMARY KEY, name TEXT, sector TEXT, family TEXT)"

_CAREER = (r"(?:careers?|jobs?|recruitments?|join-?(?:us|our-team|team)|joinus|work-?(?:with|at|for)-?[a-z-]{2,20}|vacanc(?:y|ies)|"
           r"(?:current|job|open|career)-?(?:openings?|positions?|opportunit(?:y|ies)|vacanc(?:y|ies))|openings?|we-?are-?hiring|hiring|"
           r"careers?-(?:with|at|in|page|us|form|opportunities)[a-z-]{0,20}|life-at-[a-z-]{2,20}|employment|hr)")
_CAREER_PATH = re.compile(rf"^/(?!tag/|category/|blog|news|author/)(?:[a-z0-9_-]{{1,20}}/){{0,2}}{_CAREER}(?:\.(?:html?|php|aspx?|jsp))?/?$", re.I)
_NOT_EMPLOYER = re.compile(r"job|naukri|sarkar|career|vacan|recruit|result|exam|admit|placement|govt|yojana|news|blog|bharti|rojgar|rozgar|"
                           r"employment|walkin|hiring|hire|resume|fresher|intern|scholar|coupon|casino|bet|satta|escort", re.I)
_PORTAL = re.compile(r"sarkari|admit card|latest (?:govt|government) jobs|job portal|job alert|free job|jobs? board|find (?:your )?(?:dream )?jobs?\b|"
                     r"exam result|answer key|domain (?:is )?for sale|buy this domain|parked", re.I)
_SCHEME = re.compile(r"\b(?:yojana|bharti|sarkari|govt|government|recruitment)\b", re.I)      # look-alikes of public schemes
_INDIA = re.compile(r"\bindia\b|\bindian\b|\+\s?91\b|\bpvt\b|₹|\b(?:mumbai|delhi|bengaluru|bangalore|hyderabad|chennai|kolkata|pune|ahmedabad|jaipur|"
                    r"surat|lucknow|noida|gurgaon|gurugram|kochi|coimbatore|indore|bhopal|nagpur|vadodara|chandigarh|kerala|gujarat|maharashtra|"
                    r"karnataka|tamil nadu|telangana|rajasthan|punjab|haryana)\b", re.I)

# sector, profession family of most of its staff ('other' = no family stored), words that say so
SECTORS = [(s, f, re.compile(rf"\b(?:{w})", re.I)) for s, f, w in (
    ("hospital", "healthcare", r"hospital|clinic|nursing home|healthcare|health care|diagnostic|dental|ayurved|patient|medical cent"),
    ("pharma", "science_research", r"pharma|biotech|life ?science|formulation|drug|clinical research|laborator|nutraceutical"),
    ("education", "other", r"school|college|university|institute of|academy|education|campus|cbse|admission|students?"),
    ("bank_insurance", "finance", r"bank|insurance|loan|finance|nbfc|mutual fund|stock brok|wealth|credit|microfinance|chartered accountant"),
    ("it_services", "software", r"software|it services|web development|app development|cloud|devops|saas|information technology|it solutions|"
                                r"cyber ?security|digital transformation|erp"),
    ("bpo", "customer_support", r"bpo|call cent|contact cent|customer support outsourc|kpo"),
    ("manufacturing", "manufacturing", r"manufactur|factory|machin|steel|textile|chemical|engineering works|valves?|pumps?|cables?|automotive|"
                                       r"castings?|forging|packaging|polymer|exporters?|electrical"),
    ("construction", "operations", r"construction|infrastructure|builder|real estate|developers|architect|interior|civil engineering|epc"),
    ("logistics", "operations", r"logistic|freight|transport|courier|warehous|shipping|supply chain|cargo"),
    ("hospitality", "operations", r"hotel|resort|restaurant|hospitality|cater|cafe|travel|tour"),
    ("retail", "sales", r"retail|store|supermarket|jewell|fashion|apparel|e-?commerce|shop"),
    ("marketing_media", "marketing", r"digital marketing|advertis|media|branding|seo\b|public relations|event management|film"),
    ("staffing", "hr", r"staffing|manpower|payroll|hr consult|security services|facility management|executive search"),
    ("legal", "legal", r"law firm|advocate|legal|attorney"),
    ("ngo", "other", r"ngo\b|foundation|non-?profit|charit|trust\b|social development"),
    ("energy", "manufacturing", r"solar\b|renewable|power plant|energy|oil and gas"),
)]


def career_page(url: str) -> str | None:
    """The registrable domain when the address is an employer's general careers page, else None."""
    try:
        u = urlparse(url)
    except ValueError:
        return None
    host = u.hostname or ""
    dom = ec.registrable(host) or ""
    if not dom.endswith(".in") or dom.endswith((".gov.in", ".nic.in")) or ec.blocked_domain(dom) or _NOT_EMPLOYER.search(er.brand_of(dom)):
        return None
    sub = host[: -len(dom)].strip(".")
    return dom if sub in ("", "www", "careers", "career") and not u.query and _CAREER_PATH.match(u.path) else None


def employer_name(tree: HTMLParser, domain: str) -> str:
    """The site's own name for itself; the domain word when nothing on the page matches the domain."""
    cand = [m.attributes.get("content") or "" for m in tree.css("meta[property='og:site_name']")]
    for s in tree.css('script[type="application/ld+json"]'):
        cand += re.findall(r'"@type"\s*:\s*"(?:Organization|Corporation|LocalBusiness|Hospital|School|CollegeOrUniversity)"[^{}]*?"name"\s*:\s*"([^"]{2,70})"',
                           s.text() or "")
    t = tree.css_first("title")
    cand += re.split(r"\s*[|–—:•]\s*|\s+-\s+", t.text(strip=True) if t else "")
    brand = er.brand_of(domain)
    for c in cand:
        c = re.sub(r"\s+", " ", c).strip(" -|.,")
        flat = re.sub(r"[^a-z0-9]", "", c.lower())
        initials = "".join(w[0] for w in re.findall(r"[a-z0-9]+", c.lower()))
        if 2 <= len(c) <= 70 and "@" not in c and flat and (brand in flat or flat in brand and len(flat) >= 4 or initials.startswith(brand) or
                                                           len(flat) >= 5 and brand[:5] == flat[:5]):
            return c
    return brand.upper() if len(brand) <= 4 else brand.capitalize()


def tidy_name(name: str) -> str:
    """'Welcome to Acme Pvt Ltd | Best pumps in India' -> 'Acme Pvt Ltd'"""
    name = re.sub(r"\\u([0-9a-f]{4})", lambda m: chr(int(m[1], 16)), name)
    name = re.sub(r"^\s*welcome to\s+", "", name, flags=re.I)
    first = re.split(r"\s*[|–—•]\s*|\s+-\s+|-\s+", name)[0].strip(" -|.,")
    return first if len(first) >= 3 else name.strip()


def sector_from_name(name: str) -> tuple[str, str] | None:
    """The employer's own name says more than the words on its page. None when it says nothing, or several things."""
    hits = [(s, f) for s, f, rx in SECTORS if rx.search(name)]
    return hits[0] if len(hits) == 1 else None


def sector_of(head: str, body: str, domain: str) -> tuple[str, str]:
    if domain.endswith((".ac.in", ".edu.in")):
        return "education", "other"
    score = collections.Counter({s: 5 * len(rx.findall(head)) + min(6, len(rx.findall(body[:6000]))) for s, _, rx in SECTORS})
    best, n = score.most_common(1)[0]
    return (best, next(f for s, f, _ in SECTORS if s == best)) if n >= 3 else ("unknown", "other")


# ---------------------------------------------------------------- scan
def _range(c: httpx.Client, url: str, start: int, end: int) -> bytes:
    for k in range(4):
        try:
            r = c.get(url, headers={"Range": f"bytes={start}-{end}"})
            if r.status_code == 206:
                return r.content
        except httpx.HTTPError:
            pass
        time.sleep(5 * (k + 1))
    raise OSError("index not readable")


def index_urls(lines: list[bytes]) -> list[tuple[str, str]]:
    """(domain, careers page) from index lines of pages that answered 200 with HTML."""
    out = []
    for ln in lines:
        try:
            d = json.loads(ln[ln.index(b"{"):])
        except ValueError:
            continue
        if d.get("status") == "200" and "html" in d.get("mime-detected", "") and (dom := career_page(d.get("url", ""))):
            out.append((dom, d["url"]))
    return out


def scan(crawl: str, out: str) -> dict:
    base, idx = CC.format(crawl), CC.format(crawl) + "cluster.idx"
    c = httpx.Client(headers={"User-Agent": ec.USER_AGENT}, timeout=120)
    size = int(c.head(idx).headers["content-length"])

    def find(key: str) -> int:
        lo, hi = 0, size
        while hi - lo > 5000:
            mid = (lo + hi) // 2
            lo, hi = (mid, hi) if _range(c, idx, mid, mid + 4000).decode("utf-8", "replace").split("\n")[1] < key else (lo, mid)
        return lo

    rows = [r.split("\t") for r in _range(c, idx, find("in,"), find("in-") + 4000).decode("utf-8", "replace").split("\n")[1:-1] if r.startswith("in,")]
    groups: list[list] = []
    for r in rows:
        f, o, n = r[1], int(r[2]), int(r[3])
        if groups and groups[-1][0] == f and groups[-1][1] + groups[-1][2] == o and groups[-1][2] < 8e6:
            groups[-1][2] += n
        else:
            groups.append([f, o, n])

    def read(g) -> list[tuple[str, str]]:
        buf, found = _range(c, base + g[0], g[1], g[1] + g[2] - 1), []
        while buf:
            d = zlib.decompressobj(31)
            found += index_urls([x for x in d.decompress(buf).split(b"\n") if x])
            buf = d.unused_data
        return found

    best: dict[str, set] = collections.defaultdict(set)
    with concurrent.futures.ThreadPoolExecutor(4) as ex:
        for found in ex.map(read, groups):
            for dom, url in found:
                best[dom].add(url)
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        for dom in sorted(best, key=lambda d: zlib.crc32(d.encode())):
            f.write("\t".join([dom, *sorted(best[dom], key=len)[:2]]) + "\n")
    return {"blocks": len(rows), "sites": len(best)}


# ---------------------------------------------------------------- crawl
async def crawl_employer(client, gate: er.Gate, dns: dict, domain: str, urls: list[str]) -> tuple[str, int, dict[str, str], dict]:
    """-> (status, pages read, {mailbox: page address}, {name, sector, family})"""
    site, pages, out, info, india = Site(client, domain, dns), 0, {}, {}, False
    u = urlparse(urls[0])
    home = f"{u.scheme}://{u.hostname if (u.hostname or '').startswith('www.') else domain}/"
    queue, seen, contact = [home, *urls], set(), []
    while queue and pages < MAX_PAGES and len(out) < er.MAX_PER_COMPANY:
        url = queue.pop(0)
        if url.rstrip("/") in seen:
            continue
        seen.add(url.rstrip("/"))
        try:
            got = await site.page(url) if await er.allowed(site, gate, url) else None
        except Skip as exc:
            return str(exc) or "refused", pages, {}, info
        except Exception:
            got = None
        if got:
            pages += 1
            seen.add(got[0].rstrip("/"))
            tree = HTMLParser(got[1])
            name = employer_name(tree, domain)
            head = " ".join([*(t.text(strip=True) for t in tree.css("title,h1")), *(m.attributes.get("content") or "" for m in tree.css("meta[name='description']"))])
            tree.strip_tags(["script", "style", "noscript"])
            body = tree.body.text(separator=" ", strip=True) if tree.body else ""
            if _PORTAL.search(head) or _SCHEME.search(name) or pages == 1 and _PORTAL.search(body[:1500]):
                return "not_employer", pages, {}, info
            india = india or bool(_INDIA.search(head + " " + body))
            if not info:
                sector, family = sector_of(head, body, domain)
                info = {"name": name, "sector": sector, "family": family}
            for e in er.shared_from_html(got[1], domain):
                out.setdefault(e, got[0])
            links = er.pick(got[1], got[0], domain, per=2)
            queue += [x for x in links if _LINK_KINDS[0].search(x)][:2]
            contact += [x for x in links if not _LINK_KINDS[0].search(x)]
        if not queue and not out:
            queue, contact = contact[:2], []
    if not pages:
        return "unreached", 0, {}, info
    return ("ok", pages, out, info) if india else ("not_india", pages, {}, info)


async def run(sites: list[list[str]], con, max_minutes: float) -> dict:
    con.execute(SCHEMA)
    done = {r[0] for r in con.execute("SELECT key FROM visited")}
    todo = collections.deque(s for s in sites if s[0] not in done)
    gate, dns, mx, stats = er.Gate(), {}, {}, collections.Counter()
    started, end = time.monotonic(), time.monotonic() + max_minutes * 60
    async with gate.client(timeout=12.0, follow_redirects=False, trust_env=False,
                           limits=httpx.Limits(max_connections=None, max_keepalive_connections=20)) as client, \
            httpx.AsyncClient(timeout=10.0, headers={"User-Agent": ec.USER_AGENT}) as doh:
        async def worker() -> None:
            while todo and time.monotonic() < end:
                dom, *urls = todo.popleft()
                try:
                    status, pages, found, info = await asyncio.wait_for(crawl_employer(client, gate, dns, dom, urls), SITE_SECONDS)
                except Exception as exc:  # noqa: BLE001 - the type only: messages can hold page text
                    status, pages, found, info = f"err_{type(exc).__name__}", 0, {}, {}
                checked = [(e, x, await er.takes_mail(doh, e.split("@")[1], mx)) for e, x in list(found.items())[:er.MAX_PER_COMPANY]]
                t = er.target(re.sub(r"[^a-z0-9]+", "-", dom), info.get("name", dom), dom, "IN", info.get("family", ""), origin="web_index")
                with con:
                    for e, x, ok in checked:
                        er.save(con, t, e, x, "website", ok)
                    if checked:
                        con.execute("INSERT OR REPLACE INTO employer VALUES(?,?,?,?)", (dom, info["name"], info["sector"], info["family"]))
                    con.execute("INSERT OR REPLACE INTO visited VALUES(?,?,?,?,?)", (dom, "IN", status, pages, ec.now()))
                stats[status] += 1
                stats["sites"] += 1
                stats["mailboxes"] += len(checked)
                if stats["sites"] % 500 == 0:
                    print(f"progress {stats['sites']} mailboxes {stats['mailboxes']}", flush=True)

        await asyncio.gather(*(worker() for _ in range(er.CONCURRENCY)))
    return {**stats, "left": len(todo), "requests": gate.requests, "seconds": round(time.monotonic() - started)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["scan", "crawl"])
    ap.add_argument("--crawl", default="CC-MAIN-2026-51")
    ap.add_argument("--sites")
    ap.add_argument("--out", required=True)
    ap.add_argument("--shard", default="0/1")
    ap.add_argument("--max-minutes", type=float, default=30)
    a = ap.parse_args()
    logging.disable(logging.CRITICAL)
    if a.what == "scan":
        res = scan(a.crawl, a.out)
    else:
        k, n = map(int, a.shard.split("/"))
        with open(a.sites, encoding="utf-8") as f:
            rows = [ln.rstrip("\n").split("\t") for i, ln in enumerate(f) if i % n == k]
        res = asyncio.run(run(rows, er.open_out(a.out), a.max_minutes))
    print(json.dumps(res))


if __name__ == "__main__":
    main()
