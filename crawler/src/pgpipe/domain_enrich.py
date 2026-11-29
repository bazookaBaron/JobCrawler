"""Resolve official domains for companies that have open postings but no domain/logo.

Candidates, in order:
  (a) job_host      - host of a job/board URL that is not a known ATS / aggregator host
  (b) guess_*       - guesses from the normalized name, slug and ATS tenant subdomain
Each candidate is verified with a polite httpx GET of https://<domain>/ (redirects
followed). A guess is accepted only if the final registrable domain matches (or the
redirect target contains the name token) AND the page <title>/og:site_name mentions
the company name, and the page is not a parked / for-sale page.

Pure helpers (no network, no DB) are unit-tested; ``enrich`` does the I/O.
Nothing sensitive is logged: only counts.
"""
from __future__ import annotations

import asyncio
import html as html_lib
import re
import time
import unicodedata
from dataclasses import dataclass, field
from urllib.parse import urljoin, urlsplit

import httpx

from src.pgpipe.config import settings

# ---------------------------------------------------------------- constants
ATS_DOMAINS = frozenset({
    "greenhouse.io", "lever.co", "ashbyhq.com", "workable.com", "smartrecruiters.com",
    "myworkdayjobs.com", "myworkdaysite.com", "workday.com", "myworkday.com", "icims.com",
    "keka.com", "bamboohr.com", "recruitee.com", "teamtailor.com", "breezy.hr", "jobvite.com",
    "oraclecloud.com", "personio.de", "personio.com", "linkedin.com", "lnkd.in",
    "careers-page.com", "rippling.com", "rippling-ats.com", "zoho.com", "zoho.in",
    "zohorecruit.com", "zohorecruit.in", "freshteam.com", "freshworks.com", "darwinbox.in",
    "darwinbox.com", "manatal.com", "taleo.net", "successfactors.com", "successfactors.eu",
    "ultipro.com", "ukg.com", "paylocity.com", "paycomonline.net", "applytojob.com",
    "jazzhr.com", "pinpointhq.com", "comeet.co", "comeet.com", "workatastartup.com",
    "ycombinator.com", "wellfound.com", "angel.co", "indeed.com", "naukri.com", "naukri.in",
    "glassdoor.com", "monster.com", "ziprecruiter.com", "instahyre.com", "foundit.in",
    "shine.com", "timesjobs.com", "cutshort.io", "hirist.tech", "hirist.com",
    "internshala.com", "freshersworld.com", "apna.co", "dayforcehcm.com", "adp.com",
    "recruiterbox.com", "applicantpro.com", "avature.net", "eightfold.ai",
    "phenompeople.com", "phenom.com", "brassring.com", "kenexa.com",
    "cornerstoneondemand.com", "csod.com", "talentlyft.com", "workstream.us",
    "pageuppeople.com", "jobs2web.com", "careerbuilder.com", "dice.com", "simplyhired.com",
    "jooble.org", "adzuna.com", "google.com", "facebook.com", "twitter.com", "x.com",
    "github.io", "notion.site", "notion.so", "tal.net", "ripplematch.com",
    "hackerearth.com", "recruitcrm.io", "trakstar.com", "gohire.io", "occupop.com",
    "hirebridge.com", "bullhornstaffing.com", "hrmdirect.com", "snagajob.com",
})

# Registrable domain without a PSL dependency: <sld>.<cc> suffixes are 3 labels.
_MULTI_SLD = frozenset({"co", "com", "org", "net", "ac", "gov", "edu", "nic", "res", "ltd", "plc"})
_MULTI_CC = frozenset({
    "in", "uk", "au", "nz", "sg", "jp", "za", "br", "my", "hk", "id", "ph", "lk",
    "bd", "pk", "ae", "il", "kr", "tw", "th", "tr", "mx", "ar", "ng", "ke",
})
_NAME_SUFFIXES = frozenset({
    "inc", "llc", "ltd", "limited", "pvt", "private", "plc", "corp", "corporation",
    "co", "company", "technologies", "technology", "tech", "labs", "lab", "solutions",
    "software", "systems", "services", "group", "holdings", "india", "global",
    "gmbh", "ag", "sa", "llp", "lp", "pte",
})
_GENERIC_TOKENS = frozenset({"the", "and", "of", "for", "new", "first", "global"})
# Guessed domains only try .com and .in: a live run showed .io/.ai/.co guesses mostly hit
# lookalikes (waters.ai, roche.io, ups.ai) when the real .com blocks bots. Other TLDs
# still resolve via a job-URL host (method job_host).
TLDS = ("com", "in")
_TENANT_STRIP = re.compile(
    r"^(careers?|jobs?|hire|apply|talent|recruit(?:ing)?)[-_]|[-_](careers?|jobs?|hire|hiring)$")
_TENANT_SKIP = frozenset({"www", "jobs", "careers", "boards", "job-boards", "apply", "app",
                          "api", "hire", "recruiting"})
PARKED_MARKERS = ("domain for sale", "buy this domain", "parked", "godaddy", "hugedomains",
                  "sedo", "this domain is for sale", "domain is available", "afternic",
                  "domain may be for sale")
CDN_DOMAINS = frozenset({
    "cloudfront.net", "cloudinary.com", "imgix.net", "wp.com", "githubusercontent.com",
    "googleusercontent.com", "amazonaws.com", "akamaized.net", "squarespace-cdn.com",
    "wixstatic.com", "website-files.com", "ctfassets.net", "fastly.net", "b-cdn.net",
})
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/126.0 Safari/537.36")


# ------------------------------------------------------------- pure helpers
def host_of(url: str | None) -> str | None:
    if not url:
        return None
    u = url.strip()
    if "://" not in u:
        u = "https://" + u
    try:
        h = urlsplit(u).hostname
    except ValueError:
        return None
    if not h or "." not in h or h.replace(".", "").isdigit():
        return None
    return h.lower().rstrip(".")


def registrable_domain(host: str | None) -> str | None:
    """Registrable domain of a bare host (handles co.in / com.au style suffixes)."""
    h = (host or "").lower().strip(".")
    if not h or "." not in h:
        return None
    labels = h.split(".")
    if len(labels) >= 3 and labels[-1] in _MULTI_CC and labels[-2] in _MULTI_SLD:
        return ".".join(labels[-3:])
    return ".".join(labels[-2:])


def is_ats_host(host: str | None) -> bool:
    """True for known ATS / job-board / aggregator hosts (and their subdomains)."""
    if not host:
        return True
    h = host.lower()
    return any(h == d or h.endswith("." + d) for d in ATS_DOMAINS)


def clean_company_domain(url_or_host: str | None) -> str | None:
    """Non-ATS URL/host -> registrable domain (careers./jobs./www. prefixes vanish)."""
    h = host_of(url_or_host)
    if not h or is_ats_host(h):
        return None
    return registrable_domain(h)


def _ascii(s: str) -> str:
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode()


def name_tokens(name: str | None) -> list[str]:
    """Lowercase alnum tokens of the name (suffix words kept)."""
    s = _ascii(name or "").lower().replace("&", " and ")
    s = re.sub(r"\(.*?\)", " ", s)
    return [t for t in re.split(r"[^a-z0-9]+", s) if t]


def strip_suffixes(tokens: list[str]) -> list[str]:
    out = list(tokens)
    while len(out) > 1 and out[-1] in _NAME_SUFFIXES:
        out.pop()
    while len(out) > 1 and out[0] == "the":
        out.pop(0)
    return out


def main_token(name: str | None) -> str | None:
    """Most distinctive token (>=3 chars): first non-generic token of the stripped name."""
    toks = strip_suffixes(name_tokens(name))
    for t in toks:
        if len(t) >= 3 and t not in _GENERIC_TOKENS:
            return t
    j = "".join(toks)
    return j if len(j) >= 3 else None


def tenant_from_host(host: str | None) -> str | None:
    """ATS tenant subdomain: 'careers-acadiahealthcare.icims.com' -> 'acadiahealthcare'."""
    if not host:
        return None
    labels = host.lower().split(".")
    if len(labels) < 3:
        return None
    t = labels[0]
    if t in _TENANT_SKIP:
        return None
    t = _TENANT_STRIP.sub("", t)
    t = re.sub(r"[^a-z0-9-]", "", t).strip("-")
    return t if len(t) >= 3 else None


def _label_variants(tokens: list[str]) -> list[str]:
    if not tokens:
        return []
    out = ["".join(tokens)]
    if len(tokens) > 1:
        out.append("-".join(tokens))
    return [x for x in out if 3 <= len(x) <= 40]


def guess_candidates(name: str | None, slug: str | None,
                     tenants: list[str] | None = None) -> list[tuple[str, str]]:
    """Ordered (domain, method) guesses; method is guess_name / guess_slug / guess_tenant."""
    labels: list[tuple[str, str]] = []
    nt = name_tokens(name)
    for lab in _label_variants(nt) + _label_variants(strip_suffixes(nt)):
        labels.append((lab, "guess_name"))
    st = [t for t in re.split(r"[^a-z0-9]+", (slug or "").lower()) if t]
    for lab in _label_variants(st) + _label_variants(strip_suffixes(st)):
        labels.append((lab, "guess_slug"))
    for t in tenants or []:
        tt = [x for x in re.split(r"[^a-z0-9]+", t.lower()) if x]
        for lab in _label_variants(tt):
            labels.append((lab, "guess_tenant"))
    seen_labels: set[str] = set()
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    for lab, m in labels:
        if lab in seen_labels:
            continue
        seen_labels.add(lab)
        for tld in TLDS:
            d = f"{lab}.{tld}"
            if d not in seen and not is_ats_host(d):
                seen.add(d)
                out.append((d, m))
    return out


def norm_alnum(s: str | None) -> str:
    return re.sub(r"[^a-z0-9]", "", _ascii(s or "").lower())


def title_matches(name: str | None, *texts: str | None) -> bool:
    """True when any text (page <title> / og:site_name) contains the main name token
    (len>=3) or the whole suffix-stripped name, compared alnum-normalized."""
    hay = [h for h in (norm_alnum(t) for t in texts if t) if h]
    if not hay:
        return False
    full = "".join(strip_suffixes(name_tokens(name)))
    needles = [x for x in (full if len(full) >= 3 else None, main_token(name)) if x]
    return any(n in h for n in needles for h in hay)


def is_parked(title: str | None, body: str | None = None) -> bool:
    t = (title or "").lower()
    if any(m in t for m in PARKED_MARKERS):
        return True
    b = (body or "")[:6000].lower()
    return any(m in b for m in ("domain for sale", "buy this domain", "this domain is for sale",
                                "hugedomains", "sedo.com", "parkingcrew", "domain is parked"))


_TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.I | re.S)
_META_RE = re.compile(r"<meta\b[^>]*>", re.I)
_LINK_RE = re.compile(r"<link\b[^>]*>", re.I)
_ATTR_RE = re.compile(r"""([a-zA-Z:_-]+)\s*=\s*(?:"([^"]*)"|'([^']*)')""")


def _attrs(tag: str) -> dict[str, str]:
    return {m.group(1).lower(): html_lib.unescape(m.group(2) if m.group(2) is not None else m.group(3))
            for m in _ATTR_RE.finditer(tag)}


@dataclass
class PageInfo:
    title: str = ""
    site_name: str = ""
    icon: str | None = None


def parse_page(html: str, base_url: str) -> PageInfo:
    html = html[:300_000]
    info = PageInfo()
    m = _TITLE_RE.search(html)
    if m:
        info.title = re.sub(r"\s+", " ", html_lib.unescape(m.group(1))).strip()[:300]
    og_logo = None
    for tag in _META_RE.findall(html):
        a = _attrs(tag)
        prop = (a.get("property") or a.get("name") or "").lower()
        if prop == "og:site_name":
            info.site_name = a.get("content", "").strip()[:200]
        elif prop in ("og:logo", "og:image:logo") and a.get("content"):
            og_logo = a["content"]
    apple = None
    for tag in _LINK_RE.findall(html):
        a = _attrs(tag)
        if "apple-touch-icon" in a.get("rel", "").lower() and a.get("href") and not apple:
            apple = a["href"]
    for cand in (apple, og_logo):
        if cand:
            try:
                info.icon = urljoin(base_url, cand)
            except ValueError:
                info.icon = None
            if info.icon:
                break
    return info


def safe_icon(icon: str | None, domain: str) -> str | None:
    """Only absolute https icons on the company's registrable domain or a common CDN."""
    if not icon or len(icon) > 500:
        return None
    sp = urlsplit(icon)
    if sp.scheme != "https" or not sp.hostname or sp.username or sp.password:
        return None
    reg = registrable_domain(sp.hostname)
    if reg == domain or reg in CDN_DOMAINS:
        return icon
    return None


@dataclass
class Verdict:
    ok: bool
    reason: str
    domain: str | None = None
    icon: str | None = None


def evaluate_page(candidate: str, name: str | None, final_url: str, status: int, body: str,
                  *, trusted: bool = False) -> Verdict:
    """Decide whether a fetched homepage confirms ``candidate`` for ``name``.
    ``trusted`` (job-host candidates) only needs reachability + not parked."""
    if status >= 400:
        return Verdict(False, f"http_{status}")
    final_host = host_of(final_url)
    final_reg = registrable_domain(final_host)
    info = parse_page(body, final_url)
    if is_parked(info.title, body):
        return Verdict(False, "parked")
    if not final_reg or is_ats_host(final_host):
        return Verdict(False, "redirected_to_ats")
    cand_reg = registrable_domain(candidate)
    if trusted:
        return Verdict(True, "reachable", cand_reg, safe_icon(info.icon, final_reg))
    mt = main_token(name)
    domain_ok = final_reg == cand_reg or (mt is not None and mt in norm_alnum(final_reg.split(".")[0]))
    if not domain_ok:
        return Verdict(False, "domain_mismatch")
    if not title_matches(name, info.title, info.site_name):
        return Verdict(False, "title_mismatch")
    return Verdict(True, "match", final_reg, safe_icon(info.icon, final_reg))


# ----------------------------------------------------------------- network
@dataclass
class Budget:
    max_requests: int
    deadline: float
    used: int = 0

    def take(self) -> bool:
        if self.exhausted:
            return False
        self.used += 1
        return True

    @property
    def exhausted(self) -> bool:
        return self.used >= self.max_requests or time.monotonic() >= self.deadline


async def fetch_home(client: httpx.AsyncClient, domain: str) -> tuple[str, int, str] | None:
    """GET https://<domain>/ -> (final_url, status, html) or None on network failure."""
    try:
        r = await client.get(f"https://{domain}/")
    except (httpx.HTTPError, ValueError, UnicodeError):
        return None
    ctype = r.headers.get("content-type", "")
    body = r.text[:300_000] if ("html" in ctype or not ctype) else ""
    return str(r.url), r.status_code, body


async def verify_candidate(client: httpx.AsyncClient, sem: asyncio.Semaphore, budget: Budget,
                           candidate: str, name: str | None, trusted: bool) -> Verdict:
    async with sem:
        if not budget.take():
            return Verdict(False, "budget")
        res = await fetch_home(client, candidate)
    if res is None:
        return Verdict(False, "unreachable")
    return evaluate_page(candidate, name, *res, trusted=trusted)


@dataclass
class CompanyCtx:
    slug: str
    name: str
    urls: list[str] = field(default_factory=list)       # job + board urls
    board_slugs: list[str] = field(default_factory=list)


def build_candidates(ctx: CompanyCtx) -> list[tuple[str, str]]:
    """(domain, method) in priority order; job_host candidates first."""
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    tenants: list[str] = []
    for u in ctx.urls:
        h = host_of(u)
        if not h:
            continue
        d = clean_company_domain(h)
        if d:
            if d not in seen:
                seen.add(d)
                out.append((d, "job_host"))
        else:
            t = tenant_from_host(h)
            if t and t not in tenants:
                tenants.append(t)
    for b in ctx.board_slugs:
        if b and b not in tenants:
            tenants.append(b)
    for d, m in guess_candidates(ctx.name, ctx.slug, tenants):
        if d not in seen:
            seen.add(d)
            out.append((d, m))
    return out


async def resolve_company(client, sem, budget: Budget, ctx: CompanyCtx,
                          max_candidates: int = 14) -> tuple[Verdict | None, str | None]:
    """First accepted candidate wins. Returns (verdict, method)."""
    for domain, method in build_candidates(ctx)[:max_candidates]:
        if budget.exhausted:
            break
        v = await verify_candidate(client, sem, budget, domain, ctx.name, trusted=(method == "job_host"))
        if v.ok:
            return v, method
        if v.reason == "budget":
            break
    return None, None


# ---------------------------------------------------------------------- DB
SELECT_SQL = """
SELECT c.slug, c.name, count(*)::int AS n
FROM {s}.company c
JOIN {s}.job_posting p ON p.company_slug = c.slug AND p.status = 'open'
WHERE c.domain IS NULL AND c.logo_url IS NULL
  AND (c.domain_checked_at IS NULL OR c.domain_checked_at < now() - interval '14 days')
GROUP BY c.slug, c.name
ORDER BY n DESC, c.slug
LIMIT $1
"""
URLS_SQL = """
SELECT company_slug, url FROM (
  SELECT company_slug, url,
         row_number() OVER (PARTITION BY company_slug ORDER BY posted_at DESC NULLS LAST) AS rn
  FROM {s}.job_posting WHERE company_slug = ANY($1::text[]) AND status = 'open'
) t WHERE rn <= 8
"""
BOARDS_SQL = "SELECT company_slug, board_slug, board_url FROM {s}.job_board WHERE company_slug = ANY($1::text[])"
UPDATE_OK_SQL = """
UPDATE {s}.company SET domain = $2, website = COALESCE(website, 'https://' || $2),
       icon_url = COALESCE(icon_url, $3), domain_checked_at = now(), updated_at = now()
WHERE slug = $1 AND domain IS NULL
"""
MARK_SQL = "UPDATE {s}.company SET domain_checked_at = now() WHERE slug = ANY($1::text[])"


async def enrich(pool, *, limit: int = 800, max_minutes: float = 20.0, concurrency: int = 10,
                 max_requests: int = 8000, dry_run: bool = False) -> dict:
    s = settings.validated_schema()
    async with pool.acquire() as conn:
        rows = await conn.fetch(SELECT_SQL.format(s=s), limit)
        slugs = [r["slug"] for r in rows]
        urls = await conn.fetch(URLS_SQL.format(s=s), slugs) if slugs else []
        boards = await conn.fetch(BOARDS_SQL.format(s=s), slugs) if slugs else []
    ctxs = {r["slug"]: CompanyCtx(r["slug"], r["name"] or r["slug"]) for r in rows}
    for r in urls:
        ctxs[r["company_slug"]].urls.append(r["url"])
    for r in boards:
        c = ctxs[r["company_slug"]]
        if r["board_url"]:
            c.urls.append(r["board_url"])
        if r["board_slug"]:
            c.board_slugs.append(r["board_slug"])

    budget = Budget(max_requests, time.monotonic() + max_minutes * 60)
    sem = asyncio.Semaphore(concurrency)
    summary: dict = {"selected": len(rows), "checked": 0, "resolved": 0, "icons": 0,
                     "by_method": {}, "dry_run": dry_run}
    failed: list[str] = []
    queue: asyncio.Queue = asyncio.Queue()
    for r in rows:
        queue.put_nowait(r["slug"])

    async def worker(client):
        while not budget.exhausted:
            try:
                slug = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            v, method = await resolve_company(client, sem, budget, ctxs[slug])
            if v is None and budget.exhausted:
                continue        # interrupted mid-company: not a real failure, retry next run
            summary["checked"] += 1
            if v and v.domain:
                summary["resolved"] += 1
                summary["by_method"][method] = summary["by_method"].get(method, 0) + 1
                if v.icon:
                    summary["icons"] += 1
                if not dry_run:
                    async with pool.acquire() as conn:
                        await conn.execute(UPDATE_OK_SQL.format(s=s), slug, v.domain, v.icon)
            else:
                failed.append(slug)

    limits = httpx.Limits(max_connections=concurrency * 2, max_keepalive_connections=0)
    async with httpx.AsyncClient(
        follow_redirects=True, timeout=httpx.Timeout(6.0), limits=limits, max_redirects=5,
        headers={"User-Agent": UA, "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.5",
                 "Accept-Language": "en-US,en;q=0.8"},
    ) as client:
        await asyncio.gather(*(worker(client) for _ in range(concurrency)))

    if failed and not dry_run:      # remember the attempt so failures aren't retried for 14 days
        async with pool.acquire() as conn:
            await conn.execute(MARK_SQL.format(s=s), failed)
    summary["requests"] = budget.used
    summary["timed_out"] = time.monotonic() >= budget.deadline
    return summary
