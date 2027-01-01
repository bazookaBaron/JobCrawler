"""Compact, *rich* Workday monitor — NOT jobseek's URL-only src/core/monitors/workday.py.

Hits the Workday CXS search API directly and returns full DiscoveredJob rows,
so no scraper / description fetch is needed.

board monitor_config (same keys upstream jobseek uses):
    {"company": "<tenant>", "wd_instance": "<dc>", "site": "<site>"}
e.g. {"company": "nvidia", "wd_instance": "wd5", "site": "NVIDIAExternalCareerSite"}

POST https://{tenant}.{dc}.myworkdayjobs.com/wday/cxs/{tenant}/{site}/jobs
     {"limit": 20, "offset": N, "searchText": "", "appliedFacets": {}}
paginate by 20 to `total` (at most PGPIPE_WORKDAY_MAX_PAGES pages, never over 100).
By default paging stops at postings older than MAX_POSTING_AGE_DAYS, which is all
the job index keeps. board["full_list"] = True (the market report, which counts every
open job) reads on to the end instead.
A list cut short (page cap, time budget, or an error after the first page) is
returned as a truncated MonitorResult, so nothing treats it as the whole board.

India pass (settings.workday_country_pass): the first answer also lists the site's
location filter with a count per place. When it names India, the India jobs are asked
for on their own first, back to settings.index_age_days("IN"). Otherwise they are the
ones lost when a global list hits the page cap or its newest page is all too old.
"""
from __future__ import annotations

import asyncio
import re
from urllib.parse import unquote

import httpx
import structlog

from src.core.monitors import DiscoveredJob
from src.pgpipe.config import settings
from src.pgpipe.country import classify_country
from src.shared.truncation import truncated_rich_result

log = structlog.get_logger()

_PAGE = 20
_MAX_POSTINGS = 2000
_MAX_PAGES = _MAX_POSTINGS // _PAGE
_AGE_RE = re.compile(r"(\d+)\+?\s*days?\s+ago", re.I)  # "Posted 3 Days Ago", "Posted 30+ Days Ago"


def _age_days(posted_on: str | None) -> int | None:
    """Whole days since posting from Workday's relative text (None if unknown)."""
    t = (posted_on or "").strip().lower()
    if not t:
        return None
    if "today" in t or "just" in t:
        return 0
    if "yesterday" in t:
        return 1
    m = _AGE_RE.search(t)
    return int(m.group(1)) if m else None

# https://{tenant}.{dc}.myworkdayjobs.com/[locale/]{site}[/...]
_URL_RE = re.compile(
    r"https?://(?P<tenant>[^./]+)\.(?P<dc>wd\d+)\.myworkdayjobs\.com/"
    r"(?:(?P<locale>[a-z]{2}-[A-Za-z]{2})/)?(?P<site>[^/?#]+)",
    re.I,
)


class _Gate:
    """Global min-gap between ANY two Workday requests from this process.
    Workday rate-limits per client IP across all tenants (the per-host gate in
    throttle.py is not enough: every tenant is a different host), and the board
    crawl issues many sequential page requests, so gate each request."""

    def __init__(self) -> None:
        self._lock: asyncio.Lock | None = None
        self._next = 0.0

    async def wait(self, gap: float) -> None:
        if self._lock is None:
            self._lock = asyncio.Lock()
        async with self._lock:
            loop = asyncio.get_running_loop()
            delay = self._next - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            self._next = loop.time() + gap


    def cool_off(self, seconds: float) -> None:
        try:
            self._next = max(self._next, asyncio.get_running_loop().time() + seconds)
        except RuntimeError:  # pragma: no cover
            pass


_gate = _Gate()
_RETRY_WAITS = (8.0, 20.0, 45.0)


async def _post(client: httpx.AsyncClient, url: str, body: dict, headers: dict) -> httpx.Response:
    """POST with the global gate + patient retry on 429 / 503 (Retry-After honoured)."""
    for attempt in range(len(_RETRY_WAITS) + 1):
        await _gate.wait(settings.workday_gap_seconds)
        resp = await client.post(url, json=body, headers=headers)
        if resp.status_code not in (429, 503):
            return resp
        if attempt == len(_RETRY_WAITS):
            # still refused after patient retries: cool the whole Workday lane for a minute
            _gate.cool_off(60.0)
            return resp
        try:
            wait = float(resp.headers.get("Retry-After", ""))
        except ValueError:
            wait = _RETRY_WAITS[attempt]
        await asyncio.sleep(min(max(wait, 1.0), 60.0))
    return resp  # pragma: no cover


def _cfg(board: dict) -> tuple[str, str, str]:
    """Resolve (tenant, dc, site). Upstream boards.csv uses several key names
    (company/tenant, wd_instance/dc, site/board/site_id/job_board/board_id) and
    some leave monitor_config empty — so fall back to parsing the board_url."""
    md = board.get("metadata") or {}
    tenant = (md.get("company") or md.get("tenant") or "").strip()
    dc = (md.get("wd_instance") or md.get("dc") or "").strip()
    site = (
        md.get("site") or md.get("board") or md.get("site_id")
        or md.get("job_board") or md.get("board_id") or ""
    ).strip()

    m = _URL_RE.match(board.get("board_url") or "")
    if m:
        tenant = tenant or m.group("tenant")
        dc = dc or m.group("dc")
        site = site or m.group("site")

    if not (tenant and dc and site):
        raise ValueError(
            f"workday board {board.get('board_slug')!r}: cannot resolve tenant/dc/site "
            f"from metadata {md!r} or url {board.get('board_url')!r}"
        )
    return tenant, dc, site


def _base(tenant: str, dc: str) -> str:
    return f"https://{tenant}.{dc}.myworkdayjobs.com"


_N_LOCATIONS_RE = re.compile(r"^\d+\s+locations?$", re.I)
_CODE_RE = re.compile(r"^[A-Z]{2,3}$")


def _path_location(external_path: str) -> str | None:
    """Primary location from '/job/US-CA-Santa-Clara/Title_JR1'. Postings open in
    several places only say "3 Locations" in the list, but the path names the first.
    Codes become comma parts so the country classifier can read them:
    'US, CA, Santa Clara', 'Plano, TX'."""
    parts = [p for p in external_path.split("/") if p]
    if len(parts) < 3 or parts[0].lower() != "job":
        return None
    words = [w for w in re.split(r"[-\s]+", unquote(parts[1]).replace(",", " ")) if w]
    lead: list[str] = []
    while len(words) > 1 and len(lead) < 2 and _CODE_RE.match(words[0]):
        lead.append(words.pop(0))
    tail: list[str] = []
    while len(words) > 1 and len(tail) < 2 and _CODE_RE.match(words[-1]):
        tail.insert(0, words.pop())
    return ", ".join([*lead, " ".join(words), *tail]) if words else None


def _parse_posting(posting: dict, tenant: str, dc: str, site: str) -> DiscoveredJob | None:
    ext = posting.get("externalPath") or ""
    if not ext:
        return None
    url = f"{_base(tenant, dc)}/{site}{ext}"
    title = (posting.get("title") or "").strip() or None
    loc = (posting.get("locationsText") or "").strip() or None
    locations = [loc] if loc else []
    if loc is None or _N_LOCATIONS_RE.match(loc):
        first = _path_location(ext)
        if first:
            locations.insert(0, first)
    bullets = [b for b in (posting.get("bulletFields") or []) if isinstance(b, str) and b.strip()]
    md: dict = {}
    if bullets:
        md["bulletFields"] = bullets
        # bulletFields[0] is almost always the requisition id (JR..., R-...)
        md["requisition_id"] = bullets[0]
    return DiscoveredJob(
        url=url,
        title=title,
        locations=locations or None,
        date_posted=(posting.get("postedOn") or None),
        metadata=md or None,
    )


_COUNTRY_NAMES = {"IN": "india"}


def country_facet(facets: list | None, code: str) -> dict[str, list[str]] | None:
    """The `appliedFacets` value that limits the list to one country, read from the
    `facets` tree of a Workday answer; None when the site names no such place. An entry
    for the country itself wins, otherwise every place we recognise in that country."""
    exact: dict[str, tuple[int, list[str]]] = {}
    places: dict[str, tuple[int, list[str]]] = {}

    def walk(nodes: list, param: str | None) -> None:
        for n in nodes or []:
            if not isinstance(n, dict):
                continue
            here = n.get("facetParameter") or param
            if n.get("values"):
                walk(n["values"], here)
            text, ident = str(n.get("descriptor") or ""), n.get("id")
            if not ident or not here or not re.search(r"location|country", here, re.I):
                continue
            into = exact if text.strip().lower() == _COUNTRY_NAMES.get(code) else places
            if into is exact or classify_country(text, [text]) == code:
                count, ids = into.get(here, (0, []))
                into[here] = (count + int(n.get("count") or 0), [*ids, str(ident)])

    walk(facets or [], None)
    for found in (exact, places):
        if found:
            param, (_, ids) = max(found.items(), key=lambda kv: kv[1][0])
            return {param: ids[:100]}
    return None


async def _country_pass(client, api: str, headers: dict, facet: dict, code: str, parse, deadline: float):
    """Every in-window job of one country. Returns (jobs, why the list was cut or None)."""
    from src.pgpipe.monitors_country import in_country

    loop = asyncio.get_running_loop()
    window = settings.index_age_days(code)
    out: list[DiscoveredJob] = []
    total = None
    for page in range(_MAX_PAGES):
        offset = page * _PAGE
        try:
            resp = await asyncio.wait_for(
                _post(client, api, {"limit": _PAGE, "offset": offset, "searchText": "",
                                    "appliedFacets": facet}, headers),
                timeout=max(deadline - loop.time(), 0.001))
            resp.raise_for_status()
            data = resp.json()
        except (httpx.HTTPError, TimeoutError, ValueError) as exc:
            return out, f"{code} page {page}: {type(exc).__name__}"
        total = int(data.get("total") or 0) if total is None else total
        postings = data.get("jobPostings") or []
        for p in postings:
            job = parse(p)
            if job:
                job.locations = in_country(job.locations or [], code)
                out.append(job)
        ages = [_age_days(p.get("postedOn")) for p in postings]
        if offset + _PAGE >= total or (ages and all(a is not None and a > window for a in ages)):
            return out, None
        if len(postings) < _PAGE:
            return out, f"{code} short page before the end"
    return out, f"{code} page cap"


async def discover_workday(board: dict, client: httpx.AsyncClient):
    """list[DiscoveredJob], or a truncated MonitorResult when the list was cut short."""
    tenant, dc, site = _cfg(board)
    api = f"{_base(tenant, dc)}/wday/cxs/{tenant}/{site}/jobs"
    headers = {"Content-Type": "application/json", "Accept": "application/json"}

    out: list[DiscoveredJob] = []
    seen: set[str] = set()
    total = None
    # Pages already fetched must survive a slow run: stop before the caller's hard
    # timeout would throw them all away.
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(settings.workday_board_timeout_seconds - 45.0, 1.0)
    cut: str | None = None
    full = bool(board.get("full_list"))
    capped: list[str] = []
    max_pages = _MAX_PAGES if full else max(1, min(_MAX_PAGES, settings.workday_max_pages))
    for page in range(max_pages):
        offset = page * _PAGE
        if total is not None and offset >= total:
            break
        try:
            resp = await asyncio.wait_for(
                _post(
                    client, api,
                    {"limit": _PAGE, "offset": offset, "searchText": "", "appliedFacets": {}},
                    headers,
                ),
                timeout=max(deadline - loop.time(), 0.001),
            )
            resp.raise_for_status()
            data = resp.json()
        except (httpx.HTTPError, TimeoutError, ValueError) as exc:
            if not out:
                raise
            cut = f"page {page}: {type(exc).__name__}"
            break
        if total is None:
            total = int(data.get("total") or 0)
            for code in () if full or total <= _PAGE else settings.workday_country_pass:
                facet = country_facet(data.get("facets"), code)
                if facet is None:
                    continue
                # At most half the time: the rest of the world still needs its turn.
                rows, why = await _country_pass(
                    client, api, headers, facet, code, lambda p: _parse_posting(p, tenant, dc, site),
                    loop.time() + (deadline - loop.time()) / 2)
                capped += [why] if why else []
                for job in rows:
                    if job.url not in seen:
                        seen.add(job.url)
                        out.append(job)
        postings = data.get("jobPostings") or []
        if not postings:
            cut = "empty page before the end" if offset < total else None
            break
        for p in postings:
            job = _parse_posting(p, tenant, dc, site)
            if job and job.url not in seen:
                seen.add(job.url)
                out.append(job)
        # Results come newest-first: once a whole page is at/over the posting
        # window (MAX_POSTING_AGE_DAYS, default 15) the rest is outside it too
        # (ingest drops those anyway), so stop paging.
        window = int(settings.max_posting_age_days)
        ages = [_age_days(p.get("postedOn")) for p in postings]
        if not full and all(a is not None and a >= window for a in ages):
            break
        if len(postings) < _PAGE:
            cut = "short page before the end" if offset + len(postings) < total else None
            break
        await asyncio.sleep(0)  # cooperative; politeness gate handles real spacing
    else:
        if max_pages * _PAGE < (total or 0):
            cut = "page cap"
    cut = cut or (capped[0] if capped else None)
    log.info("workday.discovered", board=board.get("board_slug"), total=total, kept=len(out), cut=cut)
    return truncated_rich_result(out) if cut else out
