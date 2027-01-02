"""Readers that ask an employer's public career site for ONE country only.

For boards whose monitor_config carries {"country": "IN"}: global employers where the
full list is large and mostly outside our audience, or whose jobseek monitor returns
bare URLs (which this pipeline cannot store). Each reads the same public endpoint the
career page itself calls and returns rich DiscoveredJob rows, newest first, stopping at
the country's index window (settings.index_age_days).

  oracle_hcm  {"host": ..., "site": ..., "country": "IN"}   200 a page, locations facet
  eightfold   {"host": ..., "domain": ..., "country": "IN"} 10 a page (/api/pcsx/search)
  phenom      {"url": "https://host/global/en", "ref_num": ..., "country": "IN"}
              50 a page (POST https://host/widgets, the site's own search widget)

A list cut short is returned as a truncated MonitorResult, never as the whole board.
"""
from __future__ import annotations

import asyncio
import re
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import httpx

from src.core.monitors import BoardGoneError, DiscoveredJob
from src.core.monitors import _pcsx as pcsx
from src.core.monitors import oracle_hcm as oracle
from src.pgpipe.config import settings
from src.pgpipe.country import classify_country
from src.pgpipe.posted_at import parse_posted_at
from src.shared.truncation import truncated_rich_result

COUNTRY_NAMES = {"IN": "India"}
_ORACLE_WINDOW = 10_000          # Oracle answers nothing past this offset
_ORACLE_MAX_PAGES = 50
_EIGHTFOLD_MAX_PAGES = 120
_PHENOM_MAX_PAGES = 40
_PHENOM_PAGE = 50
_REF_RE = re.compile(r'"refNum"\s*:\s*"([A-Za-z0-9_-]{2,40})"')
_HOST_RE = re.compile(r"^(?=.{4,253}$)([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,}$", re.I)


def country_of(board: dict) -> str | None:
    """The single country this board is limited to, or None for a normal board."""
    code = str((board.get("metadata") or {}).get("country") or "").strip().upper()
    return code if code in COUNTRY_NAMES else None


def _oldest(code: str) -> datetime:
    return datetime.now(timezone.utc) - timedelta(days=settings.index_age_days(code))


def _all_older(jobs: list[DiscoveredJob], oldest: datetime) -> bool:
    """Every job on the page carries a date, and every date is outside the window."""
    for j in jobs:
        when = parse_posted_at(j.date_posted) if j.date_posted else None
        if when is None:
            return False
        if (when if when.tzinfo else when.replace(tzinfo=timezone.utc)) >= oldest:
            return False
    return bool(jobs)


def in_country(locations: list[str], code: str) -> list[str] | None:
    """The site says the job is open in this country; say so when its own location text
    ("3 Locations", a plant name) would not be recognised. When that text plainly names the US or
    Europe ("US, IN, Indianapolis" filed under India), the text is right and the site's filter wrong."""
    said = classify_country(locations[0] if locations else None, locations)
    several = any(re.match(r"\d+\s+locations?$", x.strip(), re.I) for x in locations)
    if said != code and (said not in ("US", "EU") or several):
        locations = [*locations, COUNTRY_NAMES[code]]
    return locations or None


async def _pages(fetch, max_pages: int, oldest: datetime, gap: float):
    """Shared page loop. fetch(page) -> (jobs, last_page). Keeps what it has on a late error."""
    out: dict[str, DiscoveredJob] = {}
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(settings.board_timeout_for("phenom") - 15.0, 1.0)
    cut = True                                   # until an end is reached
    for page in range(max_pages):
        if page:
            await asyncio.sleep(gap)
        try:
            jobs, last = await asyncio.wait_for(fetch(page), timeout=max(deadline - loop.time(), 0.001))
        except (httpx.HTTPError, TimeoutError, ValueError, RuntimeError, pcsx.PcsxFetchError):
            if not out:
                raise
            break
        for j in jobs:
            out.setdefault(j.url, j)
        if last or _all_older(jobs, oldest):
            cut = False
            break
    rows = list(out.values())
    return truncated_rich_result(rows) if cut else rows


# --- Oracle Recruiting Cloud -------------------------------------------------
def _facet_id(wrapper: dict, name: str) -> str | None:
    for f in wrapper.get("locationsFacet") or []:
        if str(f.get("Name") or "").strip().lower() == name.lower() and f.get("Id"):
            return str(f["Id"])
    return None


def _oracle_job(item: dict, host: str, site: str, code: str) -> DiscoveredJob | None:
    job_id, title = item.get("Id"), (item.get("Title") or "").strip()
    if not job_id or not title:
        return None
    locs = [item.get("PrimaryLocation"), *(s.get("Name") for s in item.get("secondaryLocations") or [])]
    return DiscoveredJob(
        url=oracle._build_url_template(host, site).format(Id=job_id),
        title=title,
        locations=in_country([x.strip() for x in locs if x and x.strip()], code),
        date_posted=item.get("PostedDate"),
        employment_type=item.get("JobSchedule"),
        metadata={"requisition_id": str(job_id),
                  **({"department": item["Department"]} if item.get("Department") else {})},
    )


async def _oracle(board: dict, client: httpx.AsyncClient, code: str):
    md = board.get("metadata") or {}
    parsed = oracle._parse_candidate_url(board["board_url"]) or (None, None)
    host = oracle._normalize_oracle_host(md.get("host")) or parsed[0]
    site = oracle._normalize_oracle_site(md.get("site")) or parsed[1]
    if not host or not site:
        raise ValueError(f"oracle_hcm board {board.get('board_slug')!r}: no host/site")
    base = oracle._build_api_url(host, site)

    async def get(url: str) -> dict:
        resp = await oracle._get_with_retry(client, url, timeout=30)
        resp.raise_for_status()
        return (resp.json().get("items") or [{}])[0]

    first = await get(base.replace(",limit=200,", ",limit=1,"))
    place = _facet_id(first, COUNTRY_NAMES[code])
    if place is None:
        if first.get("TotalJobsCount") and not first.get("locationsFacet"):
            raise ValueError(f"oracle_hcm {host}/{site}: no location list to filter by country")
        return []                                # the site has no job in this country today
    url = f"{base},selectedLocationsFacet={place}"

    async def fetch(page: int):
        offset = page * 200
        w = await get(f"{url},offset={offset}")
        items = w.get("requisitionList") or []
        total = int(w.get("TotalJobsCount") or 0)
        if not items and offset < min(total, _ORACLE_WINDOW):
            raise ValueError("empty page before the end")
        jobs = [j for j in (_oracle_job(i, host, site, code) for i in items) if j]
        return jobs, offset + 200 >= total

    return await _pages(fetch, _ORACLE_MAX_PAGES, _oldest(code), settings.delay_ats_seconds)


# --- Eightfold ---------------------------------------------------------------
def _eightfold_job(p: dict, host: str, code: str) -> DiscoveredJob | None:
    path, title = p.get("positionUrl") or "", (p.get("name") or "").strip()
    if not path.startswith("/") or not title:
        return None
    return DiscoveredJob(
        url=f"https://{host}{path}",
        title=title,
        locations=in_country([x for x in p.get("locations") or [] if isinstance(x, str) and x.strip()], code),
        date_posted=pcsx._ts_to_iso_date(p.get("postedTs")),
        job_location_type=p.get("workLocationOption") or None,
        metadata={k: v for k, v in {"department": p.get("department"),
                                    "requisition_id": p.get("displayJobId")}.items() if v} or None,
    )


async def _eightfold(board: dict, client: httpx.AsyncClient, code: str):
    md = board.get("metadata") or {}
    host = (md.get("host") or urlparse(board["board_url"]).hostname or "").lower()
    domain = (md.get("domain") or "").lower()
    if not _HOST_RE.match(host) or not _HOST_RE.match(domain):
        raise ValueError(f"eightfold board {board.get('board_slug')!r}: no host/domain")
    name = COUNTRY_NAMES[code]

    async def fetch(page: int):
        found = await pcsx._fetch_page(host, domain, client, offset=page * pcsx.PCSX_PAGE_SIZE, location=name)
        # The search is by distance: a wide match can reach past the border.
        mine = [p for p in found
                if classify_country(None, [*(p.get("standardizedLocations") or []),
                                           *(p.get("locations") or [])]) == code]
        jobs = [j for j in (_eightfold_job(p, host, code) for p in mine) if j]
        return jobs, len(found) < pcsx.PCSX_PAGE_SIZE

    return await _pages(fetch, _EIGHTFOLD_MAX_PAGES, _oldest(code), 0.5)


# --- Phenom ------------------------------------------------------------------
def _phenom_body(ref: str, lang: str, region: str, offset: int, country: str) -> dict:
    return {"lang": f"{lang}_{region}", "deviceType": "desktop", "country": region,
            "pageName": "search-results", "ddoKey": "refineSearch", "sortBy": "Most recent",
            "subsearch": "", "from": offset, "jobs": True, "counts": True, "all_fields": ["country"],
            "size": _PHENOM_PAGE, "clearAll": False, "jdsource": "facets", "isSliderEnable": False,
            "pageId": "page11", "siteType": "external", "keywords": "", "global": True,
            "selected_fields": {"country": [country]}, "locationData": {}, "refNum": ref}


def _phenom_job(j: dict, base: str, code: str) -> DiscoveredJob | None:
    title, job_id = (j.get("title") or "").strip(), j.get("jobSeqNo") or j.get("jobId")
    if not title or not job_id:
        return None
    # The employer's own job system when it is named, so that a job we also read there is one row.
    url = re.sub(r"/apply/?$", "", j.get("applyUrl") or "")
    if "myworkdayjobs.com/" not in url:
        url = f"{base}/job/{job_id}"
    locs = [x for x in [j.get("location") or j.get("cityStateCountry"), *(j.get("multi_location") or [])]
            if isinstance(x, str) and x.strip()]
    return DiscoveredJob(
        url=url, title=title, locations=in_country(list(dict.fromkeys(locs)), code),
        date_posted=j.get("postedDate") or None, employment_type=j.get("type") or None,
        metadata={k: v for k, v in {"department": j.get("category"),
                                    "requisition_id": j.get("reqId") or j.get("jobId")}.items()
                  if isinstance(v, str) and v} or None,
    )


async def _phenom(board: dict, client: httpx.AsyncClient, code: str):
    md = board.get("metadata") or {}
    base = (md.get("url") or board["board_url"]).split("?")[0].rstrip("/")
    u = urlparse(base)
    parts = [p for p in u.path.split("/") if p]
    if u.scheme != "https" or not _HOST_RE.match(u.hostname or "") or len(parts) != 2:
        raise ValueError(f"phenom board {board.get('board_slug')!r}: url must be https://host/<region>/<lang>")
    region, lang = parts
    ref = md.get("ref_num")
    if not ref:
        page = await client.get(f"{base}/search-results")
        if page.status_code in (404, 410):
            raise BoardGoneError(f"Phenom site {base} returned {page.status_code}", url=base,
                                 status_code=page.status_code)
        page.raise_for_status()
        m = _REF_RE.search(page.text)
        if not m:
            raise ValueError(f"phenom site {base}: no refNum on the search page")
        ref = m.group(1)

    async def fetch(page: int):
        resp = await client.post(
            f"https://{u.hostname}/widgets", headers={"Accept": "application/json"},
            json=_phenom_body(ref, lang, region, page * _PHENOM_PAGE, COUNTRY_NAMES[code]))
        resp.raise_for_status()
        rs = resp.json().get("refineSearch") or {}
        found = (rs.get("data") or {}).get("jobs")
        if not isinstance(found, list):
            raise ValueError(f"phenom site {base}: no job list in the answer")
        total = int(rs.get("totalHits") or 0)
        mine = [j for j in found if str(j.get("country") or "").strip().lower() == COUNTRY_NAMES[code].lower()]
        if found and not mine:
            raise ValueError(f"phenom site {base}: the country filter was ignored")
        jobs = [x for x in (_phenom_job(j, base, code) for j in mine) if x]
        return jobs, not found or (page + 1) * _PHENOM_PAGE >= total

    return await _pages(fetch, _PHENOM_MAX_PAGES, _oldest(code), 1.0)


_READERS = {"oracle_hcm": _oracle, "eightfold": _eightfold, "phenom": _phenom}


def reads(monitor_type: str, board: dict) -> bool:
    return monitor_type in _READERS and country_of(board) is not None


async def discover_country(monitor_type: str, board: dict, client: httpx.AsyncClient):
    return await _READERS[monitor_type](board, client, country_of(board))
