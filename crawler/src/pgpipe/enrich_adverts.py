"""python -m src.pgpipe.enrich_adverts --boards <tsv> --out <db> [--monitor X --limit N --offset N]"""
from __future__ import annotations

import argparse
import asyncio
import collections
import csv
import json
import logging
import time
from urllib.parse import urlparse

import structlog

from src.core.monitors import BoardGoneError, DiscoveredJob, get_discoverer
from src.pgpipe import enrich_common as ec
from src.pgpipe.monitors_workable import discover_workable
from src.pgpipe.monitors_workday import _cfg, _parse_posting
from src.pgpipe.seniority import seniority_of

WORKDAY_PAGES, WORKDAY_DETAILS = 2, 4
WORKDAY_GIVE_UP = 12      # consecutive 429/503 before a Workday shard is skipped for this run
CONCURRENCY = {"greenhouse": 6, "ashby": 6, "workday": 10, "other": 6}


def job(title, locations, dept=None, html=None, url=None, comp=None, ranges=None, salary=None) -> dict:
    return {"title": title, "locations": [x for x in locations if x], "dept": dept, "html": html,
            "url": url, "comp": comp, "ranges": ranges, "salary": salary}


def _token(board: dict) -> str:
    md = board["metadata"]
    return md.get("token") or urlparse(board["board_url"]).path.strip("/").split("/")[0]


async def _get_json(client, url: str) -> dict:
    r = await client.get(url)
    if r.status_code in (429, 503):
        r = await client.get(url)     # the gate has already pushed this host back
    if r.status_code in (404, 410):
        raise BoardGoneError("gone", url=url, status_code=r.status_code)
    r.raise_for_status()
    return r.json()


async def fetch_greenhouse(board, client):
    data = await _get_json(client, f"https://boards-api.greenhouse.io/v1/boards/{_token(board)}/jobs?content=true&pay_transparency=true")
    out = []
    for j in data.get("jobs") or []:
        loc = (j.get("location") or {}).get("name") or ""
        deps = j.get("departments") or []
        locs = loc.split(";") if ";" in loc else [loc]
        if not ec.countries_of(locs):
            locs = [o.get("location") or o.get("name") for o in j.get("offices") or []] or locs
        out.append(job(j.get("title"), locs, deps[0].get("name") if deps else None, j.get("content"),
                       j.get("absolute_url"), ranges=j.get("pay_input_ranges")))
    return out


async def fetch_ashby(board, client):
    data = await _get_json(client, f"https://api.ashbyhq.com/posting-api/job-board/{_token(board)}?includeCompensation=true")
    out = []
    for j in data.get("jobs") or []:
        if j.get("isListed") is False:
            continue
        locs = []
        for part in [j, *(j.get("secondaryLocations") or [])]:
            addr = ((part.get("address") or {}).get("postalAddress") or {})
            text = part.get("location") or ""
            if not ec.countries_of([text]) and addr.get("addressCountry"):
                text = f"{text}, {addr['addressCountry']}"
            locs.append(text)
        out.append(job(j.get("title"), locs, j.get("department") or j.get("team"), j.get("descriptionHtml"),
                       j.get("jobUrl"), comp=j.get("compensation")))
    return out


def pick_details(jobs: list[dict], n: int, known: set[str] = frozenset()) -> list[dict]:
    """Up to n jobs with distinct role families (those not in `known` first), then distinct countries."""
    chosen, seen = [], set(known)
    ranked = [(j, ec.role_family_all(j["title"]), frozenset(ec.countries_of(j["locations"]))) for j in jobs]
    while ranked and len(chosen) < n:
        best = max(ranked, key=lambda x: bool(x[2]) * 4 + (x[1] not in seen) * 2 + bool(x[2] - seen) + (x[1] != "other") * 0.5)
        ranked.remove(best)
        chosen.append(best[0])
        seen |= {best[1], *best[2]}
    return chosen


def apply_detail(j: dict, info: dict) -> None:
    """Add one Workday advert's text and exact places to its list row."""
    country = (info.get("country") or {}).get("descriptor")
    locs = [info.get("location"), *(info.get("additionalLocations") or [])]
    if not ec.countries_of(locs) and country:
        locs = [f"{x or ''}, {country}" for x in locs]
    if ec.countries_of(locs):
        j["locations"] = [x for x in locs if x]
    j["html"] = info.get("jobDescription")
    j["url"] = info.get("externalUrl") or j["url"]


async def fetch_workday(board, client):
    tenant, dc, site = _cfg({**board, "board_slug": board["company_slug"]})
    base = f"https://{tenant}.{dc}.myworkdayjobs.com/wday/cxs/{tenant}/{site}"
    out, total = [], None
    for page in range(WORKDAY_PAGES):
        if total is not None and page * 20 >= total:
            break
        for _ in range(3):     # the gate holds every Workday request back after a 429
            r = await client.post(f"{base}/jobs", json={"limit": 20, "offset": page * 20, "searchText": "", "appliedFacets": {}},
                                  headers={"Accept": "application/json"})
            if r.status_code not in (429, 503):
                break
        if r.status_code in (404, 410, 422):
            raise BoardGoneError("gone", url=base, status_code=r.status_code)
        r.raise_for_status()
        data = r.json()
        total = total if total is not None else int(data.get("total") or 0)
        for p in data.get("jobPostings") or []:
            j = _parse_posting(p, tenant, dc, site)
            if j:
                out.append(job(j.title, j.locations or [], url=j.url) | {"path": p.get("externalPath")})
    for j in pick_details(out, WORKDAY_DETAILS):
        try:
            info = (await _get_json(client, base + j["path"])).get("jobPostingInfo") or {}
        except Exception:  # one posting may vanish; keep the list
            continue
        apply_detail(j, info)
    return out


async def fetch_other(board, client):
    kind = board["monitor_type"]
    discover = discover_workable if kind == "workable" else get_discoverer(kind)
    result = await discover({"board_url": board["board_url"], "metadata": board["metadata"],
                             "board_slug": board["company_slug"], "id": board["company_slug"]}, client)
    if isinstance(result, list):
        rows = result
    else:
        rows = list((getattr(result, "jobs_by_url", None) or {}).values())
    out = []
    for j in rows:
        if not isinstance(j, DiscoveredJob):
            continue
        md = j.metadata or {}
        out.append(job(j.title, j.locations or [], md.get("department") or md.get("team"), j.description, j.url,
                       salary=j.base_salary))
    return out


FETCH = {"greenhouse": fetch_greenhouse, "ashby": fetch_ashby, "workday": fetch_workday}


def extract(board: dict, jobs: list[dict]) -> dict:
    """Pure: jobs -> facts for one board."""
    slug, name, known = board["company_slug"], board["company"], board["domain"]
    pay, interviews, contacts, domains = [], set(), {}, {}
    roles: set[tuple[str, str]] = set()      # (email, role family of an advert listing it)
    hiring: dict[tuple[str, str], list] = collections.defaultdict(lambda: [0, set()])
    for j in jobs:
        family = ec.role_family_all(j["title"], j["dept"] if isinstance(j["dept"], str) else None)
        level = seniority_of(j["title"])
        countries = ec.countries_of(j["locations"])
        for c in countries:
            h = hiring[(family, c)]
            h[0] += 1
            h[1].add(level)
        text = ec.html_to_text(j["html"])
        rows = (ec.pay_from_ashby(j["comp"], countries) or ec.pay_from_greenhouse(j["ranges"], countries)
                or ec.pay_from_salary_dict(j["salary"], countries))
        how = "structured"
        if not rows and text:
            rows, how = ec.pay_from_text(text, countries), "text"
        band = ec.yoe_band(text) if rows else None
        for country, cur, lo, hi in rows:
            pay.append((slug, family, country, band, level, cur, round(lo), round(hi), "advert", j["url"], how))
        if not text:
            continue
        iv = ec.interview_from_text(text)
        if iv:
            interviews.add((family, iv[0], ",".join(iv[1]), j["url"]))
        found, doms = ec.contacts_from_text(text, slug, name, known)
        for d in doms:
            domains[d] = "email"
        for c in found:
            c |= {"source": "advert", "source_url": j["url"],
                  "country": next(iter(countries)) if len(countries) == 1 else None}
            contacts.setdefault(c["email"], c)
            if family != "other":
                roles.add((c["email"], family))
        for url in set(ec.re.findall(r'href="(https?://[^"]+)"', ec._html.unescape(j["html"] or ""))):
            d = ec.registrable(url)
            if d and ec.domain_matches_company(d, slug, name):
                domains.setdefault(d, "link")
    best = sorted(contacts.values(), key=lambda c: -c["confidence"])[: ec.MAX_CONTACTS]
    return {"pay": pay, "interviews": interviews, "contacts": best, "domains": domains, "hiring": hiring,
            "roles": {r for r in roles if r[0] in {c["email"] for c in best}}}


def write(con, board: dict, facts: dict, evidence=None) -> None:
    slug = board["company_slug"]
    with con:
        con.executemany("INSERT INTO pay_sample VALUES(?,?,?,?,?,?,?,?,?)", [p[:9] for p in facts["pay"]])
        seen = set()
        for family, rounds, steps, url in facts["interviews"]:
            if (family, rounds, steps) not in seen:
                seen.add((family, rounds, steps))
                con.execute("INSERT INTO interview_sample VALUES(?,?,?,?,?)", (slug, family, rounds, steps, "advert"))
        for c in facts["contacts"]:
            ec.add_contact(con, slug, c)
        con.executemany("INSERT OR IGNORE INTO contact_role VALUES(?,?,?)",
                        [(slug, e.lower(), f) for e, f in facts["roles"]])
        for d, how in facts["domains"].items():
            con.execute("INSERT OR IGNORE INTO company_domain VALUES(?,?,?)", (slug, d, how))
        for (family, country), (n, levels) in facts["hiring"].items():
            ec.add_hiring(con, slug, family, country, n, levels)
        con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (board["board_url"], "ok", ec.now()))
    if evidence is not None:      # QA only: advert URL + parsed values, no contact values
        for p in facts["pay"]:
            evidence.write(json.dumps({"kind": "pay", "row": p}) + "\n")
        for family, rounds, steps, url in facts["interviews"]:
            evidence.write(json.dumps({"kind": "interview", "row": [slug, family, rounds, steps, url]}) + "\n")


def load_boards(path: str) -> list[dict]:
    out = []
    with open(path, encoding="utf-8") as f:
        for row in csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE):
            if len(row) < 6:
                continue
            try:
                md = json.loads(row[6]) if len(row) > 6 and row[6] else {}
            except ValueError:
                md = {}
            out.append({"company_slug": row[0], "company": row[1], "domain": row[2], "monitor_type": row[4],
                        "board_url": row[5], "metadata": md or {}})
    return out


def _shard(board: dict) -> str:
    try:
        return _cfg({**board, "board_slug": board["company_slug"]})[1]
    except ValueError:
        return ""


def group_of(monitor: str) -> str:
    return monitor if monitor in FETCH else "other"


async def run(boards: list[dict], out: str, evidence_path: str | None = None, workday_gap: float = 0.35) -> None:
    con = ec.open_db(out)
    done = {r[0] for r in con.execute("SELECT key FROM done")}
    todo = [b for b in boards if b["board_url"] not in done]
    evidence = open(evidence_path, "a", encoding="utf-8") if evidence_path else None
    gate = ec.HostGate(workday_gap=workday_gap)
    stats = collections.Counter()
    sems = {g: asyncio.Semaphore(n) for g, n in CONCURRENCY.items()}
    start = time.monotonic()
    async with gate.client(timeout=30.0) as client:
        async def one(board):
            group = group_of(board["monitor_type"])
            async with sems[group]:
                if group == "workday" and gate.streak.get(_shard(board), 0) >= WORKDAY_GIVE_UP:
                    stats["workday_skipped_refusing"] += 1     # not marked done: rerun later
                    return
                try:
                    jobs = await asyncio.wait_for(FETCH.get(group, fetch_other)(board, client), 900)
                    facts = extract(board, jobs)
                    write(con, board, facts, evidence)
                    stats["ok"] += 1
                    stats["jobs"] += len(jobs)
                except BoardGoneError:
                    with con:
                        con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (board["board_url"], "gone", ec.now()))
                    stats["gone"] += 1
                except Exception as exc:   # not marked done: retried on rerun
                    stats[f"err_{type(exc).__name__}"] += 1
                total = sum(v for k, v in stats.items() if k != "jobs")
                if total % 200 == 0:
                    print(f"progress {total}/{len(todo)}", flush=True)

        await asyncio.gather(*(one(b) for b in todo))
    secs = time.monotonic() - start
    if evidence:
        evidence.close()
    print(json.dumps({"boards": len(todo), "skipped_done": len(boards) - len(todo), **stats, "requests": gate.requests,
                      "refused_429_503": gate.refused, "seconds": round(secs, 1),
                      "req_per_s": round(gate.requests / max(secs, 1e-9), 2)}))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--boards", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--monitor", help="monitor type, or 'other' for everything except greenhouse/ashby/workday")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--offset", type=int, default=0)
    ap.add_argument("--workday-gap", type=float, default=0.35, help="seconds between ANY two Workday requests")
    ap.add_argument("--evidence", help="QA jsonl of pay/interview rows with advert URLs")
    a = ap.parse_args()
    logging.disable(logging.CRITICAL)      # monitor logs may carry URLs/text
    structlog.configure(wrapper_class=structlog.make_filtering_bound_logger(logging.CRITICAL))
    boards = load_boards(a.boards)
    if a.monitor:
        boards = [b for b in boards if (group_of(b["monitor_type"]) == "other" if a.monitor == "other" else b["monitor_type"] == a.monitor)]
    boards = boards[a.offset:][: a.limit]
    asyncio.run(run(boards, a.out, a.evidence, a.workday_gap))


if __name__ == "__main__":
    main()
