"""Find the website of companies that have none on file, and accept it only with proof.

Usage: python -m src.pgpipe.enrich_domains --companies companies.tsv --boards boards.tsv --visited sites.db --out domains.db
Proof is a link from the site (home or careers page) to that company's own job board. Companies without a board
need a long, distinctive name that equals the domain and appears in the page title. Resumable; output feeds
`enrich_sites --adverts domains.db`.
"""
from __future__ import annotations

import argparse
import asyncio
import collections
import json
import re
import sqlite3
from urllib.parse import parse_qs, unquote, urlparse

import httpx
from selectolax.parser import HTMLParser

from src.pgpipe import enrich_common as ec
from src.pgpipe.enrich_sites import Site, Skip, pick_links, public_host

CONCURRENCY = 80
BATCH = 400          # a new client per batch: cancelled requests can leave connections behind in the old one
TLDS = ("com", "io", "ai", "co", "in", "co.in", "de", "co.uk")
_LEGAL = re.compile(r"\b(inc|ltd|limited|llc|llp|pvt|private|corp|corporation|gmbh|plc|ag|sa|bv|se)\b\.?", re.I)
_PARKED = re.compile(r"domain (is |may be )?for sale|buy this domain|parked|sedo|hugedomains|godaddy", re.I)


def squash(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", s.lower())


def candidates(slug: str, name: str) -> list[str]:
    base = squash(_LEGAL.sub(" ", name))
    if "." in name and re.fullmatch(r"[a-z0-9-]+\.[a-z]{2,6}", name.strip().lower()):
        first = [name.strip().lower()]                 # the name is itself a domain, e.g. "acme.ai"
    else:
        first = []
    stems = [s for s in dict.fromkeys((base, squash(slug))) if 3 <= len(s) <= 40]
    return list(dict.fromkeys(first + [f"{s}.{t}" for s in stems for t in TLDS]))


def board_key(url: str) -> str | None:
    """What a link to this board must contain: 'greenhouse.io|acme', 'acme.wd5.myworkdayjobs.com'."""
    u = urlparse(url)
    host = (u.hostname or "").lower()
    if not host:
        return None
    if host.endswith(("greenhouse.io", "ashbyhq.com", "lever.co", "workable.com", "smartrecruiters.com")):
        q = parse_qs(u.query).get("for")
        token = q[0] if q else next((p for p in u.path.split("/") if p and p not in ("embed", "job_board", "v1", "boards")), "")
        root = ".".join(host.split(".")[-2:])
        return f"{root}|{unquote(token).lower()}" if token else None
    return host


def links_to(html: str, key: str) -> bool:
    text = unquote(html).lower()
    root, _, token = key.partition("|")
    if not token:
        return root in text
    return re.search(re.escape(root) + r"[^\"'\s<>]{0,60}[/=]" + re.escape(token) + r"(?![a-z0-9-])", text) is not None


def title_names(html: str, name: str) -> bool:
    tree = HTMLParser(html)
    node = tree.css_first("title")
    meta = tree.css_first("meta[property='og:site_name']")
    heads = [node.text() if node else "", (meta.attributes.get("content") or "") if meta else ""]
    words = re.sub(r"\s+", " ", _LEGAL.sub(" ", name)).strip().lower()
    return any(re.search(r"(?<!\w)" + re.escape(words) + r"(?!\w)", h.lower()) for h in heads)


def distinctive(name: str) -> bool:
    clean = _LEGAL.sub(" ", name).split()
    return len(clean) >= 2 and len(squash(" ".join(clean))) >= 9 or len(squash("".join(clean))) >= 10


async def prove(client, dns: dict, name: str, domain: str, keys: list[str]) -> str | None:
    if not await public_host(domain, dns):
        return None
    site = Site(client, domain, dns)
    got = None
    for start in (f"https://{domain}/", f"https://www.{domain}/"):
        try:
            got = await site.page(start)
        except Skip:
            return None
        except Exception:
            continue
        if got:
            break
    if not got or _PARKED.search(got[1][:4000]):
        return None
    base, html = got
    if keys:
        if any(links_to(html, k) for k in keys):
            return "board_link"
        links, _ = pick_links(HTMLParser(html), base, domain)
        for url in links[:2]:
            try:
                page = await site.page(url)
            except Skip:
                break
            except Exception:
                continue
            if page and any(links_to(page[1], k) for k in keys):
                return "board_link"
    label = domain.split(".")[0]
    if domain.endswith(".com") and distinctive(name) and label == squash(_LEGAL.sub(" ", name)) and title_names(html, name):
        return "exact_name"
    return None


async def run(a) -> None:
    con = ec.open_db(a.out)
    done = {r[0] for r in con.execute("SELECT key FROM done")}
    seen = {r[0] for r in sqlite3.connect(f"file:{a.visited}?mode=ro", uri=True).execute("SELECT key FROM done")}
    keys = collections.defaultdict(set)
    for line in open(a.boards, encoding="utf-8"):
        p = line.rstrip("\n").split("\t")
        if k := board_key(p[5]):
            keys[p[0]].add(k)
    todo = [p for line in open(a.companies, encoding="utf-8")
            if (p := line.rstrip("\n").split("\t"))[0] not in seen and p[0] not in done][: a.limit]
    todo.sort(key=lambda p: p[0] not in keys)
    gate, dns, stats, sem = ec.HostGate(host_gap=1.0), {}, collections.Counter(), asyncio.Semaphore(CONCURRENCY)
    async def one(p, client):
        async with sem:
            how = None
            for dom in candidates(p[0], p[1]):
                if p[0] not in keys and not dom.endswith(".com"):
                    continue                       # without a job board only a .com can be accepted
                if ec.blocked_domain(dom):
                    continue
                try:
                    how = await asyncio.wait_for(prove(client, dns, p[1], dom, sorted(keys.get(p[0], ()))), 45)
                except Exception as exc:
                    stats[f"err_{type(exc).__name__}"] += 1
                    continue
                if how:
                    break
            with con:
                if how:
                    con.execute("INSERT OR IGNORE INTO company_domain VALUES(?,?,?)", (p[0], dom, how))
                con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (p[0], how or "none", ec.now()))
            stats[how or "none"] += 1

    for at in range(0, len(todo), BATCH):
        found = len(todo[:at]) - stats["none"]
        async with gate.client(timeout=10.0, follow_redirects=False, trust_env=False,
                               limits=httpx.Limits(max_connections=None, max_keepalive_connections=0)) as client:
            await asyncio.gather(*(one(p, client) for p in todo[at:at + BATCH]))
        size = len(todo[at:at + BATCH])
        new = at + size - stats["none"] - found
        print(f"progress {at + size}/{len(todo)} found {found + new}", flush=True)
        if size == BATCH and not new:
            print("STOPPED: a whole batch found nothing, so something is wrong", flush=True)
            break

    print(json.dumps({"companies": len(todo), **stats, "requests": gate.requests}))


def main() -> None:
    ap = argparse.ArgumentParser()
    for f in ("companies", "boards", "visited", "out"):
        ap.add_argument(f"--{f}", required=True)
    ap.add_argument("--limit", type=int)
    asyncio.run(run(ap.parse_args()))


if __name__ == "__main__":
    main()
