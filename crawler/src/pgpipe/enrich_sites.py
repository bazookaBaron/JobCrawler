"""python -m src.pgpipe.enrich_sites --companies <tsv> --out <db> [--adverts <db>] [--limit N --offset N]

Reads a company's own public pages (robots.txt obeyed) and keeps HR/recruiting contacts only.
"""
from __future__ import annotations

import argparse
import asyncio
import collections
import csv
import ipaddress
import json
import logging
import re
import socket
import sqlite3
import time
from pathlib import Path
from urllib.parse import unquote, urljoin, urlparse
from urllib.robotparser import RobotFileParser

from selectolax.parser import HTMLParser

from src.pgpipe import enrich_common as ec

CONCURRENCY = 50
MAX_BYTES = 2_000_000
MAX_PAGES = 5
_LINK_KINDS = [re.compile(p, re.I) for p in (
    r"career|jobs?\b|recruit|join[- ]?(us|our)|work[- ](with|at|for)|hiring|karriere|stellen",
    r"contact|kontakt|impressum", r"\bteam\b|people|leadership", r"about|company")]
_EU_TLDS = set(["at", "be", "bg", "hr", "cy", "cz", "dk", "ee", "fi", "fr", "de", "gr", "hu", "ie", "it", "lv", "lt", "lu", "mt", "nl", "pl", "pt", "ro", "sk", "si", "es", "se", "uk", "ch", "no", "is", "eu"])
_NAME = re.compile(r"^[A-ZÀ-Ý][a-zà-ÿA-ZÀ-Ý'-]+(?: [A-ZÀ-Ý][a-zà-ÿA-ZÀ-Ý'.-]*){1,2}$")


class Skip(Exception):
    pass


async def public_host(host: str, cache: dict) -> bool:
    if host not in cache:
        try:
            infos = await asyncio.wait_for(asyncio.get_running_loop().getaddrinfo(host, 443, type=socket.SOCK_STREAM), 10)
            cache[host] = bool(infos) and all(ipaddress.ip_address(i[4][0].split("%")[0]).is_global for i in infos)
        except (TimeoutError, OSError, ValueError, UnicodeError):
            cache[host] = False
    return cache[host]


class Site:
    def __init__(self, client, domain: str, dns: dict) -> None:
        self.client, self.domain, self.dns = client, domain, dns
        self.robots: dict[str, RobotFileParser | None] = {}

    async def _raw(self, url: str) -> tuple[int, str, str, str]:
        async def go():
            async with self.client.stream("GET", url) as r:
                body = bytearray()
                if r.status_code == 200:
                    async for chunk in r.aiter_bytes():
                        body += chunk
                        if len(body) >= MAX_BYTES:
                            break
                return (r.status_code, r.headers.get("location", ""), r.headers.get("content-type", ""),
                        bytes(body[:MAX_BYTES]).decode(r.charset_encoding or "utf-8", "replace"))
        # hard cap; includes waiting for the per-host gap
        return await asyncio.wait_for(go(), 20)

    async def _checked(self, url: str) -> str:
        u = urlparse(url)
        host = u.hostname or ""
        if u.scheme not in ("http", "https") or ec.registrable(host) in ec.NEVER_HOSTS or not await public_host(host, self.dns):
            raise Skip("unsafe")
        return host

    async def allowed(self, url: str) -> bool:
        u = urlparse(url)
        origin = f"{u.scheme}://{u.netloc}"
        if origin not in self.robots:
            rp: RobotFileParser | None = RobotFileParser()
            target = origin + "/robots.txt"
            try:
                for _ in range(4):
                    await self._checked(target)
                    status, loc, _ct, body = await self._raw(target)
                    if status in (301, 302, 303, 307, 308) and loc:
                        target = urljoin(target, loc)
                        continue
                    break
                if status == 200:
                    rp.parse(body.splitlines())
                elif status in (401, 403, 429) or status >= 500:
                    rp = None
                else:
                    rp.parse([])
            except Exception:
                rp = None
            self.robots[origin] = rp
        rp = self.robots[origin]
        return rp is not None and rp.can_fetch(ec.USER_AGENT, url)

    async def page(self, url: str) -> tuple[str, str] | None:
        """(final_url, html) for a same-site page, following checked redirects."""
        for _ in range(5):
            host = await self._checked(url)
            if ec.registrable(host) != self.domain or not await self.allowed(url):
                return None
            status, loc, ctype, body = await self._raw(url)
            if status in (301, 302, 303, 307, 308) and loc:
                url = urljoin(url, loc)
                continue
            if status in (403, 429, 503):
                raise Skip("refused")
            return (url, body) if status == 200 and "html" in ctype else None
        return None


def pick_links(tree: HTMLParser, base: str, domain: str) -> tuple[list[str], set[int]]:
    found: dict[str, int] = {}
    for a in tree.css("a[href]"):
        href = (a.attributes.get("href") or "").strip()
        if not href or href.startswith(("mailto:", "tel:", "#", "javascript:")):
            continue
        url = urljoin(base, href).split("#")[0]
        u = urlparse(url)
        if u.scheme not in ("http", "https") or ec.registrable(u.hostname) != domain or url.rstrip("/") == base.rstrip("/"):
            continue
        if re.search(r"\.(pdf|png|jpe?g|zip|docx?)$", u.path, re.I) or re.search(r"/(blog|news|press|articles?)/", u.path, re.I):
            continue
        hay = f"{u.hostname.split('.')[0]} {u.path} {a.text(strip=True)[:60]}"
        for rank, rx in enumerate(_LINK_KINDS):
            if rx.search(hay):
                found[url] = min(rank, found.get(url, 9))
                break
    ranked = sorted(found, key=lambda u: (found[u], len(u)))
    picked, per = [], collections.Counter()
    for u in ranked:
        if per[found[u]] < 2:
            per[found[u]] += 1
            picked.append(u)
    return picked[:MAX_PAGES], set(per)


def _card(node, limit: int = 300):
    """Largest ancestor still describing one person: short, one profile link / e-mail."""
    best = node
    cur = node.parent
    while cur is not None:
        text = cur.text(separator="\n", strip=True)
        n = len(cur.css('a[href*="linkedin.com/in/"]'))
        m = len(cur.css('a[href^="mailto:"]'))
        if len(text) > limit or n > 1 or m > 1:
            break
        best, cur = cur, cur.parent
    return best.text(separator="\n", strip=True)[:limit]


def _ld_walk(obj):
    if isinstance(obj, dict):
        yield obj
        for v in obj.values():
            yield from _ld_walk(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _ld_walk(v)


def extract_page(html: str, url: str, domain: str) -> list[dict]:
    tree = HTMLParser(html)
    cands: list[tuple[str, str]] = []          # (email, context)
    for s in tree.css('script[type="application/ld+json"]'):
        try:
            data = json.loads(s.text())
        except ValueError:
            continue
        for d in _ld_walk(data):
            e = d.get("email")
            if isinstance(e, str):
                ctx = "\n".join(str(d.get(k)) for k in ("name", "jobTitle", "contactType") if isinstance(d.get(k), str))
                cands.append((e.replace("mailto:", "").strip(), ctx))
    tree.strip_tags(["script", "style", "noscript", "svg", "template"])
    for a in tree.css('a[href^="mailto:"]'):
        addr = unquote((a.attributes.get("href") or "")[7:]).split("?")[0].strip()
        cands.append((addr, _card(a)))
    text = ec.deobfuscate(tree.body.text(separator="\n", strip=True) if tree.body else "")
    for m in ec._EMAIL.finditer(text):
        # own line plus the two before it: a name/title card, not the neighbouring one
        before = "\n".join(text[max(0, m.start() - 160): m.start()].split("\n")[-3:])
        cands.append((m.group(1), before + m.group(1)))
    out: dict[str, dict] = {}
    for email, ctx in cands:
        if not ec._EMAIL.fullmatch(email) or ec.registrable(email.split("@")[1]) != domain:
            continue
        c = ec.classify_email(email, ctx, True)
        if c and (c["email"] not in out or c["confidence"] > out[c["email"]]["confidence"]):
            out[c["email"]] = c
    for a in tree.css('a[href*="linkedin.com/in/"]'):
        href = a.attributes.get("href") or ""
        u = urlparse(urljoin(url, href))
        if not (u.hostname or "").endswith("linkedin.com") or not u.path.startswith("/in/"):
            continue
        card = _card(a)
        lines = [x.strip() for x in card.split("\n") if x.strip()]
        title = next((x for x in lines if len(x) <= 70 and ec.HR_TITLE.search(x)
                      and not x.endswith((".", "!", "?")) and not re.match(r"(we|our|you|join|connect)\b", x, re.I)), None)
        if not title:
            continue
        name = next((x for x in lines if x != title and _NAME.match(x) and not ec.HR_TITLE.search(x)), None)
        link = f"https://www.linkedin.com{u.path.rstrip('/')}"
        if link in out and (out[link]["name"] or not name):
            continue
        out[link] = ({"email": None, "linkedin_url": link, "name": name, "title": title,
                              "contact_kind": "personal", "hr_role": ec.hr_role_of(title), "confidence": 70 if name else 50})
    return list(out.values())


async def crawl_company(client, domain: str, dns: dict) -> tuple[list[dict], int]:
    site = Site(client, domain, dns)
    home = None
    for start in (f"https://{domain}/", f"https://www.{domain}/"):
        try:
            home = await site.page(start)
        except Skip:
            raise
        except Exception:
            continue
        if home:
            break
    if not home:
        return [], 0
    base, html = home
    links, kinds = pick_links(HTMLParser(html), base, domain)
    guesses = [g for rank, g in ((0, "/careers"), (1, "/contact")) if rank not in kinds]
    queue = (links + [urljoin(base, g) for g in guesses[: MAX_PAGES - len(links)]])[:MAX_PAGES]
    contacts: dict[str, dict] = {}
    pages = [(base, html)]
    for url in [None, *queue]:
        if url:
            try:
                got = await site.page(url)
            except Skip:
                break
            except Exception:
                continue
            if not got:
                continue
            pages = [got]
        for purl, body in pages:
            for c in extract_page(body, purl, domain):
                key = c.get("email") or c["linkedin_url"]
                if key not in contacts or c["confidence"] > contacts[key]["confidence"]:
                    contacts[key] = c | {"source": "website", "source_url": purl}
    return list(contacts.values()), 1


def load_companies(path: str, adverts: str | None) -> list[tuple[str, str]]:
    extra: dict[str, str] = {}
    if adverts and Path(adverts).exists():
        con = sqlite3.connect(adverts, timeout=60)
        for slug, dom in con.execute("SELECT company_slug,domain FROM company_domain ORDER BY how"):
            extra.setdefault(slug, dom)
        con.close()
    out = []
    with open(path, encoding="utf-8") as f:
        for row in csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE):
            if not row:
                continue
            domain = ec.registrable(row[2] if len(row) > 2 else "") or extra.get(row[0])
            if domain and not ec.blocked_domain(domain):
                out.append((row[0], domain))
    return out


async def run(companies: list[tuple[str, str]], out: str) -> None:
    con = ec.open_db(out)
    done = {r[0] for r in con.execute("SELECT key FROM done")}
    todo = [c for c in companies if c[0] not in done]
    gate = ec.HostGate()
    stats = collections.Counter()
    dns: dict = {}
    sem = asyncio.Semaphore(CONCURRENCY)
    start = time.monotonic()
    async with gate.client(timeout=10.0, follow_redirects=False, trust_env=False) as client:
        async def one(slug: str, domain: str):
            async with sem:
                status, contacts = "ok", []
                try:
                    contacts, reached = await asyncio.wait_for(crawl_company(client, domain, dns), 100)
                    stats["reached" if reached else "unreached"] += 1
                except Skip:
                    status = "refused"
                    stats["refused"] += 1
                except Exception as exc:
                    status = "error"
                    stats[f"err_{type(exc).__name__}"] += 1
                tld = domain.rsplit(".", 1)[-1]
                country = "IN" if tld == "in" else "US" if tld == "us" else "EU" if tld in _EU_TLDS else None
                with con:
                    for c in sorted(contacts, key=lambda c: -c["confidence"])[: ec.MAX_CONTACTS]:
                        ec.add_contact(con, slug, c | {"country": country})
                    con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (slug, status, ec.now()))
                stats["contacts"] += min(len(contacts), ec.MAX_CONTACTS)
                stats["finished"] += 1
                if stats["finished"] % 200 == 0:
                    print(f"progress {stats['finished']}/{len(todo)}", flush=True)

        await asyncio.gather(*(one(*c) for c in todo))
    secs = time.monotonic() - start
    print(json.dumps({"companies": len(todo), "skipped_done": len(companies) - len(todo), **stats, "requests": gate.requests,
                      "seconds": round(secs, 1), "req_per_s": round(gate.requests / max(secs, 1e-9), 2),
                      "companies_per_s": round(len(todo) / max(secs, 1e-9), 2)}))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--companies", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--adverts", help="advert DB supplying extra company domains")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--offset", type=int, default=0)
    a = ap.parse_args()
    logging.disable(logging.CRITICAL)
    asyncio.run(run(load_companies(a.companies, a.adverts)[a.offset:][: a.limit], a.out))


if __name__ == "__main__":
    main()
