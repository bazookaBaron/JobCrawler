"""India pay averages per company from 6figr's public salary pages. Averages only: no profile is requested or kept.

Usage: python -m src.pgpipe.enrich_6figr --companies companies.tsv --sitemap sitemap_in.xml --out 6figr.db [--india a.db b.db]
One request per company, slowly; stops after 5 refusals in a row. Resumable. For private research: rows carry
source='6figr' so they can be kept out of anything public (the site's terms do not allow reuse).
"""
from __future__ import annotations

import argparse
import asyncio
import collections
import html
import json
import re
import sqlite3

import httpx

from src.pgpipe import enrich_common as ec
from src.pgpipe.seniority import seniority_of

LAKH, MIN_PEOPLE = 100_000, 3      # an average over 1-2 people is a person, not a pay level
AGG = """CREATE TABLE IF NOT EXISTS pay_agg(company_slug TEXT, role_family TEXT, country TEXT, yoe_band TEXT, level TEXT,
  currency TEXT, pay_low REAL, pay_median REAL, pay_high REAL, samples INT, source TEXT,
  PRIMARY KEY(company_slug,role_family,country,yoe_band,level,currency,source))"""


def slugify(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")


def band(years) -> str:
    if not isinstance(years, (int, float)):
        return ""
    return "0-2" if years <= 2 else "3-5" if years <= 5 else "6-9" if years <= 9 else "10+"


def num(v) -> float | None:
    return float(v) if isinstance(v, (int, float)) and v > 0 else None


def rows_of(data: dict) -> list[tuple]:
    """(family, yoe, level, low, median, high, samples) in rupees a year, merged per key."""
    if data.get("region") != "in" or data.get("postfix") != "lakhs" or not (data.get("searchTerm") or {}).get("company"):
        return []
    f, items = data.get("facets") or {}, []
    for t in f.get("titleLevel") or []:
        ctc, mid = t.get("ctc") or {}, num(t.get("avgCtc"))
        if mid:
            title = t.get("track") or t["label"]
            items.append((title, band(t.get("medianExperience")), seniority_of(t["label"]), num(ctc.get("p25")) or mid,
                          num(ctc.get("p50")) or mid, num(ctc.get("p75")) or mid, t.get("count") or 0))
    for key, yoe in (("topTitles", ""), ("fresherTitles", "0-2")):
        for t in f.get(key) or []:
            if mid := num(t.get("avgSal")):
                items.append((t["label"], yoe, seniority_of(t["label"]), mid, mid, mid, t.get("count") or 0))
    merged = collections.defaultdict(list)
    for title, yoe, level, lo, mid, hi, n in items:
        if n >= MIN_PEOPLE:
            merged[(ec.role_family_all(title), yoe, level or "")].append((min(lo, mid), mid, max(hi, mid), n))
    out = []
    for (fam, yoe, level), v in merged.items():
        n = sum(x[3] for x in v)
        out.append((fam, yoe, level, min(x[0] for x in v) * LAKH, sum(x[1] * x[3] for x in v) / n * LAKH,
                    max(x[2] for x in v) * LAKH, n))
    return out


def targets(companies: str, sitemap: str, india: list[str]) -> list[tuple[str, str]]:
    urls = re.findall(r"<loc>([^<]*)", open(sitemap, encoding="utf-8", errors="ignore").read())
    listed = {html.unescape(u.rsplit("/", 1)[1]) for u in urls if "/in/salary/" in u}
    hires_in = set()
    for p in india:
        con = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
        hires_in |= {r[0] for r in con.execute("SELECT company_slug FROM hiring WHERE country='IN'")}
        con.close()
    out = {}
    for line in open(companies, encoding="utf-8"):
        slug, name = line.rstrip("\n").split("\t")[:2]
        page = next((x for x in (slugify(name), slug) if x in listed), None)
        # a one-word name can be a different Indian company: need our own evidence that it hires there
        if page and ("-" in page or slug in hires_in):
            out.setdefault(page, slug)
    return [(slug, page) for page, slug in out.items()]


async def run(a) -> None:
    con = ec.open_db(a.out)
    con.execute(AGG)
    done = {r[0] for r in con.execute("SELECT key FROM done")}
    todo = [t for t in targets(a.companies, a.sitemap, a.india) if t[0] not in done][: a.limit]
    print(json.dumps({"to_read": len(todo)}), flush=True)
    stats, refused = collections.Counter(), 0
    async with httpx.AsyncClient(timeout=30, headers={"User-Agent": ec.USER_AGENT}) as client:
        for i, (slug, page) in enumerate(todo):
            try:
                r = await client.get(f"https://6figr.com/api/v1/in/salary/{page}")
                await asyncio.sleep(a.gap)
                if r.status_code in (401, 403, 429, 503):
                    refused += 1
                    stats["refused"] += 1
                    if refused >= 5:
                        print("stopped: the site is refusing", flush=True)
                        break
                    await asyncio.sleep(60 * refused)
                    continue
                refused = 0
                rows = rows_of((r.json() or {}).get("data") or {}) if r.status_code == 200 else []
            except (httpx.HTTPError, ValueError, KeyError, TypeError, AttributeError) as exc:
                stats[f"err_{type(exc).__name__}"] += 1
                continue
            with con:
                con.executemany("INSERT OR REPLACE INTO pay_agg VALUES(?,?,'IN',?,?,'INR',?,?,?,?,'6figr')",
                                [(slug, *x[:3], *map(round, x[3:6]), x[6]) for x in rows])
                con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (slug, "ok" if rows else "none", ec.now()))
            stats["with_pay" if rows else "no_pay"] += 1
            stats["rows"] += len(rows)
            if (i + 1) % 200 == 0:
                print(f"progress {i + 1}/{len(todo)}", flush=True)
    print(json.dumps(stats))


def main() -> None:
    ap = argparse.ArgumentParser()
    for f in ("companies", "sitemap", "out"):
        ap.add_argument(f"--{f}", required=True)
    ap.add_argument("--india", nargs="*", default=[])
    ap.add_argument("--gap", type=float, default=2.5)
    ap.add_argument("--limit", type=int)
    asyncio.run(run(ap.parse_args()))


if __name__ == "__main__":
    main()
