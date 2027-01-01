"""Interview rounds/steps (and stated INR pay) per company from GeeksforGeeks' public interview write-ups.

Usage: python -m src.pgpipe.enrich_gfg --companies companies.tsv --out gfg.db [--pages 980]
Keeps codes and numbers only: no article text, author or link is stored. Resumable.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import re

from src.pgpipe import enrich_common as ec

LIST = "https://www.geeksforgeeks.org/category/experiences/interview-experiences/page/{}/?type=recent"
ART = "https://www.geeksforgeeks.org/interview-experiences/{}/"
_SLUG = re.compile(r"geeksforgeeks\.org/interview-experiences/([a-z0-9-]+)/")
_SUFFIX = {"inc", "ltd", "limited", "llc", "pvt", "private", "corp", "corporation", "technologies", "technology", "labs",
           "group", "company", "co", "india", "solutions", "systems", "services", "software", "plc", "gmbh"}
# What may follow a company's name in a write-up's address; anything else means the name is only part of another.
_NEXT = {"interview", "interviews", "experience", "recruitment", "placement", "placements", "hiring", "coding", "online",
         "sde", "sde1", "sde2", "sde3", "software", "on", "off", "oncampus", "offcampus", "campus", "set", "for", "internship",
         "intern", "sse", "mts", "smts", "senior", "junior", "associate", "frontend", "backend", "java", "data", "qa", "written",
         "round", "process", "drive", "pool", "digital", "ninja", "codevita", "test", "technical", "telephonic", "fresher"}
_ALIAS = {"tcs": "tata consultancy services", "jp morgan": "jpmorgan chase", "jpmorgan": "jpmorgan chase"}
_ROUND_NO = re.compile(r"\bround\s*[-#:]?\s*(\d)\b", re.I)
_TOTAL = re.compile(r"\b(\d|two|three|four|five|six|seven)\s+(?:\w+\s+){0,2}rounds\b", re.I)
_HEADING = re.compile(r"^\W*(?:(?:final\s+)?round\s*[-#:]?\s*\d?\b|[^.?!:]{0,45}\bround\b)", re.I)
_WORD = {"two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7}


def _tokens(s: str) -> list[str]:
    return re.findall(r"[a-z0-9]+", s.lower())


def index(rows: list[tuple[str, str]]) -> dict[tuple[str, ...], str | None]:
    """Name tokens -> company slug; None when two companies share a name."""
    out: dict[tuple[str, ...], str | None] = {}
    short: dict[tuple[str, ...], str | None] = {}
    for slug, name in rows:
        t = _tokens(name)
        if not t:
            continue
        out[tuple(t)] = slug if out.get(tuple(t), slug) == slug else None
        while len(t) > 1 and t[-1] in _SUFFIX:
            t = t[:-1]
            short[tuple(t)] = slug if short.get(tuple(t), slug) == slug else None
    merged = {**short, **out}
    for a, full in _ALIAS.items():
        if merged.get(tuple(_tokens(full))):
            merged.setdefault(tuple(_tokens(a)), merged[tuple(_tokens(full))])
    return merged


def company_of(article: str, idx: dict[tuple[str, ...], str | None]) -> str | None:
    t = article.split("-")
    for n in range(min(6, len(t) - 1), 0, -1):
        key = tuple(t[:n])
        if len("".join(key)) >= 3 and key in idx and t[n] in _NEXT:
            return idx[key]
    return None


def rounds_of(text: str) -> tuple[int | None, list[str]]:
    m = _TOTAL.search(text)
    n = (_WORD.get(m.group(1).lower()) or int(m.group(1))) if m else None
    nums = {int(x) for x in _ROUND_NO.findall(text)}
    top = 0
    while top + 1 in nums:
        top += 1
    n = top if top >= 2 else n
    # Steps come from the round headings only: the prose and page furniture mention every topic.
    heads = "\n".join(re.sub(r"\bDSA\b", "coding interview", ln) for ln in text.split("\n")[1:]
                      if len(ln) <= 80 and _HEADING.match(ln))
    found = sorted((mm.start(), code) for code, rx in ec._STEPS_RX if (mm := rx.search(heads)))
    return (n if n and 1 <= n <= 8 else None), [c for _, c in found]


def article_text(html: str) -> str:
    text = ec.html_to_text(re.sub(r"(?is)<(script|style|nav|footer|header)\b.*?</\1>", " ", html))
    return re.split(r"\n\s*(?:Suggested Quiz|Explore\b|Article Tags)", text)[0]


def family_of(slug: str) -> str:
    """Job family from an article's title. "Adobe recruitment process" is not a recruiter's job."""
    title = re.sub(r"\b(?:recruitment|recruiting|recruit|hr (?:round|interview))\b", " ", slug.replace("-", " "))
    family = ec.role_family_all(title)
    return "software" if family == "other" else family   # the section is about engineering interviews


async def run(companies: str, out: str, pages: int) -> None:
    rows = [tuple(line.rstrip("\n").split("\t")[:2]) for line in open(companies, encoding="utf-8")]
    idx, con = index(rows), ec.open_db(out)
    con.execute("CREATE TABLE IF NOT EXISTS article(slug TEXT PRIMARY KEY, company_slug TEXT)")
    gate, stats = ec.HostGate(host_gap=1.0), {"list_errors": 0, "article_errors": 0, "interviews": 0, "pay": 0}
    refused = 0
    async with gate.client(timeout=30.0) as client:
        async def get(url: str) -> str | None:
            nonlocal refused
            if refused >= 8:                      # the site has said no: stop, a rerun resumes
                return None
            try:
                r = await client.get(url)
            except Exception:
                return None
            refused = refused + 1 if r.status_code in (403, 429, 503) else 0
            return r.text if r.status_code == 200 else None

        done = {r[0] for r in con.execute("SELECT key FROM done")}
        sem = asyncio.Semaphore(3)

        async def listing(p: int) -> None:
            async with sem:
                html = await get(LIST.format(p))
            if html is None:
                stats["list_errors"] += 1
                return
            with con:
                con.executemany("INSERT OR IGNORE INTO article VALUES(?,?)",
                                [(s, company_of(s, idx)) for s in set(_SLUG.findall(html))])
                con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (f"list:{p}", "ok", ec.now()))
            if p % 100 == 0:
                print(f"progress list {p}", flush=True)

        async def article(slug: str, company: str) -> None:
            async with sem:
                html = await get(ART.format(slug))
            if html is None:
                stats["article_errors"] += 1
                return
            text = article_text(html)
            family = family_of(slug)
            n, steps = rounds_of(text)
            pay = [p for p in ec.pay_from_text(text, {"IN"}) if p[1] == "INR"]
            with con:
                if n or len(steps) >= 2:
                    con.execute("INSERT INTO interview_sample VALUES(?,?,?,?,?)",
                                (company, family, n, ",".join(steps), "geeksforgeeks"))
                    stats["interviews"] += 1
                for c, cur, lo, hi in pay:
                    band = "0-2" if re.search(r"campus|intern|fresher", slug) else None
                    con.execute("INSERT INTO pay_sample VALUES(?,?,?,?,?,?,?,?,?)",
                                (company, family, c, band, None, cur, lo, hi, "geeksforgeeks"))
                    stats["pay"] += 1
                con.execute("INSERT OR REPLACE INTO done VALUES(?,?,?)", (slug, "ok", ec.now()))

        await asyncio.gather(*(listing(p) for p in range(1, pages + 1) if f"list:{p}" not in done))
        todo = [r for r in con.execute("SELECT slug,company_slug FROM article WHERE company_slug IS NOT NULL") if r[0] not in done]
        print(f"articles matched {len(todo)}", flush=True)
        await asyncio.gather(*(article(*r) for r in todo))
    total, cos = con.execute("SELECT count(*), count(DISTINCT company_slug) FROM article").fetchone()
    print(json.dumps({"articles_listed": total, "companies_matched": cos, "fetched": len(todo), **stats,
                      "requests": gate.requests, "refused": gate.refused}))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--companies", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--pages", type=int, default=980)
    a = ap.parse_args()
    asyncio.run(run(a.companies, a.out, a.pages))


if __name__ == "__main__":
    main()
