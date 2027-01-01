"""Pay estimates for a company and role that has no pay of its own.

An estimate is never stated pay. It carries source 'estimate', the number of companies it rests on,
and it is only made where enough companies with real figures exist. Every figure used comes from
adverts or government filings (SOURCES); an estimate is never built on another estimate.

    python -m src.pgpipe.pay_estimate --test adv.db filings.db --types companies.tsv     (error, counts only)
    python -m src.pgpipe.pay_estimate --live            (dry run on the database; --write stores the estimates)

Only the US and the roles whose measured error is acceptable are written (WRITE, SKIP_ROLES). With hidden known
pay, the typical US error was 14% for tech and 21% for corporate roles, but 70% in India, which has too few figures.

How: each company counts once per role, country and level (its median). The estimate is the median of the
companies most like it: same type and level if there are MIN_PEERS of them, else same level, else the role.
If the company states pay for other roles, the estimate moves towards how that pay compares with the market.
"""
from __future__ import annotations

import argparse
import asyncio
import math
import random
import statistics
from collections import defaultdict
from dataclasses import dataclass
from datetime import date

SOURCES = frozenset({"advert", "lca", "perm"})
MIN_PEERS = 8          # companies, not adverts: one large employer must not set a market
SHRINK = 2.0           # other roles needed before the company's own pay level counts for half
WRITE = ("US",)        # India fails the error test: see above
SKIP_ROLES = frozenset({"other", "healthcare", "legal"})   # mixed bags: typical error 23-35%
SPREAD = (0.1, 0.9)    # the range that held the true figure 8 times in 10
HOME = {"US": "USD", "IN": "INR"}        # Europe mixes currencies and price levels: no estimate


@dataclass(frozen=True)
class Estimate:
    low: int
    median: int
    high: int
    companies: int
    basis: str          # 'type+level' | 'level' | 'role'
    source: str = "estimate"


def _quantile(values: list[float], q: float) -> float:
    i = q * (len(values) - 1)
    a = math.floor(i)
    return values[a] + (values[min(a + 1, len(values) - 1)] - values[a]) * (i - a)


class Market:
    """rows: (company, role_family, country, level, currency, low, high, source)."""

    def __init__(self, rows, types: dict[str, str] | None = None):
        self.types = types or {}
        raw: dict[tuple, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
        for slug, role, country, level, cur, low, high, source in rows:
            if source not in SOURCES or HOME.get(country) != cur or level == "intern" or not low:
                continue
            mid = math.log((low + (high or low)) / 2)
            for lv in {level or "", None}:       # None = every level together
                raw[(country, role, lv)][slug].append(mid)
        self.cells = {k: {s: statistics.median(v) for s, v in by.items()} for k, by in raw.items()}
        self.roles = defaultdict(dict)           # (country, company) -> role -> own pay, all levels
        for (country, role, lv), by in self.cells.items():
            if lv is None:
                for slug, v in by.items():
                    self.roles[(country, slug)][role] = v
        self.middle = {k: statistics.median(by.values()) for k, by in self.cells.items()}

    def _peers(self, slug, role, country, level):
        kind = self.types.get(slug)
        cell = self.cells.get((country, role, level or ""), {}) if level else {}
        if kind:
            same = [v for s, v in cell.items() if s != slug and self.types.get(s) == kind]
            if len(same) >= MIN_PEERS:
                return sorted(same), "type+level"
        same = [v for s, v in cell.items() if s != slug]
        if len(same) >= MIN_PEERS:
            return sorted(same), "level"
        same = [v for s, v in self.cells.get((country, role, None), {}).items() if s != slug]
        return (sorted(same), "role") if len(same) >= MIN_PEERS else ([], "")

    def company_gap(self, slug, role, country) -> float:
        """How far this company's other roles sit from the market, pulled towards zero when few."""
        gaps = [v - self.middle[(country, r, None)] for r, v in self.roles.get((country, slug), {}).items()
                if r != role and len(self.cells[(country, r, None)]) >= MIN_PEERS]
        return statistics.fmean(gaps) * len(gaps) / (len(gaps) + SHRINK) if gaps else 0.0

    def estimate(self, slug: str, role: str, country: str, level: str | None = None) -> Estimate | None:
        peers, basis = self._peers(slug, role, country, level)
        if not peers:
            return None
        gap = self.company_gap(slug, role, country)
        low, mid, high = (_round(math.exp(_quantile(peers, q) + gap)) for q in (SPREAD[0], 0.5, SPREAD[1]))
        return Estimate(low, mid, high, len(peers), basis)


def _round(x: float) -> int:
    """To the nearest 5 in the second digit (142,310 -> 140,000): an estimate must not look exact."""
    step = 10 ** (math.floor(math.log10(x)) - 1) / 2
    return round(round(x / step) * step)


def hide_and_guess(rows: list[tuple], types=None, *, new_company: bool, sample: int = 1500, folds: int = 10) -> dict:
    """Hide known pairs (or whole companies, as for an employer with no pay at all), then guess them.
    Returns per country and group the typical error and how often the truth is inside the range."""
    rng = random.Random(7)
    unit = (lambda r: r[0]) if new_company else (lambda r: (r[0], r[1]))
    fold = {u: rng.randrange(folds) for u in sorted({unit(r) for r in rows})}
    out = defaultdict(list)
    per_country: dict[str, int] = defaultdict(int)
    for n in range(folds):
        market = Market([r for r in rows if fold[unit(r)] != n], types)
        truth = Market([r for r in rows if fold[unit(r)] == n], types)
        keys = [(c, role, lv, s, v) for (c, role, lv), by in truth.cells.items() if lv is not None for s, v in by.items()]
        rng.shuffle(keys)
        taken: dict[str, int] = defaultdict(int)
        for c, role, lv, s, v in keys:
            if taken[c] >= sample // folds:
                continue
            taken[c] += 1
            per_country[c] += 1
            e = market.estimate(s, role, c, lv)
            if e:
                real = math.exp(v)
                out[(c, role)].append((abs(e.median - real) / real, e.low <= real <= e.high))
    return {"asked": dict(per_country), "errors": dict(out)}


def summary(errors: list[tuple[float, bool]]) -> dict:
    off = sorted(e for e, _ in errors)
    return {"n": len(off), "typical_error": round(statistics.median(off), 3),
            "within_20pct": round(sum(e <= 0.2 for e in off) / len(off), 3),
            "off_by_half": round(sum(e > 0.5 for e in off) / len(off), 3),
            "in_range": round(sum(ok for _, ok in errors) / len(off), 3)}


def load_rows(paths) -> list[tuple]:
    from src.pgpipe.enrich_load import _open, plausible

    out = []
    for path in paths:
        db, owned = _open(path)
        out += [r for r in db.execute("select company_slug,role_family,country,level,currency,pay_min,"
                                      "coalesce(pay_max,pay_min),source from pay_sample")
                if r[5] and r[4] and plausible(r[4], r[5], r[6])]
        if owned:
            db.close()
    return out


# "No pay" means none the site may show (sql/company_pay_shown.sql), e.g. only one visa filing.
_WANTED = """with shown as materialized (select company_slug, role_family, country
      from crawler.company_pay_shown where kind <> 'estimate')
    select h.company_slug, h.role_family, h.country from crawler.company_hiring h
    left join shown s using (company_slug, role_family, country)
    where h.country = any($1) and h.role_family <> all($2) and s.company_slug is null"""
_INSERT = "insert into crawler.company_pay_estimate values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)"


def for_pairs(market: Market, pairs, today) -> list[tuple]:
    out = []
    for slug, role, country in pairs:
        if country not in WRITE or role in SKIP_ROLES:
            continue
        e = market.estimate(slug, role, country)
        if e:
            out.append((slug, role, country, HOME[country], e.low, e.median, e.high, e.companies, e.basis, today))
    return out


async def _live(write: bool) -> None:
    import asyncpg

    from src.pgpipe.enrich_load import MAX_DB_MB, _dsn

    conn = await asyncpg.connect(_dsn(), statement_cache_size=0, timeout=30, command_timeout=300)
    try:
        rows = await conn.fetch("select company_slug,role_family,country,level,currency,pay_median,pay_median,source"
                                " from crawler.company_pay where source = any($1)", sorted(SOURCES))
        types = {r[0]: r[1] for r in await conn.fetch("select slug, company_type from crawler.company") if r[1]}
        pairs = [tuple(r) for r in await conn.fetch(_WANTED, list(WRITE), sorted(SKIP_ROLES))]
        out = for_pairs(Market([tuple(r) for r in rows], types), pairs, date.today())
        if write:
            if await conn.fetchval("select pg_database_size(current_database())") / 1e6 > MAX_DB_MB:
                raise SystemExit("database over size limit; nothing stored")
            async with conn.transaction():      # replaced as a whole: a pair with real pay loses its estimate
                await conn.execute("delete from crawler.company_pay_estimate")
                await conn.executemany(_INSERT, out)
        print({"written": write, "pairs_without_pay": len(pairs), "estimates": len(out)})
    finally:
        await conn.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("db", nargs="*")
    ap.add_argument("--live", action="store_true", help="estimate for the database's own companies")
    ap.add_argument("--write", action="store_true", help="with --live: store them")
    ap.add_argument("--types", help="company, type per line (tab separated)")
    ap.add_argument("--test", action="store_true", help="measure the error by hiding known pay")
    a = ap.parse_args()
    if a.live:
        try:
            asyncio.run(_live(a.write))
        except Exception as exc:  # database messages can hold row values
            raise SystemExit(f"failed: {type(exc).__name__}") from None
        return
    types = {}
    if a.types:
        with open(a.types, encoding="utf-8") as fh:
            types = dict(line.rstrip("\n").split("\t")[:2] for line in fh if "\t" in line)
    rows = load_rows(a.db)
    if not a.test:
        cells = Market(rows, types).cells
        for c in HOME:
            sizes = [len(by) for (country, _, lv), by in cells.items() if country == c and lv is None]
            print(c, "roles with enough companies", sum(n >= MIN_PEERS for n in sizes), "of", len(sizes))
        return
    for whole in (False, True):
        r = hide_and_guess(rows, types, new_company=whole)
        for c in sorted(r["asked"]):
            got = [e for (country, _), es in r["errors"].items() if country == c for e in es]
            print("company with no pay at all" if whole else "one role hidden", c, "asked", r["asked"][c],
                  summary(got) if got else "no estimate possible")


if __name__ == "__main__":
    main()
