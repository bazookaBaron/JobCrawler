"""Daily market totals: merged index -> public.market_* (totals only, no job rows).

`build` / `compute` are pure; `write` is the only database code. Shapes and pay
rules: the data contract of the /market pages (tables market_run, market_day,
market_week, market_now). The log gets counts only.

Changes are measured against the previous index:
  new      not in it, on a board that was already in it
  closed   in it, gone from a board that answered in full, younger than the age limit
  lfl_*    open now / before, on boards complete now and present before
Rows without a board (LinkedIn) never count as new, closed or like-for-like.

Re-run rule. A second crawl on one day compares with the index published a few
hours earlier, which would wipe that day's changes. So when the previous index
was built on the SAME UTC day, the day's stored new / closed / lfl_now /
lfl_prev (and boards_both, new_companies) are kept and only the current counts
are refreshed; a key with no stored row gets 0 (= no comparison). Re-running on
the same work folder is idempotent either way.
"""

from __future__ import annotations

import json
import math
import sqlite3
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from src.pgpipe import search_labels as labels
from src.pgpipe.config import settings
from src.pgpipe.job_index import BOARDS_FILE, JobIndexError
from src.pgpipe.market_roles import catalogue, match_title
from src.report.salary import MAX_RANGE_RATIO

COUNTRIES = ("US", "IN", "EU")
CURRENCY = {"US": "USD", "IN": "INR", "EU": "EUR"}
# believable yearly pay; outside it the figure is almost always a unit or parse error
PAY_BOUNDS = {"USD": (15_000, 1_500_000), "EUR": (10_000, 1_000_000), "INR": (100_000, 100_000_000)}
MIN_SAMPLES = 30
MIN_COMPANIES = 10
MAX_COMPANY_SHARE = 0.20
MIN_ROLE_OPEN = 5  # smaller roles get no daily / weekly rows
TOP = 15
RELATED = 6
MIN_YEARS_STATED = 20  # fewer jobs stating years: no entry share
SIZE_WARN_BYTES = 40 * 1024 * 1024
TABLES = ("public.market_run", "public.market_day", "public.market_week", "public.market_now")

_EXP_BANDS = (("0-2", 3), ("3-5", 6), ("6-9", 10), ("10+", math.inf))
_LEVELS = ("entry", "mid", "senior", "lead", "unknown")
_TYPES = ("full_time", "part_time", "contract", "internship", "unknown")
_MODES = ("remote", "hybrid", "onsite", "unknown")


@dataclass(slots=True)
class Job:
    url: str
    title: str
    company_slug: str
    company: str
    country: str
    posted_at: int | None
    first_seen: int | None
    board: str | None
    facts: dict = field(default_factory=dict)
    role: str | None = None  # filled by compute()
    field_id: str | None = None
    level: str = "unknown"
    internship: bool = False

    def total_keys(self) -> tuple[tuple[str, str], ...]:
        if self.field_id is None:
            return ((self.country, "*"),)
        if self.role is None:  # "FP&A Lead": a finance job, though no role of the list fits
            return ((self.country, "*"), (self.country, f"field:{self.field_id}"))
        return (
            (self.country, "*"),
            (self.country, f"field:{self.field_id}"),
            (self.country, self.role),
        )


@dataclass
class Totals:
    day: date
    intraday: bool
    run: dict
    days: list[dict]
    now: list[dict]
    unmapped_titles: list[tuple[str, int]]

    def summary(self) -> dict:
        return {
            "day": self.day.isoformat(),
            "same_day_rerun": self.intraday,
            **self.run,
            "rows_day": len(self.days),
            "rows_now": len(self.now),
            "rows_now_with_pay": sum(1 for r in self.now if r["pay_p50"] is not None),
        }


# --- reading -------------------------------------------------------------------------


def _load(path: Path) -> tuple[list[Job], datetime]:
    con = sqlite3.connect(path)
    try:
        meta = dict(con.execute("SELECT key, value FROM meta").fetchall())
        built = datetime.strptime(meta["built_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
        try:
            facts = dict(con.execute("SELECT url, data FROM job_facts").fetchall())
        except sqlite3.Error:
            facts = {}
        jobs = []
        for url, title, slug, company, country, posted, first, board in con.execute(
            "SELECT url, title, company_slug, company, country, posted_at, first_seen, board_slug"
            " FROM jobs"
        ):
            if country not in COUNTRIES:
                continue
            f: dict = {}
            if url in facts:
                try:
                    f = json.loads(facts[url])
                except (ValueError, TypeError):
                    f = {}
            jobs.append(
                Job(
                    url,
                    title or "",
                    slug or "",
                    company or slug or "",
                    country,
                    posted,
                    first,
                    board or None,
                    f if isinstance(f, dict) else {},
                )
            )
        return jobs, built
    finally:
        con.close()


def build(work: Path) -> Totals:
    """From a `jobs index-merge` work folder."""
    try:
        previous_manifest = json.loads((work / "previous.json").read_text(encoding="utf-8"))
        boards = json.loads((work / BOARDS_FILE).read_text(encoding="utf-8"))
        complete = set(boards["complete"])
    except (OSError, ValueError, KeyError) as exc:
        raise JobIndexError("the work folder is not a merged one") from exc
    if not (work / "index.sqlite").exists():
        raise JobIndexError("index.sqlite is missing")
    jobs, built = _load(work / "index.sqlite")
    if boards.get("built_at") != built.strftime("%Y-%m-%dT%H:%M:%SZ"):
        raise JobIndexError("the board list belongs to another merge")
    previous = previous_built = None
    if previous_manifest is not None:
        previous, previous_built = _load(work / "previous.sqlite")
    return compute(jobs, previous, complete, built, previous_built)


# --- pay ------------------------------------------------------------------------------


def pay_value(job: Job) -> float | None:
    """One yearly figure per job (range midpoint) in the country's main currency."""
    p = job.facts.get("p")
    try:
        lo, hi, currency = float(p[0]), float(p[1]), p[2]
    except (TypeError, ValueError, IndexError, KeyError):
        return None
    if currency != CURRENCY[job.country]:
        return None
    low, high = PAY_BOUNDS[currency]
    if not (low <= lo <= hi <= high) or hi / lo > MAX_RANGE_RATIO:
        return None
    return (lo + hi) / 2


def _quantile(values: list[float], q: float) -> int:
    pos = (len(values) - 1) * q
    i = int(pos)
    j = min(i + 1, len(values) - 1)
    return round(values[i] + (values[j] - values[i]) * (pos - i))


def pay_stats(samples: list[tuple[str, float]]) -> dict | None:
    """(company, yearly pay) -> percentiles, or None when the display rules fail.
    A company with more than 20% of the sample is thinned (evenly over its own
    pay values, so deterministic) instead of dropping the whole figure."""
    by_company: dict[str, list[float]] = defaultdict(list)
    for company, value in samples:
        by_company[company].append(value)
    if len(by_company) < MIN_COMPANIES or len(samples) < MIN_SAMPLES:
        return None
    cap = max(len(v) for v in by_company.values())
    while True:
        allowed = int(MAX_COMPANY_SHARE * sum(min(len(v), cap) for v in by_company.values()) + 1e-9)
        if cap <= allowed:
            break
        cap = allowed
    if cap < 1:
        return None
    kept: list[float] = []
    for values in by_company.values():
        values.sort()
        if len(values) > cap:
            values = [values[int((i + 0.5) * len(values) / cap)] for i in range(cap)]
        kept.extend(values)
    if len(kept) < MIN_SAMPLES:
        return None
    kept.sort()
    return {
        "n": len(kept),
        "companies": len(by_company),
        "p25": _quantile(kept, 0.25),
        "p50": _quantile(kept, 0.50),
        "p75": _quantile(kept, 0.75),
    }


# --- stats ----------------------------------------------------------------------------


def _top(counter: Counter, n: int = TOP) -> list[tuple]:
    return sorted(counter.items(), key=lambda kv: (-kv[1], str(kv[0])))[:n]


def _share(part: int, whole: int) -> float | None:
    return round(part / whole, 4) if whole else None


def _exp_band(years: float) -> str:
    return next(label for label, upper in _EXP_BANDS if years < upper)


def _years(job: Job) -> float | None:
    y = job.facts.get("y")
    return y if isinstance(y, (int, float)) else None


def _stats(
    jobs: list[Job], country: str, is_role: bool, built_ts: float, names: dict[str, str]
) -> dict:
    stats: dict = {}
    if not jobs:
        return stats
    levels = Counter(j.level for j in jobs)
    stats["levels"] = [{"k": k, "n": levels[k]} for k in _LEVELS if levels[k]]

    years = sorted(y for j in jobs if (y := _years(j)) is not None)
    if years:
        bands = Counter(_exp_band(y) for y in years)
        mid = len(years) // 2
        median = years[mid] if len(years) % 2 else (years[mid - 1] + years[mid]) / 2
        stats["exp"] = {
            "n": len(years),
            "median": median,
            "bands": [{"k": k, "n": bands[k]} for k, _ in _EXP_BANDS if bands[k]],
        }

    for name, values, order in (
        ("modes", [j.facts.get("m") for j in jobs], _MODES),
        (
            "types",
            [j.facts.get("t") or ("internship" if j.internship else None) for j in jobs],
            _TYPES,
        ),
    ):
        counts = Counter(v if v in order else "unknown" for v in values)
        if counts["unknown"] < len(jobs):
            stats[name] = {k: counts[k] for k in order}

    described = [j for j in jobs if j.facts.get("d")]
    skills: dict[str, list[Job]] = defaultdict(list)
    for j in described:
        for s in j.facts.get("s") or ():
            skills[s].append(j)
    if skills:
        top = []
        for skill, having in sorted(skills.items(), key=lambda kv: (-len(kv[1]), kv[0]))[:TOP]:
            row: dict = {"k": skill, "n": len(having)}
            if is_role:
                pay = pay_stats(
                    [(j.company_slug, v) for j in having if (v := pay_value(j)) is not None]
                )
                if pay:
                    row["pay_p50"], row["pay_n"] = pay["p50"], pay["n"]
            top.append(row)
        stats["skills"] = {"n": len(described), "top": top}

    cities = Counter(j.facts["c"] for j in jobs if j.facts.get("c"))
    if cities:
        stats["cities"] = [{"k": k, "n": n} for k, n in _top(cities)]

    companies = Counter(j.company_slug for j in jobs)
    stats["companies"] = [{"slug": s, "name": names.get(s, s), "n": n} for s, n in _top(companies)]
    stats["top5_share"] = _share(sum(n for _, n in _top(companies, 5)), len(jobs))

    titles: Counter = Counter()
    spelling: dict[str, str] = {}
    for j in jobs:
        shown = " ".join(j.title.split())[:80]
        titles[shown.lower()] += 1
        spelling[shown.lower()] = min(spelling.get(shown.lower(), shown), shown)
    repeated = [{"k": spelling[k], "n": n} for k, n in _top(titles) if n > 1]
    if repeated:
        stats["titles"] = repeated

    samples = [(j, v) for j in jobs if (v := pay_value(j)) is not None]
    pay = pay_stats([(j.company_slug, v) for j, v in samples])
    if pay:
        by_exp = []
        for label, _ in _EXP_BANDS:
            band = pay_stats(
                [
                    (j.company_slug, v)
                    for j, v in samples
                    if (y := _years(j)) is not None and _exp_band(y) == label
                ]
            )
            if band:
                band.pop("companies")
                by_exp.append({"k": label, **band})
        stats["pay"] = {"cur": CURRENCY[country], **pay, "by_exp": by_exp}

    ages = [built_ts - j.posted_at for j in jobs if j.posted_at is not None]
    if ages:
        stats["fresh"] = {
            "known": len(ages),
            **{f"d{d}": sum(1 for a in ages if a <= d * 86400) for d in (1, 3, 7)},
        }
        weekdays = [0] * 7
        for j in jobs:
            if j.posted_at is not None:
                weekdays[datetime.fromtimestamp(j.posted_at, UTC).weekday()] += 1
        stats["weekdays"] = weekdays

    if described:
        n = len(described)
        visa = Counter(j.facts.get("v") for j in described)
        stats["visa"] = {"n": n, "yes": visa[1], "no": visa[0]}
        stats["degree"] = {"n": n, "required": sum(1 for j in described if j.facts.get("g"))}
        stats["ai"] = {"n": n, "yes": sum(1 for j in described if j.facts.get("a"))}
    return stats


def _entry_share(stats: dict) -> float | None:
    """Jobs asking 0-2 years among those that state years: exactly the `exp` bars."""
    exp = stats.get("exp")
    if not exp or exp["n"] < MIN_YEARS_STATED:
        return None
    return _share(sum(b["n"] for b in exp["bands"] if b["k"] == "0-2"), exp["n"])


# --- totals ---------------------------------------------------------------------------


def compute(
    jobs: list[Job],
    previous: list[Job] | None,
    complete: set[str],
    built: datetime,
    previous_built: datetime | None = None,
) -> Totals:
    """`previous` is None on a first run; `complete` = boards that answered in full."""
    cat = catalogue()
    for j in [*jobs, *(previous or ())]:
        m = match_title(j.title)
        j.level, j.internship = m.level, m.internship
        j.role = m.role.slug if m.role else None
        j.field_id = m.role.field if m.role else labels.field_of(j.title)

    built_ts = built.timestamp()
    previous = previous or []
    urls = {j.url for j in jobs}
    previous_urls = {j.url for j in previous}
    previous_boards = {j.board for j in previous if j.board}
    both = complete & previous_boards

    open_: dict[tuple, list[Job]] = defaultdict(list)
    new, closed, lfl_now, lfl_prev = Counter(), Counter(), Counter(), Counter()
    new_jobs: dict[tuple, list[Job]] = defaultdict(list)
    before: dict[tuple, set[str]] = defaultdict(set)  # companies per key in the previous index
    for j in jobs:
        is_new = j.url not in previous_urls and j.board in previous_boards
        for key in j.total_keys():
            open_[key].append(j)
            if is_new:
                new[key] += 1
                new_jobs[key].append(j)
            if j.board in both:
                lfl_now[key] += 1
    limit = settings.max_posting_age_days * 86400
    for j in previous:
        ts = j.posted_at if j.posted_at is not None else j.first_seen
        gone = (
            j.url not in urls and j.board in complete and ts is not None and built_ts - ts <= limit
        )
        for key in j.total_keys():
            before[key].add(j.company_slug)
            if gone:
                closed[key] += 1
            if j.board in both:
                lfl_prev[key] += 1

    names: dict[str, str] = {}
    for j in jobs:
        names.setdefault(j.company_slug, j.company)

    # every country x ('*' and each field) exists, even when empty; roles only when open
    base = [(c, k) for c in COUNTRIES for k in ["*", *(f"field:{f}" for f in cat.fields)]]
    role_keys = sorted(k for k in open_ if k[1] != "*" and not k[1].startswith("field:"))
    related: dict[tuple, list] = defaultdict(list)
    for country, slug in role_keys:
        if len(open_[country, slug]) >= MIN_ROLE_OPEN:
            related[country, cat.roles[slug].field].append((len(open_[country, slug]), slug))
    for entries in related.values():
        entries.sort(key=lambda e: (-e[0], e[1]))

    day_rows, now_rows = [], []
    for key in [*base, *role_keys]:
        country, role = key
        group = open_.get(key, [])
        if role == "*":
            kind, label, fid = "all", "All jobs", None
        elif role.startswith("field:"):
            kind, fid = "field", role[6:]
            label = cat.fields[fid]
        else:
            kind, label, fid = "role", cat.roles[role].label, cat.roles[role].field
        companies = len({j.company_slug for j in group})
        remote = sum(1 for j in group if j.facts.get("m") == "remote")
        if kind != "role" or len(group) >= MIN_ROLE_OPEN:
            day_rows.append(
                {
                    "country": country,
                    "role": role,
                    "open": len(group),
                    "new": new[key],
                    "closed": closed[key],
                    "companies": companies,
                    "remote": remote,
                    "lfl_now": lfl_now[key],
                    "lfl_prev": lfl_prev[key],
                }
            )

        stats = _stats(group, country, kind == "role", built_ts, names)
        if new_jobs.get(key):
            started = Counter(
                j.company_slug for j in new_jobs[key] if j.company_slug not in before[key]
            )
            stats["new_companies"] = {
                "n": len(started),
                "top": [{"slug": s, "name": names.get(s, s), "n": n} for s, n in _top(started)],
            }
        if kind == "role":
            others = [
                {"role": s, "label": cat.roles[s].label}
                for _, s in related[country, fid]
                if s != role
            ][:RELATED]
            if others:
                stats["related"] = others
        if kind == "all" and group:
            groups = Counter(labels.group_of(j.title, j.field_id) or "unknown" for j in group)
            stats["groups"] = [
                {"k": k, "n": groups[k]} for k in (*labels.GROUPS, "unknown") if groups[k]
            ]
        pay = stats.get("pay")
        now_rows.append(
            {
                "country": country,
                "role": role,
                "label": label,
                "field": fid,
                "kind": kind,
                "open": len(group),
                "companies": companies,
                # share of all open adverts that say "remote" (most adverts never say "on-site")
                "remote_share": _share(remote, len(group)) if any(j.facts for j in group) else None,
                "entry_share": _entry_share(stats),
                "pay_cur": pay["cur"] if pay else None,
                "pay_p50": pay["p50"] if pay else None,
                "pay_n": pay["n"] if pay else None,
                "stats": stats,
            }
        )

    unmapped = Counter(" ".join(j.title.split()).lower() for j in jobs if j.field_id is None)
    run = {
        "boards_answered": len(complete),
        "boards_both": len(both),
        "jobs": len(jobs),
        "unmapped": sum(unmapped.values()),
        "desc_known": sum(1 for j in jobs if j.facts.get("d")),
        "pay_known": sum(1 for j in jobs if j.facts.get("p")),
        "level_unknown": sum(1 for j in jobs if j.level == "unknown"),
    }
    intraday = previous_built is not None and previous_built.date() == built.date()
    return Totals(
        built.date(),
        intraday,
        {**run, "built_at": built.strftime("%Y-%m-%dT%H:%M:%SZ")},
        day_rows,
        now_rows,
        _top(unmapped, 30),
    )


# --- writing --------------------------------------------------------------------------

_RUN_COLS = (
    "built_at",
    "boards_answered",
    "boards_both",
    "jobs",
    "unmapped",
    "desc_known",
    "pay_known",
    "level_unknown",
)
_DAY_COLS = ("open", "new", "closed", "companies", "remote", "lfl_now", "lfl_prev")
_COMPARISON = ("boards_both", "new", "closed", "lfl_now", "lfl_prev")  # kept on a same-day re-run
_NOW_COLS = (
    "country",
    "role",
    "label",
    "field",
    "kind",
    "day",
    "open",
    "new7",
    "closed7",
    "companies",
    "change30",
    "remote_share",
    "entry_share",
    "pay_cur",
    "pay_p50",
    "pay_n",
    "stats",
)


def _upsert(table: str, keys: tuple[str, ...], cols: tuple[str, ...], intraday: bool) -> str:
    names = (*keys, *cols)
    updated = [c for c in cols if not (intraday and c in _COMPARISON)]
    return (
        f"INSERT INTO {table} ({', '.join(names)}) VALUES "
        f"({', '.join(f'${i}' for i in range(1, len(names) + 1))}) "
        f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET "
        f"{', '.join(f'{c} = EXCLUDED.{c}' for c in updated)}"
    )


_WEEK = """
INSERT INTO public.market_week
    (week, country, role, days, open, new, closed, companies, remote, lfl)
SELECT $1::date, country, role, count(*), round(avg(open)), sum(new), sum(closed),
       round(avg(companies)), round(avg(remote)),
       CASE WHEN count(*) FILTER (WHERE lfl_prev > 0) = 0 THEN NULL
            WHEN bool_or(lfl_prev > 0 AND lfl_now = 0) THEN 0
            ELSE exp(sum(ln(lfl_now::float8 / NULLIF(lfl_prev, 0)))
                     FILTER (WHERE lfl_prev > 0 AND lfl_now > 0)) END
FROM public.market_day
WHERE day >= $1::date AND day < $1::date + 7
GROUP BY country, role
"""

_RECENT = """
SELECT country, role,
       coalesce(sum(new) FILTER (WHERE day > $1::date - 7), 0) AS new7,
       coalesce(sum(closed) FILTER (WHERE day > $1::date - 7), 0) AS closed7,
       count(*) AS days,
       count(*) FILTER (WHERE step AND lfl_prev > 0 AND lfl_now > 0) AS ratios,
       sum(ln(lfl_now::float8 / NULLIF(lfl_prev, 0)))
           FILTER (WHERE step AND lfl_prev > 0 AND lfl_now > 0) AS log_sum
FROM (SELECT *, day > min(day) OVER (PARTITION BY country, role) AS step
      -- the first day's ratio compares with a day outside the window (same rule as the site)
      FROM public.market_day
      WHERE day > $1::date - 30 AND day <= $1::date) AS d
GROUP BY country, role
"""


def change30(days: int, ratios: int, log_sum: float | None) -> float | None:
    """Product of the daily like-for-like ratios, minus 1; unknown under 4 days."""
    if days < 4 or not ratios:
        return None
    return round(math.exp(log_sum or 0.0) - 1, 4)


async def write(conn, totals: Totals) -> dict:
    """One transaction, idempotent per day. Does nothing without the tables."""
    present = await conn.fetchval(
        "SELECT count(*) FROM unnest($1::text[]) AS t WHERE to_regclass(t) IS NOT NULL",
        list(TABLES),
    )
    if present != len(TABLES):
        print("market-totals: the market tables do not exist; nothing written")
        return {"skipped": "no tables"}

    day, intraday = totals.day, totals.intraday
    week = day - timedelta(days=day.weekday())
    run = {
        **totals.run,
        "built_at": datetime.fromisoformat(totals.run["built_at"].replace("Z", "+00:00")),
    }
    async with conn.transaction():
        await conn.execute(
            _upsert("public.market_run", ("day",), _RUN_COLS, intraday),
            day,
            *[run[c] for c in _RUN_COLS],
        )
        await conn.execute(
            "DELETE FROM public.market_day WHERE day = $1"
            " AND NOT (country || ' ' || role = ANY($2::text[]))",
            day,
            [f"{r['country']} {r['role']}" for r in totals.days],
        )
        await conn.executemany(
            _upsert("public.market_day", ("day", "country", "role"), _DAY_COLS, intraday),
            [(day, r["country"], r["role"], *[r[c] for c in _DAY_COLS]) for r in totals.days],
        )

        await conn.execute("DELETE FROM public.market_week WHERE week = $1", week)
        await conn.execute(_WEEK, week)
        await conn.executemany(
            "UPDATE public.market_week SET pay_cur = $4, pay_p25 = $5, pay_p50 = $6, pay_p75 = $7,"
            " pay_n = $8 WHERE week = $1 AND country = $2 AND role = $3",
            [
                (week, r["country"], r["role"], p["cur"], p["p25"], p["p50"], p["p75"], p["n"])
                for r in totals.now
                if (p := r["stats"].get("pay"))
            ],
        )

        recent = {(r["country"], r["role"]): r for r in await conn.fetch(_RECENT, day)}
        kept: dict[tuple, str] = {}
        if intraday:
            kept = {
                (r["country"], r["role"]): r["block"]
                for r in await conn.fetch(
                    "SELECT country, role, (stats -> 'new_companies')::text AS block"
                    " FROM public.market_now"
                    " WHERE day = $1 AND stats ? 'new_companies'",
                    day,
                )
            }
        rows = []
        for r in totals.now:
            key = (r["country"], r["role"])
            past = recent.get(key)
            stats = r["stats"]
            if intraday:
                stats = {k: v for k, v in stats.items() if k != "new_companies"}
                if key in kept:
                    stats["new_companies"] = json.loads(kept[key])
            full = {
                **r,
                "day": day,
                "new7": past["new7"] if past else 0,
                "closed7": past["closed7"] if past else 0,
                "change30": change30(past["days"], past["ratios"], past["log_sum"])
                if past
                else None,
                "stats": json.dumps(stats, ensure_ascii=False, separators=(",", ":")),
            }
            rows.append(tuple(full[c] for c in _NOW_COLS))
        await conn.execute("DELETE FROM public.market_now")
        await conn.executemany(
            f"INSERT INTO public.market_now ({', '.join(_NOW_COLS)}) VALUES "
            f"({', '.join(f'${i}' for i in range(1, len(_NOW_COLS)))}, ${len(_NOW_COLS)}::jsonb)",
            rows,
        )

        # keeps 400 days, 45 days and 30 weeks, this one included
        await conn.execute("DELETE FROM public.market_run WHERE day < $1::date - 399", day)
        await conn.execute("DELETE FROM public.market_day WHERE day < $1::date - 44", day)
        await conn.execute("DELETE FROM public.market_week WHERE week < $1::date - 203", week)

    size = await conn.fetchval(
        "SELECT coalesce(sum(pg_total_relation_size(to_regclass(t))), 0)::bigint"
        " FROM unnest($1::text[]) AS t",
        list(TABLES),
    )
    if size > SIZE_WARN_BYTES:
        print(
            f"::warning::market-totals: the market tables hold {size / 1048576:.0f} MB"
            " (limit 40 MB)"
        )
    return {"rows_day": len(totals.days), "rows_now": len(rows), "bytes": size}
