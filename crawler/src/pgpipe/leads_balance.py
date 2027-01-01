"""Keep hiring contacts balanced between the US, India and Europe.

    leads_balance report  [--snapshot S] [--leads leads.db]                  counts by region, before and after
    leads_balance plan    [--snapshot S] --region IN --out targets.tsv        who to read next, most open jobs first
    leads_balance load    [--snapshot S] --leads leads.db [--write]           dry-run unless --write
    leads_balance nightly [--max-minutes 15] [--write]                        reads the region that is behind; LEADS_BALANCE=1 only

The database address comes from LOCAL_DATABASE_URL. --snapshot reads a local SQLite copy instead (no database, no write).
Prints counts only: the repository and its logs are public.
"""
from __future__ import annotations

import argparse
import asyncio
import collections
import csv
import hashlib
import json
import os
import re
import sqlite3
import sys
import zlib
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from src.pgpipe import enrich_common as ec
from src.pgpipe import enrich_regions as er
from src.pgpipe import lead_region as lr
from src.pgpipe.enrich_india_web import _SCHEME, sector_from_name, tidy_name

EMPLOYERS = Path(__file__).resolve().parents[2] / "data" / "employer_list.csv"
MAX_CONTACTS, ROTATION_DAYS = 10, 30


@dataclass
class State:
    companies: dict[str, dict]        # slug -> name, domain, jobs{US,IN,EU}, shared, family, checked
    contacts: list[dict]              # id, slug, country, regions, kind, source, n, evidence
    known: set[str]                   # key_hash of every stored address


def key_hash(slug: str, email: str) -> str:
    return hashlib.md5(f"{slug}|{email.lower()}".encode()).hexdigest()


def slugify(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


# ---------------------------------------------------------------- state
def snapshot_state(path: str) -> State:
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    companies = {r[0]: {"name": r[1], "domain": r[2], "jobs": {"US": r[3], "IN": r[4], "EU": r[5]}, "shared": r[6], "family": r[7], "checked": bool(r[8])}
                 for r in con.execute("select slug,name,domain,us,ind,eu,shared,families,checked from company")}
    contacts = []
    for slug, country, kind, source, tld, box, phone, n in con.execute(
            "select company_slug,country,kind,source,tld,mailbox,phone,n from contact_group"):
        # The copy holds hints, never an address: enough for the same rules.
        ev = lr.Evidence(email=f"hr{'.' + {'IN': 'india', 'EU': 'europe', 'US': 'usa'}[box] if box else ''}@x.{tld}" if tld else None,
                         phone="+91" + "0" * 10 if phone == "91" else None)
        contacts.append({"id": None, "slug": slug, "country": country or None, "regions": None, "kind": kind, "source": source, "n": n, "ev": ev})
    known = {r[0] for r in con.execute("select h from known")}
    con.close()
    return State(companies, contacts, known)


SQL_COMPANIES = """select c.slug, c.name, coalesce(nullif(c.domain,''), c.website, '') d, {checked} checked,
    coalesce(h.us,0) us, coalesce(h.ind,0) ind, coalesce(h.eu,0) eu, coalesce(h.f,'') f,
    (select count(*) from crawler.company_contact x where x.company_slug=c.slug and x.contact_kind='shared' and x.email is not null) shared
  from crawler.company c left join (
    select company_slug, sum(open_jobs) filter (where country='US') us, sum(open_jobs) filter (where country='IN') ind,
      sum(open_jobs) filter (where country='EU') eu, (array_agg(role_family order by open_jobs desc))[1] f
    from crawler.company_hiring group by 1) h on h.company_slug=c.slug"""
SQL_CONTACTS = "select id, company_slug, country, {regions} regions, contact_kind, source, email, phone from crawler.company_contact"


async def pg_state(conn) -> tuple[State, bool]:
    """-> (state, True when sql_lead_region.sql has been applied)"""
    ready = await conn.fetchval("""select count(*) from information_schema.columns where table_schema='crawler' and
        (table_name, column_name) in (('company_contact','country_how'),('company_contact','regions'),('company','contacts_checked_at'))""") == 3
    companies = {r["slug"]: {"name": r["name"], "domain": ec.registrable(r["d"]) or "", "jobs": {"US": r["us"], "IN": r["ind"], "EU": r["eu"]},
                             "shared": r["shared"], "family": r["f"], "checked": r["checked"]}
                 for r in await conn.fetch(SQL_COMPANIES.format(
                     checked="coalesce(c.contacts_checked_at > now() - interval '60 days', false)" if ready else "false"))}
    contacts, known = [], set()
    for r in await conn.fetch(SQL_CONTACTS.format(regions="regions" if ready else "null::text[]")):
        contacts.append({"id": r["id"], "slug": r["company_slug"], "country": r["country"], "regions": r["regions"], "kind": r["contact_kind"],
                         "source": r["source"], "n": 1, "ev": lr.Evidence(email=r["email"], phone=r["phone"])})
        if r["email"]:
            known.add(key_hash(r["company_slug"], r["email"]))
    return State(companies, contacts, known), ready


# ---------------------------------------------------------------- pure steps
def resolve_unknown(state: State) -> list[dict]:
    """Region for every contact that has none. Contacts that stay unknown are left out."""
    out = []
    for c in state.contacts:
        if c["country"] or c["regions"]:
            continue
        co = state.companies.get(c["slug"], {})
        r = lr.resolve(lr.Evidence(email=c["ev"].email, phone=c["ev"].phone, site_domain=co.get("domain"), open_jobs=co.get("jobs", {})))
        if r.country or r.regions:
            out.append({"id": c["id"], "country": r.country, "regions": r.regions, "how": r.how, "kind": c["kind"], "n": c["n"], "contact": c})
    return out


def bucket(country: str | None, regions) -> str:
    return country or ("multi" if len(regions or ()) > 1 else "unknown")


def split(state: State, resolved: list[dict] = (), leads: list[dict] = ()) -> dict:
    fixed = {id(r["contact"]): r for r in resolved}
    out: dict = {k: collections.Counter() for k in ("US", "IN", "EU", "multi", "unknown")}
    for c in state.contacts:
        r = fixed.get(id(c), c)
        out[bucket(r["country"], r["regions"])][c["kind"]] += c["n"]
    for x in leads:
        out[bucket(x["country"], x["regions"])]["shared"] += 1
    return {k: {"shared": v["shared"], "personal": v["personal"], "total": sum(v.values())} for k, v in out.items()}


def reach(state: State, resolved: list[dict] = (), leads: list[dict] = ()) -> dict:
    """Contacts a visitor filtering by region would see: its own plus multi-country employers hiring there."""
    fixed, out = {id(r["contact"]): r for r in resolved}, collections.Counter()
    for c in state.contacts:
        r = fixed.get(id(c), c)
        for reg in {r["country"], *(r["regions"] or ())} - {None}:
            out[reg] += c["n"]
    for x in leads:
        out.update({x["country"], *x["regions"]} - {None})
    return dict(out)


def behind(counts: dict) -> str:
    """The region with the fewest contacts of its own; India first on a tie."""
    return min(("IN", "EU", "US"), key=lambda r: counts[r]["total"])


def read_employers(path: Path = EMPLOYERS) -> list[dict]:
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def plan(state: State, region: str, employers: list[dict], today: date | None = None) -> list[dict]:
    """Who to read, all without a hiring mailbox: companies hiring mostly in the region (most open jobs first), then
    the public employer list, then companies that hire more elsewhere. With `today`, a list employer is due once in
    ROTATION_DAYS."""
    rows = []
    for slug, c in state.companies.items():
        here = c["jobs"].get(region, 0)
        if not here or c["shared"] or c["checked"] or not c["domain"] or ec.blocked_domain(c["domain"]):
            continue
        rows.append((here < 0.5 * sum(c["jobs"].values()), -here, slug, c))
    rows.sort(key=lambda r: r[:3])
    out, elsewhere, used = [], [], set()
    for mostly_elsewhere, _, slug, c in rows:
        if c["domain"] not in used:
            used.add(c["domain"])
            (elsewhere if mostly_elsewhere else out).append(er.target(slug, c["name"], c["domain"], region, (c["family"] or "").split(",")[0], *(c["jobs"][r] for r in lr.REGIONS)))
    by_domain = {c["domain"]: s for s, c in state.companies.items() if c["domain"]}
    for e in employers:
        if e["region"] != region or e["domain"] in used:
            continue
        if today and zlib.crc32(e["domain"].encode()) % ROTATION_DAYS != today.toordinal() % ROTATION_DAYS:
            continue
        slug = by_domain.get(e["domain"])
        if slug is None:
            slug = slugify(e["name"])
            if (old := state.companies.get(slug)) and old["domain"] and old["domain"] != e["domain"]:
                slug += "-" + region.lower()             # another company already has this name
        elif state.companies[slug]["shared"]:
            continue
        jobs = state.companies.get(slug, {}).get("jobs", {})
        used.add(e["domain"])
        out.append(er.target(slug, e["name"], e["domain"], region, e["family"], *(jobs.get(r, 0) for r in lr.REGIONS), "employer_list"))
    return out + elsewhere


def read_leads(con: sqlite3.Connection) -> list[dict]:
    con.row_factory = sqlite3.Row
    out, sectors = [], {}
    if con.execute("select 1 from sqlite_master where name='employer'").fetchone():
        sectors = dict(map(tuple, con.execute("select domain, sector from employer")))
    for r in con.execute("select * from lead order by confidence desc, seen_at"):
        d = dict(r)
        d["regions"] = tuple(filter(None, (d["regions"] or "").split(",")))
        d["sector"] = sectors.get(d["domain"])
        if d["origin"] == "web_index":
            d["company"] = tidy_name(d["company"])
            if d["sector"] != "education" and (named := sector_from_name(d["company"])):
                d["sector"], d["family"] = named
        out.append(d)
    return out


def prepare(state: State, leads: list[dict]) -> tuple[list[dict], list[dict], dict]:
    """-> (contacts to add, companies to add, why others were left out)"""
    skip, add, new = collections.Counter(), [], {}
    have = collections.Counter()
    for c in state.contacts:
        have[c["slug"]] += c["n"]
    seen, by_domain = set(), {c["domain"]: s for s, c in state.companies.items() if c["domain"]}
    for x in leads:
        if x["company_slug"] not in state.companies:         # the same employer under a slug we already have
            known = by_domain.get(x["domain"]) or by_domain.get(ec.registrable(x["email"].split("@")[1]))
            x = {**x, "company_slug": known or x["company_slug"]}
        k = key_hash(x["company_slug"], x["email"])
        local = x["email"].split("@")[0]
        if x["origin"] == "web_index" and _SCHEME.search(x["company"]):
            skip["looks like a government scheme"] += 1
        elif x["mx"] != 1:
            skip["domain takes no mail or not verified"] += 1
        elif k in state.known or k in seen or x["email"] in seen:
            skip["already stored"] += 1
        elif not x["source_url"] or not er.is_shared_mailbox(local, er.brand_of(x["email"].split("@")[1])):
            skip["not a role mailbox"] += 1
        elif have[x["company_slug"]] >= MAX_CONTACTS:
            skip["company full"] += 1
        elif x["company_slug"] not in state.companies and x["origin"] == "company":
            skip["company gone"] += 1
        else:
            seen |= {k, x["email"]}
            have[x["company_slug"]] += 1
            add.append(x)
            if x["company_slug"] not in state.companies:
                new[x["company_slug"]] = {"slug": x["company_slug"], "name": x["company"], "domain": x["domain"]}
    return add, list(new.values()), dict(skip)


# ---------------------------------------------------------------- write (owner-approved only)
SQL_COMPANY = """insert into crawler.company (slug,name,website,domain,company_type) values ($1,$2,$3,$4,'unknown') on conflict (slug) do nothing"""
SQL_LEAD = """insert into crawler.company_contact (company_slug,email,contact_kind,hr_role,country,regions,country_how,source,source_url,
    confidence,seen_at,company_hires_for) values ($1,$2,'shared',$3,$4,$5,$6,$7,$8,$9,$10,$11)
    on conflict (company_slug,email) where email is not null do update set seen_at=excluded.seen_at,
    country=coalesce(company_contact.country,excluded.country), regions=coalesce(company_contact.regions,excluded.regions),
    country_how=coalesce(company_contact.country_how,excluded.country_how)"""
SQL_REGION = """update crawler.company_contact set country=$2, regions=$3, country_how=$4 where id=$1 and country is null and regions is null"""
SQL_STATED = """update crawler.company_contact set regions=array[country], country_how='source' where country is not null and regions is null"""


async def write(conn, resolved: list[dict], add: list[dict], new: list[dict]) -> None:
    size = await conn.fetchval("select pg_database_size(current_database())") / 1e6
    if size > int(os.environ.get("MAX_DB_MB", "420")):
        raise SystemExit("database over size limit; nothing loaded")
    async with conn.transaction():
        await conn.executemany(SQL_COMPANY, [(c["slug"], c["name"], f"https://{c['domain']}/", c["domain"]) for c in new])
        await conn.executemany(SQL_REGION, [(r["id"], r["country"], list(r["regions"]), r["how"]) for r in resolved])
        await conn.execute(SQL_STATED)
        await conn.executemany(SQL_LEAD, [
            (x["company_slug"], x["email"], x["hr_role"], x["country"], list(x["regions"]) or None, x["country_how"], x["source"], x["source_url"],
             x["confidence"], date.fromisoformat(x["seen_at"][:10]), [x["family"]] if x["family"] and x["family"] != "other" else None) for x in add])


def summary(state: State, leads: list[dict]) -> tuple[dict, list, list, list]:
    resolved = resolve_unknown(state)
    add, new, skipped = prepare(state, leads)
    count = collections.Counter
    return {
        "before": split(state),
        "after_country_fix": split(state, resolved),
        "after_load": split(state, resolved, add),
        "after_load_with_multi": reach(state, resolved, add),
        "country_fixed_by": dict(sum((count({r["how"]: r["n"]}) for r in resolved), count())),
        "contacts_to_add": len(add), "companies_to_add": len(new), "left_out": skipped,
        "add_by_region": dict(count(bucket(x["country"], x["regions"]) for x in add)),
        "add_by_source": dict(count(x["source"] for x in add)),
        "add_by_origin": dict(count(x["origin"] for x in add)),
        "add_region_by": dict(count(x["country_how"] for x in add)),
        "add_by_sector": dict(count(x["sector"] for x in add if x.get("sector")).most_common()),
        "add_by_profession": {r: dict(count(x["family"] or "none" for x in add if x["country"] == r).most_common()) for r in ("IN", "EU")},
    }, resolved, add, new


async def nightly(conn, max_minutes: float, do_write: bool) -> dict:
    state, ready = await pg_state(conn)
    if do_write and not ready:
        raise SystemExit("run sql_lead_region.sql first")
    region = behind(split(state, resolve_unknown(state)))
    todo = plan(state, region, read_employers(), date.today())
    con = er.open_out(":memory:")
    try:
        crawl = await er.run_sites(todo, con, max_minutes)
        report, resolved, add, new = summary(state, read_leads(con))
        visited = [r[0] for r in con.execute("select key from visited")]
    finally:
        con.close()
    if do_write:
        await write(conn, resolved, add, new)
        await conn.execute("update crawler.company set contacts_checked_at=now() where domain=any($1::text[])", visited)
    return {"region": region, "written": do_write, "crawl": crawl, **report}


async def _main(a) -> dict:
    conn = None
    if a.cmd == "nightly" and os.environ.get("LEADS_BALANCE") != "1":
        return {"off": "LEADS_BALANCE is not 1"}
    if getattr(a, "snapshot", None):
        if getattr(a, "write", False):
            raise SystemExit("--write needs the database, not a snapshot")
        state, ready = snapshot_state(a.snapshot), False
    else:
        import asyncpg
        conn = await asyncpg.connect(os.environ["LOCAL_DATABASE_URL"], statement_cache_size=0, timeout=30, command_timeout=300)
    try:
        if a.cmd == "nightly":
            return await nightly(conn, a.max_minutes, a.write)
        if conn:
            state, ready = await pg_state(conn)
        if a.cmd == "plan":
            rows = plan(state, a.region, read_employers())
            with open(a.out, "w", encoding="utf-8", newline="\n") as f:
                for t in rows:
                    f.write("\t".join(map(str, (t["slug"], t["name"].replace("\t", " "), t["domain"], t["region"], t["family"],
                                                *(t["jobs"][r] for r in lr.REGIONS), t["origin"]))) + "\n")
            return {"region": a.region, "targets": dict(collections.Counter(t["origin"] for t in rows))}
        leads = []
        if a.leads:
            for path in a.leads:
                con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
                leads += read_leads(con)
                con.close()
        report, resolved, add, new = summary(state, leads)
        if a.cmd == "load" and a.write:
            if not ready:
                raise SystemExit("run sql_lead_region.sql first")
            await write(conn, resolved, add, new)
        return {"written": a.cmd == "load" and a.write, "behind": behind(report["after_load"]), **report}
    finally:
        if conn:
            await conn.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("report", "load", "plan"):
        p = sub.add_parser(name)
        p.add_argument("--snapshot")
        p.add_argument("--leads", nargs="+", required=name == "load")
    sub.choices["load"].add_argument("--write", action="store_true")
    sub.choices["plan"].add_argument("--region", choices=["IN", "EU", "US"], required=True)
    sub.choices["plan"].add_argument("--out", required=True)
    p = sub.add_parser("nightly")
    p.add_argument("--max-minutes", type=float, default=15)
    p.add_argument("--write", action="store_true")
    a = ap.parse_args()
    try:
        print(json.dumps(asyncio.run(_main(a)), indent=1))
    except Exception as exc:  # database messages can contain row values
        print(f"leads_balance failed: {type(exc).__name__}", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
