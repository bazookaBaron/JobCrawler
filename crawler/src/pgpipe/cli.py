"""`jobs` CLI — Postgres-only, Redis-free crawl pipeline.

    jobs migrate                 apply the compact schema (idempotent)
    jobs purge                   TRUNCATE job_posting + reset crawl_queue (clean re-scrape)
    jobs sync                    data/*.csv -> <schema>.company / job_board
    jobs run [--minutes N]       one bounded crawl pass (default 20): reclaim ->
                 [--shard I/N]   enqueue -> crawl (country gate IN/US, seniority-tag) ->
                 [--no-cleanup]  close-stale -> hard-delete (RETAIN_DAYS / MAX_POSTING_AGE_DAYS) -> prune.
                                 --shard crawls only 1/N of the boards (matrix jobs);
                                 --no-cleanup skips the last three (use `jobs finalize`)
    jobs finalize                close-stale + hard-delete (guarded) + prune, once, after all shards
    jobs import-boards --from-sqlite PATH [--json DIR] [--statuses ok] [--dry-run]
                                 map another crawler's boards into job_board (origin='autoapply')
    jobs linkedin [--max-pages N] [--limit-queries N] [--minutes M]
                                 LinkedIn guest search (signed-out) -> source='linkedin' rows
    jobs db-size                 pg_database_size + per-table sizes (MAX_DB_MB guard)
    jobs close-stale [--days N]  status='closed' for postings unseen N days (def 1)
    jobs prune [--cap N]         keep newest N postings per company (def 400)
    jobs hard-delete [--days N]  DELETE postings unseen N days (def RETAIN_DAYS=3) or past the age cap;
                                  no-op unless a crawl_run in the last 24h had boards_ok > 0
    jobs crawl-health            exit 0 if a crawl_run in the last 24h had boards_ok > 0, else 1
    jobs reclassify [--all] [--enforce] [--dry-run]   role_family backfill + apply pool rules
    jobs backfill-posted-at      one-time: parse date_posted -> posted_at for
                                  open rows that predate the column
    jobs freshness               exit 1 when open tech/product postings posted in the last 7d
                                  < FRESHNESS_MIN (default 2000) or no healthy crawl_run in 26h
    jobs watchdog [--active]     decide whether crawl-jobs must be dispatched (no healthy
                                  crawl_run in 26h and no run --active); writes
                                  dispatch=true|false to $GITHUB_OUTPUT; always exits 0
    jobs enrich-domains [--limit N] [--max-minutes M] [--max-requests R] [--dry-run]
                                 discover official domains for companies with open postings but no
                                 domain/logo (job-url hosts, then verified name/slug guesses)
    jobs run / jobs linkedin --index-out FILE
                                 also write every US/IN/EU posting of ANY role to a local shard
                                 file for the all-roles index (default: $JOB_INDEX_OUT, off if empty)
    jobs index-upload-shard --file FILE --label NAME
    jobs market-totals --dir DIR [--dry-run] [--unmapped-out FILE]
                                 daily market totals (public.market_*) from a merged work folder
    jobs market-backfill [--dry-run]  weekly history (public.market_past) from report_weekly
    jobs index-fetch --dir DIR   previous index + this run's shard files from the private release
    jobs index-merge --dir DIR   carry-over + 60% guard -> SQLite/FTS5 + manifest in DIR/out
    jobs index-publish --dir DIR upload the index, then the manifest; keep the newest 3
                                 (all index-* commands do nothing unless JOB_INDEX_REPO and
                                  JOB_INDEX_TOKEN are set; index-merge needs neither)
    jobs search-build --dir DIR [--sample-out FILE]
                                 the public jobs search file from a merged work folder, into
                                 DIR/search-out (60% guard in total and per region)
    jobs search-publish --dir DIR  upload it, then search-manifest.json; keep the newest 3
    jobs stats                   row counts

Clean re-scrape:  jobs migrate && jobs purge && jobs sync && jobs run --minutes 20

Entry point: `jobs = "src.pgpipe.cli:main"` in pyproject.toml.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import sys

from datetime import datetime, timezone
from pathlib import Path

from src.pgpipe import (
    board_import, cleanup, csv_sync, job_index, linkedin_source, queue as pg_queue, reliability,
)
from src.pgpipe.config import DATA_DIR, settings
from src.pgpipe.db import apply_schema, connect
from src.pgpipe.posted_at import parse_posted_at
from src.pgpipe.runner import run as run_pass


def _p(obj: object) -> None:
    print(json.dumps(obj, indent=2, default=str))


async def _cmd_migrate() -> int:
    pool = await connect()
    try:
        await apply_schema(pool)
        _p({"migrate": "ok", "schema": settings.validated_schema()})
    finally:
        await pool.close()
    return 0


async def _cmd_purge() -> int:
    """Wipe all postings + queue for a clean re-scrape. Boards/companies stay."""
    schema = settings.validated_schema()
    pool = await connect()
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                f'TRUNCATE {schema}.job_posting RESTART IDENTITY;'
                f'TRUNCATE {schema}.crawl_queue RESTART IDENTITY;'
            )
        _p({"purge": "ok", "truncated": ["job_posting", "crawl_queue"]})
    finally:
        await pool.close()
    return 0


async def _cmd_sync() -> int:
    pool = await connect()
    try:
        await apply_schema(pool)  # safe: idempotent, keeps `sync` usable standalone
        res = await csv_sync.sync(pool)
        res["boards_retried_after_404"] = await pg_queue.retry_gone_once(pool)
        _p({"sync": res})
    finally:
        await pool.close()
    return 0


async def _cmd_run(minutes: float, shard_raw: str | None, cleanup_after: bool,
                   index_out: str | None = None) -> int:
    shard = pg_queue.parse_shard(shard_raw)
    if shard and settings.shard_stagger_seconds > 0:
        await asyncio.sleep(shard[0] * settings.shard_stagger_seconds)
    index = job_index.IndexWriter(index_out) if index_out else None
    pool = await connect()
    try:
        summary = await run_pass(
            pool, time_budget_seconds=minutes * 60.0, shard=shard, cleanup_after=cleanup_after,
            index=index,
        )
    finally:
        if index:
            index.close()
        await pool.close()
    if index:
        summary["job_index"] = index.summary()
    _p(summary)
    # fail loudly if the whole pass produced nothing but errors
    if summary["boards_attempted"] and summary["boards_ok"] == 0:
        print("ERROR: every board failed this pass", file=sys.stderr)
        return 1
    return 0


async def _cmd_finalize() -> int:
    """Retention + cap, run once after every crawl shard has finished."""
    pool = await connect()
    try:
        closed = await cleanup.close_stale(pool)
        healthy = await cleanup.crawl_healthy(pool)            # no healthy crawl in 24h -> no hard-delete
        deleted = await cleanup.hard_delete_stale(pool)
        pruned = await cleanup.prune_per_company(pool)
        # re-run the (strict, webapp-aligned) role classifier on every row; only
        # changed verdicts are written. Then legacy 'other'/NULL country rows get
        # the US/IN/EU classifier again before enforce_mix drops what is left.
        reclassified = await cleanup.reclassify(pool, only_null=False)
        recountried = await cleanup.reclassify_country(pool)
        mix = await cleanup.enforce_mix(pool)                  # non-tech / other-country drop + per-country ceilings
        purged = await pg_queue.purge_finished(pool)
    finally:
        await pool.close()
    _p({"finalize": "ok", "closed": closed, "deleted_old": deleted,
        "hard_delete_skipped": not healthy, "pruned": pruned,
        "reclassified": reclassified, "recountried": recountried, "mix": mix,
        "queue_purged": purged})
    return 0


async def _cmd_import_boards(sqlite_path: str | None, json_dir: str | None,
                             statuses: str, dry_run: bool) -> int:
    sources: list[dict] = []
    if sqlite_path:
        sources += board_import.load_sqlite(
            sqlite_path, tuple(x.strip() for x in statuses.split(",") if x.strip())
        )
    if json_dir:
        sources += board_import.load_json_dir(json_dir)
    mapped, skipped = board_import.map_all(sources)
    pool = await connect()
    try:
        await apply_schema(pool)
        res = await board_import.import_boards(pool, mapped, dry_run=dry_run)
    finally:
        await pool.close()
    _p({"source_rows": len(sources), "skipped_in_mapping": dict(skipped), **res})
    return 0


async def _cmd_linkedin(max_pages: int, limit_queries: int | None, minutes: float | None,
                        window_hours: float, index_out: str | None = None) -> int:
    queries = linkedin_source.QUERIES[:limit_queries] if limit_queries else None
    locations = ("India",) if limit_queries else None
    index = job_index.IndexWriter(index_out) if index_out else None
    pool = await connect()
    try:
        summary = await linkedin_source.run_linkedin(
            pool, queries=queries, locations=locations, max_pages=max_pages, window_hours=window_hours,
            time_budget_s=(minutes * 60.0) if minutes else None, index=index,
        )
    finally:
        if index:
            index.close()
        await pool.close()
    if index:
        summary["job_index"] = index.summary()
    _p(summary)
    return 0


async def _cmd_reclassify(all_rows: bool, enforce: bool, dry_run: bool) -> int:
    """Backfill role_family/role_category + country (and optionally apply the
    pool rules now: drop non-tech / non-US-IN-EU rows, trim countries above
    their COUNTRY_CEILINGS)."""
    pool = await connect()
    try:
        await apply_schema(pool)
        out: dict = {"before": await cleanup.mix_counts(pool)}
        if not dry_run:
            out["reclassified"] = await cleanup.reclassify(pool, only_null=not all_rows)
            out["recountried"] = await cleanup.reclassify_country(pool)
        if enforce:
            out["enforce"] = await cleanup.enforce_mix(pool, dry_run=dry_run)
        out["after"] = await cleanup.mix_counts(pool)
    finally:
        await pool.close()
    _p(out)
    return 0


async def _cmd_db_size() -> int:
    pool = await connect()
    try:
        schema = settings.validated_schema()
        size = await pool.fetchval("SELECT pg_database_size(current_database())")
        tables = {}
        for t in ("job_posting", "crawl_queue", "job_board", "company"):
            tables[t] = {
                "bytes": await pool.fetchval(f"SELECT pg_total_relation_size('{schema}.{t}')"),
                "rows": await pool.fetchval(f"SELECT count(*) FROM {schema}.{t}"),
            }
    finally:
        await pool.close()
    _p({"db_mb": round(size / 1048576, 1), "max_db_mb": settings.max_db_mb, "tables": tables})
    return 0


async def _cmd_close_stale(days: int | None) -> int:
    pool = await connect()
    try:
        n = await cleanup.close_stale(pool, days)
    finally:
        await pool.close()
    _p({"closed": n, "days": days or settings.close_after_days})
    return 0


async def _cmd_prune(cap: int | None) -> int:
    pool = await connect()
    try:
        n = await cleanup.prune_per_company(pool, cap)
    finally:
        await pool.close()
    _p({"pruned": n, "cap": cap or settings.per_company_cap})
    return 0


async def _cmd_hard_delete(days: int | None) -> int:
    pool = await connect()
    try:
        healthy = await cleanup.crawl_healthy(pool)
        n = await cleanup.hard_delete_stale(pool, days)
    finally:
        await pool.close()
    _p({"hard_deleted": n, "days": days or settings.retain_days, "skipped_no_healthy_crawl": not healthy})
    return 0


async def _cmd_crawl_health() -> int:
    """Exit 0 when a crawl_run in the last 24h had boards_ok > 0, else 1 (CI gate for deletes)."""
    pool = await connect()
    try:
        healthy = await cleanup.crawl_healthy(pool)
    finally:
        await pool.close()
    _p({"crawl_healthy_24h": healthy})
    return 0 if healthy else 1


async def _cmd_freshness() -> int:
    """Exit 1 (GitHub emails the owner) when supply is stale or the crawl is down."""
    pool = await connect()
    try:
        healthy = await cleanup.crawl_healthy(pool, reliability.HEALTHY_WINDOW_HOURS)
        fresh = int(await pool.fetchval(
            f"SELECT count(*) FROM job_posting WHERE status = 'open' "
            f"AND role_family IN ('tech','product') "
            f"AND posted_at >= now() - interval '{reliability.FRESH_DAYS} days'"
        ) or 0)
    finally:
        await pool.close()
    res = reliability.evaluate_freshness(fresh, healthy, reliability.freshness_min_from_env())
    _p(res.as_dict())
    for prob in res.problems:
        print(f"::error::freshness: {prob}", file=sys.stderr)
    return 0 if res.ok else 1


async def _cmd_watchdog(run_active: bool) -> int:
    pool = await connect()
    try:
        healthy = await cleanup.crawl_healthy(pool, reliability.HEALTHY_WINDOW_HOURS)
    finally:
        await pool.close()
    dispatch, why = reliability.watchdog_should_dispatch(healthy, run_active)
    _p({"healthy_crawl_26h": healthy, "run_active": run_active, "dispatch": dispatch, "reason": why})
    out = os.environ.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a", encoding="utf8") as fh:
            fh.write(f"dispatch={'true' if dispatch else 'false'}\n")
    return 0


async def _cmd_backfill_posted_at() -> int:
    """One-time fix for rows that predate the posted_at column: parse the raw
    date_posted text (dateutil, same rules as ingest.py) for every open row
    that doesn't have a posted_at yet. Unlike country, this genuinely needs a
    backfill — date_posted text for currently-open postings goes back to
    2019, so 1-day churn alone won't correct it. Falls back to first_seen_at
    for anything unparseable, same as a fresh insert would."""
    pool = await connect()
    updated = fell_back = 0
    try:
        rows = await pool.fetch(
            "SELECT id, date_posted, first_seen_at FROM job_posting "
            "WHERE status = 'open' AND posted_at IS NULL"
        )
        batch = []
        for r in rows:
            parsed = parse_posted_at(r["date_posted"])
            if parsed is None:
                parsed = r["first_seen_at"] or datetime.now(timezone.utc)
                fell_back += 1
            batch.append((parsed, r["id"]))
        if batch:
            async with pool.acquire() as conn:
                await conn.executemany(
                    "UPDATE job_posting SET posted_at = $1 WHERE id = $2", batch
                )
            updated = len(batch)
    finally:
        await pool.close()
    _p({"backfill_posted_at": "ok", "rows_updated": updated, "fell_back_to_first_seen": fell_back})
    return 0


async def _cmd_enrich_domains(limit: int, max_minutes: float, max_requests: int,
                              concurrency: int, dry_run: bool) -> int:
    from src.pgpipe import domain_enrich
    pool = await connect()
    try:
        _p(await domain_enrich.enrich(pool, limit=limit, max_minutes=max_minutes,
                                      max_requests=max_requests, concurrency=concurrency,
                                      dry_run=dry_run))
    finally:
        await pool.close()
    return 0


async def _company_names() -> dict[str, str]:
    """slug -> display name: data/companies.csv, overlaid with crawler.company
    (one small read) when the database is configured and reachable."""
    names: dict[str, str] = {}
    try:
        with (DATA_DIR / "companies.csv").open(encoding="utf-8", newline="") as fh:
            names = {r["slug"]: r["name"] for r in csv.DictReader(fh) if r.get("name")}
        if settings.database_url:
            async with asyncio.timeout(90):
                pool = await connect()
                try:
                    names.update({r["slug"]: r["name"]
                                  for r in await pool.fetch("SELECT slug, name FROM company")})
                finally:
                    await pool.close()
    except Exception as exc:  # noqa: BLE001 - names are cosmetic; slugs are the fallback
        print(f"::warning::job-index: company names incomplete ({type(exc).__name__})", file=sys.stderr)
    return names


def _cmd_index(cmd: str, work: str | None = None, file: str | None = None,
               label: str | None = None) -> int:
    """index-* commands: exit 0 when switched off, 1 with an ::error:: on failure."""
    try:
        if cmd == "index-merge":
            _p(job_index.merge(Path(work), asyncio.run(_company_names())))
            return 0
        cfg = job_index.settings_from_env()
        if cfg is None:
            _p({cmd: "skipped", "reason": "JOB_INDEX_REPO / JOB_INDEX_TOKEN not set"})
            return 0
        store = job_index.ReleaseStore(cfg)
        if cmd == "index-upload-shard":
            _p(job_index.upload_shard(store, Path(file), label))
        elif cmd == "index-fetch":
            _p(job_index.fetch(store, Path(work)))
        else:
            _p(job_index.publish(store, Path(work)))
    except job_index.JobIndexError as exc:
        print(f"::error::job-index: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001 - type only: keep request details out of public logs
        print(f"::error::job-index: {cmd} failed: {type(exc).__name__}", file=sys.stderr)
        return 1
    return 0


def _cmd_search(cmd: str, work: str, sample_out: str | None = None) -> int:
    """search-build / search-publish. The index is already published when these run."""
    from src.pgpipe import search_index

    try:
        cfg = job_index.settings_from_env()
        store = job_index.ReleaseStore(cfg) if cfg else None
        if cmd == "search-build":
            _p({"search_file": search_index.build(Path(work), store)})
            if sample_out:            # job titles go to a local file, never to the (public) log
                search_index.write_sample(Path(work) / "search.sqlite", Path(sample_out))
        elif store is None:
            _p({cmd: "skipped", "reason": "JOB_INDEX_REPO / JOB_INDEX_TOKEN not set"})
        else:
            _p({"search_file": search_index.publish(store, Path(work))})
    except (job_index.JobIndexError, search_index.SearchIndexError) as exc:
        print(f"::error::search-file: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001 - type only: no job data in public logs
        print(f"::error::search-file: {cmd} failed: {type(exc).__name__}", file=sys.stderr)
        return 1
    return 0


async def _cmd_market_totals(work: str, dry_run: bool, unmapped_out: str | None) -> int:
    """Exit 0 also when the tables do not exist yet; 1 with an ::error:: on failure."""
    try:
        from src.pgpipe import market_totals

        totals = market_totals.build(Path(work))
        summary = totals.summary()
        if unmapped_out:          # job titles go to a local file, never to the (public) log
            Path(unmapped_out).write_text(
                "".join(f"{n}\t{t}\n" for t, n in totals.unmapped_titles), encoding="utf-8")
        if not dry_run:
            pool = await connect()
            try:
                async with pool.acquire() as conn:
                    summary["written"] = await market_totals.write(conn, totals)
            finally:
                await pool.close()
        _p({"market_totals": summary})
    except Exception as exc:  # noqa: BLE001 - type only: no row data in public logs
        print(f"::error::market-totals failed: {type(exc).__name__}", file=sys.stderr)
        return 1
    return 0


async def _cmd_market_backfill(dry_run: bool) -> int:
    try:
        from src.pgpipe import market_past

        pool = await connect()
        try:
            async with pool.acquire() as conn:
                _p({"market_backfill": await market_past.backfill(conn, dry_run=dry_run)})
        finally:
            await pool.close()
    except Exception as exc:  # noqa: BLE001 - type only: no row data in public logs
        print(f"::error::market-backfill failed: {type(exc).__name__}", file=sys.stderr)
        return 1
    return 0


async def _cmd_stats() -> int:
    pool = await connect()
    try:
        rows = {
            "schema": settings.validated_schema(),
            "companies": await pool.fetchval("SELECT count(*) FROM company"),
            "boards_enabled": await pool.fetchval(
                "SELECT count(*) FROM job_board WHERE is_enabled"),
            "boards_disabled": await pool.fetchval(
                "SELECT count(*) FROM job_board WHERE NOT is_enabled"),
            "queue_pending": await pool.fetchval(
                "SELECT count(*) FROM crawl_queue WHERE status='pending'"),
            "queue_error": await pool.fetchval(
                "SELECT count(*) FROM crawl_queue WHERE status='error'"),
            "postings_open": await pool.fetchval(
                "SELECT count(*) FROM job_posting WHERE status='open'"),
            "postings_closed": await pool.fetchval(
                "SELECT count(*) FROM job_posting WHERE status='closed'"),
            "postings_total": await pool.fetchval("SELECT count(*) FROM job_posting"),
            "companies_with_jobs": await pool.fetchval(
                "SELECT count(DISTINCT company_slug) FROM job_posting"),
        }
    finally:
        await pool.close()
    _p(rows)
    return 0


def main() -> None:
    ap = argparse.ArgumentParser(prog="jobs", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("migrate")
    sub.add_parser("purge")
    sub.add_parser("sync")
    rp = sub.add_parser("run")
    rp.add_argument("--minutes", type=float, default=20.0)
    rp.add_argument("--shard", default=None, help="I/N: crawl only shard I of N (0-based)")
    rp.add_argument("--no-cleanup", action="store_true",
                    help="skip close-stale / hard-delete / prune (use `jobs finalize`)")
    sub.add_parser("finalize")
    index_out = os.environ.get("JOB_INDEX_OUT", "").strip() or None
    rp.add_argument("--index-out", default=index_out, help="all-roles index shard file (default $JOB_INDEX_OUT)")
    ip = sub.add_parser("import-boards")
    ip.add_argument("--from-sqlite", default=None)
    ip.add_argument("--json", default=None, help="directory holding companies/top_companies/watchlist.json")
    ip.add_argument("--statuses", default="ok")
    ip.add_argument("--dry-run", action="store_true")
    lp = sub.add_parser("linkedin")
    lp.add_argument("--max-pages", type=int, default=6)
    lp.add_argument("--limit-queries", type=int, default=None)
    lp.add_argument("--minutes", type=float, default=None)
    lp.add_argument("--window-hours", type=float, default=24.0)
    lp.add_argument("--index-out", default=index_out, help="all-roles index shard file (default $JOB_INDEX_OUT)")
    up = sub.add_parser("index-upload-shard")
    up.add_argument("--file", required=True)
    up.add_argument("--label", required=True)
    for name in ("index-fetch", "index-merge", "index-publish"):
        sub.add_parser(name).add_argument("--dir", required=True)
    sb = sub.add_parser("search-build", help="the public jobs search file")
    sb.add_argument("--dir", required=True)
    sb.add_argument("--sample-out", help="local file: 300 random jobs with labels, to check by hand")
    sub.add_parser("search-publish").add_argument("--dir", required=True)
    mt = sub.add_parser("market-totals", help="daily market totals from a merged index work folder")
    mt.add_argument("--dir", required=True)
    mt.add_argument("--dry-run", action="store_true", help="counts only, no database")
    mt.add_argument("--unmapped-out", help="local file for the top 30 titles without a role")
    sub.add_parser("market-backfill", help="weekly history from the market report").add_argument(
        "--dry-run", action="store_true", help="counts only, nothing written")
    sub.add_parser("db-size")
    cp = sub.add_parser("close-stale")
    cp.add_argument("--days", type=int, default=None)
    pp = sub.add_parser("prune")
    pp.add_argument("--cap", type=int, default=None)
    hp = sub.add_parser("hard-delete")
    hp.add_argument("--days", type=int, default=None)
    rc_p = sub.add_parser("reclassify")
    rc_p.add_argument("--all", action="store_true", help="re-classify every row, not only NULL role_family")
    rc_p.add_argument("--enforce", action="store_true", help="also drop other-role / non IN-US rows and trim caps")
    rc_p.add_argument("--dry-run", action="store_true", help="with --enforce: count only, change nothing")
    sub.add_parser("crawl-health")
    sub.add_parser("backfill-posted-at")
    sub.add_parser("freshness")
    wd = sub.add_parser("watchdog")
    wd.add_argument("--active", action="store_true",
                    help="a crawl-jobs run is already queued / in progress")
    ed = sub.add_parser("enrich-domains")
    ed.add_argument("--limit", type=int, default=800)
    ed.add_argument("--max-minutes", type=float, default=20.0)
    ed.add_argument("--max-requests", type=int, default=8000)
    ed.add_argument("--concurrency", type=int, default=10)
    ed.add_argument("--dry-run", action="store_true")
    sub.add_parser("stats")

    args = ap.parse_args()
    if args.cmd == "migrate":
        rc = asyncio.run(_cmd_migrate())
    elif args.cmd == "purge":
        rc = asyncio.run(_cmd_purge())
    elif args.cmd == "sync":
        rc = asyncio.run(_cmd_sync())
    elif args.cmd == "run":
        rc = asyncio.run(_cmd_run(args.minutes, args.shard, not args.no_cleanup, args.index_out))
    elif args.cmd == "finalize":
        rc = asyncio.run(_cmd_finalize())
    elif args.cmd == "import-boards":
        rc = asyncio.run(_cmd_import_boards(args.from_sqlite, args.json, args.statuses, args.dry_run))
    elif args.cmd == "linkedin":
        rc = asyncio.run(_cmd_linkedin(args.max_pages, args.limit_queries, args.minutes, args.window_hours,
                                       args.index_out))
    elif args.cmd == "db-size":
        rc = asyncio.run(_cmd_db_size())
    elif args.cmd == "close-stale":
        rc = asyncio.run(_cmd_close_stale(args.days))
    elif args.cmd == "prune":
        rc = asyncio.run(_cmd_prune(args.cap))
    elif args.cmd == "hard-delete":
        rc = asyncio.run(_cmd_hard_delete(args.days))
    elif args.cmd == "reclassify":
        rc = asyncio.run(_cmd_reclassify(args.all, args.enforce, args.dry_run))
    elif args.cmd == "crawl-health":
        rc = asyncio.run(_cmd_crawl_health())
    elif args.cmd == "backfill-posted-at":
        rc = asyncio.run(_cmd_backfill_posted_at())
    elif args.cmd == "freshness":
        rc = asyncio.run(_cmd_freshness())
    elif args.cmd == "watchdog":
        rc = asyncio.run(_cmd_watchdog(args.active))
    elif args.cmd == "enrich-domains":
        rc = asyncio.run(_cmd_enrich_domains(args.limit, args.max_minutes, args.max_requests,
                                             min(max(args.concurrency, 1), 20), args.dry_run))
    elif args.cmd == "index-upload-shard":
        rc = _cmd_index(args.cmd, file=args.file, label=args.label)
    elif args.cmd in ("index-fetch", "index-merge", "index-publish"):
        rc = _cmd_index(args.cmd, work=args.dir)
    elif args.cmd in ("search-build", "search-publish"):
        rc = _cmd_search(args.cmd, args.dir, getattr(args, "sample_out", None))
    elif args.cmd == "market-totals":
        rc = asyncio.run(_cmd_market_totals(args.dir, args.dry_run, args.unmapped_out))
    elif args.cmd == "market-backfill":
        rc = asyncio.run(_cmd_market_backfill(args.dry_run))
    elif args.cmd == "stats":
        rc = asyncio.run(_cmd_stats())
    else:  # pragma: no cover
        ap.error(f"unknown command {args.cmd!r}")
        rc = 2
    sys.exit(rc)


if __name__ == "__main__":
    main()
