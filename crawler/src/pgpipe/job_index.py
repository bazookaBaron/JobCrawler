"""All-roles job index: every crawled US/IN/EU posting (not only tech) in one
SQLite file attached to a GitHub Release. Nothing here writes to Postgres.

    crawl shard --IndexWriter--> shard file --upload_shard--> temporary release asset
    finalize:   fetch (previous index + this run's shards) -> merge -> publish

Why temporary release assets and not workflow artifacts: this repository is
public, so its artifacts can be downloaded by any signed-in user. The release
lives in the PRIVATE repository JOB_INDEX_REPO, so nothing needs encrypting.

Off unless JOB_INDEX_REPO and JOB_INDEX_TOKEN are both set. The token is only
ever sent as a header to api.github.com / uploads.github.com and is never logged.
To start over (e.g. after a real drop below the 60% guard) delete the release.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import shutil
import sqlite3
import sys
import time
import zlib
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import httpx

from src.pgpipe.posted_at import only_at_least

SCHEMA_VERSION = 1
TAG = "job-index"
MANIFEST = "manifest.json"
MANIFEST_NEXT = "manifest.next.json"
KEEP_INDEXES = 3
CARRY_SECONDS = 3 * 86400        # rows of a board that did not answer live this long
MIN_KEEP_RATIO = 0.60            # refuse an index smaller than this share of the last one
FLUSH_EVERY_BOARDS = 25

_API = "https://api.github.com"
_UPLOADS = "https://uploads.github.com"
_REPO_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9._-]+$")
_INDEX_RE = re.compile(r"^index-\d{8}T\d{4}Z\.sqlite\.gz$")
_SHARD_RE = re.compile(r"^shard-[A-Za-z0-9_.-]+\.jsonl\.gz$")
_LABEL_RE = re.compile(r"^[A-Za-z0-9_]+$")


class JobIndexError(RuntimeError):
    """An index step failed; messages never contain the token."""


# --- shard file (written during the crawl) --------------------------------------

def _unix(dt: datetime | None) -> int | None:
    if dt is None:
        return None
    return int((dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp())


class IndexWriter:
    """Append-only gzip JSONL. One "job" line per posting (deduped by url), then
    one "board" line saying the board answered. `record_*` never raise: a board
    that could not be written simply counts as "did not answer" in the merge."""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)
        self.jobs = self.boards = self.errors = 0
        self._seen: set[str] = set()
        self._fh: gzip.GzipFile | None = None

    def record_board(self, board, records: Iterable[tuple], *, partial: bool = False,
                     facts: dict[str, dict] | None = None) -> None:
        """`records` are ingest._to_record tuples that passed the url, age and
        country checks. `partial` = the monitor truncated its list, so a posting
        missing from it may still be open. `facts` (url -> job_facts) is optional."""
        try:
            self._record_board(board, records, partial, facts)
        except Exception as exc:  # noqa: BLE001 - the index must never fail a crawl
            self._failed(exc)

    def record_rows(self, rows: Iterable[dict], source: str) -> None:
        """Rows that belong to no board (LinkedIn search results)."""
        try:
            now = int(time.time())
            self._write([
                {"url": r["url"], "title": r["title"], "company_slug": r["company_slug"],
                 "company": r["company_name"], "location": r["location"], "country": r["country"],
                 "source": source, "external_id": r["external_id"], "seniority": r["seniority"],
                 "role_family": r["role_family"], "posted_at": _unix(r["posted_at"]), "seen": now}
                for r in rows
            ])
        except Exception as exc:  # noqa: BLE001
            self._failed(exc)

    def close(self) -> None:
        try:
            if self._fh is None:
                self._write([])      # a run with no boards still leaves a valid file
            if self._fh is not None:
                self._fh.close()
        except Exception as exc:  # noqa: BLE001
            self._failed(exc)

    def summary(self) -> dict[str, int]:
        return {"jobs": self.jobs, "boards": self.boards, "errors": self.errors}

    def _record_board(self, board, records: Iterable[tuple], partial: bool,
                      facts: dict[str, dict] | None = None) -> None:
        now = int(time.time())
        slug = board["board_slug"]
        records = list(records)
        records = list(records)
        jobs = [
            {"url": r[4], "title": r[5], "company_slug": r[0], "location": r[7], "country": r[14],
             "source": r[2], "external_id": r[3], "seniority": r[13], "role_family": r[16],
             "posted_at": _unix(r[15]), "seen": now, "board": slug}
            for r in records
        ]
        for j, r in zip(jobs, records, strict=True):
            if only_at_least(r[12]):     # r[12]=the source's own words, e.g. "Posted 30+ Days Ago"
                j["posted_before"], j["posted_at"] = j["posted_at"], None
            if facts and facts.get(j["url"]):
                j["f"] = facts[j["url"]]
        if os.environ.get("SEARCH_FILE", "").strip() == "1":
            _add_search_extras(jobs, records)
        self._write(jobs, {"board_slug": slug, "board_url": board["board_url"], "partial": partial})
        self.boards += 1
        if self.boards % FLUSH_EVERY_BOARDS == 0 and self._fh is not None:
            self._fh.flush()         # a killed runner loses at most the last few boards

    def _write(self, jobs: list[dict], board: dict | None = None) -> None:
        fresh = {j["url"]: j for j in jobs if j["title"] and j["url"] not in self._seen}
        lines = [*fresh.values(), *([board] if board else [])]
        data = "".join(json.dumps(x, ensure_ascii=False, separators=(",", ":"), default=str) + "\n"
                       for x in lines)
        if self._fh is None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._fh = gzip.open(self.path, "wb", compresslevel=6)
        self._fh.write(data.encode("utf-8", "replace"))
        self._seen.update(fresh)
        self.jobs += len(fresh)

    def _failed(self, exc: Exception) -> None:
        self.errors += 1
        if self.errors <= 3:
            print(f"[job-index] writer error (crawl continues): {type(exc).__name__}: {exc}",
                  file=sys.stderr, flush=True)


def _add_search_extras(jobs: list[dict], records: list[tuple]) -> None:
    """Off by default. What only the public search file needs, as "x"; the merge ignores it."""
    try:
        from src.pgpipe.search_index import extras_of  # imports this module

        for job, record in zip(jobs, records, strict=True):
            extra = extras_of(record)
            if extra:
                job["x"] = extra
    except Exception as exc:  # noqa: BLE001 - never lose a board over this
        print(f"[search-file] extras skipped: {type(exc).__name__}", file=sys.stderr, flush=True)


def read_shard(path: Path) -> Iterator[dict]:
    """Yield lines; stop quietly at a cut-off gzip, skip malformed lines."""
    try:
        with gzip.open(path, "rt", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                try:
                    obj = json.loads(line)
                except ValueError:
                    continue
                if isinstance(obj, dict):
                    yield obj
    except (EOFError, zlib.error, gzip.BadGzipFile) as exc:
        print(f"[job-index] {path.name} is cut off ({type(exc).__name__}); using what was read",
              file=sys.stderr)


# --- merge ------------------------------------------------------------------------

_COLS = ("url", "title", "company_slug", "company", "location", "country", "source", "external_id",
         "seniority", "role_family", "posted_at", "first_seen", "last_seen", "board_slug", "board_url")

_DDL = """
CREATE TABLE jobs(
  id INTEGER PRIMARY KEY, url TEXT UNIQUE, title TEXT, company_slug TEXT, company TEXT,
  location TEXT, country TEXT, source TEXT, external_id TEXT, seniority TEXT, role_family TEXT,
  posted_at INTEGER, first_seen INTEGER, last_seen INTEGER, board_slug TEXT, board_url TEXT);
CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT);
CREATE VIRTUAL TABLE jobs_fts USING fts5(
  title, content='jobs', content_rowid='id', tokenize='unicode61');
"""


def _previous_facts(con: sqlite3.Connection) -> dict[str, str]:
    """url -> facts JSON of the previous index; {} when it has none."""
    try:
        return dict(con.execute("SELECT url, data FROM job_facts").fetchall())
    except sqlite3.Error:
        return {}


def _previous_before(con: sqlite3.Connection) -> dict[str, int]:
    try:
        return dict(con.execute("SELECT url, posted_before FROM job_posted_before").fetchall())
    except sqlite3.Error:
        return {}


FIRST_READ_MIN = 20


def _mark_first_read(rows: dict[str, dict], known: Counter) -> None:
    """Undated jobs of a board we read for the first time (or far more of it than before) are
    not new today: they were open already. They get posted_before = first_seen, so nobody
    counts thousands of old jobs as "last 24 hours". A few new ones on a known board stay as
    they are. LinkedIn searches only return fresh jobs, so they are left alone."""
    new: dict[str, list[dict]] = {}
    for r in rows.values():
        if r["posted_at"] is None and not r.get("posted_before") and not r.get("known") \
                and r["source"] != "linkedin":
            new.setdefault(r["board_slug"], []).append(r)
    for slug, jobs in new.items():
        if not known[slug] or len(jobs) > max(FIRST_READ_MIN, known[slug] // 2):
            for r in jobs:
                r["posted_before"] = r["first_seen"]


def merge_rows(shards: Iterable[Path], previous: Path | None, companies: dict[str, str],
               now: int, complete_out: set[str] | None = None) -> tuple[list[dict], dict[str, int]]:
    """Fresh rows + the previous rows allowed to stay. A previous row stays only
    if its board did not answer in full this run and it was seen < 3 days ago.
    An answer without a single posting counts as "not in full": a hiccup at the
    provider looks the same, and really closed jobs still leave after 3 days."""
    rows: dict[str, dict] = {}
    answered: set[str] = set()
    listed: set[str] = set()         # boards with at least one posting this run
    board_urls: dict[str, str] = {}
    for path in shards:
        for o in read_shard(path):
            if "board_url" in o:
                board_urls[o["board_slug"]] = o["board_url"]
                if not o.get("partial"):
                    answered.add(o["board_slug"])
            elif o.get("url") and o.get("title"):
                if o.get("board"):
                    listed.add(o["board"])
                old = rows.get(o["url"])
                if old is None or o["seen"] > old["last_seen"]:
                    rows[o["url"]] = {
                        **{c: o.get(c) for c in _COLS},
                        "first_seen": o["seen"], "last_seen": o["seen"], "board_slug": o.get("board"),
                        "facts": o.get("f"), "posted_before": o.get("posted_before"),
                    }
    fresh = len(rows)
    complete = answered & listed
    if complete_out is not None:
        complete_out.update(complete)
    for r in rows.values():
        r["board_url"] = board_urls.get(r["board_slug"])
        r["company"] = r["company"] or companies.get(r["company_slug"])

    carried = dropped = previous_rows = 0
    if previous is not None:
        con = sqlite3.connect(previous)
        try:
            con.row_factory = sqlite3.Row
            old_facts = _previous_facts(con)
            old_before = _previous_before(con)
            known = Counter()             # rows per board in the previous index
            for p in con.execute(f"SELECT {', '.join(_COLS)} FROM jobs"):
                previous_rows += 1
                known[p["board_slug"]] += 1
                cur = rows.get(p["url"])
                if cur is not None:
                    cur["first_seen"] = min(cur["first_seen"], p["first_seen"] or cur["first_seen"])
                    cur["company"] = cur["company"] or p["company"]
                    cur["known"] = True
                    if cur["posted_at"] is None:     # the earliest limit we ever had stays true
                        cur["posted_before"] = min(
                            (b for b in (cur["posted_before"], old_before.get(p["url"])) if b), default=None)
                elif p["board_slug"] not in complete and now - (p["last_seen"] or 0) < CARRY_SECONDS:
                    rows[p["url"]] = dict(p)
                    rows[p["url"]].update(facts=old_facts.get(p["url"]), known=True,
                                          posted_before=old_before.get(p["url"]))
                    carried += 1
                else:
                    dropped += 1
        finally:
            con.close()
        _mark_first_read(rows, known)
    for r in rows.values():
        r["company"] = r["company"] or r["company_slug"]
    out = sorted(rows.values(), key=lambda r: (r["source"] or "", r["board_slug"] or "", r["url"]))
    return out, {"fresh": fresh, "carried": carried, "dropped": dropped,
                 "previous": previous_rows, "boards_answered": len(answered),
                 "boards_empty": len(answered - listed)}


def _add_facts(con: sqlite3.Connection, rows: list[dict]) -> None:
    """The extra job_facts table (url -> compact JSON), only when facts exist.
    The jobs table and the schema number stay as they are: readers ignore it."""
    try:
        data = [(r["url"], f if isinstance(f, str)
                 else json.dumps(f, ensure_ascii=False, separators=(",", ":")))
                for r in rows if (f := r.get("facts"))]
        if not data:
            return
        con.execute("CREATE TABLE job_facts(url TEXT PRIMARY KEY, data TEXT) WITHOUT ROWID")
        con.executemany("INSERT INTO job_facts VALUES (?, ?)", data)
        con.commit()
    except Exception as exc:  # noqa: BLE001 - optional table: the index is published without it
        print(f"::warning::job-index: job_facts left out ({type(exc).__name__})", file=sys.stderr)
        con.execute("DROP TABLE IF EXISTS job_facts")
        con.commit()


def _add_posted_before(con: sqlite3.Connection, rows: list[dict]) -> None:
    """Optional table, like job_facts: for jobs whose posting date is unknown (posted_at is
    NULL) but which were certainly posted at or before this time. Readers may ignore it."""
    data = [(r["url"], r["posted_before"]) for r in rows
            if r.get("posted_before") and r.get("posted_at") is None]
    if data:
        con.execute("CREATE TABLE job_posted_before(url TEXT PRIMARY KEY, posted_before INTEGER) WITHOUT ROWID")
        con.executemany("INSERT INTO job_posted_before VALUES (?, ?)", data)
        con.commit()


def build_sqlite(rows: list[dict], path: Path, built_at: str) -> None:
    path.unlink(missing_ok=True)
    con = sqlite3.connect(path)
    try:
        con.execute("PRAGMA journal_mode=OFF")
        con.execute("PRAGMA synchronous=OFF")
        con.executescript(_DDL)
        con.executemany(
            f"INSERT INTO jobs({', '.join(_COLS)}) VALUES ({', '.join(':' + c for c in _COLS)})", rows)
        con.execute("CREATE INDEX jobs_country_source_idx ON jobs(country, source)")
        con.execute("INSERT INTO jobs_fts(jobs_fts) VALUES ('rebuild')")
        con.execute("INSERT INTO jobs_fts(jobs_fts) VALUES ('optimize')")
        con.executemany("INSERT INTO meta VALUES (?, ?)",
                        [("schema", str(SCHEMA_VERSION)), ("built_at", built_at), ("rows", str(len(rows)))])
        con.commit()
        _add_facts(con, rows)
        _add_posted_before(con, rows)
        con.execute("VACUUM")
    finally:
        con.close()


def _sha256(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


BOARDS_FILE = "market_boards.json"   # work folder only, never published


def _save_boards(work: Path, complete: set[str], built_at: str) -> None:
    """Boards that answered in full this run, for `jobs market-totals`."""
    try:
        (work / BOARDS_FILE).write_text(
            json.dumps({"built_at": built_at, "complete": sorted(complete)}), encoding="utf-8")
    except Exception as exc:  # noqa: BLE001 - only the market totals need it
        print(f"::warning::job-index: board list not saved ({type(exc).__name__})", file=sys.stderr)


def merge(work: Path, companies: dict[str, str], now: float | None = None) -> dict:
    """work/shards/* + work/previous.sqlite (from `fetch`) -> work/out/{index-*.sqlite.gz,
    manifest.json}. Writes no manifest when the 60% guard refuses the result."""
    now = int(now if now is not None else time.time())
    marker = work / "previous.json"
    if not marker.exists():
        raise JobIndexError("previous.json is missing: run `jobs index-fetch` first")
    has_previous = json.loads(marker.read_text(encoding="utf-8")) is not None
    shards = sorted((work / "shards").glob("*.jsonl.gz"))
    if not shards:
        raise JobIndexError("no shard files for this run")
    complete: set[str] = set()
    previous = work / "previous.sqlite" if has_previous else None
    rows, counts = merge_rows(shards, previous, companies, now, complete)
    if not counts["fresh"]:
        raise JobIndexError("the shard files hold no postings; keeping the previous index")
    if len(rows) < MIN_KEEP_RATIO * counts["previous"]:
        raise JobIndexError(
            f"refusing to publish: {len(rows)} rows is under {MIN_KEEP_RATIO:.0%} of the previous "
            f"{counts['previous']}")

    built = datetime.fromtimestamp(now, timezone.utc)
    built_at = built.strftime("%Y-%m-%dT%H:%M:%SZ")
    out = work / "out"
    out.mkdir(parents=True, exist_ok=True)
    db, gz = work / "index.sqlite", out / f"index-{built:%Y%m%dT%H%MZ}.sqlite.gz"
    build_sqlite(rows, db, built_at)
    _save_boards(work, complete, built_at)
    with db.open("rb") as src, gz.open("wb") as raw, \
            gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=6, mtime=0) as dst:
        shutil.copyfileobj(src, dst, 1 << 20)

    def by(col: str) -> dict[str, int]:
        return dict(Counter(r[col] or "unknown" for r in rows).most_common())

    manifest = {
        "schema": SCHEMA_VERSION, "file": gz.name, "built_at": built_at, "rows": len(rows),
        "bytes": gz.stat().st_size, "sha256": _sha256(gz),
        "by_country": by("country"), "by_source": by("source"), "by_family": by("role_family"),
    }
    (out / MANIFEST).write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    return {**counts, "rows": len(rows), "sqlite_bytes": db.stat().st_size, "gz_bytes": manifest["bytes"],
            "by_country": manifest["by_country"], "by_family": manifest["by_family"]}


# --- GitHub Release ------------------------------------------------------------------

@dataclass(frozen=True)
class IndexSettings:
    repo: str
    token: str

    def __repr__(self) -> str:       # never let a traceback or print show the token
        return "IndexSettings(repo=..., token=***)"


def settings_from_env() -> IndexSettings | None:
    """None (feature off) unless both settings are present."""
    repo = os.environ.get("JOB_INDEX_REPO", "").strip()
    token = os.environ.get("JOB_INDEX_TOKEN", "").strip()
    if not (repo and token):
        return None
    if not _REPO_RE.match(repo):
        raise JobIndexError("JOB_INDEX_REPO must look like owner/name")
    return IndexSettings(repo, token)


class ReleaseStore:
    """The `job-index` release of the private index repository."""

    def __init__(self, cfg: IndexSettings, client: httpx.Client | None = None, sleep=time.sleep):
        self._base = f"{_API}/repos/{cfg.repo}"
        self._upload_base = f"{_UPLOADS}/repos/{cfg.repo}"
        self._headers = {"Authorization": f"Bearer {cfg.token}", "User-Agent": "job-index",
                         "X-GitHub-Api-Version": "2022-11-28"}
        # httpx drops Authorization when GitHub redirects a download to its storage host
        self._http = client or httpx.Client(follow_redirects=True,
                                            timeout=httpx.Timeout(300.0, connect=20.0))
        self._sleep = sleep
        self._release_id: int | None = None

    def _send(self, method: str, url: str, what: str, *, ok: tuple[int, ...], attempts: int = 4,
              accept: str = "application/vnd.github+json", **kw) -> httpx.Response:
        headers = {**self._headers, "Accept": accept, **kw.pop("headers", {})}
        why = ""
        for i in range(attempts):
            if i:
                self._sleep(2.0 ** i)
            try:
                resp = self._http.request(method, url, headers=headers, **kw)
            except httpx.TransportError as exc:
                why = type(exc).__name__
                continue
            if resp.status_code in ok:
                return resp
            why = f"HTTP {resp.status_code}"
            if resp.status_code < 500 and resp.status_code != 429:
                break
        raise JobIndexError(f"{what} failed: {why}")

    def release_id(self, *, create: bool) -> int | None:
        if self._release_id is not None:
            return self._release_id
        repo = self._send("GET", self._base, "reading the index repository", ok=(200,)).json()
        if repo.get("private") is not True:
            raise JobIndexError("JOB_INDEX_REPO is not private; refusing to use it")
        url = f"{self._base}/releases/tags/{TAG}"
        resp = self._send("GET", url, "reading the release", ok=(200, 404))
        if resp.status_code == 404:
            if not create:
                return None
            made = self._send(
                "POST", f"{self._base}/releases", "creating the release", ok=(201, 422),
                json={"tag_name": TAG, "name": "Job index", "prerelease": True,
                      "body": "Built by the crawler. Read manifest.json first."})
            # 422: another shard created it a moment ago (or the repository has no commit yet)
            resp = made if made.status_code == 201 else self._send(
                "GET", url, "creating the release (does the repository have a first commit?)", ok=(200,))
        self._release_id = int(resp.json()["id"])
        return self._release_id

    def assets(self) -> dict[str, dict]:
        rid = self.release_id(create=False)
        out: dict[str, dict] = {}
        page = 1
        while rid is not None:
            batch = self._send("GET", f"{self._base}/releases/{rid}/assets", "listing assets", ok=(200,),
                               params={"per_page": 100, "page": page}).json()
            out.update({a["name"]: a for a in batch})
            if len(batch) < 100:
                break
            page += 1
        return out

    def download(self, asset: dict) -> bytes:
        return self._send("GET", f"{self._base}/releases/assets/{asset['id']}",
                          f"downloading {asset['name']}", ok=(200,),
                          accept="application/octet-stream").content

    def delete(self, asset: dict) -> None:
        self._send("DELETE", f"{self._base}/releases/assets/{asset['id']}",
                   f"deleting {asset['name']}", ok=(204, 404))

    def rename(self, asset: dict, name: str) -> None:
        self._send("PATCH", f"{self._base}/releases/assets/{asset['id']}", f"renaming to {name}",
                   ok=(200,), json={"name": name})

    def upload(self, name: str, data: bytes) -> dict:
        """Upload, replacing an asset of the same name (e.g. half of a failed upload)."""
        rid = self.release_id(create=True)
        for attempt in range(3):
            old = self.assets().get(name)
            if old:
                self.delete(old)
            try:
                asset = self._send(
                    "POST", f"{self._upload_base}/releases/{rid}/assets", f"uploading {name}", ok=(201,),
                    attempts=1, params={"name": name}, content=data,
                    headers={"Content-Type": "application/octet-stream"}).json()
            except JobIndexError:
                if attempt == 2:
                    raise
                self._sleep(5.0 * (attempt + 1))
                continue
            if asset.get("size") != len(data):
                raise JobIndexError(f"uploading {name} failed: stored size differs")
            return asset
        raise AssertionError("unreachable")

    def manifest(self) -> dict | None:
        """The live manifest, finishing a swap that an earlier run left half done."""
        assets = self.assets()
        asset = assets.get(MANIFEST)
        if asset is None and MANIFEST_NEXT in assets:
            asset = assets[MANIFEST_NEXT]
            self.rename(asset, MANIFEST)
        if asset is None:
            return None
        try:
            m = json.loads(self.download(asset))
            if m["schema"] == SCHEMA_VERSION and _INDEX_RE.match(m["file"]) and len(m["sha256"]) == 64:
                return m
        except (ValueError, KeyError, TypeError):
            pass
        raise JobIndexError("the published manifest is not valid")


def _run_id() -> str:
    rid = os.environ.get("GITHUB_RUN_ID", "").strip() or "local"
    if not _LABEL_RE.match(rid):
        raise JobIndexError("bad GITHUB_RUN_ID")
    return rid


def upload_shard(store: ReleaseStore, path: Path, label: str) -> dict:
    if not _LABEL_RE.match(label):
        raise JobIndexError("shard label must be letters, digits or _")
    if not path.exists():
        raise JobIndexError(f"shard file {path.name} was not written")
    data = path.read_bytes()
    store.upload(f"shard-{_run_id()}-{label}.jsonl.gz", data)
    return {"uploaded": label, "bytes": len(data)}


def fetch(store: ReleaseStore, work: Path) -> dict:
    """Previous index (sha256-checked) + this run's shard files into `work`. Any
    failure raises: a lost previous index must not look like a first run."""
    (work / "previous.json").unlink(missing_ok=True)
    (work / "shards").mkdir(parents=True, exist_ok=True)
    manifest = store.manifest()
    assets = store.assets()
    if manifest is not None:
        asset = assets.get(manifest["file"])
        if asset is None:
            raise JobIndexError("the index named by the manifest is missing")
        data = store.download(asset)
        if hashlib.sha256(data).hexdigest() != manifest["sha256"]:
            raise JobIndexError("sha256 of the previous index does not match its manifest")
        (work / "previous.sqlite").write_bytes(gzip.decompress(data))
    n = 0
    for name, asset in assets.items():
        if _SHARD_RE.match(name) and name.startswith(f"shard-{_run_id()}-"):
            (work / "shards" / name).write_bytes(store.download(asset))
            n += 1
    (work / "previous.json").write_text(json.dumps(manifest), encoding="utf-8")
    return {"previous_rows": manifest["rows"] if manifest else 0, "shards": n}


def publish(store: ReleaseStore, work: Path) -> dict:
    """Index file first, manifest last, then drop old indexes and shard files."""
    out = work / "out"
    path = out / MANIFEST
    if not path.exists():
        raise JobIndexError("nothing to publish: no manifest was built")
    manifest_bytes = path.read_bytes()
    manifest = json.loads(manifest_bytes)
    name = manifest["file"]
    data = (out / name).read_bytes()
    if hashlib.sha256(data).hexdigest() != manifest["sha256"]:
        raise JobIndexError("the built index does not match its manifest")
    live = store.manifest()
    if live is not None and live["file"] == name:
        raise JobIndexError(f"{name} is already the published index")

    store.upload(name, data)
    # GitHub cannot overwrite an asset, so the new manifest goes up under a second
    # name and is renamed: readers miss a manifest for one request at most.
    new = store.upload(MANIFEST_NEXT, manifest_bytes)
    old = store.assets().get(MANIFEST)
    if old:
        store.delete(old)
    store.rename(new, MANIFEST)

    removed = 0
    try:
        assets = store.assets()
        indexes = sorted((n for n in assets if _INDEX_RE.match(n)), reverse=True)
        keep = {name, *[n for n in indexes if n != name][:KEEP_INDEXES - 1]}
        for n, asset in assets.items():
            if _SHARD_RE.match(n) or (n in indexes and n not in keep):
                store.delete(asset)
                removed += 1
    except JobIndexError as exc:     # published already; the next run cleans up
        print(f"::warning::job-index: clean-up incomplete: {exc}", file=sys.stderr)
    return {"published": name, "rows": manifest["rows"], "bytes": manifest["bytes"], "removed": removed}
