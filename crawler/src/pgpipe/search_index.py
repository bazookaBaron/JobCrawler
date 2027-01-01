"""The search file behind the public Jobs pages: `search-<time>.sqlite.gz`.

Built from the finished all-roles index (job_index), next to it and never inside
it: Auto Apply and the market numbers keep reading `index-*.sqlite.gz`, which
this module does not change. Same private release, own manifest.

    jobs search-build --dir DIR     DIR/index.sqlite + DIR/shards -> DIR/search-out/
    jobs search-publish --dir DIR   file first, manifest last, keep the newest 3

Off unless SEARCH_FILE=1. The switch also lets the crawl add every posting's other
places, work mode, job type and department to the (private) shard lines; the merge
ignores them. Logs hold counts only: this repository is public.
"""

from __future__ import annotations

import functools
import gzip
import hashlib
import html
import json
import os
import re
import shutil
import sqlite3
import sys
import time
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from dataclasses import field as dc_field
from datetime import UTC, datetime
from pathlib import Path

from src.core.enum_normalize import _JOB_LOCATION_TYPE_MAP
from src.pgpipe import job_index as ji
from src.pgpipe import market_roles
from src.pgpipe import search_labels as labels
from src.report import geo

SCHEMA_VERSION = 1
MANIFEST = "search-manifest.json"
MANIFEST_NEXT = "search-manifest.next.json"
KEEP = 3
MIN_KEEP_RATIO = 0.60  # in total and for each region, against the last published file
MIN_REGION_ROWS = 500  # a region smaller than this last time is not judged on its own
MAX_PLACES = 5
MAX_PLACE_CHARS = 120
TOP_COUNTS = 200  # cities and companies per scope in `counts`
OUT = "search-out"
_FILE_RE = re.compile(r"^search-\d{8}T\d{4}Z\.sqlite\.gz$")
_DAY = 86400

REGIONS = {"US": 1, "IN": 2, "EU": 3}
# ISO 3166-1 numeric: does not change when a country is added
COUNTRIES = {
    "US": 840, "IN": 356,
    "AT": 40, "BE": 56, "BG": 100, "HR": 191, "CY": 196, "CZ": 203, "DK": 208, "EE": 233,
    "FI": 246, "FR": 250, "DE": 276, "GR": 300, "HU": 348, "IE": 372, "IT": 380, "LV": 428,
    "LT": 440, "LU": 442, "MT": 470, "NL": 528, "PL": 616, "PT": 620, "RO": 642, "SK": 703,
    "SI": 705, "ES": 724, "SE": 752, "GB": 826, "CH": 756, "NO": 578, "IS": 352,
}  # fmt: skip
_EUROPE = frozenset(COUNTRIES) - {"US", "IN"}


class SearchIndexError(RuntimeError):
    """A search-file step failed; messages hold no job data and no token."""


def enabled() -> bool:
    return os.environ.get("SEARCH_FILE", "").strip() == "1"


# --- crawl side --------------------------------------------------------------------


def extras_of(record: tuple) -> dict:
    """What the search file needs of an ingest._to_record tuple and the index does not keep."""
    places: list[str] = []
    for raw in json.loads(record[8] or "[]"):
        text = " ".join(str(raw or "").split())[:MAX_PLACE_CHARS]
        if text and text not in places:
            places.append(text)
    out: dict = {}
    if len(places) > 1:
        out["l"] = places[:MAX_PLACES]
    for name, value in (("m", record[9]), ("t", record[10]), ("d", record[11])):
        if value and isinstance(value, str):
            out[name] = value[:80]
    return out


# --- places --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Place:
    country: str | None  # ISO-2
    city: str | None
    state: str | None  # US only: "TX"


_NOWHERE = Place(None, None, None)
_PLACE_LIST = re.compile(r"\s*[;|•\n]\s*")
_ISO3 = {
    "AUT": "AT", "BEL": "BE", "BGR": "BG", "CHE": "CH", "CYP": "CY", "CZE": "CZ", "DEU": "DE",
    "DNK": "DK", "ESP": "ES", "FRA": "FR", "GBR": "GB", "GRC": "GR", "HRV": "HR", "HUN": "HU",
    "IRL": "IE", "ISL": "IS", "ITA": "IT", "LTU": "LT", "LUX": "LU", "LVA": "LV", "MLT": "MT",
    "NLD": "NL", "NOR": "NO", "POL": "PL", "PRT": "PT", "ROU": "RO", "SVK": "SK", "SVN": "SI",
    "SWE": "SE", "EST": "EE", "FIN": "FI",
}  # fmt: skip
_COUNTRY_WORDS = {
    "austria": "AT", "osterreich": "AT", "belgium": "BE", "belgique": "BE", "belgie": "BE",
    "bulgaria": "BG", "croatia": "HR", "hrvatska": "HR", "cyprus": "CY", "czech republic": "CZ",
    "czechia": "CZ", "cesko": "CZ", "denmark": "DK", "danmark": "DK", "estonia": "EE",
    "eesti": "EE", "finland": "FI", "suomi": "FI", "france": "FR", "germany": "DE",
    "deutschland": "DE", "greece": "GR", "hellas": "GR", "hungary": "HU", "magyarorszag": "HU",
    "northern ireland": "GB", "ireland": "IE", "italy": "IT", "italia": "IT", "latvia": "LV",
    "latvija": "LV", "lithuania": "LT", "lietuva": "LT", "luxembourg": "LU", "malta": "MT",
    "netherlands": "NL", "nederland": "NL", "holland": "NL", "poland": "PL", "polska": "PL",
    "portugal": "PT", "romania": "RO", "slovakia": "SK", "slovensko": "SK", "slovenia": "SI",
    "slovenija": "SI", "spain": "ES", "espana": "ES", "sweden": "SE", "sverige": "SE",
    "united kingdom": "GB", "great britain": "GB", "england": "GB", "scotland": "GB",
    "wales": "GB", "uk": "GB", "u.k": "GB", "switzerland": "CH", "schweiz": "CH", "suisse": "CH",
    "svizzera": "CH", "norway": "NO", "norge": "NO", "iceland": "IS",
}  # fmt: skip
_COUNTRY_RE = re.compile(
    r"\b(" + "|".join(sorted(map(re.escape, _COUNTRY_WORDS), key=len, reverse=True)) + r")\b"
)
_STATE_BY_NAME = {name: code for code, name in geo.US_STATES.items()}
_STATE_CODE = re.compile(r"(?:^|[,\s(-])([A-Z]{2})(?=$|[\s,)\-]|\d)")
_COARSE = re.compile(r"\s*[,;/|•·()\[\]]\s*|\s+[-–—]\s+")
_FINE = re.compile(r"\s*[,;/|•·()\[\]:_.\-–—]\s*")


def split_places(raw: str | None) -> list[str]:
    parts = (" ".join(p.split())[:MAX_PLACE_CHARS] for p in _PLACE_LIST.split(raw or ""))
    return list(dict.fromkeys(p for p in parts if p))


@functools.cache
def _cities() -> dict[str, list[tuple[int, str, str, str]]]:
    """Folded name -> (population, country, state, name) of the countries in scope."""
    out: dict[str, list[tuple[int, str, str, str]]] = {}
    for name, entries in geo._geo().cities.items():
        kept = [e for e in entries if e[1] in COUNTRIES]
        if kept:
            out.setdefault(labels.fold(name), []).extend(kept)
    for entries in out.values():
        entries.sort(key=lambda e: -e[0])
    return out


def _city_parts(text: str) -> Iterator[str]:
    seen: set[str] = set()
    for splitter in (_COARSE, _FINE):
        for part in splitter.split(text):
            for candidate in (part, geo._NOISE_RE.sub(" ", part)):
                name = " ".join(labels.fold(candidate).split()).strip(" .-")
                if name and name not in seen:
                    seen.add(name)
                    yield name


def _us_state(text: str) -> str | None:
    codes = [c for c in _STATE_CODE.findall(text) if c in geo.US_STATES]
    if codes:
        return codes[-1]
    for part in reversed(_FINE.split(labels.fold(text))):
        if part in _STATE_BY_NAME and part != "new york":  # "New York" is usually the city
            return _STATE_BY_NAME[part]
    return None


def _european(text: str) -> str | None:
    """The country a European location states, by name or by code."""
    named = _COUNTRY_RE.findall(labels.fold(text))
    if named:
        return _COUNTRY_WORDS[named[-1]]
    for part in reversed(_FINE.split(text)):
        if part.isupper():
            if part in _ISO3:
                return _ISO3[part]
            if part == "UK" or part in _EUROPE:
                return "GB" if part == "UK" else part
    return None


@functools.lru_cache(maxsize=200_000)
def place_of(raw: str, region: str) -> Place:
    """One location string of a job already known to be in US | IN | EU. The country of
    a European job stays None when the text does not settle it."""
    text = " ".join(raw.split())
    state = _us_state(text) if region == "US" else None
    code = _european(text) if region == "EU" else region
    allowed = _EUROPE if region == "EU" else {region}
    for name in _city_parts(text):
        if name in geo._METROS and geo._METROS[name][0] in allowed:
            iso, city = geo._METROS[name]
            return Place(
                iso, city, state or {"San Francisco": "CA", "New York City": "NY"}.get(city)
            )
        if name in _COUNTRY_WORDS or (
            region == "US" and name in _STATE_BY_NAME and name != "new york"
        ):
            continue
        entries = [e for e in _cities().get(name, ()) if e[1] in allowed]
        if not entries:
            continue
        if state:
            entries = [e for e in entries if e[2] == state]
        elif code and region == "EU":
            here = [e for e in entries if e[1] == code]
            # "Bern, BE" is the canton, not Belgium; a country written out always wins
            if not here and _COUNTRY_RE.search(labels.fold(text)):
                continue
            entries = here or entries
        elif (
            region == "EU"
            and len({e[1] for e in entries}) > 1
            and entries[0][0] < 3 * next(e[0] for e in entries if e[1] != entries[0][1])
        ):
            continue  # the same name in two countries, about equally big
        if entries:
            _, iso, admin, city = entries[0]
            return Place(iso, city, admin if region == "US" else None)
    if region == "EU":
        return Place(code, None, None)
    return Place(region, None, state)


def pick_place(texts: list[str], region: str) -> tuple[str | None, Place]:
    """The first location in the job's own region (a job in Berlin and New York counts
    as US in the index), else simply the first one."""
    if not texts:
        return None, Place(None if region == "EU" else region, None, None)
    if len(texts) > 1:
        for text in texts:
            iso = geo.resolve(text).country
            if iso and (iso if iso in ("US", "IN") else "EU" if iso in _EUROPE else None) == region:
                return text, place_of(text, region)
    return texts[0], place_of(texts[0], region)


# --- reading the inputs ------------------------------------------------------------------


@dataclass
class Row:
    key: str
    url: str
    title: str
    company: str | None
    company_slug: str
    location: str | None
    places: list[str]
    place: Place
    region: str
    source: str
    posted: int | None
    first_seen: int
    last_seen: int
    posted_before: int | None = None  # date unknown, but certainly not later than this
    field: str | None = None
    role: str | None = None
    level: str | None = None
    mode: str | None = None
    type: str | None = None
    pay: str | None = None
    years: float | None = None
    skills: list[str] = dc_field(default_factory=list)
    also: list[str] = dc_field(default_factory=list)

    @property
    def when(self) -> int:
        if self.posted is not None:
            return self.posted
        return min(self.first_seen, self.posted_before or self.first_seen)

    @property
    def filter_time(self) -> int:
        """For the "posted in the last N days" filter. 0 = unknown, so in none of them:
        the job was already open when we first read its board."""
        if self.posted is None and self.posted_before and self.posted_before >= self.first_seen:
            return 0
        return self.when


def key_of(url: str) -> str:
    return hashlib.sha256(url.encode("utf-8", "replace")).hexdigest()[:16]


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", labels.fold(text)).strip("-")


def _shard_extras(shards: Iterable[Path]) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for path in shards:
        for line in ji.read_shard(path):
            if line.get("url") and isinstance(line.get("x"), dict):
                out[line["url"]] = line["x"]
    return out


def _previous_extras(path: Path | None) -> dict[str, dict]:
    """key -> what only the crawl knew, for rows carried over from an earlier run."""
    if path is None or not path.exists():
        return {}
    con = sqlite3.connect(path)
    try:
        meta = dict(con.execute("SELECT key, value FROM meta"))
        if meta.get("schema") != str(SCHEMA_VERSION):
            return {}
        enums = json.loads(meta["enums"])
        name = {k: {e["id"]: e["slug"] for e in enums[k]} for k in ("field", "mode", "type")}
        return {
            key: {
                "l": json.loads(places) if places else [],
                "field": name["field"].get(f),
                "mode": name["mode"].get(m),
                "type": name["type"].get(t),
            }
            for key, places, f, m, t in con.execute(
                "SELECT j.key, j.locations, f.field, f.mode, f.type"
                " FROM jobs j JOIN facet f USING(id)"
            )
        }
    except (sqlite3.Error, ValueError, KeyError, TypeError) as exc:
        print(
            f"::warning::search-file: previous file not used ({type(exc).__name__})",
            file=sys.stderr,
        )
        return {}
    finally:
        con.close()


_FACT_TYPES = frozenset(labels.TYPES)


def _shard_mode(raw: str | None) -> str | None:
    low = (raw or "").strip().lower()
    mode = _JOB_LOCATION_TYPE_MAP.get(low) or _JOB_LOCATION_TYPE_MAP.get(low.split(" (", 1)[0])
    return mode if mode in labels.MODES else None


def _shard_type(raw: str | None) -> str | None:
    low = re.sub(r"[\s-]+", "_", (raw or "").strip().lower())
    low = {"temporary": "contract", "intern": "internship", "contractor": "contract"}.get(low, low)
    return low if low in _FACT_TYPES else None


def _facts(raw: str | None) -> dict:
    try:
        data = json.loads(raw) if raw else {}
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def _pay(facts: dict) -> str | None:
    p = facts.get("p")
    if isinstance(p, list) and len(p) == 3 and p[0] and p[2]:
        return json.dumps([p[0], p[1] or p[0], p[2]], separators=(",", ":"))
    return None


def read_rows(index: Path, extras: dict[str, dict], previous: dict[str, dict]) -> list[Row]:
    con = sqlite3.connect(index)
    try:
        built = _built_ts(dict(con.execute("SELECT key, value FROM meta"))["built_at"])
        has_facts = con.execute(
            "SELECT count(*) FROM sqlite_master WHERE name = 'job_facts'"
        ).fetchone()[0]
        select = "f.data" if has_facts else "NULL"
        join = "LEFT JOIN job_facts f ON f.url = j.url" if has_facts else ""
        has_before = con.execute(
            "SELECT count(*) FROM sqlite_master WHERE name = 'job_posted_before'"
        ).fetchone()[0]
        before = (
            dict(con.execute("SELECT url, posted_before FROM job_posted_before"))
            if has_before
            else {}
        )
        rows: list[Row] = []
        seen: dict[str, str] = {}
        for (
            url,
            title,
            slug,
            company,
            location,
            region,
            source,
            posted,
            first,
            last,
            facts,
        ) in con.execute(
            "SELECT j.url, j.title, j.company_slug, j.company, j.location, j.country, j.source,"
            f" j.posted_at, j.first_seen, j.last_seen, {select} FROM jobs j {join}"
        ):
            title = " ".join(html.unescape(title or "").split())
            if region not in REGIONS or not title:
                continue
            key = key_of(url)
            if seen.setdefault(key, url) != url:
                raise SearchIndexError("two addresses share one key; the file was not built")
            rows.append(
                _row(key, url, title, slug, company, location, region, source, posted, first, last,
                     _facts(facts), extras.get(url), previous.get(key), built)
            )  # fmt: skip
            rows[-1].posted_before = before.get(url) if rows[-1].posted is None else None
        return rows
    finally:
        con.close()


def _row(key, url, title, slug, company, location, region, source, posted, first, last,
         facts: dict, x: dict | None, old: dict | None, built: int) -> Row:  # fmt: skip
    x, old = x or {}, old or {}
    listed = x.get("l") if isinstance(x.get("l"), list) else old.get("l") or []
    texts = list(dict.fromkeys(p for raw in (location, *listed) for p in split_places(raw)))
    texts = texts[:MAX_PLACES]
    shown, place = pick_place(texts, region)
    first = first or last or built
    department = x.get("d")
    lab = labels.labels_of(title, department if isinstance(department, str) else None)
    return Row(
        key=key,
        url=url,
        title=title,
        company=company or slug,
        company_slug=slug or _slug(company or "") or "unknown",
        location=shown,
        places=texts,
        place=place,
        region=region,
        source=source or "unknown",
        posted=min(posted, built) if posted else None,
        first_seen=first,
        last_seen=last or first,
        field=lab.field or old.get("field"),
        role=lab.role,
        level=lab.level,
        mode=_shard_mode(x.get("m"))
        or (facts.get("m") if facts.get("m") in labels.MODES else None)
        or old.get("mode")
        or labels.mode_of(title, " | ".join(texts)),
        type=labels.type_of(title)
        or _shard_type(x.get("t"))
        or (facts.get("t") if facts.get("t") in _FACT_TYPES else None)
        or old.get("type"),
        pay=_pay(facts),
        years=facts.get("y") if isinstance(facts.get("y"), (int, float)) else None,
        skills=[str(s) for s in facts.get("s") or []],
    )


_COMPANY_END = re.compile(
    r"[\s,.]+(?:inc|llc|ltd|limited|corp|corporation|gmbh|plc|pvt|private limited|"
    r"co|company|ag|sa|bv)$"
)


def _same(r: Row) -> tuple:
    """Two rows with the same value are one job for a reader."""
    company = labels.fold(r.company or r.company_slug).strip(" .")
    for _ in range(2):
        company = _COMPANY_END.sub("", company).strip(" .")
    where = (r.place.city, r.place.state) if r.place.city else labels.fold(r.location or "")
    return (
        company,
        re.sub(r"[^\w+#]+", " ", labels.fold(r.title)).strip(),
        r.region,
        r.place.country,
        where,
    )


def hide_duplicates(rows: list[Row]) -> list[Row]:
    """Newest first. Of equal jobs one stays: from the employer's own board before
    LinkedIn, then the newest. The keys of the others are kept in `also`."""
    rows.sort(key=lambda r: (r.source == "linkedin", -r.when, r.key))
    kept: dict[tuple, Row] = {}
    for r in rows:
        first = kept.setdefault(_same(r), r)
        if first is not r:
            first.also.append(r.key)
    return sorted(kept.values(), key=lambda r: (not r.filter_time, -r.when, r.key))


# --- the file ---------------------------------------------------------------------------------

_DDL = """
CREATE TABLE jobs(
  id INTEGER PRIMARY KEY, key TEXT NOT NULL, url TEXT NOT NULL, title TEXT NOT NULL,
  company TEXT, company_slug TEXT, location TEXT, locations TEXT, city TEXT, country TEXT NOT NULL,
  source TEXT, pay TEXT, years REAL, skills TEXT, posted INTEGER,
  first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL, also_n INTEGER NOT NULL DEFAULT 0,
  posted_before INTEGER);
CREATE TABLE facet(
  id INTEGER PRIMARY KEY, country INTEGER NOT NULL, region INTEGER NOT NULL, field INTEGER NOT NULL,
  role INTEGER NOT NULL, mode INTEGER NOT NULL, type INTEGER NOT NULL, level INTEGER NOT NULL,
  city INTEGER NOT NULL, company INTEGER NOT NULL, posted INTEGER NOT NULL,
  has_pay INTEGER NOT NULL, source INTEGER NOT NULL, job_group INTEGER NOT NULL);
CREATE VIRTUAL TABLE fts USING fts5(title, company, location, skills,
  content='', tokenize='unicode61 remove_diacritics 2', prefix='2 3');
CREATE TABLE suggest(
  norm TEXT NOT NULL, kind TEXT NOT NULL, id INTEGER NOT NULL, main INTEGER NOT NULL,
  label TEXT NOT NULL, slug TEXT NOT NULL, n INTEGER NOT NULL,
  PRIMARY KEY(norm, kind, id)) WITHOUT ROWID;
CREATE TABLE counts(
  scope INTEGER NOT NULL, facet TEXT NOT NULL, value INTEGER NOT NULL, n INTEGER NOT NULL,
  PRIMARY KEY(scope, facet, value)) WITHOUT ROWID;
CREATE TABLE alias(key TEXT PRIMARY KEY, id INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID;
"""
_INDEXES = """
CREATE UNIQUE INDEX jobs_key ON jobs(key);
CREATE INDEX facet_country ON facet(country, id);
CREATE INDEX facet_country_field ON facet(country, field, id);
CREATE INDEX facet_region ON facet(region, id);
CREATE INDEX facet_region_field ON facet(region, field, id);
CREATE INDEX facet_city ON facet(city, id);
CREATE INDEX facet_company ON facet(company, id);
CREATE INDEX suggest_slug ON suggest(kind, slug) WHERE main = 1;
CREATE INDEX suggest_id ON suggest(kind, id) WHERE main = 1;
"""
_FACETS = ("region", "country", "field", "role", "mode", "type", "level", "city", "company",
           "has_pay", "source", "job_group")  # fmt: skip
_LABEL = {
    "full_time": "Full-time",
    "part_time": "Part-time",
    "onsite": "On-site",
    "entry": "Entry level",
    "mid": "Mid level",
}


class _Numbers:
    """slug -> number in the order of first use, 0 stays "not stated"."""

    def __init__(self) -> None:
        self.items: dict[str, tuple[int, str]] = {}

    def get(self, slug: str | None, label: str | None = None) -> int:
        if not slug:
            return 0
        return self.items.setdefault(slug, (len(self.items) + 1, label or slug))[0]


def _enums(sources: _Numbers) -> dict[str, list[dict]]:
    cat = market_roles.catalogue()
    tech = {
        f["id"]: bool(f.get("tech"))
        for f in json.loads(
            (market_roles.get_data_dir() / market_roles.CATALOGUE).read_text(encoding="utf-8")
        )["fields"]
    }
    field_no = {fid: i for i, fid in enumerate(cat.fields, 1)}

    def plain(names: Iterable[str]) -> list[dict]:
        return [
            {"id": i, "slug": n, "label": _LABEL.get(n, n.capitalize())}
            for i, n in enumerate(names, 1)
        ]

    return {
        "region": [
            {"id": 1, "slug": "US", "label": "United States"},
            {"id": 2, "slug": "IN", "label": "India"},
            {"id": 3, "slug": "EU", "label": "Europe"},
        ],
        "country": [{"id": 0, "slug": "EU", "label": "Europe", "region": 3}]
        + [
            {
                "id": n,
                "slug": iso,
                "label": geo.country_name(iso) or iso,
                "region": REGIONS.get(iso, 3),
            }
            for iso, n in COUNTRIES.items()
        ],
        "mode": plain(labels.MODES),
        "type": plain(labels.TYPES),
        "level": plain(labels.LEVELS),
        "field": [
            {
                "id": n,
                "slug": fid,
                "label": cat.fields[fid],
                "tech": tech[fid],
                "group": labels.FIELD_GROUP[fid],
            }
            for fid, n in field_no.items()
        ],  # fmt: skip
        "job_group": [
            {"id": i, "slug": slug, "label": label}
            for i, (slug, label) in enumerate(labels.GROUPS.items(), 1)
        ],
        "role": [
            {"id": i, "slug": r.slug, "label": r.label, "field": field_no[r.field]}
            for i, r in enumerate(cat.roles.values(), 1)
        ],
        "source": [{"id": n, "slug": s, "label": label} for s, (n, label) in sources.items.items()],
    }


_SHORT = {  # the long form also finds the short one; the other way round is market_roles._TOKENS
    "software engineer": "sde swe",
    "software development engineer": "sde",
    "registered nurse": "rn",
    "senior": "sr",
    "junior": "jr",
    "human resources": "hr",
    "machine learning": "ml",
    "artificial intelligence": "ai",
    "quality assurance": "qa",
    "user experience": "ux",
    "frontend": "front end",
    "backend": "back end",
    "full stack": "fullstack",
    "vice president": "vp",
    "certified nursing assistant": "cna",
    "licensed practical nurse": "lpn",
}


@functools.lru_cache(maxsize=300_000)
def search_title(title: str) -> str:
    """The title plus the other usual ways to write it."""
    have = set(re.findall(r"\w+", labels.fold(title)))
    normal = " ".join(labels._texts(title))
    extra = [w for w in re.findall(r"\w+", normal) if w not in have]
    both = f"{labels.fold(title)} {normal}"
    for long, short in _SHORT.items():
        if long in both:
            extra += [w for w in short.split() if w not in have]
    return " ".join([title, *dict.fromkeys(extra)])


def _search_place(r: Row) -> str:
    iso, words = r.place.country, list(r.places)
    if r.place.city:
        words.append(r.place.city)
    if r.place.state:
        words += [r.place.state, geo.US_STATES.get(r.place.state, "")]
    if iso:
        words.append(geo.country_name(iso) or iso)
        words.append({"US": "USA", "GB": "UK"}.get(iso, ""))
    have: set[str] = set()
    out = []
    for w in re.findall(r"[^\W_]+", " ".join(words)):
        if labels.fold(w) not in have:
            have.add(labels.fold(w))
            out.append(w)
    return " ".join(out)


def _city_slug(p: Place) -> str | None:
    if not p.city:
        return None
    return "-".join(
        filter(None, (_slug(p.city), (p.state or "").lower(), (p.country or "").lower()))
    )


def _word_starts(norm: str, most: int = 5) -> list[str]:
    words = norm.split()
    return [" ".join(words[i:]) for i in range(1, min(len(words), most)) if len(words[i]) > 2]


def _places_json(places: list[str]) -> str | None:
    if len(places) < 2:
        return None
    return json.dumps(places, ensure_ascii=False, separators=(",", ":"))


def build_file(rows: list[Row], path: Path, meta: dict[str, str]) -> dict:
    """Write the SQLite file and check it. Returns the numbers for the manifest."""
    cities, companies, sources = _Numbers(), _Numbers(), _Numbers()
    for name, _ in Counter(r.source for r in rows).most_common():
        sources.get(name)
    enums = _enums(sources)
    number = {
        k: {e["slug"]: e["id"] for e in enums[k]}
        for k in ("field", "role", "mode", "type", "level", "job_group")
    }

    path.unlink(missing_ok=True)
    con = sqlite3.connect(path)
    try:
        con.execute("PRAGMA page_size=8192")
        con.execute("PRAGMA journal_mode=OFF")
        con.execute("PRAGMA synchronous=OFF")
        con.executescript(_DDL)

        def facet(i: int, r: Row) -> tuple:
            place = r.place
            label = (
                f"{place.city}, {place.state or geo.country_name(place.country)}"
                if place.city
                else None
            )
            return (
                i, COUNTRIES.get(place.country or "", 0), REGIONS[r.region],
                number["field"].get(r.field, 0), number["role"].get(r.role, 0),
                number["mode"].get(r.mode, 0), number["type"].get(r.type, 0),
                number["level"].get(r.level, 0), cities.get(_city_slug(place), label),
                companies.get(r.company_slug, r.company), r.filter_time, int(r.pay is not None),
                sources.get(r.source),
                number["job_group"].get(labels.group_of(r.title, r.field), 0),
            )  # fmt: skip

        con.executemany(
            f"INSERT INTO jobs VALUES ({','.join('?' * 19)})",
            (
                (i, r.key, r.url, r.title, r.company, r.company_slug, r.location,
                 _places_json(r.places),
                 r.place.city, r.place.country or "EU", r.source, r.pay, r.years,
                 ", ".join(r.skills) or None, r.posted, r.first_seen, r.last_seen, len(r.also),
                 r.posted_before)
                for i, r in enumerate(rows, 1)
            ),
        )  # fmt: skip
        con.executemany(
            f"INSERT INTO facet VALUES ({','.join('?' * 14)})",
            (facet(i, r) for i, r in enumerate(rows, 1)),
        )
        con.executemany(
            "INSERT INTO fts(rowid, title, company, location, skills) VALUES (?,?,?,?,?)",
            (
                (i, search_title(r.title), r.company, _search_place(r), ", ".join(r.skills))
                for i, r in enumerate(rows, 1)
            ),
        )
        con.execute("INSERT INTO fts(fts) VALUES ('optimize')")
        con.executemany(
            "INSERT INTO alias VALUES (?, ?)",
            ((k, i) for i, r in enumerate(rows, 1) for k in r.also),
        )
        con.executescript(_INDEXES)
        _write_counts(con, _built_ts(meta["built_at"]))
        _write_suggest(con, enums, cities, companies)
        coverage = _coverage(con, len(rows))
        meta = {
            "schema": str(SCHEMA_VERSION), **meta, "rows": str(len(rows)),
            "coverage": json.dumps(coverage), "enums": json.dumps(enums, ensure_ascii=False),
        }  # fmt: skip
        con.executemany("INSERT INTO meta VALUES (?, ?)", meta.items())
        con.commit()
        con.execute("ANALYZE")
        con.commit()
        con.execute("VACUUM")
        _check(con, len(rows))
        by_country = dict(
            con.execute(
                "SELECT country, count(*) FROM jobs GROUP BY 1 ORDER BY 2 DESC, 1"
            ).fetchall()
        )
    finally:
        con.close()
    by_region = Counter(r.region for r in rows)
    return {"coverage": coverage, "by_country": by_country,
            "by_region": {k: by_region[k] for k in REGIONS}}  # fmt: skip


def _write_counts(con: sqlite3.Connection, built: int) -> None:
    for scope in ("0", "region", "country"):
        where = "WHERE country > 0" if scope == "country" else ""
        con.execute(
            f"INSERT INTO counts SELECT {scope}, 'total', 0, count(*) FROM facet {where}"
            + ("" if scope == "0" else " GROUP BY 1")
        )
        for name in _FACETS:
            con.execute(
                "INSERT INTO counts SELECT s, ?, v, n FROM (SELECT s, v, n, row_number() OVER"
                f" (PARTITION BY s ORDER BY n DESC, v) AS place FROM"
                f" (SELECT {scope} AS s, {name} AS v,"
                f" count(*) AS n FROM facet {where} GROUP BY 1, 2)) WHERE place <= ?",
                (name, TOP_COUNTS if name in ("city", "company") else 1_000_000),
            )
        for days in (1, 3, 7):
            con.execute(
                f"INSERT INTO counts SELECT {scope}, 'posted', {days}, count(*) FROM facet"
                f" {where or 'WHERE 1'} AND posted >= {built - days * _DAY} GROUP BY 1"
            )
    con.commit()


def _write_suggest(
    con: sqlite3.Connection, enums: dict, cities: _Numbers, companies: _Numbers
) -> None:
    names = {
        **{
            k: {e["id"]: (e["slug"], e["label"]) for e in enums[k]}
            for k in ("role", "field", "country")
        },
        "city": {n: (slug, label) for slug, (n, label) in cities.items.items()},
        "company": {n: (slug, label) for slug, (n, label) in companies.items.items()},
    }
    for kind, known in names.items():
        for value, n in con.execute(f"SELECT {kind}, count(*) FROM facet GROUP BY 1").fetchall():
            if value not in known or (value == 0 and kind != "country"):
                continue
            slug, label = known[value]
            norm = " ".join(re.sub(r"[^\w+#.]+", " ", labels.fold(label)).split()) or slug
            rows = [(norm, kind, value, 1, label, slug, n)]
            # "france" must not offer every French city, so only the words of the city itself
            words = len(label.split(",")[0].split()) if kind == "city" else 5
            rows += [(s, kind, value, 0, label, slug, n) for s in _word_starts(norm, words)]
            con.executemany("INSERT OR IGNORE INTO suggest VALUES (?,?,?,?,?,?,?)", rows)
    con.commit()


def _coverage(con: sqlite3.Connection, total: int) -> dict[str, float]:
    known = {k: f"{k} > 0" for k in ("field", "role", "level", "mode", "type", "city", "country")}
    known["pay"] = "has_pay = 1"
    out = {
        k: round(
            con.execute(f"SELECT count(*) FROM facet WHERE {w}").fetchone()[0] / max(total, 1), 4
        )
        for k, w in known.items()
    }
    dated = con.execute("SELECT count(posted) FROM jobs").fetchone()[0]
    return {**out, "posted": round(dated / max(total, 1), 4)}


def _check(con: sqlite3.Connection, total: int) -> None:
    if con.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise SearchIndexError("the built file is damaged")
    for table in ("jobs", "facet", "fts"):
        if con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] != total:
            raise SearchIndexError(f"{table} does not hold every job")
    if con.execute(
        "SELECT count(*) FROM alias a WHERE EXISTS (SELECT 1 FROM jobs j WHERE j.key = a.key)"
    ).fetchone()[0]:
        raise SearchIndexError("a hidden duplicate is also shown")


# --- commands ---------------------------------------------------------------------------------


def _built_ts(text: str) -> int:
    return int(datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC).timestamp())


def guard(manifest: dict, previous: dict | None) -> None:
    """Refuse a file that lost over 40% of the jobs, in total or in one region."""
    if previous is None:
        return
    pairs = [("all", manifest["rows"], previous["rows"])]
    old = previous.get("by_region") or {}
    pairs += [
        (k, manifest["by_region"].get(k, 0), n) for k, n in old.items() if n >= MIN_REGION_ROWS
    ]
    for name, now, before in pairs:
        if now < MIN_KEEP_RATIO * before:
            raise SearchIndexError(
                f"refusing to publish: {name} has {now} jobs, "
                f"under {MIN_KEEP_RATIO:.0%} of the last {before}"
            )


def build(work: Path, store: ji.ReleaseStore | None = None) -> dict:
    """work/index.sqlite (from `index-merge`) -> work/search-out/{search-*.sqlite.gz, manifest}.
    With a store the last published file gives the 60% guard and the places of carried-over jobs."""
    started = time.monotonic()
    index = work / "index.sqlite"
    if not index.exists():
        raise SearchIndexError("index.sqlite is missing: run `jobs index-merge` first")
    out = work / OUT
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    old_manifest = live_manifest(store) if store else None
    old_file = _fetch_previous(store, old_manifest, work) if store and old_manifest else None

    con = sqlite3.connect(index)
    try:
        built_at = dict(con.execute("SELECT key, value FROM meta"))["built_at"]
        index_rows = con.execute("SELECT count(*) FROM jobs").fetchone()[0]
    finally:
        con.close()
    version = datetime.fromtimestamp(_built_ts(built_at), UTC).strftime("%Y%m%dT%H%MZ")
    extras = _shard_extras(sorted((work / "shards").glob("*.jsonl.gz")))
    rows = read_rows(index, extras, _previous_extras(old_file))
    readable = len(rows)
    rows = hide_duplicates(rows)
    if not rows:
        raise SearchIndexError("the index holds no jobs")

    db, gz = work / "search.sqlite", out / f"search-{version}.sqlite.gz"
    numbers = build_file(rows, db, {
        "version": version, "built_at": built_at, "index_rows": str(index_rows),
        "hidden_duplicates": str(readable - len(rows)), "source_file": f"index-{version}.sqlite.gz",
    })  # fmt: skip
    with (
        db.open("rb") as src,
        gz.open("wb") as raw,
        gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=6, mtime=0) as dst,
    ):
        shutil.copyfileobj(src, dst, 1 << 20)
    manifest = {
        "schema": SCHEMA_VERSION, "file": gz.name, "version": version, "built_at": built_at,
        "rows": len(rows), "bytes": gz.stat().st_size, "sqlite_bytes": db.stat().st_size,
        "sha256": ji._sha256(gz), "index_rows": index_rows,
        "hidden_duplicates": readable - len(rows), **numbers,
    }  # fmt: skip
    guard(manifest, old_manifest)
    (out / MANIFEST).write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    return {**{k: v for k, v in manifest.items() if k not in ("sha256", "schema")},
            "seconds": round(time.monotonic() - started, 1)}  # fmt: skip


def write_sample(db: Path, path: Path, size: int = 300) -> None:
    """Random jobs with their labels as TSV, to check by hand. Local use only."""
    con = sqlite3.connect(db)
    try:
        enums = json.loads(con.execute("SELECT value FROM meta WHERE key = 'enums'").fetchone()[0])
        name = {k: {e["id"]: e["slug"] for e in v} for k, v in enums.items()}
        kinds = ("field", "role", "level", "mode", "type")
        lines = ["\t".join(("title", "location", "country", "city", *kinds, "correct?"))]
        for title, location, country, city, *numbers in con.execute(
            "SELECT j.title, j.location, j.country, j.city, f.field, f.role, f.level, f.mode,"
            " f.type"
            " FROM jobs j JOIN facet f USING(id) ORDER BY random() LIMIT ?",
            (size,),
        ):
            found = [name[k].get(n, "") for k, n in zip(kinds, numbers, strict=True)]
            lines.append("\t".join((title, location or "", country, city or "", *found, "")))
    finally:
        con.close()
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def live_manifest(store: ji.ReleaseStore) -> dict | None:
    """The published search manifest, finishing a swap an earlier run left half done."""
    assets = store.assets()
    asset = assets.get(MANIFEST)
    if asset is None and MANIFEST_NEXT in assets:
        asset = assets[MANIFEST_NEXT]
        store.rename(asset, MANIFEST)
    if asset is None:
        return None
    try:
        m = json.loads(store.download(asset))
        if _FILE_RE.match(m["file"]) and len(m["sha256"]) == 64 and m["rows"] > 0:
            return m
    except (ValueError, KeyError, TypeError):
        pass
    raise SearchIndexError("the published search manifest is not valid")


def _fetch_previous(store: ji.ReleaseStore, manifest: dict, work: Path) -> Path | None:
    """Only a help for carried-over jobs, so a failure is a warning."""
    try:
        data = store.download(store.assets()[manifest["file"]])
        if hashlib.sha256(data).hexdigest() != manifest["sha256"]:
            raise SearchIndexError("sha256 differs")
        path = work / "search-previous.sqlite"
        path.write_bytes(gzip.decompress(data))
        return path
    except (ji.JobIndexError, SearchIndexError, KeyError, OSError, EOFError) as exc:
        print(
            f"::warning::search-file: previous file not read ({type(exc).__name__})",
            file=sys.stderr,
        )
        return None


def publish(store: ji.ReleaseStore, work: Path) -> dict:
    """The file first, the manifest last, then remove all but the newest 3 search files."""
    path = work / OUT / MANIFEST
    if not path.exists():
        raise SearchIndexError("nothing to publish: no search manifest was built")
    manifest_bytes = path.read_bytes()
    manifest = json.loads(manifest_bytes)
    name = manifest["file"]
    data = (work / OUT / name).read_bytes()
    if hashlib.sha256(data).hexdigest() != manifest["sha256"]:
        raise SearchIndexError("the built search file does not match its manifest")
    live = live_manifest(store)
    if live is not None and live["file"] == name:
        raise SearchIndexError(f"{name} is already published")
    guard(manifest, live)

    store.upload(name, data)
    new = store.upload(MANIFEST_NEXT, manifest_bytes)
    old = store.assets().get(MANIFEST)
    if old:
        store.delete(old)
    store.rename(new, MANIFEST)

    removed = 0
    try:
        assets = store.assets()
        files = sorted((n for n in assets if _FILE_RE.match(n)), reverse=True)
        keep = {name, *[n for n in files if n != name][: KEEP - 1]}
        for n in files:
            if n not in keep:
                store.delete(assets[n])
                removed += 1
    except ji.JobIndexError as exc:  # published already; the next run cleans up
        print(f"::warning::search-file: clean-up incomplete: {exc}", file=sys.stderr)
    return {
        "published": name,
        "rows": manifest["rows"],
        "bytes": manifest["bytes"],
        "removed": removed,
    }
