"""Lightweight, offline location -> country classifier.

Maps a job posting's free-text location string(s) to 'US' | 'IN' | 'EU' | 'other'
('EU' = Europe: the EU-27 plus UK, Switzerland, Norway and Iceland).
No external geocoding calls — pure string matching against curated signal
lists, O(1) per posting (all lookups are against small fixed tuples/sets).
Wired into ingest.py at the same point location_type is captured, so every
newly-ingested posting gets classified at insert time. Deliberately
conservative: an unmatched or ambiguous string falls back to 'other' rather
than guessing.
"""
from __future__ import annotations

import re

# --- US signals -------------------------------------------------------
_US_STATE_NAMES: dict[str, str] = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR",
    "california": "CA", "colorado": "CO", "connecticut": "CT", "delaware": "DE",
    "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID",
    "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS",
    "kentucky": "KY", "louisiana": "LA", "maine": "ME", "maryland": "MD",
    "massachusetts": "MA", "michigan": "MI", "minnesota": "MN",
    "mississippi": "MS", "missouri": "MO", "montana": "MT", "nebraska": "NE",
    "nevada": "NV", "new hampshire": "NH", "new jersey": "NJ",
    "new mexico": "NM", "new york": "NY", "north carolina": "NC",
    "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR",
    "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC",
    "south dakota": "SD", "tennessee": "TN", "texas": "TX", "utah": "UT",
    "vermont": "VT", "virginia": "VA", "washington": "WA",
    "west virginia": "WV", "wisconsin": "WI", "wyoming": "WY",
    "district of columbia": "DC",
}
# 2-letter abbreviations. Only matched with a strict ", XX" boundary (see
# _has_state_abbr below) — several of these collide with common English
# words ("in", "or", "me", "hi", "pa", ...) so a bare word match would be
# too noisy.
_US_STATE_ABBRS = set(_US_STATE_NAMES.values())

_US_CITIES = (
    "new york city", "new york, ny", "san francisco", "los angeles",
    "chicago", "houston", "phoenix", "philadelphia", "san antonio",
    "san diego", "dallas", "austin", "san jose", "fort worth",
    "jacksonville", "columbus", "charlotte", "indianapolis", "seattle",
    "denver", "boston", "nashville", "portland", "las vegas", "detroit",
    "memphis", "atlanta", "miami", "minneapolis", "raleigh", "cincinnati",
    "pittsburgh", "sacramento", "orlando", "st. louis", "saint louis",
    "tampa", "salt lake city", "kansas city", "mountain view",
    "palo alto", "menlo park", "redwood city", "sunnyvale", "cupertino",
    "santa clara", "irvine", "santa monica", "brooklyn", "arlington, va",
    "bellevue, wa", "cambridge, ma", "washington, dc", "washington dc",
    "washington, d.c.",
)

# Punctuated abbreviations are distinctive enough to match as plain
# substrings (word-boundary regex is unreliable when a pattern ends in
# punctuation like a period). Everything else is word-bounded below to
# avoid collisions like "in"/"india" matching inside "Indiana".
_US_MARKERS_SUBSTR = ("u.s.a.", "u.s.a", "u.s.")
_US_MARKERS_WORD = (
    "united states", "usa",
    "remote - us", "remote (us)", "remote, us", "remote-us", "remote us",
    "remote - usa", "remote (usa)", "us remote", "usa remote",
)

# --- India signals ------------------------------------------------------
_INDIA_CITIES = (
    "bangalore", "bengaluru", "hyderabad", "pune", "mumbai", "new delhi",
    "delhi", "delhi ncr", "gurgaon", "gurugram", "noida", "chennai",
    "kolkata", "calcutta", "ahmedabad", "chandigarh", "jaipur", "kochi",
    "cochin", "coimbatore", "indore", "nagpur", "vadodara", "thane",
    "navi mumbai", "trivandrum", "thiruvananthapuram", "visakhapatnam",
    "vizag", "mysore", "mysuru", "surat", "lucknow", "bhopal",
)

_INDIA_MARKERS = (
    "india", "remote - in", "remote (in)", "remote, india", "remote - india",
    "remote (india)", "india remote",
)
# All word-bounded (see _US_MARKERS_SUBSTR/_WORD comment) — bare "in"/"india"
# would otherwise substring-match inside "Indiana" etc.

_STATE_ABBR_RE = re.compile(r",\s*([a-z]{2})\b")


def _norm(s: str) -> str:
    return re.sub(r"\s+", " ", s.strip().lower())


def _has_word(haystack: str, needle: str) -> bool:
    return re.search(rf"\b{re.escape(needle)}\b", haystack) is not None


def _has_us_state_abbr(blob: str) -> bool:
    """Match a 2-letter state code only right after a comma (e.g. 'Austin,
    TX' or 'Remote, NY') to avoid false positives on words like 'in'/'or'."""
    for m in _STATE_ABBR_RE.finditer(blob):
        if m.group(1).upper() in _US_STATE_ABBRS:
            return True
    return False


# --- Europe signals (EU-27 + UK, CH, NO, IS) -------------------------------
_EU_COUNTRIES = (
    # EU-27 (English + common native spellings)
    "austria", "osterreich", "österreich", "belgium", "belgique", "belgie", "belgië", "bulgaria",
    "croatia", "hrvatska", "cyprus", "czech republic", "czechia", "cesko", "česko", "denmark",
    "danmark", "estonia", "eesti", "finland", "suomi", "france", "germany", "deutschland",
    "greece", "hellas", "hungary", "magyarorszag", "magyarország", "ireland", "republic of ireland",
    "italy", "italia", "latvia", "latvija", "lithuania", "lietuva", "luxembourg", "malta",
    "netherlands", "the netherlands", "nederland", "holland", "poland", "polska", "portugal",
    "romania", "românia", "slovakia", "slovensko", "slovenia", "slovenija", "spain", "españa",
    "espana", "sweden", "sverige",
    # non-EU Europe in scope
    "united kingdom", "great britain", "england", "scotland", "wales", "northern ireland",
    "switzerland", "schweiz", "suisse", "svizzera", "norway", "norge", "iceland",
)
_EU_MARKERS_WORD = (
    "europe", "european union", "emea", "eu remote", "remote eu", "remote - eu", "remote (eu)",
    "remote, eu", "remote-eu", "eu", "uk", "dach", "benelux", "nordics",
)
_EU_MARKERS_SUBSTR = ("u.k.",)
_EU_CITIES = (
    "london", "manchester", "edinburgh", "glasgow", "bristol", "leeds", "belfast", "oxford",
    "reading, uk", "birmingham, uk", "cambridge, uk",
    "berlin", "munich", "münchen", "muenchen", "hamburg", "frankfurt", "cologne", "köln", "koln",
    "stuttgart", "dusseldorf", "düsseldorf", "leipzig", "dresden", "nuremberg", "nürnberg",
    "amsterdam", "rotterdam", "the hague", "eindhoven", "utrecht", "delft",
    "dublin", "cork", "galway", "limerick",
    "paris", "lyon", "toulouse", "marseille", "nantes", "lille", "bordeaux", "sophia antipolis", "grenoble",
    "madrid", "barcelona", "valencia", "seville", "sevilla", "malaga", "málaga", "bilbao",
    "lisbon", "lisboa", "porto", "braga",
    "warsaw", "warszawa", "krakow", "kraków", "wroclaw", "wrocław", "gdansk", "gdańsk", "poznan",
    "poznań", "lodz", "łódź", "katowice",
    "prague", "praha", "brno", "vienna", "wien", "graz", "linz",
    "stockholm", "gothenburg", "göteborg", "malmo", "malmö", "copenhagen", "københavn", "aarhus",
    "helsinki", "espoo", "tampere", "oslo", "bergen", "trondheim", "reykjavik",
    "zurich", "zürich", "geneva", "genève", "basel", "lausanne", "bern", "zug",
    "milan", "milano", "rome", "roma", "turin", "torino", "bologna", "florence", "firenze", "naples",
    "brussels", "bruxelles", "brussel", "antwerp", "ghent", "leuven",
    "bucharest", "bucurești", "cluj-napoca", "cluj", "iasi", "iași", "timisoara", "timișoara",
    "budapest", "debrecen", "sofia", "plovdiv", "athens", "thessaloniki", "zagreb", "ljubljana",
    "bratislava", "kosice", "košice", "tallinn", "tartu", "riga", "vilnius", "kaunas",
    "luxembourg city", "valletta", "nicosia", "limassol",
)
# ISO-3166 alpha-2 codes that are unambiguous next to US state codes (DE =
# Delaware and MT = Montana are excluded; IS / NO collide with English words).
_EU_ISO = frozenset({
    "AT", "BE", "BG", "HR", "CY", "CZ", "DK", "EE", "FI", "FR", "GR", "HU", "IE", "IT", "LV",
    "LT", "LU", "NL", "PL", "PT", "RO", "SK", "SI", "ES", "SE", "GB", "UK", "CH",
})
# Every European ISO code, used where the code is known to be a country code
# (the "City, CC, postal" form below) — there DE/MT/NO/IS are safe.
_EU_ISO_ALL = _EU_ISO | {"DE", "MT", "NO", "IS"}
# A whole comma-separated segment that is just the 2-letter code: "Lyon, FR".
_ISO_SEGMENT_RE = re.compile(r"(?:^|,)\s*([a-z]{2})\s*(?=,|$)")

# Foreign (non-US, non-India, non-Europe) country / province names. If one is
# present (and no explicit US marker), the 2-letter / state-name / city
# heuristics below must NOT fire: "Mirabel, Quebec, CA" is Canada (not
# California).
_FOREIGN_WORDS = (
    "canada", "mexico", "brazil", "argentina", "australia", "new zealand", "china", "japan",
    "singapore", "malaysia", "philippines", "indonesia", "vietnam", "thailand",
    "united arab emirates", "saudi arabia", "israel", "turkey", "egypt", "nigeria",
    "south africa", "kenya", "ukraine", "colombia", "chile", "peru", "costa rica",
    "quebec", "ontario", "british columbia", "alberta", "manitoba", "saskatchewan",
    "nova scotia", "new brunswick", "south korea", "hong kong", "taiwan", "pakistan",
    "bangladesh", "sri lanka", "nepal", "qatar", "kuwait", "morocco", "serbia",
    "russia", "belarus", "georgia, tbilisi", "tbilisi", "armenia", "dubai", "abu dhabi",
)


def _has_eu_iso_segment(blob: str) -> bool:
    return any(m.group(1).upper() in _EU_ISO for m in _ISO_SEGMENT_RE.finditer(blob))


def _us_state_abbrs(blob: str) -> set[str]:
    return {m.group(1).upper() for m in _STATE_ABBR_RE.finditer(blob)} & _US_STATE_ABBRS


# SuccessFactors / iCIMS-style "City, CC, 12345": the 2-letter token before the
# postal code is a COUNTRY code (ISO), not a state.
_CC_ZIP_RE = re.compile(r",\s*([a-z]{2})\s*,\s*([a-z0-9][a-z0-9 -]{2,9})$")
_ZIP5_RE = re.compile(r"^\d{5}(-\d{4})?$")


def _cc_zip_verdict(blob: str) -> str | None:
    m = _CC_ZIP_RE.search(blob)
    if not m:
        return None
    cc, zipc = m.group(1).upper(), m.group(2).strip()
    if cc == "IN":
        return "IN" if re.fullmatch(r"\d{6}", zipc) else ("US" if _ZIP5_RE.match(zipc) else "other")
    if cc in ("DE", "MT"):
        # ZIP+4 is US-only; Malta postcodes are "ABC 1234", so 5 digits after MT
        # is Montana. DE + 5 digits is a German PLZ (Delaware loses the tie).
        if re.fullmatch(r"\d{5}-\d{4}", zipc) or (cc == "MT" and re.fullmatch(r"\d{5}", zipc)):
            return "US"
        return "EU"
    if cc in _EU_ISO_ALL:
        return "EU"
    if cc in _US_STATE_ABBRS and not _ZIP5_RE.match(zipc):
        return "other"                      # state-looking code with a foreign postal format
    return None


def _classify_one(blob: str) -> str:
    """One location string -> 'IN' | 'US' | 'EU' | 'other'. Order matters:
    India, explicit US markers, "City, CC, postal", explicit Europe (country
    names, ", FR"-style ISO segment, Europe/EMEA markers), other foreign
    countries, then city / state heuristics (US state codes beat an ambiguous
    European city name: "Dublin, OH" and "Paris, TX" are US)."""
    for city in _INDIA_CITIES:
        if _has_word(blob, city):
            return "IN"
    for marker in _INDIA_MARKERS:
        if _has_word(blob, marker):
            return "IN"

    for marker in _US_MARKERS_SUBSTR:
        if marker in blob:
            return "US"
    for marker in _US_MARKERS_WORD:
        if _has_word(blob, marker):
            return "US"
    verdict = _cc_zip_verdict(blob)
    if verdict is not None:
        return verdict
    for word in _EU_COUNTRIES:
        if _has_word(blob, word):
            return "EU"
    if _has_eu_iso_segment(blob):
        return "EU"
    for marker in _EU_MARKERS_SUBSTR:
        if marker in blob:
            return "EU"
    for marker in _EU_MARKERS_WORD:
        if _has_word(blob, marker):
            return "EU"
    for word in _FOREIGN_WORDS:
        if _has_word(blob, word):
            return "other"
    states = _us_state_abbrs(blob)
    eu_city = any(_has_word(blob, c) for c in _EU_CITIES)
    if eu_city:
        # "Berlin, DE" / "Valletta, MT": the European code wins next to a
        # European city; any other US state code ("Paris, TX") means the US.
        if not (states - {"DE", "MT"}) and not any(_has_word(blob, st) for st in _US_STATE_NAMES):
            return "EU"
        return "US"
    for city in _US_CITIES:
        if city in blob:
            return "US"
    for state in _US_STATE_NAMES:
        if _has_word(blob, state):
            return "US"
    if states:
        return "US"
    return "other"


def classify_country(location: str | None, locations: list[str] | None = None) -> str | None:
    """Classify a posting's location into 'US' | 'IN' | 'EU' | 'other'.

    Each location string is classified on its own (see _classify_one); a
    multi-location posting takes the first of IN > US > EU that any of its
    locations hit (India-first precedence: a job open in Pune and London is
    'IN'; one open in New York and Berlin is 'US'), else 'other'. Returns None when
    there's nothing to classify (no location text at all) so callers can
    leave the column NULL rather than writing a meaningless 'other'.
    """
    candidates = [location] if location else []
    if locations:
        candidates.extend(loc for loc in locations if loc)
    blobs = []
    for c in candidates:
        b = _norm(c)
        if b and b not in blobs:
            blobs.append(b)
    if not blobs:
        return None
    verdicts = {_classify_one(b) for b in blobs}
    if "IN" in verdicts:
        return "IN"
    if "US" in verdicts:
        return "US"
    if "EU" in verdicts:
        return "EU"
    return "other"
