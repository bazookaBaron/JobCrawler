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
    "nashik", "aurangabad", "mangalore", "mangaluru", "hubli", "belgaum", "belagavi", "madurai",
    "trichy", "tiruchirappalli", "vijayawada", "warangal", "rajkot", "kanpur", "varanasi", "patna",
    "ranchi", "bhubaneswar", "raipur", "guwahati", "dehradun", "mohali", "ludhiana", "faridabad",
    "ghaziabad", "gandhinagar", "kozhikode", "puducherry", "manesar", "goa",
    "jamshedpur", "jamnagar", "hosur", "vapi", "silvassa", "baddi", "kolhapur", "solapur", "amritsar",
    "jalandhar", "udaipur", "jodhpur", "ajmer", "prayagraj", "allahabad", "agra", "meerut", "gwalior",
    "jabalpur", "bhilai", "bilaspur", "cuttack", "rourkela", "dhanbad", "siliguri", "durgapur",
    "muzaffarpur", "anantapur", "tirupati", "tirupur", "vellore", "erode", "guntur", "nellore",
    "kakinada", "rajahmundry", "thrissur", "panipat", "sonipat", "panchkula", "zirakpur", "bharuch",
    "ankleshwar", "panaji", "sriperumbudur", "oragadam", "sambhajinagar",
)
# The same name is a city elsewhere too: ignored when one of these words is present.
_INDIA_HOMONYMS = {"agra": ("ks", "kansas"), "hyderabad": ("pakistan", "sindh", "pk"), "kochi": ("japan", "jp")}

_INDIA_MARKERS = (
    "india", "remote - in", "remote (in)", "remote, india", "remote - india",
    "remote (india)", "india remote",
)
# All word-bounded (see _US_MARKERS_SUBSTR/_WORD comment) — bare "in"/"india"
# would otherwise substring-match inside "Indiana" etc.
_INDIA_STATES = (
    "karnataka", "maharashtra", "telangana", "tamil nadu", "kerala", "gujarat", "haryana",
    "uttar pradesh", "andhra pradesh", "madhya pradesh", "rajasthan", "west bengal", "odisha",
    "jharkhand", "uttarakhand", "chhattisgarh", "himachal pradesh",
)
# Indian state codes, trusted only next to the country code: "IN, KA, Hubli", "Salem, TN, IN".
_INDIA_STATE_ABBRS = frozenset(
    "ap ar as br cg ch ct dl ga gj hp hr jh jk ka kl la mh ml mn mp mz nl od or pb py rj sk tg tn tr ts "
    "uk up ut wb".split())
_INDIA_CODE_RE = re.compile(r"^in\s*[,\-.]\s*([a-z]{2})\b|,\s*([a-z]{2})\s*,\s*in$")
# These cannot be mistaken for a US state or a European country: "Hubli, KA".
_INDIA_STATE_ONLY = frozenset({"ka", "mh", "ts", "kl", "gj", "rj", "wb"})

_STATE_ABBR_RE = re.compile(r",\s*([a-z]{2})\b")


def _norm(s: str) -> str:
    return re.sub(r"\s+", " ", s.strip().lower())


def _has_word(haystack: str, needle: str) -> bool:
    return re.search(rf"\b{re.escape(needle)}\b", haystack) is not None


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
    "bonn", "essen", "dortmund", "bremen", "hannover", "hanover, germany", "mannheim", "karlsruhe",
    "heidelberg", "darmstadt", "walldorf", "aachen", "wolfsburg", "regensburg", "erlangen", "potsdam",
    "ingolstadt", "augsburg", "wiesbaden",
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


# A 2-letter code after one of these cities is the CITY's country / province, not
# the US state it looks like: "Tel Aviv, IL", "Toronto, CA", "Bogota, CO". With any
# other state code the US town is meant ("Vancouver, WA", "Melbourne, FL").
_FOREIGN_CITY_CODES: dict[str, tuple[str, ...]] = {
    "IL": ("tel aviv", "tel aviv-yafo", "herzliya", "haifa", "jerusalem", "ramat gan", "petah tikva",
           "petach tikva", "yokneam", "netanya", "ra'anana", "raanana", "rehovot", "beer sheva", "rishon lezion",
           "hod hasharon", "kfar saba", "caesarea"),
    "CA": ("toronto", "vancouver", "montreal", "montréal", "calgary", "ottawa", "edmonton", "mississauga",
           "winnipeg", "halifax", "waterloo", "kitchener", "markham", "burnaby", "laval", "brampton",
           "quebec city", "kelowna", "saskatoon", "regina"),
    "CO": ("bogota", "bogotá", "medellin", "medellín", "cali", "barranquilla", "bucaramanga"),
    "AR": ("buenos aires", "cordoba", "córdoba", "rosario", "mendoza"),
    "MA": ("casablanca", "rabat", "tangier", "tanger", "marrakech", "marrakesh"),
    "ID": ("jakarta", "bandung", "surabaya", "bali", "denpasar"),
    "MD": ("chisinau", "chișinău"),
    "PA": ("panama city", "panama", "ciudad de panama"),
    "AL": ("tirana",),
    "TN": ("tunis",),
    "AZ": ("baku",),
    "MN": ("ulaanbaatar",),
    "MO": ("macau", "macao"),
    "SK": ("regina", "saskatoon"),
    "NL": ("st. john's", "st john's"),
}
# Country codes (ISO alpha-2) that are neither a US state nor a country in scope,
# and Canadian provinces. AL/AR/AZ/CA/CO/ID/IL/IN/MA/... are left out on purpose.
_FOREIGN_ISO = frozenset(
    "AE AU BD BR BY CL CN CR EC EG HK JP KE KR KW KZ LK MX MY NG NP NZ PH PK QA RS RU SA SG TH TR TW "
    "UA UY VN ZA".split())
_CA_PROVINCES = frozenset("AB BC MB NB NS ON PE QC".split())
_ISO3_EU = frozenset(
    "AUT BEL BGR CHE CYP CZE DEU DNK ESP FRA GBR GRC HRV HUN IRL ISL ITA LTU LUX LVA MLT NLD NOR "
    "POL PRT ROU SVK SVN SWE".split())
_ISO3_FOREIGN = frozenset("ARE ARG AUS BRA CAN CHL CHN COL CRI IDN ISR JPN KOR MEX MYS NZL PAK SGP THA TUR "
                          "TWN VNM ZAF".split())
# "IND.Pune", "DEU-Munich", "CAN - Toronto": a 3-letter country code up front.
_ISO3_LEAD_RE = re.compile(r"^([a-z]{3})\s*[.\-]\s*(?=[a-z])")
_US_LEAD_RE = re.compile(r"^(?:the )?us(?=$|\s*[,\-–:/(.]|\s+(?:remote|only|based|virtual|nationwide|anywhere)\b)")
_US_SEGMENT_RE = re.compile(r"[,(/\-–]\s*us\s*(?=$|[,)/\-–])|\b(?:in|within|across|anywhere)\s+(?:the\s+)?us\s*(?=$|[,)])")
_NOT_US_RE = re.compile(r"\b(?:non|not|outside|excluding|except)\b[\s\-]*(?:in\s+|of\s+)?(?:the\s+)?us\b")


def _us_state_abbrs(blob: str) -> set[str]:
    return {m.group(1).upper() for m in _STATE_ABBR_RE.finditer(blob)} & _US_STATE_ABBRS


def _is_india(blob: str) -> bool:
    if blob == "in":            # a feed that gives the country code alone, next to "US", "GB", "PL"
        return True
    for city in _INDIA_CITIES:
        if _has_word(blob, city) and not any(_has_word(blob, w) for w in _INDIA_HOMONYMS.get(city, ())):
            return True
    if any(_has_word(blob, marker) for marker in _INDIA_MARKERS + _INDIA_STATES):
        return True
    m = _INDIA_CODE_RE.search(blob)
    if m and (m.group(1) or m.group(2)) in _INDIA_STATE_ABBRS:
        return True
    return False


def _is_us(blob: str) -> bool:
    """The text itself says United States ("US, TX, Austin", "Remote - US")."""
    if any(marker in blob for marker in _US_MARKERS_SUBSTR):
        return True
    if _has_word(blob, "united states") or _has_word(blob, "usa"):
        return True
    if _NOT_US_RE.search(blob):
        return False
    return bool(any(_has_word(blob, marker) for marker in _US_MARKERS_WORD)
                or _US_LEAD_RE.search(blob) or _US_SEGMENT_RE.search(blob))


def _has_us_city(blob: str) -> bool:
    # letters may not touch the name ("Austintown", "Charlottetown" are other places)
    return any(re.search(rf"(?<![a-z]){re.escape(c)}(?![a-z])", blob) for c in _US_CITIES)


# SuccessFactors / iCIMS-style "City, CC, 12345": the 2-letter token before the
# postal code is a COUNTRY code (ISO), not a state.
_CC_ZIP_RE = re.compile(r",\s*([a-z]{2})\s*,\s*((?=[^,]*\d)[a-z0-9][a-z0-9 -]{2,9})$")
_ZIP5_RE = re.compile(r"^\d{5}(-\d{4})?$")


def _cc_zip_verdict(blob: str) -> str | None:
    m = _CC_ZIP_RE.search(blob)
    if not m:
        return None
    cc, zipc = m.group(1).upper(), m.group(2).strip()
    if cc == "IN":
        return "IN" if re.fullmatch(r"\d{3} ?\d{3}", zipc) else ("US" if _ZIP5_RE.match(zipc) else "other")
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


# US towns named after a European country, trusted only with these state codes. Other
# codes stay European: MI is also Milan, CT Catalonia, NH Noord-Holland, VA Varese.
_US_TOWN_STATES: dict[str, frozenset[str]] = {
    "holland": frozenset({"MI", "OH", "PA", "NY", "TX"}), "poland": frozenset({"OH", "ME", "NY"}),
    "malta": frozenset({"NY", "OH"}), "north wales": frozenset({"PA"}),
}
_US_TAIL_RE = re.compile(r",\s*([a-z]{2})(?:[\s,]+\d{5}(?:-\d{4})?)?$")
# "New Scotland Avenue", "12 England Street": a street or town name, not the country
_STREET = r"(?:avenue|ave|street|st|road|rd|drive|dr|boulevard|blvd|lane|ln|parkway|pkwy|highway|hwy)"
_CA_LEAD_RE = re.compile(r"^(?:ca|can)\s*[-,]\s*.*,\s*(?:ab|bc|mb|nb|nl|ns|on|pe|qc|sk)$")


def _us_despite_eu_word(blob: str) -> bool:
    """The text ends in a US state and its European country word is part of a name."""
    m = _US_TAIL_RE.search(blob)
    if not m or m.group(1).upper() not in _US_STATE_ABBRS:
        return False
    state = m.group(1).upper()
    if any(state in states and _has_word(blob, town) for town, states in _US_TOWN_STATES.items()):
        return True
    words = [w for w in _EU_COUNTRIES if _has_word(blob, w)]
    return bool(words) and all(
        re.search(rf"\bnew {re.escape(w)}\b|\b{re.escape(w)}\s+{_STREET}\b", blob) for w in words)


def _classify_one(blob: str) -> str:
    """One location string -> 'IN' | 'US' | 'EU' | 'other'. Order matters:
    India, explicit US, a US city WITH a US state code, "City, CC, postal",
    explicit Europe (country names, ", FR"-style ISO segment, Europe/EMEA
    markers), other foreign countries / codes, then city / state heuristics (US
    state codes beat an ambiguous European city name: "Dublin, OH" is US)."""
    if _is_india(blob):
        return "IN"
    if _is_us(blob):
        return "US"
    segments = [x.strip().upper() for x in blob.split(",")]
    lead = _ISO3_LEAD_RE.match(blob)
    codes = {x for x in segments if len(x) in (2, 3)} | ({lead.group(1).upper()} if lead else set())
    if ("IND" in codes and not _has_us_city(blob)) or (codes & {c.upper() for c in _INDIA_STATE_ONLY}):
        return "IN"
    # "Tel Aviv, IL": this IL is Israel, so it must not count as Illinois below
    foreign_codes = {cc for cc, cities in _FOREIGN_CITY_CODES.items()
                     if cc in codes and any(_has_word(blob, c) for c in cities)}
    codes -= foreign_codes
    states = _us_state_abbrs(blob) - foreign_codes
    us_city = _has_us_city(blob)
    if us_city and states - {"DE", "MT", "IN"}:
        return "US"

    if _CA_LEAD_RE.search(blob):            # "CA-Colonsay, SK": Saskatchewan, not Slovakia
        return "other"
    verdict = _cc_zip_verdict(blob)
    if verdict is not None:
        return verdict
    if _us_despite_eu_word(blob):
        return "US"
    for word in _EU_COUNTRIES:
        if _has_word(blob, word):
            return "EU"
    if codes & (_EU_ISO | _ISO3_EU):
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
    if codes & (_FOREIGN_ISO | _ISO3_FOREIGN) or (foreign_codes and not states):
        return "other"
    if codes & _CA_PROVINCES and not (states - {"CA"}):   # "London, ON", "Kelowna, BC, CA"
        return "other"
    eu_city = any(_has_word(blob, c) for c in _EU_CITIES)
    if eu_city:
        # "Berlin, DE" / "Valletta, MT": the European code wins next to a
        # European city; any other US state code ("Paris, TX") means the US.
        if not (states - {"DE", "MT"}) and not any(_has_word(blob, st) for st in _US_STATE_NAMES):
            return "EU"
        return "US"
    if us_city or states or any(_has_word(blob, st) for st in _US_STATE_NAMES):
        return "US"
    return "other"


# Several places in one string: "New York, NY; Toronto, ON", "Pune | London".
_SPLIT_RE = re.compile(r"\s*[;|•\n]\s*|\s+/\s+")


def _parts(text: str) -> list[str]:
    return [b for b in (_norm(p) for p in _SPLIT_RE.split(text.replace("_", " "))) if b]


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
        blobs.extend(b for b in _parts(c) if b not in blobs)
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
