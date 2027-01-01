"""Job title -> at most one role of the public catalogue (data/role_catalog.json).

The role must END the job title (English titles put the head noun last), so
"Nurse Manager" is not a nurse and "Sales Executive Assistant" is not a sales
executive. The longest phrase wins. Precision before recall: when in doubt the
answer is no role.

    match_title("Sr. SDE II, Payments") -> Match(software-engineer, "senior", False)
"""

from __future__ import annotations

import functools
import json
import re
from dataclasses import dataclass

from src.shared.constants import get_data_dir

CATALOGUE = "role_catalog.json"


@dataclass(frozen=True, slots=True)
class Role:
    slug: str
    label: str
    field: str


@dataclass(frozen=True, slots=True)
class Match:
    role: Role | None
    level: str  # entry | mid | senior | lead | unknown (only what the title says)
    internship: bool


# --- normalisation -----------------------------------------------------------------

_REWRITES: tuple[tuple[re.Pattern[str], str], ...] = tuple(
    (re.compile(pat), repl)
    for pat, repl in (
        (r"[‐-―−]", "-"),
        ("_", " - "),  # "IN_Senior Associate_Data Engineer_Pune"
        # "Relationship Manager-Equipment Finance", "Manager-Payroll"
        (
            r"\b(manager|executive|officer|associate|analyst|consultant|specialist|head|developer"
            r"|engineer|trainee|intern)-(?=[a-z])(?!(?:in|to|level|led|at|on)\b)",
            r"\1 - ",
        ),
        (r"\(?(?<![a-z])[mfwdhx](?:\s*/\s*[mfwdhx*]){1,3}(?![a-z])\)?", " "),  # (m/f/d)
        (r"\bu[ix]\s*(?:/|&|and)\s*u[ix]\b", "uiux"),
        (r"\bfull[\s-]?stack\b", "full stack"),
        (r"\bfront[\s-]end\b", "frontend"),
        (r"\bback[\s-]end\b", "backend"),
        (r"\bcyber[\s-]?security\b", "cyber security"),
        (r"\be-commerce\b", "ecommerce"),
        (r"\bnon-profit\b", "nonprofit"),
        (r"\bpre[\s-]sales\b", "presales"),
        (r"(?<![a-z])(?:\.net\b|dot\s?net\b)", " .net"),
        (r"\bnode(?:\.|\s)?js\b", "node.js"),
        (r"\breact\.?js\b", "react"),
        (r"\bl\s*&\s*d\b", "learning and development"),
        (r"\bhuman resources?\b", "hr"),
        (r"&", " and "),
        (r"\b(entry|mid)-level\b", r"\1 level"),
        (r"\bco-op\b", "intern"),
        (r"\b(sde|swe)-?(?=\d|i{1,3}\b)", r"\1 "),
        (r"-(?=(?:i{1,3}|iv|\d)\b)", " "),
        (r"\b(software (?:development )?(?:engineer|developer)) in test\b", "sdet"),
    )
)
_SPLIT = re.compile(r"\s*(?:[,|;:()\[\]{}•·/@]|--|\s-|-\s)\s*")
_QUALIFIER = re.compile(r" (?:for|with|at|to|on|in) .*$")  # "... for Payments"

_TOKENS = {
    "sr": "senior",
    "snr": "senior",
    "jr": "junior",
    "mgr": "manager",
    "engr": "engineer",
    "eng": "engineer",
    "dev": "developer",
    "rep": "representative",
    "reps": "representative",
    "exec": "executive",
    "asst": "assistant",
    "assoc": "associate",
    "admin": "administrator",
    "ops": "operations",
    "sde": "software engineer",
    "swe": "software engineer",
    "sw": "software",
    "rn": "registered nurse",
    "rns": "registered nurse",
    "lpn": "licensed practical nurse",
    "lvn": "licensed practical nurse",
    "cna": "certified nursing assistant",
    "sre": "site reliability engineer",
    "bde": "business development executive",
    "bdm": "business development manager",
    "sdr": "sales development representative",
    "csm": "customer success manager",
    "dba": "database administrator",
    "tpm": "technical program manager",
    "ml": "machine learning",
    "cpa": "certified public accountant",
}

# other ways of writing a catalogue role
_ALIASES = {
    "Software Engineer": (
        "software developer",
        "software development engineer",
        "software developer engineer",  # "Software Dev Engineer"
        "engineer software",
        "application developer",
        "applications developer",
    ),
    "Embedded Engineer": (
        "embedded software engineer",
        "embedded software developer",
        "embedded linux software engineer",
        "embedded developer",
    ),
    "Solutions Architect": ("solution architect",),
    "DevOps Engineer": ("devsecops engineer",),
    "MLOps Engineer": ("machine learning operations engineer",),
    "Machine Learning Engineer": ("computer vision engineer", "deep learning engineer"),
    "AI Engineer": (
        "llm engineer",
        "large language model engineer",
        "generative ai engineer",
        "genai engineer",
    ),
    "Business Intelligence Developer": ("business intelligence engineer", "bi developer"),
    "Systems Engineer": ("system engineer",),
    "Backend Engineer": (
        "backend developer",
        "backend software engineer",
        "backend software developer",
    ),
    "Frontend Engineer": (
        "frontend developer",
        "frontend software engineer",
        "frontend software developer",
    ),
    "Full Stack Developer": (
        "full stack engineer",
        "full stack software engineer",
        "full stack software developer",
        "mern stack developer",
        "mean stack developer",
    ),
    "Java Developer": (
        "java engineer",
        "java software engineer",
        "java software developer",
        "spring boot developer",
        "java microservices developer",
        "java spring microservices developer",
        "java spring boot microservices developer",
    ),
    "Python Developer": (
        "python engineer",
        "python software engineer",
        "python software developer",
    ),
    "Golang Developer": ("golang engineer", "go developer"),
    "Android Developer": ("android engineer", "android software engineer"),
    "iOS Developer": ("ios engineer", "ios software engineer"),
    "Mobile Developer": (
        "mobile engineer",
        "mobile software engineer",
        "mobile application developer",
    ),
    "React Developer": ("react engineer",),
    "Node.js Developer": ("node.js engineer",),
    "Software Engineering Intern": (
        "software engineer intern",
        "software developer intern",
        "software development intern",
        "software development engineer intern",
    ),
    "Data Scientist": ("data science intern",),
    "Engineering Manager": ("software engineering manager", "software development manager"),
    "Technical Lead": ("tech lead",),
    "QA Lead": ("test lead", "qa team lead"),
    "Team Leader": ("team lead",),
    "SDET": ("software development engineer in test",),
    "QA Engineer": ("quality assurance engineer", "software quality engineer", "qa tester"),
    "QA Analyst": ("quality assurance analyst",),
    "Automation Tester": ("qa automation engineer", "automation test engineer"),
    "Security Engineer": ("cyber security engineer",),
    "System Administrator": ("systems administrator",),
    "Finance Controller": ("financial controller",),
    "Customer Service Representative": (
        "customer service associate",
        "customer care representative",
        "call center representative",
    ),
    "Pharmacy Technician": ("pharmacy tech",),
    "Talent Acquisition Specialist": (
        "talent acquisition partner",
        "talent acquisition executive",
        "talent acquisition associate",
    ),
    "Recruiter": ("recruitment specialist", "recruitment executive", "recruitment consultant"),
    "Payroll Specialist": ("payroll analyst", "payroll associate", "payroll executive"),
    "HR Business Partner": ("hrbp",),
    "Accounts Payable Specialist": (
        "accounts payable analyst",
        "accounts payable associate",
        "accounts payable executive",
    ),
    "Accounts Receivable Specialist": (
        "accounts receivable analyst",
        "accounts receivable associate",
        "accounts receivable executive",
    ),
    "Billing Specialist": ("billing analyst",),
    "Tax Analyst": ("tax associate", "tax senior"),
    "Collections Specialist": (
        "collections executive",
        "collection executive",
        "collections analyst",
    ),
    "Customer Support Executive": ("customer service executive", "customer care executive"),
    "Customer Success Associate": ("customer success executive", "customer success specialist"),
    "Process Associate": ("process executive",),
    "Technical Support Engineer": ("support engineer",),
    "Sales Executive": ("sales officer", "sales representative"),
    "Sales Development Representative": (
        "business development representative",
        "account development representative",
    ),
    "Marketing Executive": ("marketing associate", "marketing specialist"),
    "SEO Specialist": ("seo executive", "seo analyst"),
}

# the name of the work in place of the job: "Product Management - Lending"
_WORK = {
    "product management": "product manager",
    "program management": "program manager",
    "project management": "project manager",
    "talent acquisition": "talent acquisition specialist",
}

_ROMAN = {"i": "entry", "ii": "mid", "iii": "senior", "iv": "senior", "v": "senior"}
_DIGIT = {"1": "entry", "2": "mid", "3": "senior"}
# words after the role that say nothing about which job it is
_NOISE = frozenset(
    "prn full part time ft pt remote hybrid onsite contract contractor temporary temp nights "  # noqa: SIM905
    "night days day shift weekends weekend per diem urgent hiring immediate opening job "
    "position w2 c2c fte wfh cdl a".split()
)
_STRIP = frozenset(["senior", "junior", "intern", "internship", "fresher"])
_STRIP_PAIRS = (("entry", "level"), ("mid", "level"), ("new", "grad"), ("early", "career"))
_NUMBERED = re.compile(r"^(?:\d+[a-z]{0,2}|l\d)$")


@functools.lru_cache(maxsize=100_000)
def _token(tok: str, vocab: frozenset[str]) -> str:
    if tok in _TOKENS:
        return _TOKENS[tok]
    if len(tok) > 3 and tok.endswith("s") and tok not in vocab and tok[:-1] in vocab:
        return tok[:-1]
    return tok


def _segments(title: str, vocab: frozenset[str]) -> list[list[str]]:
    text = title.lower()[:200]
    for rx, repl in _REWRITES:
        text = rx.sub(repl, text)
    out = []
    for part in _SPLIT.split(text):
        toks: list[str] = []
        for raw in part.split():
            tok = raw.strip("'\"*!?#_~<>=").rstrip(".-").lstrip("-")
            if tok:
                toks.extend(_token(tok, vocab).split())
        if toks:
            out.append(toks)
    return out


# --- catalogue ---------------------------------------------------------------------


def _slug(label: str) -> str:
    text = (
        label.lower().replace("c++", "cpp").replace(".net", "dotnet").replace("node.js", "nodejs")
    )
    return re.sub(r"[^a-z0-9]+", "-", text.replace("&", "")).strip("-")


@dataclass(frozen=True)
class Catalogue:
    phrases: dict[str, Role]
    roles: dict[str, Role]  # slug -> canonical role
    fields: dict[str, str]  # field id -> label
    vocab: frozenset[str]
    job_nouns: frozenset[str]
    longest: int


@functools.cache
def catalogue() -> Catalogue:
    data = json.loads((get_data_dir() / CATALOGUE).read_text(encoding="utf-8"))
    fields = {f["id"]: f["label"] for f in data["fields"]}
    listed = [(label, f["id"]) for f in data["fields"] for label in f["roles"]]

    words = frozenset(
        w for label, _ in listed for seg in _segments(label, frozenset()) for w in seg
    )
    words |= frozenset(w for names in _ALIASES.values() for n in names for w in n.split())

    def key(label: str) -> str:
        return " ".join(t for seg in _segments(label, words) for t in seg)

    by_key = {key(label): Role(_slug(label), label, fid) for label, fid in listed}
    phrases: dict[str, Role] = {}
    for k, role in by_key.items():
        first, _, rest = k.partition(" ")
        plain = (
            by_key.get(rest)
            if first in ("senior", "junior", "staff", "lead", "principal", "associate")
            else None
        )
        phrases[k] = plain or role
    roles = {r.slug: r for r in phrases.values()}
    by_label = {r.label: r for r in by_key.values()}
    for label, names in _ALIASES.items():
        target = by_label.get(label)
        if target is not None:
            for name in names:
                phrases.setdefault(key(name), target)
    nouns = {k.split()[-1] for k in phrases} | {
        "manager",
        "director",
        "head",
        "lead",
        "instructor",
        "trainer",
        "supervisor",
        "assistant",
        "president",
        "vp",
        "officer",
        "engineer",
        "analyst",
        "specialist",
    }
    nouns -= {"intern", "staff", "crew"}
    return Catalogue(
        phrases, roles, fields, words, frozenset(nouns), max(k.count(" ") + 1 for k in phrases)
    )


# --- matching ----------------------------------------------------------------------

_ONLY_AFTER = {
    # a short role name that is part of many other jobs: allowed words before it
    "server": {"restaurant", "banquet", "food", "cocktail", "dining", "catering"},
    "architect": {"project", "design", "licensed", "senior", "junior"},
    "producer": {"video", "content", "creative", "news", "digital", "podcast", "senior", "junior"},
    "team leader": {"operations", "process", "bpo", "shift", "warehouse", "production"},
    "team lead": {"operations", "process", "bpo", "shift", "warehouse", "production"},
    "engineering manager": {
        "senior",
        "software",
        "backend",
        "frontend",
        "platform",
        "data",
        "mobile",
        "stack",
        "cloud",
        "infrastructure",
        "security",
        "devops",
        "ai",
        "learning",
        "web",
        "product",
        "associate",
    },
    "systems engineer": {
        "it",
        "linux",
        "windows",
        "senior",
        "junior",
        "cloud",
        "infrastructure",
        "associate",
        "staff",
        "principal",
        "lead",
    },
}
_ONLY_AFTER["system engineer"] = _ONLY_AFTER["systems engineer"]
_HARDWARE = {"flight", "hardware", "vehicle", "engine", "rf", "mechanical", "electrical"}
_NEVER_AFTER = {
    "buyer": {"media"},
    "auditor": {"night"},
    "security officer": {"information"},
    "quality analyst": {"data"},
    "test engineer": _HARDWARE,
    "test manager": _HARDWARE,
}
_OTHER_OPERATIONS = {
    "sales",
    "marketing",
    "revenue",
    "hr",
    "security",
    "cloud",
    "it",
    "clinical",
    "trade",
    "banking",
    "people",
    "network",
}


def _allowed(phrase: str, before: list[str]) -> bool:
    if not before:
        return True
    prev = before[-1]
    if prev in ("assistant", "and", "to"):
        return False
    if phrase in _ONLY_AFTER:
        return prev in _ONLY_AFTER[phrase]
    if phrase.startswith("operations ") and prev in _OTHER_OPERATIONS:
        return False
    return prev not in _NEVER_AFTER.get(phrase, ())


def _suffix(tokens: list[str], cat: Catalogue) -> Role | None:
    for n in range(min(len(tokens), cat.longest), 0, -1):
        phrase = " ".join(tokens[-n:])
        role = cat.phrases.get(phrase)
        if role is not None:
            # a rejected long phrase must not fall back to a shorter, vaguer one
            return role if _allowed(phrase, tokens[:-n]) else None
    return None


def _trim(tokens: list[str]) -> list[str]:
    """Drop grade numbers and filler from the END ("Dynamics 365 Consultant" keeps its number)."""
    out = list(tokens)
    while out:
        last = out[-1]
        if len(out) > 1 and out[-2] == "level" and (last in _ROMAN or _NUMBERED.match(last)):
            del out[-2:]
        elif last in _ROMAN or last in _NOISE or _NUMBERED.match(last):
            out.pop()
        else:
            break
    return out


def _core(tokens: list[str]) -> list[str]:
    """Without the level words."""
    drop = {
        i + k
        for i in range(len(tokens) - 1)
        if (tokens[i], tokens[i + 1]) in _STRIP_PAIRS
        for k in (0, 1)
    }
    out = [t for i, t in enumerate(tokens) if i not in drop and t not in _STRIP]
    while out and out[-1] in ("trainee", "graduate", "apprentice", *_NOISE):
        out.pop()
    return out


def _find(tokens: list[str], cat: Catalogue) -> Role | None:
    return _suffix(tokens, cat) or _suffix(_core(tokens), cat)


_OF = re.compile(r"^(manager|director|head|supervisor|coordinator) of (.+)$")
_RANKS = frozenset(
    "manager director head analyst specialist coordinator executive engineer consultant "  # noqa: SIM905
    "associate representative developer technician officer supervisor intern lead".split()
)


def _reorder(rank: str, subject: list[str], cat: Catalogue) -> Role | None:
    """ "Manager, Sales" / "Director of Marketing" -> sales manager / marketing manager."""
    work = _WORK.get(" ".join(_core(subject)))
    if work is not None:  # "Director of Product Management"
        return cat.phrases.get(work) if rank in ("manager", "director", "head", "lead") else None
    if rank in ("director", "head"):  # only when the whole subject is a managed area
        return cat.phrases.get(" ".join([*_core(subject), "manager"]))
    return _find([*_core(subject), rank], cat)


# a grade, not a job: "Senior Associate - Data Engineer"
_GRADES = {"associate", "analyst", "consultant", "specialist", "executive"}


def _role_of(segments: list[list[str]], cat: Catalogue) -> Role | None:
    cleaned = []
    for seg in segments:
        text = " ".join(seg)
        if not _OF.match(" ".join(_core(seg))):
            text = _QUALIFIER.sub("", text)
        seg = _trim(text.split())
        if seg:
            cleaned.append(seg)
    for i, seg in enumerate(cleaned):
        role = _find(seg, cat) or cat.phrases.get(_WORK.get(" ".join(_core(seg)), ""))
        if role is not None:
            return role
        core = _core(seg) or seg[-1:]
        of = _OF.match(" ".join(core))
        if of:
            return _reorder(of[1], _QUALIFIER.sub("", of[2]).split(), cat)
        if len(core) == 1 and core[0] in _RANKS:
            if i + 1 == len(cleaned):
                return None
            role = _reorder(core[0], cleaned[i + 1], cat)
            return role or (_find(cleaned[i + 1], cat) if core[0] in _GRADES else None)
        if core and core[-1] in cat.job_nouns and core != ["nurse"]:  # "Nurse, RN"
            return None  # this is the job, and it is not in the catalogue
    return None


_NOT_STAFF = {
    "nurse",
    "accountant",
    "auditor",
    "pharmacist",
    "physician",
    "attorney",
    "assistant",
    "therapist",
}


def _level_of(tokens: list[str]) -> tuple[str, bool]:
    """Only what the title states; an unqualified title is "unknown"."""
    found: set[str] = set()
    internship = False
    for i, t in enumerate(tokens):
        prev = tokens[i - 1] if i else ""
        nxt = tokens[i + 1] if i + 1 < len(tokens) else ""
        if t in ("intern", "internship"):
            internship = True
        elif (
            t in ("junior", "fresher", "apprentice", "graduate")
            or (t == "trainee" and prev != "management")
            or (t, nxt) in (("entry", "level"), ("new", "grad"), ("early", "career"))
        ):
            found.add("entry")
        elif (t, nxt) == ("mid", "level"):
            found.add("mid")
        elif t == "senior":
            found.add("senior")
        elif (
            t in ("lead", "distinguished", "head", "director", "vp")
            or (t == "staff" and nxt not in _NOT_STAFF and prev not in ("of", "ground"))
            or (t == "principal" and nxt and prev != "school")
            or (t == "chief" and nxt != "of")
        ):
            found.add("lead")
        elif (
            t == "associate"
            and i == 0
            and nxt
            and nxt
            not in (
                "director",
                "vice",
                "vp",
                "dean",
                "partner",
                "general",
                "professor",
                "principal",
            )
        ):
            found.add("entry")
        elif t in _ROMAN and i:
            found.add(_ROMAN[t])
        elif t in _DIGIT and (prev == "level" or (i and i == len(tokens) - 1)):
            found.add(_DIGIT[t])
    if internship:
        return "entry", True
    for level in ("lead", "senior", "mid", "entry"):
        if level in found:
            return level, False
    return "unknown", False


_SPECIALTY = {
    "backend": "backend-engineer",
    "frontend": "frontend-engineer",
    "full stack": "full-stack-developer",
    "ios": "ios-developer",
    "android": "android-developer",
    "mobile": "mobile-developer",
    "embedded": "embedded-engineer",
}


@functools.lru_cache(maxsize=200_000)
def match_title(title: str | None) -> Match:
    if not title:
        return Match(None, "unknown", False)
    cat = catalogue()
    segments = _segments(title, cat.vocab)
    level, internship = _level_of([t for seg in segments for t in seg])
    role = _role_of(segments, cat)
    if role is not None and role.slug == "software-engineer":
        # "Software Engineer, Backend"
        for seg in segments[1:]:
            special = _SPECIALTY.get(" ".join(seg))
            if special in cat.roles:
                role = cat.roles[special]
                break
    return Match(role, level, internship)
