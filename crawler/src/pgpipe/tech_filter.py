"""is_tech_role(title, department) — keep engineering, ML / data science,
applied & security research, and quant roles. Applied in ingest.py before
upsert only when PGPIPE_TECH_ONLY=1 (default OFF: all roles are kept).

BLOCK wins: a title that matches both an ALLOW and a BLOCK pattern is dropped.
"""
from __future__ import annotations

import os
import re

# Default OFF: the board carries ALL roles (corporate/non-tech included). Set
# PGPIPE_TECH_ONLY=1 to restore the old engineering-only ingest filter.
TECH_ONLY = (os.environ.get("PGPIPE_TECH_ONLY", "0").strip() in ("1", "true", "yes"))

# --- ALLOW: role is technical if any of these hit (case-insensitive) --------
_ALLOW_SRC = [
    r"software engineer", r"software developer", r"\bsde\b", r"\bswe\b",
    r"\bback[- ]?end\b", r"\bfront[- ]?end\b", r"\bfull[- ]?stack\b",
    r"staff engineer", r"principal engineer", r"senior engineer",
    r"systems? engineer", r"platform engineer", r"infrastructure engineer",
    r"\bdevops\b", r"\bsre\b", r"site reliability", r"reliability engineer",
    r"qa engineer", r"\bsdet\b", r"test engineer", r"automation engineer",
    r"data engineer", r"\bml engineer\b", r"machine learning engineer",
    r"\bai engineer\b", r"applied scientist", r"research engineer",
    r"research scientist", r"data scientist", r"security engineer",
    r"application security", r"mobile engineer", r"ios engineer",
    r"android engineer", r"embedded engineer", r"firmware engineer",
    r"cloud engineer", r"solutions? architect", r"software architect",
    r"engineering manager", r"technical lead", r"tech lead",
    r"developer advocate", r"performance engineer", r"compiler engineer",
    r"kernel engineer", r"database engineer", r"network engineer",
    r"blockchain engineer", r"game engineer", r"graphics engineer",
    r"robotics engineer", r"controls engineer",
    # --- ML / AI / data science ---
    r"machine learning", r"\bml\b", r"\bmlops\b", r"\bml ?ops\b",
    r"ml platform", r"ml infrastructure", r"deep learning",
    r"\bnlp\b", r"natural language processing", r"computer vision",
    r"\bllm\b", r"large language model", r"generative ai", r"\bgen ?ai\b",
    r"\bai/ ?ml\b", r"ml scientist", r"ml researcher",
    r"machine learning scientist", r"machine learning researcher",
    r"ai researcher", r"ai scientist", r"research scientist",
    r"data scien", r"decision scientist", r"applied research",
    # --- Quant ---
    r"quant engineer", r"quantitative engineer", r"quant developer",
    r"quantitative developer", r"quant researcher", r"quantitative research",
    r"quant analyst", r"quantitative analyst", r"quantitative strategist",
    # --- Security / cyber ---
    r"cyber ?security", r"information security", r"\binfosec\b",
    r"security analyst", r"security researcher", r"security architect",
    r"application security", r"product security", r"cloud security",
    r"offensive security", r"penetration test", r"\bpen[- ]?test",
    r"red team", r"blue team", r"detection engineer", r"security operations",
    r"\bsoc analyst\b", r"vulnerability", r"threat (intel|detection|research|hunt)",
    r"incident response", r"cryptography engineer", r"security software engineer",
]

# --- BLOCK: drop even if an ALLOW matched ---------------------------------
_BLOCK_SRC = [
    r"sales engineer", r"solutions engineer", r"customer engineer",
    r"field engineer", r"support engineer", r"implementation engineer",
    r"\baccount\b", r"recruit", r"marketing", r"collections",
    r"financial (advis|analyst|planner|consultant|controller|servic|reporting)",
    r"relationship manager", r"\bbranch\b",
]

_ALLOW = [re.compile(p, re.I) for p in _ALLOW_SRC]
_BLOCK = [re.compile(p, re.I) for p in _BLOCK_SRC]


def is_tech_role(title: str | None, department: str | None = None) -> bool:
    """True if the posting is an engineering / applied-science / quant-dev role."""
    text = f"{title or ''}  {department or ''}"
    if not text.strip():
        return False
    if any(p.search(text) for p in _BLOCK):
        return False
    return any(p.search(text) for p in _ALLOW)


# --- strict webapp filter (port of Pandora frontend/lib/techTitles.js) -------
# The jobs board only SHOWS titles that pass this filter (PostgREST `imatch`
# on TECH_INCLUDE_RE / TECH_EXCLUDE_RE), so the crawler stores the same set:
# role_classify.classify_role() marks a title 'tech' only when it passes here.
# Keep the word lists in sync with techTitles.js (plain words / phrases only).
_W_INCLUDE = [
    "engineer", "engineering manager", "manager,? engineering", "developer", "programmer", "software", "swe", "sde",
    "sde[- ]?[1-3]", "sdet", "mts", "member of (the )?technical staff", "devops", "devsecops", "mlops", "sre",
    "site reliability", "architect", "(data|applied|research|ml|machine learning|ai|computer vision|nlp) scientist",
    "data science", "research engineer", "machine learning", "ml", "ai", "deep learning", "computer vision", "nlp",
    "llm", "tech(nical)? lead", "dba", "database administrator", "pentester", "penetration", "red team",
]
_W_EXCLUDE = [
    "product (manager|management|owner|lead|director|operations|analyst|specialist|trainer|support|marketing|design(er)?)",
    "group product", "associate product", "technical product", "program manager", "technical program", "tpm",
    "project (manager|coordinator|lead)", "scrum master", "delivery (manager|lead)", "business develop", "business analyst",
    # low-code / packaged-app roles
    "power (platform|apps|automate|bi)", "sharepoint", "dynamics( 365)?", "low[- ]?code", "no[- ]?code", "rpa", "uipath",
    "blue prism", "salesforce", "servicenow", "sap", "workday (integration|hcm|financials)", "oracle (ebs|apps|fusion|hcm)",
    "tableau", "qlik", "pega", "appian", "outsystems", "mendix", "guidewire",
    # non-tech roles
    "technical writ", "writer", "copywrit", "journalist", "recruit", "talent", "sourcer", "human resources",
    "people (partner|operations|ops)", "account (executive|manager)", "customer success", "customer support",
    "support (specialist|representative|agent|engineer)", "help ?desk", "seo", "social media", "community manager",
    "designer", "ux writer", "counsel", "paralegal", "accountant", "receptionist", "administrative", "executive assistant",
    "office manager", "teacher", "tutor", "instructor", "trainer", "nurse", "mechanical", "civil", "chemical", "electrical",
    "hvac", "structural", "field (service|engineer|technician)", "technician", "process engineer", "construction",
    "sales engineer", "pre-?sales", "solutions? consultant", "implementation (specialist|consultant|engineer)",
    "technical (support|account|recruiter|marketing)", "marketing engineer", "operations (associate|coordinator)", "driver",
    "mechanic", "welder", "electrician", "desktop support", "it support", "network support", "customer engineer",
    "prompt engineer", "annotator", "data entry", "platform support",
]
_W_SOFT = [
    "analyst", "consultant", "sales", "marketing", "tax", "pharma", "clinical", "content", "editor", "legal", "finance",
    "accounting", "payroll", "audit(or)?", "compliance", "procurement", "supply chain", "logistics", "warehouse",
    "facilities", "brand", "manufacturing", "industrial", "maintenance", "hr",
]
_W_STRONG = [
    "software", "sde", "sde[- ]?[1-3]", "swe", "sdet", "developer", "programmer", "full[- ]?stack", "back[- ]?end",
    "front[- ]?end", "data engineer", "(ml|machine learning|ai) engineer", "devops", "sre", "site reliability", "mts",
    "member of (the )?technical staff",
]
# Stems match as word prefixes ("recruit" -> Recruiter); everything else is a whole word/phrase.
_W_STEMS = {"penetration", "recruit", "copywrit", "technical writ", "sourcer", "journalist", "paralegal"}


def _alt(words: list[str]) -> str:
    stems = [w for w in words if w in _W_STEMS]
    rest = [w for w in words if w not in _W_STEMS]
    return rf"\b({'|'.join(stems)})|\b({'|'.join(rest)})\b"


TECH_INCLUDE_RE = re.compile(_alt(_W_INCLUDE), re.I)
TECH_EXCLUDE_RE = re.compile(
    _alt(_W_EXCLUDE) + rf"|^(?!.*\b({'|'.join(_W_STRONG)})\b).*\b({'|'.join(_W_SOFT)})\b", re.I
)


def is_tech_title(title: str | None) -> bool:
    """Same verdict as the webapp's isTechTitle(): names an engineering role and
    hits no exclusion (product / program / low-code / non-tech functions)."""
    t = (title or "").strip()
    if not t:
        return False
    return bool(TECH_INCLUDE_RE.search(t)) and not TECH_EXCLUDE_RE.search(t)
