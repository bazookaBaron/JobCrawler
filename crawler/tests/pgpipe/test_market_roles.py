"""Job title -> one catalogue role (or none). Precision before recall."""

from __future__ import annotations

import json
import re

import pytest

from src.pgpipe.market_roles import catalogue, match_title
from src.shared.constants import get_data_dir

CASES = [
    # levels and short forms
    ("Software Engineer", "software-engineer"),
    ("Senior Software Engineer", "software-engineer"),
    ("Staff Software Engineer", "software-engineer"),
    ("Principal Software Engineer", "software-engineer"),
    ("Sr. Software Engineer II", "software-engineer"),
    ("Software Engineer III, Payments", "software-engineer"),
    ("Software Engineers", "software-engineer"),
    ("SDE 2", "software-engineer"),
    ("SDE-II", "software-engineer"),
    ("Sr SWE", "software-engineer"),
    ("Software Developer", "software-engineer"),
    ("Software Development Engineer", "software-engineer"),
    ("Junior Software Developer (m/f/d)", "software-engineer"),
    ("Software Engineer - Remote", "software-engineer"),
    ("Software Engineer for Billing", "software-engineer"),
    ("Software Engineer, Backend", "backend-engineer"),
    ("Backend Software Engineer", "backend-engineer"),
    ("Senior Back-End Developer", "backend-engineer"),
    ("Front End Developer", "frontend-engineer"),
    ("Full-Stack Engineer", "full-stack-developer"),
    ("Lead Java Developer", "java-developer"),
    ("Node JS Developer", "nodejs-developer"),
    ("ReactJS Developer", "react-developer"),
    (".NET Developer", "dotnet-developer"),
    ("Sr Dot Net Developer", "dotnet-developer"),
    ("C++ Developer", "cpp-developer"),
    ("iOS Engineer", "ios-developer"),
    ("Tech Lead", "technical-lead"),
    ("Engineering Manager, Platform", "engineering-manager"),
    ("Software Engineering Manager", "engineering-manager"),
    ("Director of Engineering", "engineering-manager"),
    ("Software Engineer in Test", "sdet"),
    ("QA Engineer", "qa-engineer"),
    ("Quality Assurance Engineer II", "qa-engineer"),
    ("QA Lead", "qa-lead"),
    ("SRE", "site-reliability-engineer"),
    ("DevOps Engineer - AWS", "devops-engineer"),
    ("Systems Administrator", "system-administrator"),
    ("Lead Data Scientist", "data-scientist"),
    ("Data Engineers", "data-engineer"),
    ("ML Engineer", "machine-learning-engineer"),
    ("Sr. UX/UI Designer", "ui-ux-designer"),
    ("Product Designer", "product-designer"),
    # product, sales, marketing
    ("Associate Product Manager", "product-manager"),
    ("Senior Product Manager, Growth", "product-manager"),
    ("Technical Program Manager", "technical-program-manager"),
    ("Sales Executive", "sales-executive"),
    ("Sales Executives", "sales-executive"),
    ("Manager, Sales", "sales-manager"),
    ("Manager - Marketing", "marketing-manager"),
    ("Head of Sales", "sales-manager"),
    ("Director of Marketing", "marketing-manager"),
    ("Senior Director, Product Marketing", "product-marketing-manager"),
    ("Enterprise Account Executive", "enterprise-account-executive"),
    ("Account Executive, Mid-Market", "account-executive"),
    ("Accounts Executive", "accounts-executive"),
    ("Sales Development Representative (SDR)", "sales-development-representative"),
    ("BDM", "business-development-manager"),
    ("Sales Executive Assistant", "executive-assistant"),
    # finance, HR, support, operations
    ("Senior Accountant", "accountant"),
    ("Senior Financial Analyst", "financial-analyst"),
    ("Accounts Payable Specialist", "accounts-payable-specialist"),
    ("Human Resources Manager", "hr-manager"),
    ("Sr. HR Generalist", "hr-generalist"),
    ("HR Business Partner", "hr-business-partner"),
    ("Technical Recruiter", "technical-recruiter"),
    ("Customer Service Rep", "customer-service-representative"),
    ("Remote - Customer Success Manager", "customer-success-manager"),
    ("Senior Consultant", "senior-consultant"),
    ("Associate Consultant", "associate-consultant"),
    ("Chief of Staff", "chief-of-staff"),
    ("Team Leader", "team-leader"),
    ("Operations Manager", "operations-manager"),
    # healthcare, teaching, trades, hospitality
    ("RN", "registered-nurse"),
    ("RNs", "registered-nurse"),
    ("Registered Nurse (RN) - ICU", "registered-nurse"),
    ("ICU RN - Nights", "registered-nurse"),
    ("Nurse - RN", "registered-nurse"),
    ("Dynamics 365 Consultant", "dynamics-365-consultant"),
    ("Software Engineer Level 2", "software-engineer"),
    ("Staff Nurse", "staff-nurse"),
    ("Nurse Practitioner", "nurse-practitioner"),
    ("LPN", "licensed-practical-nurse"),
    ("Pharmacy Tech", "pharmacy-technician"),
    ("High School Teacher", "high-school-teacher"),
    ("Associate Professor", "professor"),
    ("CDL A Truck Driver - Home Weekly", "truck-driver"),
    ("Restaurant Server", "server"),
    ("Server", "server"),
    ("Assistant Store Manager", "assistant-store-manager"),
    ("Line Cook", "cook"),
    ("Sous Chef", "sous-chef"),
    ("Project Architect", "architect"),
    ("Solutions Architect", "solutions-architect"),
    ("Mechanical Design Engineer", "mechanical-design-engineer"),
    # interns
    ("Software Engineering Intern", "software-engineering-intern"),
    ("SWE Intern - Summer 2027", "software-engineering-intern"),
    ("Intern, Software Engineering", "software-engineering-intern"),
    ("HR Intern", "hr-intern"),
    ("Data Analyst Intern", "data-analyst"),
    ("Management Trainee", "management-trainee"),
    # the words belong to another job: none
    ("Nurse Manager", None),
    ("Registered Nurse Manager", None),
    ("Director of Nursing", None),
    ("RN Manager", None),
    ("Sales Associate Manager Trainer", None),
    ("Data Science Manager", None),
    ("Software Engineer Recruiting Lead", None),
    ("SQL Server Developer", None),
    ("Windows Server", None),
    ("Cloud Architect", None),
    ("Enterprise Architect", None),
    ("Manufacturing Engineering Manager", None),
    ("Assistant Sales Manager", None),
    ("Sales and Marketing Manager", None),
    ("Director of Sales Operations", None),
    ("Marketing Operations Manager", None),
    ("Chief Information Security Officer", None),
    ("Media Buyer", None),
    ("Night Auditor", None),
    # spellings seen in live postings
    ("Azure Solution Architect", "solutions-architect"),
    ("SOLUTION ARCHITECT L2", "solutions-architect"),
    ("Application Developer Intern", "software-engineer"),
    ("Senior Engineer Software", "software-engineer"),
    ("Software Dev Engineer II, Freight", "software-engineer"),
    ("Sr. SW Engineer - DevOps", "software-engineer"),
    ("Embedded Linux Software Engineer", "embedded-engineer"),
    ("Embedded Software Test Engineer", "test-engineer"),
    ("Senior Software Engineer II, iOS", "ios-developer"),
    ("Java Spring Boot Microservices Developer", "java-developer"),
    ("MERN Stack Developer", "full-stack-developer"),
    ("Junior DevSecOps Engineer (TS/SCI)", "devops-engineer"),
    ("Machine Learning Operations Engineer", "mlops-engineer"),
    ("System Engineer", "systems-engineer"),
    ("Flight System Engineer", None),
    ("Business Intelligence Engineer, Product", "business-intelligence-developer"),
    ("DEVELOPER L4", None),
    ("Job Developer", None),
    ("Teacher Assistant", None),
    ("Java Team Lead", None),
    ("Flight Test Engineer", None),
    ("Engineer II", None),
    ("Manager", None),
    ("Vice President, Sales", None),
    ("General Application", None),
    ("Graduate Engineer Trainee", None),
    ("", None),
]


@pytest.mark.parametrize("title,slug", CASES)
def test_role_of_title(title, slug):
    role = match_title(title).role
    assert (role.slug if role else None) == slug


def test_at_least_120_real_world_titles():
    assert len(CASES) >= 120


@pytest.mark.parametrize(
    "title,level,internship",
    [
        ("Software Engineer", "unknown", False),  # never guessed
        ("Senior Software Engineer", "senior", False),
        ("Sr SDE", "senior", False),
        ("Software Engineer II", "mid", False),
        ("Software Engineer I", "entry", False),
        ("Junior Accountant", "entry", False),
        ("Associate Product Manager", "entry", False),
        ("Sales Associate", "unknown", False),
        ("Staff Nurse", "unknown", False),
        ("Staff Accountant", "unknown", False),
        ("Staff Software Engineer", "lead", False),
        ("Lead Data Scientist", "lead", False),
        ("Director of Marketing", "lead", False),
        ("School Principal", "unknown", False),
        ("Chief of Staff", "unknown", False),
        ("Data Analyst Intern", "entry", True),
    ],
)
def test_level_is_only_what_the_title_says(title, level, internship):
    m = match_title(title)
    assert (m.level, m.internship) == (level, internship)


def test_catalogue_covers_every_field_and_collapses_level_roles():
    cat = catalogue()
    data = json.loads((get_data_dir() / "role_catalog.json").read_text(encoding="utf-8"))
    listed = [r for f in data["fields"] for r in f["roles"]]
    assert set(cat.fields) == {f["id"] for f in data["fields"]}
    for label in listed:  # every listed role finds a role
        assert match_title(label).role is not None, label
    for slug in (
        "senior-software-engineer",
        "staff-software-engineer",
        "senior-accountant",
        "senior-financial-analyst",
        "senior-product-manager",
        "associate-product-manager",
    ):
        assert slug not in cat.roles
    for slug in ("staff-nurse", "senior-consultant", "associate-consultant", "qa-lead"):
        assert slug in cat.roles
    assert len(cat.roles) == len({r.label for r in cat.roles.values()})  # slugs are unique
    r = match_title("Senior Software Engineer").role
    assert (r.slug, r.label, r.field) == ("software-engineer", "Software Engineer", "software")


def test_slugs_and_field_keys_fit_what_the_site_accepts():
    data = json.loads((get_data_dir() / "role_catalog.json").read_text(encoding="utf-8"))
    cat = catalogue()
    for slug in cat.roles:
        assert re.fullmatch(r"[a-z0-9][a-z0-9-]{0,99}", slug), slug
    slugs = [r.slug for r in cat.roles.values()]
    labels = {r.label for r in cat.roles.values()}
    assert len(slugs) == len(set(slugs)) == len(labels)  # no two labels share a slug
    assert {r.label for r in cat.phrases.values()} == labels
    for f in data["fields"]:
        assert re.fullmatch(r"field:[a-z0-9_]{1,40}", f"field:{f['id']}"), f["id"]
    assert match_title(".NET Developer").role.slug == "dotnet-developer"
    assert match_title("C++ Developer").role.slug == "cpp-developer"
