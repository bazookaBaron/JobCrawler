# ruff: noqa: E501  (title lists)
"""Corporate, tech and product titles (many from India): role, field and job group."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from src.pgpipe import enrich_common as ec
from src.pgpipe import market_totals as mt
from src.pgpipe import search_labels as sl
from src.pgpipe.market_roles import catalogue, match_title


@pytest.mark.parametrize(
    ("title", "label"),
    [
        # parts glued with a hyphen or an underscore
        ("Relationship Manager-Equipment Finance-Sales-Nashik", "Relationship Manager"),
        ("IN_Senior Associate_Data Engineer_Pune", "Data Engineer"),
        # the work in place of the job
        ("Product Management - Payment Product", "Product Manager"),
        ("Director of Product Management", "Product Manager"),
        ("Program Management – Lending", "Program Manager"),
        ("Talent Acquisition - Executive Hiring", "Talent Acquisition Specialist"),
        # other names of a role in the list
        ("Test Lead", "QA Lead"),
        ("Talent Acquisition Executive", "Talent Acquisition Specialist"),
        ("Recruitment Specialist", "Recruiter"),
        ("Payroll Analyst", "Payroll Specialist"),
        ("Accounts Payable Analyst", "Accounts Payable Specialist"),
        ("Accounts Receivable Executive", "Accounts Receivable Specialist"),
        ("Billing Analyst", "Billing Specialist"),
        ("Tax Associate", "Tax Analyst"),
        ("Collections Executive", "Collections Specialist"),
        ("Customer Care Executive", "Customer Support Executive"),
        ("Customer Success Specialist", "Customer Success Associate"),
        ("Process Executive", "Process Associate"),
        ("Sales Officer", "Sales Executive"),
        ("Business Development Representative", "Sales Development Representative"),
        ("Marketing Specialist", "Marketing Executive"),
        ("SEO Executive", "SEO Specialist"),
        ("Call Center Representative", "Customer Service Representative"),
    ],
)
def test_role(title, label):
    role = match_title(title).role
    assert role is not None and role.label == label


def test_a_hyphen_inside_a_word_group_is_kept():
    assert match_title("Manager-in-Training").role is None
    assert match_title("Engineer-in-Training").role is None


_FIELDS = {
    "sales": "Client Executive|Solutions Engineer|Technical Presales Lead|Deal Desk Analyst|Bid Manager|"
    "RFP Writer|Renewals Lead|Partner Enablement Lead|KAM - Manager|Telecaller|GTM Engineer|"
    "Area Manager - Retail Sales - Direct & DSA - Housing",
    "banking": "Area Credit Manager-Mid Corporate-Credit Appraisal-Delhi|Manager - Retail Credit - Housing|"
    "Technical Manager - Technical Valuation - Housing|Officer - Hind Sighting - Housing|"
    "Capital Markets Specialist I|P&C Claims Lead|Card Transaction Monitoring Lead",
    "security": "PAM Senior Engineer|Okta Administrator|User Access Certification Analyst|eDiscovery Analyst|"
    "Staff Security Operations Engineer|Lead Security Specialist (Health Data)|Sailpoint Lead",
    "legal": "Vigilance - Forensics/Ethics|Volljurist für Arbeitsrecht (m/w/d)",
    "hr": "CX Trainer|Senior Lead - People Success|Global Benefits Lead|Reward Manager|Sr. Talent Partner",
    "erp_crm": "Techno Functional Consultant - L1|SFDC Developer|Expert Workday Finance Consultant|Celonis Lead|"
    "Senior Principal Consultant - Oracle Fusion HCM Functional|Dynamics 365 Consultant|Temenos Lead",
    "data_ai": "Manager - MDM|Senior Knowledge Graph Engineer|FBS Apl Sub Matter Expert II- Informatica|"
    "Surgeon - AI Trainer - Freelance|Data Collector & Annotator",
    "mechanical": "Design Verification Architect|Systems Hardware Architect|Senior Thermal Engineer|"
    "Field Applications Engineer|Plánovač kvality (m/f/d)|GNC Lead",
    "qa": "Test Architect L2|FBS Application Test Spec III|Quality Assurance Associate|QA Automation Lead",
    "supply_chain": "Manager - IT Procurement|Non IT Purchase Lead|Supply Planning Lead|Versandmitarbeiter",
    "devops_it": "Windows Server Admin|O365 Admin|Microsoft Active Directory Admin|ITIL Incident Manager|"
    "Change and Release Management Lead|ATP - Prod support|Consultant - Genesys|Deployment Engineer|"
    "ADMINISTRATOR L1|Infrastructure Tooling Engineer|SIAM Lead L2",
    "consulting": "Engagement Manager - SCM|Founder's Office|Entrepreneur In Residence|Principal Consultant|"
    "Professional Services Engineer",
    "support": "Product Support Analyst|CST - Associate - Social CST|Technical Services Engineer",
    "marketing": "Director - Programmatic Monetization|Search Engine Optimization Manager|Brand Lead|"
    "Growth Management - UPI|Senior Associate, Social, UK|Manager, Search, UK",
    "software": "Technology Architect L1|Domain Architect|Enterprise Architect|FBS Solution Engineer|AEM Lead|"
    "FBS Agile Dev Team Member III- Guidewire|Senior Workato Engineer|Magento Consultant|UiPath Lead|"
    "Forward Deployed Engineer L4|Vice President of Engineering|Integrations Manager",
    "finance": "Specialist - F&A - R2R 4B|Senior - Fixed Asset|Manager - Internal Controls and Audit|"
    "Senior Manager, Internal Audit|Turnaround & Restructuring|Manager - Legal Entity Controller",
    "education": "Admission Counsellor - Work From Home|Guidance Counselor",
    "operations": "Quality Process Analyst|Head of Trust & Safety|Workforce Management Lead|Order Processing Analyst",
    "content": "Voice Talent Required - Hindi|Technical Writing Lead|Senior Documentation Lead",
    "product_project": "Senior Product Builder|Delivery Transition Lead",
    "design": "Head of Design|Design Lead",
}


@pytest.mark.parametrize(
    ("title", "field"), [(t, f) for f, titles in _FIELDS.items() for t in titles.split("|")]
)
def test_field(title, field):
    assert sl.field_of(title) == field


@pytest.mark.parametrize(
    "title",
    ["Manager", "Senior Analyst", "Assistant Manager", "CONFIGURATOR L4", "MID LEVEL MANAGER",
     "First Line Manager (FLM) L1", "Staff Engineer", "Deputy Manager", "Interns"],
)  # fmt: skip
def test_a_rank_alone_stays_unsorted(title):
    assert sl.labels_of(title).field is None


def test_an_open_call_takes_nothing_from_the_department():
    assert sl.labels_of("Associate II", "Finance").field == "finance"
    assert sl.labels_of("Initiativbewerbung (m/w/d)", "Finance").field is None


def test_every_field_has_a_group():
    assert set(sl.FIELD_GROUP) == set(catalogue().fields)
    assert set(sl.FIELD_GROUP.values()) == set(sl.GROUPS)


@pytest.mark.parametrize(
    ("title", "group"),
    [
        ("Software Engineer", "tech"),
        ("SAP FICO Consultant", "tech"),
        ("Physical Design Engineer - VLSI", "tech"),  # a chip job, though mechanical by field
        ("Mechanical Engineer", "other"),
        ("Product Manager", "product_design"),
        ("UX Designer", "product_design"),
        ("FP&A Lead", "corporate"),
        ("Process Associate", "corporate"),
        ("Procurement Specialist", "corporate"),
        ("Warehouse Associate", "other"),
        ("Registered Nurse", "other"),
        ("Truck Driver", "other"),
        ("Senior Analyst", None),
    ],
)
def test_group(title, group):
    assert sl.group_of(title, sl.field_of(title)) == group


def test_market_totals_count_a_field_without_a_role():
    def job(i, title):
        return mt.Job(f"u{i}", title, "acme", "Acme", "IN", 1_800_000_000, None, "b1")

    jobs = [job(1, "FP&A Lead"), job(2, "Accountant"), job(3, "Senior Analyst"), job(4, "Nurse")]
    got = mt.compute(jobs, None, {"b1"}, datetime.fromtimestamp(1_800_000_000, UTC))
    open_ = {(r["country"], r["role"]): r["open"] for r in got.days}
    assert open_["IN", "*"] == 4 and open_["IN", "field:finance"] == 2
    assert got.run["unmapped"] == 1 and got.unmapped_titles == [("senior analyst", 1)]
    every = next(r for r in got.now if (r["country"], r["role"]) == ("IN", "*"))
    assert every["stats"]["groups"] == [
        {"k": "corporate", "n": 2},
        {"k": "other", "n": 1},
        {"k": "unknown", "n": 1},
    ]


def test_hiring_family_uses_the_field_before_other():
    assert ec.role_family_all("Specialist - F&A - R2R 4B") == "finance"
    assert ec.role_family_all("Forward Deployed Engineer") == "software"
    assert ec.role_family_all("Senior Analyst") == "other"
    assert ec.role_family_all("Senior Analyst", "Finance") == "finance"
    known = {name for name, _ in ec._TECH_FAMILIES + ec._FAMILY_RULES} | {"software"}
    assert set(ec._FIELD_FAMILY.values()) <= known
