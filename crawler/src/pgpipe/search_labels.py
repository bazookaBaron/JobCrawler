# ruff: noqa: E501  (word lists)
"""Labels of a job: field, role, job group, level, work mode, job type.

Wider than market_roles on purpose. A title that market_roles knows keeps that role
and field; the others may still get a field from the rules below (English plus the
common words of the larger European languages), then from the department the employer
gave. Used by the Jobs search file, by the field rows of the market totals and by the
company hiring numbers (enrich_common). Auto Apply never reads this file. No rule
fits -> "not stated", never a guess.
"""

from __future__ import annotations

import functools
import re
import unicodedata
from dataclasses import dataclass

from src.pgpipe import market_roles as mr

MODES = ("remote", "hybrid", "onsite")
TYPES = ("full_time", "part_time", "contract", "internship")
LEVELS = ("entry", "mid", "senior", "lead", "manager", "director")

_FOLD = str.maketrans(
    {"ß": "ss", "ø": "o", "ł": "l", "æ": "ae", "œ": "oe", "đ": "d", "ı": "i", "’": "'"}
)


@functools.lru_cache(maxsize=300_000)
def fold(text: str) -> str:
    """Lower case without accents."""
    if text.isascii():
        return text.lower()
    text = unicodedata.normalize("NFKD", text.lower().translate(_FOLD))
    return "".join(c for c in text if not unicodedata.combining(c))


# --- field -------------------------------------------------------------------------
# Tried from top to bottom, so a rule for the job ("nurse recruiter" is a recruiter)
# stands above the rule for the place of work. `w` = whole words, `p` = word starts
# or parts of compounds ("krankenpfleger", "softwareentwickler").

_RULES: list[tuple[str, str]] = []


def _w(field: str, words: str) -> None:
    alternatives = "|".join(w.strip() for w in words.split("|") if w.strip())
    _RULES.append((field, rf"(?<!\w)(?:{alternatives})(?!\w)"))


def _p(field: str, parts: str) -> None:
    _RULES.append((field, "|".join(w.strip() for w in parts.split("|") if w.strip())))


# recruiting and training people of any trade
_w(
    "hr",
    r"recruit(?:er|ers|ing|ment)|talent (?:acquisition|partner|sourcer|management)|sourcer|"
    r"hr|hris|hrbp|payroll|people (?:partner|operations|and culture|experience|business partner)|"
    r"employee relations|personal(?:referent|sachbearbeiter|leiter)\w*|recruteu(?:r|se)|"
    r"ressources humaines|recrutement|reclutamiento|selezione personale|recursos humanos|risorse umane|total rewards|compensation|"
    r"learning and development|workforce development",
)
# sales of anything
_w(
    "sales",
    r"medical representative|pharmaceutical sales \w+|(?:medical|device|software|technical|solar|"
    r"route|inside|outside|field|territory|regional|area|national|enterprise|channel|account|"
    r"home|auto|automotive|insurance|vehicle|car|direct|b2b|industrial|commercial|parts) sales|"
    r"sales (?:executive|manager|engineer|representative|consultant|director|specialist|lead|"
    r"coordinator|advisor|development|operations|enablement|agent|professional|leader|trainee|"
    r"support|admin\w*|intern|officer|account|partner|head|vp|trainer|person)|salesperson|"
    r"account (?:executive|manager|director|development|representative|coordinator|supervisor|"
    r"partner|lead)|key account|business develop\w+|partnerships?|partner (?:manager|development)|"
    r"telesales|telemarket\w+|presales|vertrieb\w*|aussendienst\w*|attache\w* commercial\w*|responsable commercial\w*|^commercial[ei]?s?$|commercial (?:manager|director|executive|officer|lead|excellence|sedentaire|itinerant\w*|terrain|b2b|h f)|"
    r"technico commercial|charge d'affaires|comercial|handlowiec|obchodni|"
    r"accountmanager|verkaufsleiter|demand generation representative|canvasser|"
    r"insurance (?:agent|advisor|producer)|real estate sales|revenue operations|"
    r"alliances|gebietsleiter|field marketing representative|brand ambassador",
)
# tech, before the industries it is built for
_w(
    "security",
    r"cyber\w*|information security|infosec|soc (?:analyst|engineer|lead)|appsec|"
    r"(?:cloud|application|network|product|it|data|offensive|platform|infrastructure|ai) security|"
    r"security (?:engineer\w*|architect\w*|analyst|researcher|operations center|software)|"
    r"penetration|pentest\w*|red team|threat|vulnerability|iam|identity and access|siem|"
    r"devsecops|informationssicherheit|grc|it (?:risk|audit\w*)",
)
_w(
    "erp_crm",
    r"sap|abap|salesforce|sfdc|servicenow|netsuite|oracle (?:fusion|ebs|erp|cloud|hcm)|"
    r"workday (?:consultant|analyst|developer|integration\w*|engineer|hris|financials|hcm|"
    r"lead|architect|administrator)|"
    r"dynamics 365|d365|peoplesoft|erp|crm|techno functional \w+|guidewire|pega|mulesoft",
)
_w(
    "qa",
    r"sdet|qa|test(?:ing)? (?:engineer|lead|manager|analyst|automation|specialist|architect)|"
    r"(?:manual|software|automation|performance|game|functional) test\w*|quality assurance engineer|"
    r"software quality|testeur|testingenieur|testmanager|softwaretester|validation engineer software",
)
_w(
    "data_ai",
    r"dataops|datawarehouse|data (?:analy\w+|scien\w+|engineer\w*|architect\w*|platform\w*|warehouse|model\w+|"
    r"annotat\w+|governance|steward|management|entry|quality|strateg\w+|product|operations|"
    r"lead|labell?ing|manager|insights?|specialist|visuali[sz]ation|and \w+)|"
    r"big data|machine learning|deep learning|artificial intelligence|ai|genai|gen ai|llm|nlp|"
    r"computer vision|mlops|analytics|business intelligence|power bi|tableau|bi (?:developer|"
    r"analyst|engineer|consultant|lead)|databricks|snowflake|etl|statistic\w+|quant\w*|"
    r"(?:applied|decision) scientist|reporting (?:analyst|specialist)|insights? analyst|"
    r"database\w*|datenanaly\w+|data|mis (?:executive|analyst)|gis|geospatial",
)
_w(
    "devops_it",
    r"devops|sre|site reliability|cloud|infrastructure (?:engineer\w*|architect|manager|lead|"
    r"specialist|analyst)|kubernetes|aws|azure|gcp|linux|unix|windows (?:administrator|engineer)|"
    r"vmware|citrix|network(?:ing)? (?:engineer\w*|administrator|architect|operations|specialist|"
    r"technician|analyst|manager|security|lead)|noc|system(?:s)? administrat\w+|sysadmin|"
    r"it (?:support|manager|specialist|technician|administrator|director|analyst|engineer|"
    r"project manager|operations|systems?|service|helpdesk|help desk|infrastructure|"
    r"consultant|coordinator|lead|field|business partner|asset|architect|head|intern|staff)|"
    r"information technology|help ?desk|service ?desk|desktop (?:support|engineer|technician)|"
    r"desktop|deskside|end user computing|technical support engineer|data cent(?:er|re)|"
    r"systemadministrator\w*|fachinformatiker\w*|informatik\w*|informatici?en\w*|informatique|"
    r"release engineer|build engineer|middleware|mainframe|storage engineer|"
    r"administrateur (?:systeme|reseau)\w*|it",
)
_w(
    "software",
    r"software\w*|full stack|frontend|backend|web (?:develop\w+|engineer|application\w*)|ui (?:engineer|developer)|[sl]?mts|programm(?:er|eur|ierer|atore|ador)\w*|"
    r"java|javascript|typescript|python|golang|rust|kotlin|scala|ruby|php|node\.js|react(?: native)?|"
    r"angular|vue\w*|\.net|c\+\+|c#|ios|android|flutter|mobile (?:developer|engineer|app\w*)|"
    r"embedded|firmware|api|blockchain|web3|solidity|unity|unreal|game(?:play)? (?:developer|"
    r"engineer|programmer)|graphics engineer|compiler|kernel|solutions? architect|"
    r"technical (?:architect|lead)|tech lead|enterprise architect|application (?:developer|engineer|"
    r"architect|support)|applications developer|platform engineer\w*|forward deployed engineer|"
    r"member of technical staff|developpeu(?:r|se)|desarrollador\w*|sviluppator\w*|"
    r"desenvolvedor\w*|programista|ontwikkelaar|utvecklare|udvikler|vyvojar\w*|"
    r"\w*entwickler(?:in)?|integration (?:engineer|developer|architect)|devrel|logiciel\w*|"
    r"developer (?:advocate|relations|experience)|engineering manager|robotics engineer|"
    r"perception engineer|autonomy engineer|simulation engineer|cto|chief technology officer",
)
# care of people
_w(
    "healthcare",
    r"nurs(?:e|es|ing)|midwi\w+|physician\w*|surgeon|doctor|md|hospitalist|\w*therap(?:ist|ists|y|ie)|"
    r"(?!archa?eolog|geolog)\w+ologist|(?:endo|ortho|perio|prostho)dontist\w*|advanced practice provider|anesthe\w+|crna|psychiatr\w+|psycholog\w+|pediatric\w*|paediatric\w*|pharmac(?:y|ist|ien\w*)|"
    r"dent(?:al|ist|istry)|hygienist|optometr\w+|optician|podiatr\w+|chiropract\w+|dieti\w+|"
    r"nutritionist|phlebotom\w+|paramedic\w*|emt|medical (?:assistant|director|technologist|"
    r"technician|receptionist|secretary|records|scribe|coder|coding|biller|billing|"
    r"laboratory|office|social worker|screener|officer|support|staff|advisor)|"
    r"patient|clinic|clinical (?:nurse|manager|supervisor|educator|director|pharmacist|"
    r"lead|liaison|specialist|coordinator|documentation|assistant|technician|psychologist|"
    r"social worker|fellow|intern|informatics|therapist|counselor)|clinician\w*|caregiver\w*|"
    r"care (?:giver|assistant|aide|worker|manager|coordinator|navigator|partner|professional|"
    r"technician|provider|home|team)|carer|home health|hospice|nursing home|surgical|"
    r"steril\w+ processing|sterile|radiolog\w+|radiograph\w+|sonograph\w+|ultrasound|mri|ct tech\w*|"
    r"x-ray|mammograph\w+|echo tech\w*|behaviou?r(?:al)? (?:technician|analyst|health\w*|therapist|"
    r"specialist|interventionist)|bcba|rbt|mental health|counsell?or|social worker|lcsw|lmft|"
    r"substance (?:abuse|use)|recovery (?:coach|specialist)|support worker|direct support professional|"
    r"dsp|resident (?:assistant|care|aide)|health(?:care)?|hospital|icu|med surg|telemetry|oncology|"
    r"dialysis|orthop\w+|urgent care|veterinar\w+|vet (?:tech\w*|assistant)|audiolog\w+|"
    r"rehab\w*|wellness|aide|apn|aprn|np|pa-c|pct|hha|locum\w*|kinesiolog\w*|"
    r"infirmi\w+|aide soignant\w*|auxiliaire de vie|medecin|sage femme|kinesitherapeut\w*|"
    r"enfermer\w+|medico|infermier\w*|operatore socio sanitario|oss|fisioterap\w+|"
    r"sjukskoterska|sygeplejerske|sykepleier|verpleegkundige|verzorgende|zorg\w*|"
    r"pielegniarka|lekarz|farmaceuta|zdravotni sestra|arzt|arztin|assistenzarzt|oberarzt|facharzt\w*|apotheker\w*",
)
_p(
    "healthcare",
    r"pfleg(?:e|er|erin|ekraft|efach|ehelf)|krankenschwester|altenpfl|heilerzieh|\bmedizinisch|"
    r"physiotherap|ergotherap|logopad|zahnarzt|\bnurse|sanitater",
)
_w(
    "pharma",
    r"clinical (?:research|trial\w*|data|stud(?:y|ies)|operations|development|project|affairs|"
    r"science|scientist|laborator\w+|lab)|pharmacovigilance|drug safety|medical (?:writer|writing|"
    r"science liaison|affairs)|biostatistic\w*|bioinformatic\w*|biolog\w+|biotech\w*|bioprocess\w*|"
    r"chemist\w*|microbiolog\w+|laborator\w+|lab (?:technician|assistant|manager|analyst|"
    r"scientist|supervisor|support)|scientist|research (?:associate|assistant|technician|fellow|"
    r"scientist|scholar)|postdoc\w*|post doctoral\w*|postdoctoral|formulation|gmp|gxp|"
    r"quality control (?:analyst|chemist|scientist)|immunolog\w+|genom\w+|laborant\w*|"
    r"chemielaborant\w*|cra|toxicolog\w*|pharma\w*|r and d scientist|chercheu(?:r|se)|"
    r"wissenschaftlich\w*|doctoral",
)
_w(
    "education",
    r"teach(?:er|ers|ing)|tutor\w*|professor|lectur\w+|instructor|faculty|adjunct|educat(?:or|ors|ion|ional)|"
    r"school (?:principal|counselor|administrator|psychologist|secretary)|vice principal|principal of|"
    r"academic\w*|admissions|curriculum|instructional|classroom|paraprofessional|librar\w+|"
    r"early years|nursery (?:practitioner|assistant|nurse|manager|worker)|childcare|child care|daycare|"
    r"preschool|kindergarten\w*|nanny|montessori|dean|registrar|student (?:success|affairs|services)|"
    r"trainer|training (?:specialist|coordinator|manager|officer|facilitator|lead)|coach|substitute|"
    r"lehrer\w*|lehrkraft\w*|erzieher\w*|padagog\w*|sozialpadagog\w*|dozent\w*|enseignant\w*|"
    r"professeur\w*|educateu(?:r|rice)|formateu(?:r|rice)|animateu(?:r|rice)|profesor\w*|"
    r"maestr[oa]|docente|insegnante|docent|leerkracht|leraar|larare|forskollarare|nauczyciel\w*|"
    r"teaching|school",
)
_w(
    "legal",
    r"legal|lawyer|attorney|counsel|paralegal|litigation|solicitor|barrister|compliance|"
    r"regulatory|aml|kyc|anti money laundering|fraud|privacy|contracts? (?:manager|specialist|"
    r"administrator|analyst|negotiator)|notar\w*|jurist\w*|juridique|avocat\w*|abogad\w*|avvocat\w*|"
    r"rechtsanwalt\w*|rechtsanwalts\w*|company secretary|patent\w*|trademark|law clerk|"
    r"risk manager|prawnik|datenschutz\w*",
)
_w(
    "banking",
    r"bank(?:er|ing|s)?|teller|mortgage|loan\w*|lend(?:er|ing)|credit (?:analyst|manager|officer|risk|"
    r"specialist|controller)|underwrit\w+|investment\w*|equity research|portfolio (?:manager|analyst)|"
    r"wealth|financial (?:advis[oe]r|planner|consultant|crime|professional|representative|services \w+)|"
    r"trad(?:er|ing)|treasury (?:sales|management)|private equity|asset management|hedge fund|"
    r"fund (?:account\w*|manager|administrat\w+)|capital markets|claims?|actuar\w+|insurance|"
    r"collections?|collector|relationship (?:manager|banker)|branch manager|risk (?:analyst|"
    r"associate|modeling|officer|management|specialist)|bankkauf\w*|versicherung\w*|"
    r"conseiller (?:clientele|bancaire|financier)|gestionnaire (?:sinistres|assurance)|bancari\w*|"
    r"loss adjuster|adjuster|payments? (?:specialist|analyst|operations)|securities",
)
_w(
    "finance",
    r"account(?:ant|ants|ing|s)|accounts (?:payable|receivable|assistant|executive|officer)|"
    r"bookkeep\w+|auditor?|auditing|tax\w*|financ(?:e|ial|ials|iera?|iero|es)|fp and a|fpanda|controller|"
    r"controlling|billing|invoic\w+|treasury|cpa|cfo|revenue (?:analyst|accountant|manager|cycle)|"
    r"cost (?:accountant|analyst|estimator)|procure to pay|record to report|order to cash|r2r|p2p|o2c|"
    r"buchhalt\w*|finanzbuchhalt\w*|bilanzbuchhalt\w*|steuer\w*|wirtschaftspruf\w*|comptable\w*|"
    r"comptabilite|expert comptable|(?<!quality )assurance|f and a|contable|contabil\w*|administracion y finanzas|ksiegow\w*|"
    r"ucetni|boekhoud\w*|redovisning\w*|okonom\w*|ekonomiassistent|credit control\w*|budget\w*",
)
# making, writing, selling to the public
_w(
    "design",
    r"(?:ui|ux|uiux|graphic\w*|visual|product|web|motion|interaction|service|brand|interior|fashion|"
    r"industrial|packaging|digital|creative|communication|game|level|sound|lighting|exhibit|set|"
    r"instructional|kitchen|floral|jewelry|textile|experience|content|senior|junior|lead|staff|"
    r"principal|freelance|associate|web|3d) design(?:er|ers)?|designer|ux\w*|uiux|"
    r"user (?:experience|research\w*|interface)|art director|creative\w*|illustrat\w+|animator|"
    r"animation|photograph\w+|videograph\w+|video (?:editor|producer)|retoucher|3d artist|artist|"
    r"figma|grafik\w*|graphiste|mediengestalter\w*|disenador\w*|grafic\w*",
)
_w(
    "content",
    r"writer\w*|copywrit\w+|editor\w*|editorial|journalis\w+|reporter|proofread\w*|translat\w+|"
    r"interpret(?:er|ing)|locali[sz]ation|linguist\w*|content|public relations|pr (?:manager|"
    r"specialist|executive|director)|communications?|producer|broadcast\w*|podcast|"
    r"scriptwriter|community manager|redakteur\w*|redacteu(?:r|rice)|traduct\w+|ubersetzer\w*|"
    r"kommunikation\w*|news\w*|publicist|audiovisual",
)
_w(
    "marketing",
    r"marketing|marketer|seo|sem|ppc|growth|brand (?:manager|strateg\w+|director|specialist)|"
    r"social media|advertis\w+|campaign\w*|media (?:plan\w+|buy\w+|manager|director|strateg\w+)|"
    r"paid (?:media|search|social)|market research\w*|consumer insights|event\w*|influencer|"
    r"e-?mail marketing|lifecycle|performance marketing|merchandising marketing|"
    r"veranstaltung\w*|public affairs",
)
# places people work in
_w(
    "hospitality",
    r"chef\w*|cook\w*|cuisinier\w*|bakers?|bakery|backer\w*|boulanger\w*|barista|bartend\w*|barback|server|serveu(?:r|se)|"
    r"wait(?:er|ress|staff)|host|hostess|busser|dishwash\w*|kitchen|restaurant|food (?:service|"
    r"runner|prep\w*|and beverage|expeditor|safety|production)|culinary|catering|banquet\w*|"
    r"hotel\w*|housekeep\w+|room attendant|guest\w*|concierge|front office|front desk|"
    r"night auditor|bell(?:man|person|hop)|valet|resort|spa|travel\w*|tour\w*|flight attendant|"
    r"cabin crew|crew member|team member (?:restaurant|kitchen)|restaurant team member|shift leader|"
    r"shift manager|sommelier|butcher|deli|pizza\w*|steward\w*|f and b|koch|kochin|beikoch|"
    r"kellner\w*|servicekraft|kuchen\w*|zimmermadchen|hausdame|camarer[oa]|cociner[oa]|cuoco|"
    r"cameriere|commis|commis de \w+|plongeur|receptionniste|kok|kucharz|kelner\w*|rezeption\w*|gastronom\w*|"
    r"airport|casino|dealer|cage cashier|lifeguard|recreation\w*|golf|event server|cafe|dining",
)
_w(
    "retail",
    r"retail\w*|store\w*|shop\w*|cashier\w*|sales (?:assistant|associate|advisor|floor|team member)|"
    r"mobile associate|multifunctional sales associate|merchandis\w+|stock (?:associate|clerk|"
    r"assistant)|stocker|grocery|keyholder|key holder|customer (?:assistant|advisor)|boutique|"
    r"beauty|cosmetics?|fragrance|loss prevention|asset protection|ecommerce|produce|bakery clerk|"
    r"floor (?:supervisor|associate)|department (?:manager|supervisor)|supermarket|"
    r"verkaufer\w*|verkaufsberater\w*|verkauf\w*|filialleit\w*|einzelhandel\w*|kassierer\w*|"
    r"vendeu(?:r|se)\w*|hote(?:sse)? de caisse|caissi\w+|dependient[ea]|vendedor\w*|"
    r"addett[oi]\w* (?:alle )?vendit\w*|commess[oa]|sprzedawc\w*|kasjer\w*|verkoop\w*|winkel\w*|"
    r"butikssaljare|butiks\w*|saljare|client advisor|brand representative|seasonal associate",
)
_w(
    "supply_chain",
    r"supply chain\w*|logisti\w+|procure\w+|purchas\w+|buyer|sourcing|warehous\w*|inventory|"
    r"distribution|fulfil+ment|shipping|receiving|freight|dispatch\w*|import|export|customs|"
    r"demand plan\w*|material(?:s)? (?:planner|manager|coordinator|management)|planner|"
    r"transport(?:ation)? (?:manager|coordinator|planner|supervisor|analyst|specialist)|"
    r"category manager|vendor manag\w+|supplier\w*|fleet|order (?:picker|selector|management)|"
    r"lager\w*|logistik\w*|einkauf\w*|einkaufer\w*|disponent\w*|spedition\w*|acheteu(?:r|se)|"
    r"approvisionn\w+|magasini\w+|preparateu(?:r|rice) de commandes?|almacen\w*|magazzin\w*|"
    r"magazyn\w*|skladnik\w*|inkoper|magazijn\w*|cariste\w*|stock controller|operations associate warehouse",
)
_w(
    "trades",
    r"driver\w*|chauffeur\w*|delivery (?:driver|associate|rider|partner|helper)|courier|cdl|truck\w*|"
    r"forklift\w*|stapler\w*|security (?:guard|officer|supervisor|agent|manager|patrol|specialist)|"
    r"guard|patrol|janitor\w*|custod\w+|clean\w*|groundskeep\w*|landscap\w+|gardener|"
    r"handyman|handyperson|mover|material handler|picker|packer|labou?rer|helper|porter|"
    r"automotive\w*|vehicle (?:technician|mechanic|inspector)|auto (?:technician|mechanic|body)|diesel\w*|tire|lube|mechanic|mechaniker\w*|"
    r"mechatronik\w*|service technician\w*|field (?:service )?technician|installer|installation|"
    r"technician installer|pest control|barber|hair\w*|stylist|cosmetolog\w*|esthetic\w*|nail\w*|"
    r"massage\w*|fitness|personal trainer|laundry|pilot\w*|bus|sanitation|fahrer\w*|"
    r"kraftfahrer\w*|berufskraftfahrer\w*|reinigung\w*|hausmeister\w*|conduct(?:eur|rice)\w*|"
    r"livreu(?:r|se)|agent d'entretien|agent de securite|conductor\w*|repartidor\w*|limpieza|autista|"
    r"addetto pulizie|kierowca|ridic|bezorger|schoonma\w+|lokalvardare|car wash|detailer|crane operator",
)
_w(
    "construction",
    r"civil\w*|construction|site (?:engineer|manager|supervisor|superintendent)|superintendent|"
    r"structural|quantity survey\w+|survey(?:or|ing)|estimator|estimating|architecte\w*|architekt\w*|"
    r"draft(?:er|sman|ing|sperson)|cad|autocad|revit|bim|electrician\w*|plumb\w+|pipefitter|"
    r"hvac\w*|carpent\w+|roof\w+|paint(?:er|ing)|mason\w*|concrete|drywall|glazier|foreman|"
    r"journeyman|apprentice electrician|property (?:manager|management|assistant)|real estate|"
    r"realtor|(?:city|town|urban|land) planner|leasing|lease|building\w*|urban plan\w*|town planner|geotechnical|highway\w*|"
    r"bridge\w*|transportation engineer|land development|elektriker\w*|elektroniker\w*|"
    r"anlagenmechaniker\w*|bauleit\w*|bauingenieur\w*|maurer|tischler\w*|schreiner\w*|"
    r"dachdecker\w*|maler\w*|immobil\w+|electricien\w*|plombier\w*|chef de chantier|"
    r"conducteur de travaux|electricista\w*|fontaner[oa]|elettricista|idraulico|elektryk\w*|"
    r"elektricien|monteur\w*|installatiemonteur|hoa|apartment\w*|community association",
)
_w(
    "energy",
    r"ehs|hse|environment\w*|sustainab\w+|esg|energy|solar|wind (?:turbine|farm)|renewable\w*|petroleum|"
    r"drilling|mining|geolog\w+|geophysic\w+|hydrolog\w*|water (?:resources|treatment)|"
    r"wastewater|oil and gas|safety (?:manager|officer|specialist|coordinator|engineer|advisor|"
    r"director|professional)|health and safety|power (?:systems|plant|generation)|nuclear|utilit(?:y|ies)|"
    r"substation|lineman|lineworker|refinery|reservoir|well(?:site)?|umwelt\w*|arbeitssicherheit|"
    r"climate|carbon|decarboni[sz]ation|battery",
)
_w(
    "mechanical",
    r"mechanical\w*|electrical\w*|electronics?|electro\w*|hardware|manufactur\w+|production\w*|"
    r"process (?:engineer\w*|technician|operator)|quality (?:engineer\w*|inspector|technician|"
    r"control\w*|manager|supervisor|lead|specialist)|industrial engineer|maintenance\w*|automation|"
    r"control(?:s)? (?:engineer|technician)|plc|scada|aerospace|avionics|aircraft|aeronaut\w*|"
    r"chemical engineer|materials engineer|plant|machin(?:e|ist|ing|ery)|cnc|assembl\w+|weld\w+|"
    r"fabricat\w+|tooling|tool and die|toolmaker|millwright|vlsi|asic|fpga|rtl|soc design|"
    r"physical design|analog|rf|semiconductor\w*|optical engineer|propulsion|robotics|"
    r"field service engineer|service engineer|commissioning|reliability engineer|test technician|"
    r"engineering technician|operator|injection mou?ld\w*|press|solder\w*|quality assurance|quality|instrumentation|"
    r"packaging (?:engineer|technician|operator)|design engineer|design verification|"
    r"systems integration|npi|calibration|metrology|maschinen\w*|industriemechaniker\w*|"
    r"zerspanungs\w*|konstrukteur\w*|elektroingenieur\w*|produktion\w*|fertigung\w*|schweisser\w*|"
    r"instandhalt\w*|anlagenfuhrer\w*|verfahren\w*|soudeu(?:r|se)|usineu(?:r|se)|tourneu(?:r|se)|"
    r"technicien\w* (?:de |d')?(?:maintenance|production|methodes|qualite|atelier)|"
    r"operateur\w*|agent de (?:production|fabrication)|ingenieur (?:mecanique|electrique|process\w*|"
    r"production|methodes|qualite)|operario\w*|mecanic[oa]\w*|mantenimiento|manutentore\w*|operaio|"
    r"operator produkcji|automatyk\w*|mechanik\w*|spawacz|obrabec|onderhoud\w*|underhall\w*|industrial\w*",
)
_w(
    "support",
    r"customer (?:service|support|success|care|experience|relations|solutions|operations|"
    r"engagement|onboarding|advocate|satisfaction)|client (?:service\w*|success|support|relations|"
    r"relationship|experience|onboarding|partner|manager|associate|care)|call cent(?:er|re)|"
    r"contact cent(?:er|re)|technical (?:support|account manager)|support (?:specialist|engineer|"
    r"representative|agent|analyst|associate|executive|technician)|chat support|voice process|"
    r"process (?:associate|executive)|member services?|kundenservice\w*|kundenberat\w*|"
    r"kundenbetreu\w*|conseiller\w* (?:de )?client\w*|service client\w*|atencion al cliente|"
    r"servizio clienti|klantenservice\w*|kundtjanst\w*|kundservice|obslugi klienta|onboarding|implementation\w*",
)
_w(
    "product_project",
    r"product (?:manager|owner|management|lead|director|analyst|operations|specialist|"
    r"strateg\w+|marketing|head|vp|associate|development)|(?:program|programme|project|projects) "
    r"(?:manager|management|coordinator|director|lead|officer|analyst|engineer|administrator|"
    r"assistant|controller|specialist|support|head|executive|associate|leader|controls)|"
    r"head of product|projects?|scrum\w*|agile|delivery (?:manager|lead|head|director)|pmo|"
    r"business (?:analyst|systems analyst|analysis)|functional analyst|system analyst|"
    r"systems analyst|release train engineer|projektleit\w*|projektmanag\w*|"
    r"projektassist\w*|chef\w* de projets?|jefe de proyecto|capo progetto|project\s?leider|"
    r"projectmanager|projektledare|projektleder|kierownik projektu|gestor de proyectos|"
    r"track manager|produktmanag\w*",
)
_w(
    "consulting",
    r"consult(?:ant|ants|ing|ancy)|strategy|strategist|strategic|transformation|"
    r"change management|chief of staff|corporate development|management trainee|"
    r"unternehmensberat\w*|berater\w*|conseil|consultor\w*|consulente|mergers|m and a|"
    r"research analyst|advisory",
)
_w(
    "public",
    r"policy|grants?|fundrais\w+|nonprofit|case (?:manager|worker|management)|caseworker|outreach|"
    r"volunteer\w*|social (?:services|work)|community (?:health worker|support|engagement|"
    r"development|relations|organizer)|public (?:health|administration|safety|sector|works)|"
    r"government\w*|economist|police|fire(?:fighter)?|probation|correction\w*|emergency|"
    r"municipal|(?:city|county) (?:clerk|manager|engineer|attorney|council)|military|humanitarian|development officer|donor|philanthrop\w+|"
    r"philanthropic|gifts?|clergy|pastor|sozialarbeit\w*|travailleu(?:r|se) social\w*|"
    r"assistant\w* social\w*|trabajador\w* social\w*|youth|shelter|advocacy",
)
_w(
    "operations",
    r"administrative\w*|admin|office (?:manager|assistant|administrator|coordinator|clerk|"
    r"associate|services|specialist|support|supervisor)|(?:executive|personal|virtual|"
    r"business|team|administration) (?:assistant|administrator|support)|receptionist\w*|secretar\w+|"
    r"clerk|clerical|operations|operational|facilit(?:y|ies)|back office|data entry|"
    r"document control\w*|records|workplace|process improvement|continuous improvement|lean|"
    r"business (?:manager|operations|support)|general manager|program(?:me)? \w+|"
    r"team (?:leader|lead)|shift supervisor|chief operating officer|coo|burokauf\w*|buro\w*|"
    r"sekretar\w*|sachbearbeit\w*|assistent\w* der geschaftsfuhrung|assistant\w* administrati\w+|"
    r"assistant\w* de direction|administrativ\w*|gestionnaire|segretari\w*|impiegat\w*|"
    r"medewerker administratie|administratief\w*|administrator biura|asystent\w*|quality analyst|"
    r"coordinator|scheduler|scheduling|mail ?room|parking|estates|\w*kaufmann\w*|\w*kauffrau\w*",
)
# last: the bare word says only this much
_w("software", r"developer|sviluppo|engineering (?:lead|director)|programming|architecture")
_w("sales", r"sales|sale|selling|vendit\w*|vente\w*|ventas|sprzedaz\w*|forsaljning\w*|salg\w*")

_COMPILED = [(field, re.compile(pattern)) for field, pattern in _RULES]

# "nurse recruiter" is above; these read as something else than their words
_EXCEPTIONS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("software", re.compile(r"\bengineer\b.*\barchitect\b")),
    (
        "devops_it",
        re.compile(r"\bdata cent(?:er|re)\b(?!.*\b(?:electric|mechanic|construct|hvac|sales))"),
    ),
    ("product_project", re.compile(r"\b(?:chef\w* de projets?|projektleit\w*|jefe de proyecto)\b")),
    (
        "mechanical",
        re.compile(r"\b(?:flight|hardware|vehicle|engine|rf|mechanical|electrical) test\b"),
    ),
    ("energy", re.compile(r"\bhealth (?:and )?safety\b|\b(?:ehs|hse)\b")),
    ("public", re.compile(r"\bpublic health\b|\bcommunity health worker\b")),
    (
        "trades",
        re.compile(
            r"\benvironmental services? (?:aide|tech\w*|worker|associate|attendant)\b|\bevs\b"
        ),
    ),
    (
        "construction",
        re.compile(r"\b(?:landscape|architectural|licensed|project) architect|\barchitectural\b"),
    ),
    ("education", re.compile(r"\b(?:swim|dance|yoga|driving|music|ski) (?:instructor|teacher)\b")),
    (
        "trades",
        re.compile(
            r"\b(?:school )?bus (?:driver|operator|monitor|aide)\b|\b(?:truck|delivery|forklift|cdl)"
            r" (?:driver|operator)\b|\bdriver\b(?! (?:develop|engineer|software))|"
            r"\bsecurity (?:guard|officer)\b(?<!information security officer)"
        ),
    ),
    ("hospitality", re.compile(r"\bnight auditor\b")),
    (
        "hospitality",
        re.compile(
            r"\b(?:restaurant|hotel|kitchen|food service|food and beverage|banquet|catering)"
            r" (?:general |assistant |shift |team )?(?:manager|supervisor|leader|lead|director|member|worker"
            r"|assistant)\b|\b(?:line|prep|grill|fry) cook\b|\bsous chef\b"
        ),
    ),
    (
        "retail",
        re.compile(
            r"\b(?:store|retail) (?:\w+ )?(?:manager|supervisor|associate|leader|lead|team member)\b|"
            r"\bmobile associate\b|\bsales (?:associate|assistant)\b|\bretail sales\b|\bstore\b"
        ),
    ),
    (
        "mechanical",
        re.compile(
            r"\b(?:maintenance|manufacturing|production|machine|assembly) (?:technician|operator|"
            r"mechanic|supervisor|worker|associate|engineer|manager|lead|planner|electrician)\b"
        ),
    ),
    (
        "mechanical",
        re.compile(
            r"\b(?:asic|fpga|rtl|vlsi|silicon|analog|physical|chip|soc) (?:design|verification)\b"
        ),
    ),
    (
        "healthcare",
        re.compile(
            r"\b(?:registered nurse|nurse practitioner|physician|therapist|pharmacist)\b(?!.*\b"
            r"(?:recruiter|sales|liaison)\b)"
        ),
    ),
    ("pharma", re.compile(r"\bclinical (?:research|trials?|data)\b|\bmedical science liaison\b")),
    (
        "finance",
        re.compile(
            r"\b(?:finance|financial|tax|accounting|audit) (?:manager|analyst|director|controller|"
            r"accountant|associate|specialist|lead|senior)\b"
        ),
    ),
    (
        "operations",
        re.compile(
            r"\b(?:executive|administrative|personal|office) assistant\b|\boffice (?:manager|administrator)\b"
        ),
    ),
    (
        "marketing",
        re.compile(
            r"\bmarketing (?:manager|specialist|director|analyst|coordinator|executive|lead|associate|intern)\b"
        ),
    ),
    ("product_project", re.compile(r"\bproduct (?:manager|owner|management)\b|\bscrum master\b")),
    (
        "construction",
        re.compile(r"\bconstruction (?:project )?(?:manager|engineer|superintendent|inspector)\b"),
    ),
    (
        "support",
        re.compile(r"\bcustomer (?:service|success|support|care)\b|\bcall cent(?:er|re)\b"),
    ),
    ("legal", re.compile(r"\b(?:counsel|attorney|lawyer|paralegal|solicitor)\b")),
    ("supply_chain", re.compile(r"\bwarehouse\b|\bsupply chain\b")),
    ("education", re.compile(r"\b(?:teacher|professor|lecturer|tutor)\b")),
)
# a department that says nothing about the job
_VAGUE = re.compile(
    r"^(?:operations?|general|corporate|other|all|various|engineering|management|administration|services?|"
    r"professional(?: services)?|field|support|technology|team|staff|business|company|headquarters|hq|"
    r"production|delivery|projects?|programs?|commercial|global|clinic\w*|store\w*)$"
)


# Corporate, tech and product jobs whose words also belong to another field ("architect",
# "server", "quality", "counselor"), and common Indian and service-company titles.
_FIRST: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (field, re.compile(rf"(?<!\w)(?:{words})(?!\w)"))
    for field, words in (
        ("sales", r"(?:client|solutions?) (?:executive|director|partner)|client solutions|presales|"
            r"sales engineer\w*|(?:solutions engineer\w*)|demo engineer\w*|deal (?:desk|structuring)|"
            r"bid manager|proposals?|rf[px]|renewals?|"
            r"gtm engineer|strategic accounts?|(?:gtm|go to market|revenue|sales|field|partner) enablement|partner (?:success|solutions|"
            r"lead|executive|program)|(?:account|alliance) manage(?:r|ment)|tele ?callers?|kam|"
            r"inside sales \w+|new business director|sales and \w+"),
        ("banking", r"relationship (?:manager|executive|officer)|(?:retail )?credit (?:manager|executive|"
            r"officer|appraisal|monitoring|underwriting)|retail credit|technical valuation|"
            r"capital markets?|claims?|hind sighting|credit executive|micro ?finance|transaction monitoring"),
        ("security", r"security incident\w*|incident responder|detection engineer|identity (?:specialist|"
            r"access|governance|engineer|and access)\w*|identity|user access|sailpoint|cyberark|waf|antivirus|"
            r"ediscovery|zero trust|security (?:response|operations?) engineer|security specialist|secure private access|okta (?:engineer|lead|architect|administrator)|"
            r"pam (?:\w+ )?engineer|technology risk|hardware security"),
        ("legal", r"volljurist\w*|vigilance|forensics?|(?:risk|compliance) (?:comp )?and governance"),
        ("hr", r"(?:process|product|sales|cx|corporate|soft skills?) trainer|recruit(?:er|ers|ment|ing)|"
            r"employee experience|people (?:success|process|analytics)|talent (?:manager|business partner|"
            r"skilling|specialist|associate|lead)|(?:employee |global )?benefits (?:analyst|specialist|manager|"
            r"operations)|global benefits|reward (?:lead|manager|analyst|specialist)|learning facilitator|"
            r"immigration (?:executive|specialist)"),
        ("erp_crm", r"sap|successfactors?|oracle (?:fusion|ebs|erp|hcm|scm|cpq|technical|functional|apex|consult\w+)|"
            r"(?:oracle|workday) (?:\w+ )*(?:consultant|functional|lead|testing|reporting)|workday|"
            r"guidewire|servicenow|salesforce|sfdc|netsuite|d ?365|dynamics(?: 365)? (?:\w+ )?(?:engineer|"
            r"developer|consultant|architect)|temenos|finacle|murex|calypso|avaloq|gainsight|cpq|zuora|"
            r"onestream|celonis|anaplan|infor m3|techno functional|ukg|enterprise resource planning"),
        ("data_ai", r"informatica|mdm|master data|knowledge graph|econometric\w*|inference engineer|algorithms?(?: research)?|"
            r"transcriber|annotat\w+|sterling integrator"),
        ("mechanical", r"(?:systems )?hardware architect|dft|design verification|pcb|field applications? "
            r"engineer|gnc|satellites?|spacecraft|combustion|thermal engineer|orbital|fluid systems|biomedical engineer|"
            r"mechatroni\w+|konstruktionsmechaniker\w*|automatisierungsingenieur\w*|elektroplaner\w*|"
            r"utrzymania ruchu|ve vyrobe|udrzbar|kvality|jakosci|inzynier \w* ?proces\w*|technolog"),
        ("qa", r"quality assurance(?: qa)? (?:associate|engineer)|test (?:architect|spec|lead)|application test\w*|quality assurance (?:qa|consultant|analyst)|"
            r"(?:qa|qe) \w+"),
        ("supply_chain", r"(?:it|non it|tech|non tech) (?:procurement|purchase|sourcing)|supply planning|scm|"
            r"versand\w*|biurze zakupow|zakup\w*|transportu wewnetrznego|zoll\w*"),
        ("devops_it", r"(?:windows|enterprise|principal) server|server (?:admin\w*|engineer)|active directory|"
            r"(?:office|o|m|microsoft) ?365|microsoft (?:teams|exchange)|netscaler|commvault|sd ?wan|"
            r"fortigate|fortinet|checkpoint|control m|aix|as ?400|iaas|itil|(?:major )?incident manage\w+|"
            r"problem manager|release manage\w+|configuration manage\w+|endpoint manage\w+|websphere|datadog|"
            r"dynatrace|opsramp|observability|(?:enterprise )?monitoring engineer|virtuali[sz]ation|"
            r"prod(?:uction)? support|infrastructure tooling|reliability engineer network|genesys|service reliability|siam|ci cd|technology services|"
            r"systems engineer backup|tanium|uem|administrator l\d|network l\d|end user delivery|"
            r"deployment engineer|managed services? \w+|it modernization"),
        ("consulting", r"engagement manager|founder'?s (?:office|staff)|founder staff|entrepreneur in "
            r"residence|professional services|advanced services"),
        ("support", r"cst|wsparcia technicznego|product support|customer and product support|escalation engineer|technical (?:services|"
            r"success|account)|customer (?:value|functional support)|cst|support engineering"),
        ("marketing", r"programmatic|search engine|(?:paid|organic) (?:social|search)|media (?:solutions|"
            r"consultant|consulting|measurement)|brand (?:lead|activation|advertising)|demand generation|martech|adtech|"
            r"affiliates?|market activation|product marketing|growth"),
        ("software", r"(?:technology|application|platform|software|systems?|solutions?|integration|deployed|"
            r"technical|domain|enterprise|product|delivery|modernization|transformation|dev|studio|agentic) "
            r"architect(?:ure|s)?|solution (?:engineer|design|owner)|integrations? (?:engineer|manager|"
            r"technician)|performance engineer|application development|sdlc|power (?:automate|apps)|uipath|rpa|"
            r"forward deployed|systems? development engineer|aem|ajo|adobe target|workato|akeneo|"
            r"devex|agile dev(?:eloper|elopment)? team member|magento|cxone|production service developer|finance technology|sensor fusion|platform infrastructure|vice president of engineering|"
            r"vp engineering|low code"),
        ("finance", r"rtr|r2r|ptp|o2c|ledger|fixed assets?|acca|reconciliations?|internal controls?|sox|"
            r"valuations?|internal audit|credit and ar|legal entity controller|controllership|controleur\w* de gestion|cost control|ap officer|deal advisory|"
            r"restructuring|global payments|cash manager"),
        ("education", r"admissions? counsell?ors?|guidance counsell?or"),
        ("operations", r"quality (?:executive|process analyst)|trust and safety|workforce (?:management|mgmt)|"
            r"order processing|orders|general affairs|business operations?|business performance"),
        ("content", r"voice talent|transcreator|technical (?:writing|documentation)|documentation|"
            r"copy supervisor|digital asset executive"),
        ("product_project", r"product (?:operations?|builder)|pm|delivery transition"),
        ("design", r"design (?:lead|director)|head of design"),
    )
)  # fmt: skip
# read on the whole title, because the first part of it names something else
_WHOLE: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("data_ai", re.compile(r"\bai (?:trainer|training contributor|voice data)\b")),
    (
        "sales",
        re.compile(
            r"\b(?:retails? sales|sales associate)\b.*\b(?:housing|dsa|loans?|financial inclusion)\b"
        ),
    ),
    (
        "software",
        re.compile(
            r"\b(?:staff|principal|lead|senior) engineer\b.*\b(?:platform|product|infrastructure|"
            r"telephony|agent engine|payments|revenue experiences)\b"
        ),
    ),
    (
        "marketing",
        re.compile(
            r"^(?!cst)(?:\w+ ){0,2}(?:manager|director|associate|specialist|lead|executive) (?:paid )?"
            r"(?:search|social)\b"
        ),
    ),
)


def _field_of_text(text: str) -> str | None:
    for field, rx in _FIRST:
        if rx.search(text):
            return field
    for field, rx in _EXCEPTIONS:
        if rx.search(text):
            return field
    for field, rx in _COMPILED:
        if rx.search(text):
            return field
    return None


_PLAIN_CONSULTANT = re.compile(
    r"^(?:(?:senior|principal|lead|associate|staff|junior|managing|technical|functional|domain"
    r"|professional|service|services) )*consultant(?: (?:[ivx]+|l?\d))?$"
)
_CONSULTED = frozenset({"software", "data_ai", "devops_it", "erp_crm", "security", "qa", "hr"})


def _texts(title: str) -> list[str]:
    cat = mr.catalogue()
    return [" ".join(seg).replace("-", " ") for seg in mr._segments(fold(title), cat.vocab)]


@functools.lru_cache(maxsize=300_000)
def _wide_field(title: str) -> str | None:
    """The first part of the title that names a field: "Manager - Nursing" is nursing."""
    texts = _texts(title)
    whole = " ".join(texts)
    for field, rx in _WHOLE:
        if rx.search(whole):
            return field
    vague = None
    for text in texts:
        field = _field_of_text(text)
        if field == "consulting" and _PLAIN_CONSULTANT.match(text):
            vague = field  # "Consultant - Genesys": what they consult on says more
        elif field is not None:
            return field if vague is None or field in _CONSULTED else vague
    if vague is not None:
        return vague
    return _field_of_text(whole) if len(texts) > 1 else None


def field_of(title: str) -> str | None:
    """The field from the title alone: the exact role first, then the wider rules."""
    role = mr.match_title(title).role
    return role.field if role is not None else _wide_field(title)


# --- job group ----------------------------------------------------------------------
# For the filter "show tech, product and corporate jobs first".

GROUPS = {
    "tech": "Tech",
    "product_design": "Product and design",
    "corporate": "Corporate",
    "other": "Other",
}
FIELD_GROUP = {
    **dict.fromkeys(("software", "data_ai", "devops_it", "qa", "security", "erp_crm"), "tech"),
    **dict.fromkeys(("product_project", "design"), "product_design"),
    **dict.fromkeys(
        ("sales", "marketing", "content", "finance", "banking", "hr", "legal", "support",
         "operations", "supply_chain", "consulting"),
        "corporate",
    ),
    **dict.fromkeys(
        ("healthcare", "pharma", "education", "mechanical", "construction", "energy", "retail",
         "hospitality", "trades", "public"),
        "other",
    ),
}  # fmt: skip
_CHIPS = re.compile(
    r"\b(?:vlsi|asics?|fpga|rtl|dft|soc (?:design|verification)|physical design|"
    r"design verification|embedded|firmware)\b"
)
_FLOOR = re.compile(
    r"\b(?:driver|courier|rider|picker|packer|packing|loader|unloader|forklift\w*|stocker|"
    r"order selector|material handler|(?:warehouse|delivery) (?:associate|worker|operative|helper|"
    r"assistant|person|boy|partner|executive))\b"
)


def group_of(title: str, field: str | None) -> str | None:
    """Tech, product_design, corporate or other; None while the field is not known."""
    if field == "mechanical" and _CHIPS.search(fold(title)):
        return "tech"
    if field in ("supply_chain", "operations") and _FLOOR.search(fold(title)):
        return "other"
    return FIELD_GROUP.get(field) if field else None


# --- level --------------------------------------------------------------------------

_TRAINEE = re.compile(
    r"\b(?:intern|interns|internship|trainee|apprentice\w*|graduate (?:program\w*|scheme|trainee|engineer)|"
    r"fresher|freshers|praktik\w*|werkstudent\w*|working student|auszubildend\w*|ausbildung\w*|azubi\w*|"
    r"duales studium|stagiair\w*|alternan\w+|apprenti\w*|becari[oa]\w*|practicas|tirocin\w+|stagista|"
    r"stagiu|staz\w*|stazyst\w*|praktyk\w*|estagi\w+|afstudeer\w*|bijbaan|entry level|no experience|"
    r"berufseinsteiger\w*)\b|^stage\b(?! (?:manager|hand|technician|director))"
)
_INTERNSHIP = re.compile(
    r"\b(?:intern|interns|internship|praktikum\w*|praktikant\w*|stagiair\w*|becari[oa]\w*|practicas|"
    r"tirocin\w+|stagista|stazyst\w*|praktyk\w*|estagi\w+)\b|^stage\b(?! (?:manager|hand|technician|director))"
)
_DIRECTOR = re.compile(
    r"\b(?:director|directeur|directrice|direktor\w*|direttore|vp|svp|evp|vice president|head of|"
    r"chief \w+(?: \w+)? officer|ceo|cfo|cto|coo|cmo|geschaftsfuhr\w*|managing director|president)\b"
)
_NOT_DIRECTOR = re.compile(
    r"\b(?:to|for) (?:the )?(?:\w+ )?(?:director|vp|svp|evp|ceo|cfo|cto|coo|vice president|president|chief)|"
    r"\b(?:art|funeral|stage|activity|activities|casting|music|assistant vice) (?:director|president)\b|"
    r"assistant\w* (?:de|der) (?:direction|geschaftsfuhr\w*)|\bdirector'?s? (?:assistant|office)"
)
_NO_MANAGER = re.compile(r"\bbusiness development manager\b")
_MANAGER = re.compile(
    r"^(?:senior |assistant )?manager\b(?! (?:trainee|in training))|\bmgr\b|\b(?:store|general|branch|nurse|nursing|clinic|clinical|practice|restaurant|kitchen|hotel|shift|"
    r"department|plant|production|warehouse|operations|engineering|sales|service|support|call center|"
    r"contact center|facilities|facility|office|people|hr|finance|accounting|area|district|regional|"
    r"senior|assistant|construction|maintenance|laboratory|lab|unit|housekeeping|front office|"
    r"distribution|manufacturing|quality|development|analytics|it|security|fleet|site|center|centre|"
    r"group|data science|data engineering|customer service|customer support|talent acquisition|"
    r"payroll|tax|audit|recruiting|kitchen|bar|floor|retail|location|club|bakery|deli|grocery|salon|spa|pharmacy|field|food service) manager\b|"
    r"\bsupervisor\w*\b|\bmanager of\b|\bsuperintendent\b|\bforeman\b|\b(?:abteilungs|filial|markt|bau|"
    r"standort|schicht|team|stations|pflegedienst|bereichs)leit\w*|\bkierownik\b|\bresponsable d\w+ (?:equipe|magasin|agence)|"
    r"\bschool principal\b"
)
_LEAD = re.compile(
    r"\b(?:lead|leader|team leader|team lead|staff engineer|principal engineer|chef d'equipe)\b"
)
_SENIOR = re.compile(r"\b(?:senior|expert|confirme\w*|experimente\w*|principal)\b")
_JUNIOR = re.compile(r"\b(?:junior|debutant\w*|graduate|entry)\b")
_NO_LEVEL = re.compile(r"\bsenior (?:living|care|citizen\w*|center|services)\b|\blead generation\b")
_LEAD_WORD = re.compile(r"\b(?:lead|distinguished|head|principal|chief|director|vp)\b")
_STAFF = re.compile(
    r"\bstaff\b.*\b(?:engineer\w*|scientist|developer|designer|architect|manager|researcher|analyst|product)\b"
)
_MARKET_LEVEL = {"entry", "mid", "senior", "lead"}


@functools.lru_cache(maxsize=300_000)
def level_of(title: str) -> str | None:
    """Only what the title says. Management comes before "senior" and "lead"."""
    texts = _texts(title)
    text = " ".join(texts)
    if _TRAINEE.search(text):
        return "entry"
    if _DIRECTOR.search(text) and not _NOT_DIRECTOR.search(text):
        return "director"
    if not _NO_MANAGER.search(text) and any(_MANAGER.search(t) for t in texts):
        return "manager"
    if _NO_LEVEL.search(text):
        return None
    level = mr.match_title(title.replace("_", " - ")).level
    if (
        level == "lead"
        and "staff" in text
        and not _LEAD_WORD.search(text)
        and not _STAFF.search(text)
    ):
        level = "unknown"  # "bank staff", "member of technical staff" are no grade
    if level in _MARKET_LEVEL and not _NOT_DIRECTOR.search(text):
        return level
    if _LEAD.search(text):
        return "lead"
    if _SENIOR.search(text) and "principal" not in text.split()[-1:]:
        return "senior"
    return "entry" if _JUNIOR.search(text) else None


# --- work mode and job type ------------------------------------------------------------

_REMOTE = re.compile(
    r"\b(?:remote|work from home|wfh|home[- ]based|telecommut\w+|telework|teletravail|teletrabajo|"
    r"remote first|praca zdalna|zdalnie|100% home ?office)\b(?! (?:sens\w+|monitor\w+|pilot\w*|access|site|area|"
    r"operat\w+|control\w*|desktop|patient|sites))"
)
_HYBRID = re.compile(
    r"\b(?:hybrid|hybride|hibrido|ibrido|hybrydow\w+)\b(?! (?:cloud|vehicle|vehicles|app|apps|mobile|it|"
    r"powertrain|infrastructure|electric|engine|systems?|bonding|platform|work\w* solutions|integration|warehouse|identity))"
)
_ONSITE = re.compile(
    r"\b(?:on-?site|in[- ]office|office[- ]based|in[- ]person|vor ort|sur site|presencial)\b"
)
_NOT_REMOTE = re.compile(r"\b(?:no|not|non|kein|nicht)[- ](?:a )?(?:remote|hybrid)\b")

_FULL = re.compile(
    r"\b(?:full[- ]?time|vollzeit|temps plein|jornada completa|tempo pieno|pelny etat|voltijd|heltid)\b"
)
_PART = re.compile(
    r"\b(?:part[- ]?time|teilzeit|temps partiel|media jornada|tempo parziale|deeltijd|deltid|minijob)\b"
)
_CONTRACT = re.compile(
    r"\((?:[^()]*\b)?(?:contract|temporary|temp|seasonal|ftc|cdd)\b[^()]*\)|\b(?:contractor|freelance\w*|"
    r"fixed[- ]term|contract[- ]to[- ]hire|temp[- ]to[- ](?:hire|perm)|c2c|w2 contract|cdd|befristet|interim|"
    r"interimaire|temporary|seasonal|contract (?:role|position|basis|job))\b|(?:[-–|,/]\s*|\bmonths? )contract\s*$"
)
_NOT_CONTRACT = re.compile(
    r"\bcontractor (?:manage|relations|safety)|\binterim (?:manager|director|head)"
)


def mode_of(title: str, places: str) -> str | None:
    """`places` = all location texts. Nothing is assumed: no word, no mode."""
    for text in (fold(places), fold(title)):
        if not text or _NOT_REMOTE.search(text):
            continue
        if _HYBRID.search(text):
            return "hybrid"
        if _REMOTE.search(text):
            return "remote"
        if _ONSITE.search(text):
            return "onsite"
    return None


def type_of(title: str) -> str | None:
    if _INTERNSHIP.search(" ".join(_texts(title))):
        return "internship"
    text = fold(title)
    found = {
        name
        for name, rx in (("full_time", _FULL), ("part_time", _PART), ("contract", _CONTRACT))
        if rx.search(text)
    }
    if _NOT_CONTRACT.search(text):
        found.discard("contract")
    if "contract" in found:
        return "contract"
    return found.pop() if len(found) == 1 else None  # "full time / part time" is a choice


# --- all together ------------------------------------------------------------------------


# no job at all, so the department would only look like one
_OPEN_CALL = re.compile(
    r"initiativbewerb|spontan|open (?:application|sollicitatie)|general application|"
    r"talent (?:community|pool|network)|right role"
)


@dataclass(frozen=True, slots=True)
class Labels:
    field: str | None
    role: str | None
    level: str | None
    how: str | None  # role | title | department: where the field came from


def labels_of(title: str, department: str | None = None) -> Labels:
    match = mr.match_title(title)
    level = level_of(title)
    if match.role is not None:
        return Labels(match.role.field, match.role.slug, level, "role")
    field = _wide_field(title)
    if field is not None:
        return Labels(field, None, level, "title")
    if department and not _OPEN_CALL.search(fold(title)):
        text = " ".join(_texts(department))
        if text and not _VAGUE.match(text):
            field = _field_of_text(text)
            if field is not None:
                return Labels(field, None, level, "department")
    return Labels(None, None, level, None)
