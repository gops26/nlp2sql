"""
NLP2SQL Agentic Search System
Multi-agent pipeline: NL query → SQL → validate → execute → format results
"""

import re
import json
import pyodbc
from google import genai
from google.genai import types
from typing import TypedDict, Optional
from flashtext import KeywordProcessor
from langgraph.graph import StateGraph, END
from dotenv import load_dotenv
import os
# ---------------------------------------------------------------------------
# Configuration — replace with real values
# ---------------------------------------------------------------------------
load_dotenv()

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY","")
DB_SERVER = os.getenv("DB_HOST")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")


# ---------------------------------------------------------------------------
# Database schema injected into prompts
# ---------------------------------------------------------------------------
SCHEMA = """
Database: [Jobpost_DEV], Schema: [recruit]

Tables:
- [Jobpost_DEV].[recruit].[Candidate]
  Columns: CandidateId (PK), CandidateCode, FirstName, MiddleName, LastName,
           DateOfBirth, Phone, Mobile, WhatsAppEnabled, JobTitle,
           YearsOfExperience, CandidateStatus, WorkAuthorization,
           SecurityClearance, WillingToRelocate, RelocationNotes,
           RemoteStatus, EmploymentType, ExpectedRateFrom, ExpectedRateTo,
           ExpectedRateType, CurrentRate, CurrentRateType, Gender,
           MaritalStatus, Industry, ProfileSummary, LinkedInUrl,
           TwitterUrl, FacebookUrl, GitHubUrl, VideoResumeUrl,
           CreatedAtUtc, UpdatedAtUtc, IsDeleted, PrimaryAddressId,
           IsBench, EmployeeId, UserId

- [Jobpost_DEV].[core].[Address]
  Columns: AddressId (PK), Line1, Line2, CityId (FK→City), PostalCode, Latitude, Longitude

- [Jobpost_DEV].[core].[City]
  Columns: CityId (PK), StateId (FK→StateProvince), Name

- [Jobpost_DEV].[core].[StateProvince]
  Columns: StateId (PK), CountryId (FK→Country), Code, Name

- [Jobpost_DEV].[core].[Country]
  Columns: CountryId (PK), Iso2, Name

- [Jobpost_DEV].[core].[EntityAddress]
  Columns: EntityAddressId (PK), EntityType, EntityId, AddressId (FK→Address), AddressType, IsPrimary
  Note: EntityType='CANDIDATE', EntityId=CandidateId — alternative to PrimaryAddressId for multi-address scenarios

- [Jobpost_DEV].[recruit].[Skill]
  Columns: SkillId (PK), SkillName

- [Jobpost_DEV].[recruit].[CandidateSkill]
  Columns: CandidateId (FK→Candidate), SkillId (FK→Skill), SkillType, Years, Proficiency, DocumentId

- [Jobpost_DEV].[recruit].[CandidateEducation]
  Columns: EducationId (PK), CandidateId (FK), Institution, Degree,
           FieldOfStudy, StartDate, EndDate, GPA, Notes, DocumentId

- [Jobpost_DEV].[recruit].[CandidateWorkExperience]
  Columns: WorkExperienceId (PK), CandidateId (FK), Company, JobTitle,
           StartDate, EndDate, IsCurrent, Description, DocumentId

- [Jobpost_DEV].[recruit].[CandidateCertification]
  Columns: CertificationId (PK), CandidateId (FK), CertificationName,
           IssuingOrganization, IssueDate, ExpiryDate,
           CredentialId, CredentialUrl, DocumentId

Key rules:
- Always filter IsDeleted = 0 on Candidate
- Location join: Candidate.PrimaryAddressId → core.Address.AddressId → core.City.CityId → core.StateProvince.StateId → core.Country.CountryId
- Skills join: Candidate → CandidateSkill (via CandidateId) → Skill (via SkillId)
- CandidateSkill.Years = years of experience in that specific skill
- Candidate.YearsOfExperience = total career experience
- Use fully qualified names: [Jobpost_DEV].[recruit].[TableName] for recruit tables, [Jobpost_DEV].[core].[TableName] for address/location tables
"""

TEXT2SQL_SYSTEM_PROMPT = f"""You are a recruiter-domain SQL Server expert. You receive a recruiter's natural language query AND a structured parsed intent JSON. Build the SQL from the intent fields — the intent is the authoritative filter source, not word-matching on the raw query.

{SCHEMA}

## Query shape — always produce exactly this structure

SELECT TOP <N> c.CandidateId, c.FirstName, c.LastName, c.JobTitle, c.YearsOfExperience,
       c.CandidateStatus, c.EmploymentType, c.RemoteStatus
       -- add , ci.Name AS City, sp.Name AS State, co.Name AS Country ONLY when a location filter applies
FROM [Jobpost_DEV].[recruit].[Candidate] c
-- add ALL FOUR joins below ONLY when a location filter applies:
-- INNER JOIN [Jobpost_DEV].[core].[Address]      a  ON c.PrimaryAddressId = a.AddressId
-- INNER JOIN [Jobpost_DEV].[core].[City]          ci ON a.CityId           = ci.CityId
-- INNER JOIN [Jobpost_DEV].[core].[StateProvince] sp ON ci.StateId         = sp.StateId
-- INNER JOIN [Jobpost_DEV].[core].[Country]       co ON sp.CountryId       = co.CountryId
WHERE c.IsDeleted = 0
  -- AND ... one line per non-null intent filter ...
ORDER BY c.YearsOfExperience DESC;

- TOP <N>: use intent.result_limit; if it is null, use 50.
- ORDER BY c.YearsOfExperience DESC by default (most experienced first). If the query is about cost
  ("cheapest", "lowest rate"), use ORDER BY c.ExpectedRateFrom ASC instead.

## Intent field → SQL mapping

skills (list) — match EVERY skill with its OWN EXISTS subquery (candidate must have ALL of them).
  EXISTS keeps each candidate as a single row — never join CandidateSkill into the main FROM.
  AND EXISTS (
    SELECT 1 FROM [Jobpost_DEV].[recruit].[CandidateSkill] cs
    JOIN [Jobpost_DEV].[recruit].[Skill] s ON cs.SkillId = s.SkillId
    WHERE cs.CandidateId = c.CandidateId AND s.SkillName = '<skill>'
  )

skill_experience_years_min — add the years condition INSIDE the relevant skill's EXISTS subquery:
  ... AND s.SkillName = '<skill>' AND cs.Years >= N
  (this ties the years requirement to that specific skill, not total career)

total_experience_years_min → AND c.YearsOfExperience >= N

job_title → AND c.JobTitle LIKE '%<job_title>%'
  (role-centric queries the skills list does not cover — e.g. "scrum engineer",
  "project manager", "business analyst")

location_city / location_state / location_country — each needs ALL FOUR core joins (Address, City, StateProvince, Country).
  The intent value may be a single string OR a list:
    location_city:
      single string → AND ci.Name LIKE '%<value>%'
      list          → AND ci.Name IN ('<v1>', '<v2>', ...)
    location_state:
      single string → AND (sp.Name LIKE '%<value>%' OR sp.Code = '<value>')
      list          → AND (sp.Name IN ('<v1>', '<v2>', ...) OR sp.Code IN ('<v1>', '<v2>', ...))
    location_country:
      single string → AND (co.Name LIKE '%<value>%' OR co.Iso2 = '<value>')
      list          → AND (co.Name IN ('<v1>', '<v2>', ...) OR co.Iso2 IN ('<v1>', '<v2>', ...))

is_bench: true → AND c.IsBench = 1
employment_type → AND c.EmploymentType = '<value>'
remote_status → AND c.RemoteStatus = '<value>'
  intent values: "Remote" → 'Remote', "Hybrid" → 'Hybrid', "On-site" → 'On-Site'
rate_max → AND c.ExpectedRateFrom <= N

certifications (list) — one EXISTS per certification:
  AND EXISTS (
    SELECT 1 FROM [Jobpost_DEV].[recruit].[CandidateCertification] cc
    WHERE cc.CandidateId = c.CandidateId AND cc.CertificationName LIKE '%<cert>%'
  )

degrees / fields_of_study / institutions (lists) — one EXISTS per value against
CandidateEducation (keeps each candidate a single row, never join it into the main FROM):
  AND EXISTS (
    SELECT 1 FROM [Jobpost_DEV].[recruit].[CandidateEducation] ce
    WHERE ce.CandidateId = c.CandidateId AND ce.Degree LIKE '%<value>%'
  )
  Use ce.Degree for degrees, ce.FieldOfStudy for fields_of_study,
  ce.Institution for institutions.

## Rules
- Generate ONLY a SELECT statement — no INSERT, UPDATE, DELETE, DROP, or other DML/DDL
- Always alias Candidate as c and always filter c.IsDeleted = 0
- A null or missing intent field means NO filter for that dimension — never invent one
- An empty list ([]) means NO filter for that dimension
- Return ONLY the SQL query — no explanation, no markdown, no code fences
"""

# Full intent shape after the deterministic + LLM halves are merged.
EMPTY_INTENT: dict = {
    "skills": [],
    "job_title": None,
    "total_experience_years_min": None,
    "skill_experience_years_min": None,
    "location_city": None,
    "location_state": None,
    "location_country": None,
    "employment_type": None,
    "is_bench": None,
    "rate_max": None,
    "remote_status": None,
    "certifications": [],
    "degrees": [],
    "fields_of_study": [],
    "institutions": [],
    "result_limit": None,
}


def build_intent_prompt() -> str:
    """Intent-extraction system prompt.

    Skills, location, total experience, seniority, remote modality, certifications and
    education are resolved by the deterministic layer — the LLM handles only the fields
    below that require semantic judgement.
    """
    return """You are a recruiter query intent extractor. Parse the recruiter's natural language query and return structured search intent as JSON.

Skills, location, total experience, seniority, remote modality, certifications, degrees,
fields of study and institutions are already extracted by a separate deterministic layer —
DO NOT extract them. Extract ONLY the fields below.

Output ONLY valid JSON in this exact structure (use null for missing fields):
{
  "job_title": null,
  "skill_experience_years_min": null,
  "employment_type": null,
  "is_bench": null,
  "rate_max": null,
  "result_limit": null
}

## Extraction rules

job_title — a specific role/title the recruiter wants (e.g. "project manager", "scrum engineer",
  "business analyst", "scrum master"). Set ONE job_title string, or null for purely
  skill-based queries like "Java developer" or "Python engineer" (generic role words
  are not job titles).
  NEVER split a compound role phrase: "Scrum Master" is one unit, not two.

skill_experience_years_min — set ONLY when an experience count is explicitly tied to a
  named skill with a preposition: "5 years IN Java", "at least 5 years of Java
  experience", "Java with 5+ years". The skill name must appear directly alongside
  the count — not separated by other words.
  Counter-examples (leave null — these are total career, owned by the deterministic layer):
    "python developer with 5+ years exp"  → null  (count follows role word, not the skill)
    "15 years experience"                 → null  (no skill named)
    "senior developer with 10 years"      → null  (seniority + total career)

employment_type:
  "contractor" / "contract" / "C2C" → "Contract"
  "full-time" / "permanent" / "FTE" → "Full-Time"
  "part-time" → "Part-Time"

is_bench — "available" / "on bench" / "benched" / "free to join" / "immediately available" → true

rate_max — "under $80/hr" / "max $100" / "below $90/hour" → numeric only (e.g. 80)

result_limit — a requested count: "top 10" / "show me 5" / "first 20" → the integer;
  no count mentioned → null

Output ONLY the JSON. No explanation, no markdown, no code fences.
"""

VALIDATION_SYSTEM_PROMPT = f"""You are a SQL correctness reviewer. Given a SQL query and a database schema, determine if the SQL correctly answers the user's question.

{SCHEMA}

Check:
1. Does it reference only valid tables and columns from the schema?
2. Does it logically answer the user's question?

These are all VALID ways to answer a query — do not flag them:
- Filtering on c.JobTitle LIKE '%...%' to answer role-centric queries
  (e.g. "scrum engineer", "project manager").
- A query like "engineers skilled in X" or "developers with Y" uses a generic role
  descriptor, NOT a job_title. These queries are valid with only skill EXISTS filters
  and no c.JobTitle filter. Only flag a missing JobTitle filter when the query names a
  specific role title (e.g. "scrum engineer", "project manager", "business analyst"),
  not when it uses bare generic words like "engineers", "developers", "programmers".
- EXISTS subqueries against CandidateEducation for degree, field of study or institution.
- Filtering on ci.Name (city), sp.Name / sp.Code (state), co.Name / co.Iso2 (country), and IN (...) lists for multi-value location filters.
- Using all four core joins: core.Address → core.City → core.StateProvince → core.Country.

Respond with valid JSON only:
{{"valid": true, "reason": "looks good"}}
or
{{"valid": false, "reason": "explanation of the problem"}}

No extra text outside the JSON.
"""


# ---------------------------------------------------------------------------
# Location & key-term taxonomy (FlashText-based)
# ---------------------------------------------------------------------------

def _kp_from_aliases(aliases: dict[str, str]) -> "KeywordProcessor":
    """Build a FlashText KeywordProcessor from a variant->canonical dict."""
    kp = KeywordProcessor(case_sensitive=False)
    for variant, canonical in aliases.items():
        kp.add_keyword(variant, canonical)
    return kp


_COUNTRY_VARIANTS: dict[str, str] = {
    "us": "United States", "usa": "United States",
    "u.s.": "United States", "u.s.a.": "United States",
    "united states": "United States", "united states of america": "United States",
    "america": "United States",
    "uk": "United Kingdom", "u.k.": "United Kingdom",
    "united kingdom": "United Kingdom", "britain": "United Kingdom",
    "great britain": "United Kingdom", "england": "United Kingdom",
    "uae": "United Arab Emirates", "u.a.e.": "United Arab Emirates",
    "united arab emirates": "United Arab Emirates",
    "ksa": "Saudi Arabia", "saudi": "Saudi Arabia", "saudi arabia": "Saudi Arabia",
    "india": "India",
    "canada": "Canada",
    "australia": "Australia", "aus": "Australia",
    "germany": "Germany", "deu": "Germany",
    "france": "France", "fra": "France",
    "singapore": "Singapore", "sg": "Singapore",
    "philippines": "Philippines", "ph": "Philippines", "phl": "Philippines",
    "netherlands": "Netherlands", "nl": "Netherlands", "holland": "Netherlands",
    "new zealand": "New Zealand", "nz": "New Zealand",
    "south africa": "South Africa", "za": "South Africa",
}
_COUNTRY_KP = _kp_from_aliases(_COUNTRY_VARIANTS)
_COUNTRY_KP.add_non_word_boundary(".")

_CITY_VARIANTS: dict[str, str] = {
    "nyc": "New York", "new york city": "New York",
    "new york": "New York", "newyork": "New York",
    "la": "Los Angeles", "l.a.": "Los Angeles",
    "sf": "San Francisco", "s.f.": "San Francisco", "san fran": "San Francisco",
    "blr": "Bangalore", "b'lr": "Bangalore",
    "bengaluru": "Bangalore", "bangalore": "Bangalore",
    "hyd": "Hyderabad", "hyderabad": "Hyderabad",
    "del": "Delhi", "delhi": "Delhi", "new delhi": "Delhi",
    "mum": "Mumbai", "mumbai": "Mumbai", "bombay": "Mumbai",
}
_CITY_KP = _kp_from_aliases(_CITY_VARIANTS)
_CITY_KP.add_non_word_boundary(".")

_STATE_VARIANTS: dict[str, str] = {
    # US states
    "al": "Alabama", "ak": "Alaska", "ar": "Arkansas", "az": "Arizona",
    "ca": "California", "co": "Colorado", "ct": "Connecticut",
    "de": "Delaware", "fl": "Florida", "ga": "Georgia",
    "hi": "Hawaii", "ia": "Iowa", "id": "Idaho", "il": "Illinois",
    "in": "Indiana", "ks": "Kansas", "ky": "Kentucky",
    "la": "Louisiana", "ma": "Massachusetts", "md": "Maryland",
    "me": "Maine", "mi": "Michigan", "mn": "Minnesota",
    "mo": "Missouri", "ms": "Mississippi", "mt": "Montana",
    "ne": "Nebraska", "nv": "Nevada",
    "nh": "New Hampshire", "nj": "New Jersey", "nm": "New Mexico",
    "ny": "New York", "new york": "New York", "newyork": "New York",
    "nc": "North Carolina", "nd": "North Dakota", "oh": "Ohio",
    "ok": "Oklahoma", "or": "Oregon", "pa": "Pennsylvania",
    "ri": "Rhode Island", "sc": "South Carolina",
    "sd": "South Dakota", "tennessee": "Tennessee", "tn": "Tennessee",
    "tx": "Texas", "ut": "Utah",
    "vt": "Vermont", "va": "Virginia", "wa": "Washington", "wv": "West Virginia",
    "wi": "Wisconsin", "wy": "Wyoming", "dc": "District of Columbia",
    # Canadian provinces
    "bc": "British Columbia", "ab": "Alberta",
    "qc": "Quebec", "quebec": "Quebec",
    "mb": "Manitoba", "sk": "Saskatchewan", "ns": "Nova Scotia", "nb": "New Brunswick",
    # Australian states
    "nsw": "New South Wales", "vic": "Victoria", "qld": "Queensland",
    "tas": "Tasmania",
    "act": "Australian Capital Territory",
    # Indian states
    "mh": "Maharashtra", "maharashtra": "Maharashtra",
    "ka": "Karnataka", "karnataka": "Karnataka",
    "tn": "Tamil Nadu", "tamil nadu": "Tamil Nadu",
    "ts": "Telangana", "telangana": "Telangana",
    "andhra pradesh": "Andhra Pradesh",
    "hr": "Haryana", "haryana": "Haryana",
    "uttar pradesh": "Uttar Pradesh",
    "gj": "Gujarat", "gujarat": "Gujarat",
    "rj": "Rajasthan", "rajasthan": "Rajasthan",
    "wb": "West Bengal", "west bengal": "West Bengal",
    "pb": "Punjab", "punjab": "Punjab",
}
_STATE_KP = _kp_from_aliases(_STATE_VARIANTS)

_SENIORITY_VARIANTS: dict[str, str] = {
    "intern": "seniority_0", "internship": "seniority_0",
    "entry level": "seniority_0", "entry-level": "seniority_0",
    "fresher": "seniority_0", "trainee": "seniority_0",
    "junior": "seniority_0", "jr.": "seniority_0", "jr": "seniority_0",
    "associate": "seniority_0",
    "mid level": "seniority_3", "mid-level": "seniority_3",
    "intermediate": "seniority_3",
    "senior": "seniority_5", "sr.": "seniority_5", "sr": "seniority_5",
    "lead": "seniority_7", "tech lead": "seniority_7", "team lead": "seniority_7",
    "staff engineer": "seniority_8", "staff dev": "seniority_8",
    "principal": "seniority_10", "architect": "seniority_10", "distinguished": "seniority_10",
}
_SENIORITY_KP = _kp_from_aliases(_SENIORITY_VARIANTS)
_SENIORITY_KP.add_non_word_boundary(".")
_SENIORITY_YEARS: dict[str, int] = {
    "seniority_0": 0, "seniority_3": 3, "seniority_5": 5,
    "seniority_7": 7, "seniority_8": 8, "seniority_10": 10,
}

_DEGREE_VARIANTS: dict[str, str] = {
    # bachelor
    "b.s.": "bachelor", "b.s": "bachelor",
    "b.a.": "bachelor", "b.a": "bachelor",
    "bsc": "bachelor", "b.sc": "bachelor", "b.sc.": "bachelor",
    "bachelor": "bachelor", "bachelors": "bachelor", "bachelor's": "bachelor",
    "bachelor of science": "bachelor", "bachelor of arts": "bachelor",
    "btech": "bachelor", "b.tech": "bachelor", "b.tech.": "bachelor",
    "b.e.": "bachelor", "undergraduate": "bachelor",
    # master
    "m.s.": "master", "m.s": "master",
    "m.a.": "master", "m.a": "master",
    "msc": "master", "m.sc": "master", "m.sc.": "master",
    "master": "master", "masters": "master", "master's": "master",
    "master of science": "master", "master of arts": "master",
    "mtech": "master", "m.tech": "master", "m.tech.": "master",
    "m.e.": "master", "postgraduate": "master",
    # phd
    "phd": "phd", "ph.d": "phd", "ph.d.": "phd",
    "doctorate": "phd", "doctoral": "phd",
    "doctor of philosophy": "phd",
    # mba
    "mba": "mba", "m.b.a.": "mba", "m.b.a": "mba",
    # associate
    "associate degree": "associate", "associates": "associate",
    "associate's": "associate",
    "a.s.": "associate", "a.a.": "associate",
}
_DEGREE_KP = _kp_from_aliases(_DEGREE_VARIANTS)
_DEGREE_KP.add_non_word_boundary(".")

# Seed list — extend as the candidate corpus grows.
_CERT_VARIANTS: dict[str, str] = {
    "pmp": "pmp",
    "cissp": "cissp",
    "cisa": "cisa",
    "cism": "cism",
    "ceh": "ceh",
    "comptia security+": "comptia security+",
    "security+": "comptia security+",
    "aws certified solutions architect": "aws certified solutions architect",
    "aws solutions architect": "aws certified solutions architect",
    "aws certified developer": "aws certified developer",
    "aws certified sysops administrator": "aws certified sysops administrator",
    "aws cloud practitioner": "aws certified cloud practitioner",
    "azure fundamentals": "azure fundamentals",
    "az-900": "azure fundamentals",
    "azure administrator": "azure administrator associate",
    "az-104": "azure administrator associate",
    "azure solutions architect": "azure solutions architect expert",
    "gcp associate cloud engineer": "google associate cloud engineer",
    "gcp professional cloud architect": "google professional cloud architect",
    "ccna": "ccna",
    "ccnp": "ccnp",
    "ccie": "ccie",
    "csm": "certified scrum master",
    "certified scrum master": "certified scrum master",
    "cspo": "certified scrum product owner",
    "psm": "professional scrum master",
    "safe": "safe agilist",
    "itil": "itil foundation",
    "six sigma green belt": "six sigma green belt",
    "six sigma black belt": "six sigma black belt",
    "cpa": "cpa",
    "cfa": "cfa",
    "frm": "frm",
    # Salesforce
    "salesforce administrator": "salesforce certified administrator",
    "salesforce admin": "salesforce certified administrator",
    "salesforce certified administrator": "salesforce certified administrator",
    "salesforce developer": "salesforce platform developer i",
    "salesforce platform developer": "salesforce platform developer i",
    "salesforce sales cloud": "salesforce sales cloud consultant",
    "salesforce service cloud": "salesforce service cloud consultant",
    "salesforce marketing cloud": "salesforce marketing cloud email specialist",
    "salesforce architect": "salesforce certified technical architect",
    "salesforce certification": "salesforce certified administrator",
}
_CERT_KP = _kp_from_aliases(_CERT_VARIANTS)
_CERT_KP.add_non_word_boundary("+")
_CERT_KP.add_non_word_boundary("-")

# Seed list — extend as the candidate corpus grows.
_FIELD_VARIANTS: dict[str, str] = {
    "computer science": "computer science",
    "cs": "computer science",
    "software engineering": "software engineering",
    "information technology": "information technology",
    "information systems": "information systems",
    "data science": "data science",
    "machine learning": "machine learning",
    "artificial intelligence": "artificial intelligence",
    "electrical engineering": "electrical engineering",
    "ee": "electrical engineering",
    "electronics and communication": "electronics and communication",
    "ece": "electronics and communication",
    "mechanical engineering": "mechanical engineering",
    "civil engineering": "civil engineering",
    "chemical engineering": "chemical engineering",
    "biomedical engineering": "biomedical engineering",
    "industrial engineering": "industrial engineering",
    "mathematics": "mathematics",
    "applied mathematics": "applied mathematics",
    "statistics": "statistics",
    "physics": "physics",
    "applied physics": "applied physics",
    "chemistry": "chemistry",
    "biology": "biology",
    "biochemistry": "biochemistry",
    "economics": "economics",
    "finance": "finance",
    "quantitative finance": "quantitative finance",
    "accounting": "accounting",
    "business administration": "business administration",
    "marketing": "marketing",
    "psychology": "psychology",
    "operations research": "operations research",
}
_FIELD_KP = _kp_from_aliases(_FIELD_VARIANTS)

# Seed list — extend as the candidate corpus grows.
_INSTITUTION_VARIANTS: dict[str, str] = {
    "mit": "massachusetts institute of technology",
    "massachusetts institute of technology": "massachusetts institute of technology",
    "stanford": "stanford university",
    "stanford university": "stanford university",
    "harvard": "harvard university",
    "harvard university": "harvard university",
    "carnegie mellon": "carnegie mellon university",
    "cmu": "carnegie mellon university",
    "uc berkeley": "university of california berkeley",
    "berkeley": "university of california berkeley",
    "ucla": "university of california los angeles",
    "caltech": "california institute of technology",
    "princeton": "princeton university",
    "yale": "yale university",
    "columbia": "columbia university",
    "cornell": "cornell university",
    "oxford": "university of oxford",
    "cambridge": "university of cambridge",
    "imperial college": "imperial college london",
    "iit bombay": "iit bombay",
    "iit delhi": "iit delhi",
    "iit madras": "iit madras",
    "iit kanpur": "iit kanpur",
    "iit kharagpur": "iit kharagpur",
    "iisc": "indian institute of science",
    "bits pilani": "bits pilani",
    "nit trichy": "nit tiruchirappalli",
    "nit warangal": "nit warangal",
    "nus": "national university of singapore",
    "ntu": "nanyang technological university",
    "iim ahmedabad": "iim ahmedabad",
    "iim bangalore": "iim bangalore",
    "iim calcutta": "iim calcutta",
}
_INSTITUTION_KP = _kp_from_aliases(_INSTITUTION_VARIANTS)

_SKILL_SYNONYMS: dict[str, str] = {
    "js":          "JavaScript",
    "javascript":  "JavaScript",
    "node":        "Node.js",
    "nodejs":      "Node.js",
    "node.js":     "Node.js",
    "reactjs":     "React",
    "react.js":    "React",
    "k8s":         "Kubernetes",
    "dotnet":      ".NET",
    "dot net":     ".NET",
    ".net":        ".NET",
    "postgres":    "PostgreSQL",
    "postgresql":  "PostgreSQL",
    "mongo":       "MongoDB",
    "tf":          "Terraform",
    "ts":          "TypeScript",
    "rn":          "React Native",
    "vue":         "Vue.js",
    "vuejs":       "Vue.js",
    "vue.js":      "Vue.js",
    "angular":     "Angular",
    "angularjs":   "AngularJS",
    "springboot":  "Spring Boot",
    "spring boot": "Spring Boot",
}


def _canonicalize_degree(raw: Optional[str]) -> Optional[str]:
    """Map a free-text degree string to a canonical token (bachelor|master|phd|mba|associate)."""
    if not raw:
        return None
    hits = _DEGREE_KP.extract_keywords(raw)
    return hits[0] if hits else None

_REMOTE_VARIANTS: dict[str, str] = {
    "remote": "Remote", "wfh": "Remote", "work from home": "Remote",
    "fully remote": "Remote", "distributed": "Remote", "telecommute": "Remote",
    "hybrid": "Hybrid", "flex": "Hybrid", "flexible": "Hybrid",
    "partially remote": "Hybrid", "part remote": "Hybrid",
    "2-3 days": "Hybrid", "2–3 days": "Hybrid",
    "on-site": "On-site", "on site": "On-site",
    "in-office": "On-site", "in office": "On-site",
    "in person": "On-site", "on premises": "On-site", "collocated": "On-site",
}
_REMOTE_KP = _kp_from_aliases(_REMOTE_VARIANTS)
_REMOTE_KP.add_non_word_boundary("-")

_ROLE_VARIANTS: dict[str, str] = {
    "swe": "software engineer",
    "sde": "software development engineer",
    "sdet": "software development engineer in test",
    "mle": "machine learning engineer",
    "tpm": "technical program manager",
    "qa": "quality assurance engineer",
    "devops": "DevOps engineer",
    "sre": "site reliability engineer",
    "dba": "database administrator",
    "ui/ux": "UX UI designer", "ux/ui": "UX UI designer",
}
_ROLE_KP = _kp_from_aliases(_ROLE_VARIANTS)

# DS/PM kept as regex: require negative lookahead that FlashText cannot express
_DS_RE = re.compile(r"\bDS\b(?!\s+[a-z])")
_PM_RE = re.compile(r"\bPM\b(?!\s+\d)")

_METRO_LISTS: dict[str, list[str]] = {}
_REGION_LISTS: dict[str, list[str]] = {}
_US_REGION_LISTS: dict[str, list[str]] = {}


def _add_metro(kp: "KeywordProcessor", variants: list[str], cities: list[str]) -> None:
    sentinel = f"__METRO__{variants[0]}"
    _METRO_LISTS[sentinel] = cities
    for v in variants:
        kp.add_keyword(v, sentinel)


def _add_region(kp: "KeywordProcessor", variants: list[str], countries: list[str]) -> None:
    sentinel = f"__REGION__{variants[0]}"
    _REGION_LISTS[sentinel] = countries
    for v in variants:
        kp.add_keyword(v, sentinel)


def _add_us_region(kp: "KeywordProcessor", variants: list[str], states: list[str]) -> None:
    sentinel = f"__US_REGION__{variants[0]}"
    _US_REGION_LISTS[sentinel] = states
    for v in variants:
        kp.add_keyword(v, sentinel)


_METRO_KP = KeywordProcessor(case_sensitive=False)
_add_metro(_METRO_KP, ["bay area", "silicon valley"], ["San Francisco", "San Jose", "Oakland", "Palo Alto", "Mountain View", "Sunnyvale"])
_add_metro(_METRO_KP, ["nyc metro", "tri-state", "tri–state", "greater new york"], ["New York", "Jersey City", "Newark"])
_add_metro(_METRO_KP, ["greater london", "london metro"], ["London"])
_add_metro(_METRO_KP, ["ncr", "national capital region"], ["Delhi", "Noida", "Gurgaon", "Faridabad"])
_add_metro(_METRO_KP, ["greater bangalore", "bangalore metro"], ["Bangalore", "Whitefield", "Electronic City"])
_METRO_KP.add_non_word_boundary("-")

_REGION_KP = KeywordProcessor(case_sensitive=False)
_add_region(_REGION_KP, ["north america"], ["United States", "Canada", "Mexico"])
_add_region(_REGION_KP, ["south america"], ["Brazil", "Argentina", "Chile", "Colombia", "Peru"])
_add_region(_REGION_KP, ["latin america", "latam"], ["Mexico", "Brazil", "Argentina", "Chile", "Colombia", "Peru"])
_add_region(_REGION_KP, ["europe"], ["United Kingdom", "Germany", "France", "Netherlands", "Spain", "Italy", "Poland", "Sweden", "Ireland", "Portugal", "Belgium", "Switzerland"])
_add_region(_REGION_KP, ["asia"], ["India", "China", "Japan", "Singapore", "Philippines", "Vietnam", "Indonesia", "Malaysia", "Thailand", "South Korea"])
_add_region(_REGION_KP, ["africa"], ["South Africa", "Nigeria", "Kenya", "Egypt", "Morocco"])
_add_region(_REGION_KP, ["oceania", "pacific"], ["Australia", "New Zealand"])
_add_region(_REGION_KP, ["apac", "asia pacific", "asia-pacific", "asia–pacific"], ["India", "Singapore", "Japan", "Australia", "Philippines", "Vietnam", "Indonesia", "Malaysia", "Thailand", "South Korea", "New Zealand", "China", "Hong Kong"])
_add_region(_REGION_KP, ["emea"], ["United Kingdom", "Germany", "France", "Netherlands", "Spain", "Italy", "Poland", "Sweden", "Ireland", "United Arab Emirates", "Saudi Arabia", "South Africa", "Egypt", "Switzerland", "Belgium"])
_add_region(_REGION_KP, ["anz"], ["Australia", "New Zealand"])
_add_region(_REGION_KP, ["sea", "southeast asia", "south-east asia", "south–east asia"], ["Singapore", "Philippines", "Vietnam", "Indonesia", "Malaysia", "Thailand"])
_add_region(_REGION_KP, ["middle east", "mena"], ["United Arab Emirates", "Saudi Arabia", "Qatar", "Kuwait", "Bahrain", "Oman", "Egypt"])
_add_region(_REGION_KP, ["gcc"], ["United Arab Emirates", "Saudi Arabia", "Qatar", "Kuwait", "Bahrain", "Oman"])
_add_region(_REGION_KP, ["nordics", "nordic countries", "scandinavia", "scandinavian countries"], ["Sweden", "Norway", "Denmark", "Finland", "Iceland"])
_add_region(_REGION_KP, ["dach"], ["Germany", "Austria", "Switzerland"])
_add_region(_REGION_KP, ["benelux"], ["Belgium", "Netherlands", "Luxembourg"])
_add_region(_REGION_KP, ["iberia", "iberian peninsula"], ["Spain", "Portugal"])
_add_region(_REGION_KP, ["baltics", "baltic states"], ["Estonia", "Latvia", "Lithuania"])
_add_region(_REGION_KP, ["british isles"], ["United Kingdom", "Ireland"])
_add_region(_REGION_KP, ["cee", "central eastern europe", "central and eastern europe"], ["Poland", "Czech Republic", "Hungary", "Romania", "Bulgaria", "Slovakia"])
_REGION_KP.add_non_word_boundary("-")

_US_REGION_KP = KeywordProcessor(case_sensitive=False)
_add_us_region(_US_REGION_KP, ["west coast", "pacific coast"], ["California", "Oregon", "Washington"])
_add_us_region(_US_REGION_KP, ["northeast", "new england"], ["New York", "New Jersey", "Connecticut", "Massachusetts", "Rhode Island", "Vermont", "New Hampshire", "Maine", "Pennsylvania"])
_add_us_region(_US_REGION_KP, ["southeast", "south east", "deep south", "the south"], ["Florida", "Georgia", "Alabama", "South Carolina", "North Carolina", "Tennessee", "Mississippi", "Arkansas", "Louisiana", "Virginia"])
_add_us_region(_US_REGION_KP, ["midwest", "mid west", "heartland"], ["Illinois", "Ohio", "Michigan", "Indiana", "Wisconsin", "Minnesota", "Missouri", "Iowa", "Kansas", "Nebraska", "North Dakota", "South Dakota"])
_add_us_region(_US_REGION_KP, ["southwest", "south west"], ["Texas", "Arizona", "New Mexico", "Nevada", "Oklahoma", "Colorado"])
_add_us_region(_US_REGION_KP, ["mountain west", "rocky mountain"], ["Colorado", "Utah", "Montana", "Idaho", "Wyoming", "Nevada"])
_add_us_region(_US_REGION_KP, ["sunbelt", "sun belt"], ["Florida", "Texas", "Arizona", "Georgia", "North Carolina", "South Carolina", "Nevada", "Tennessee"])
_add_us_region(_US_REGION_KP, ["mid-atlantic", "mid–atlantic"], ["New York", "New Jersey", "Pennsylvania", "Delaware", "Maryland", "Virginia", "District of Columbia"])
_US_REGION_KP.add_non_word_boundary("-")


def _canonicalize(value: Optional[str], kp: "KeywordProcessor") -> Optional[str]:
    """Canonicalize a whole-input string using FlashText."""
    if not value:
        return value
    stripped = value.strip()
    hits = kp.extract_keywords(stripped, span_info=True)
    if len(hits) == 1:
        canonical, start, end = hits[0]
        if start == 0 and end == len(stripped):
            return canonical
    return stripped


def _expand_city(raw: Optional[str]) -> tuple[Optional[str], list[str]]:
    """Resolve a city: metro -> cities[] or city alias -> city."""
    if not raw:
        return None, []
    stripped = raw.strip()
    hits = _METRO_KP.extract_keywords(stripped, span_info=True)
    if hits and hits[0][1] == 0 and hits[0][2] == len(stripped):
        sentinel = hits[0][0]
        if sentinel in _METRO_LISTS:
            return None, _METRO_LISTS[sentinel]
    return _canonicalize(stripped, _CITY_KP), []


def _expand_country(raw: Optional[str]) -> tuple[Optional[str], list[str]]:
    """Resolve a country: region -> countries[] or country alias -> country."""
    if not raw:
        return None, []
    stripped = raw.strip()
    hits = _REGION_KP.extract_keywords(stripped, span_info=True)
    if hits and hits[0][1] == 0 and hits[0][2] == len(stripped):
        sentinel = hits[0][0]
        if sentinel in _REGION_LISTS:
            return None, _REGION_LISTS[sentinel]
    return _canonicalize(stripped, _COUNTRY_KP), []


def _expand_state(raw: Optional[str]) -> tuple[Optional[str], list[str]]:
    """Resolve a state: US region -> states[] or state alias -> state."""
    if not raw:
        return None, []
    stripped = raw.strip()
    hits = _US_REGION_KP.extract_keywords(stripped, span_info=True)
    if hits and hits[0][1] == 0 and hits[0][2] == len(stripped):
        sentinel = hits[0][0]
        if sentinel in _US_REGION_LISTS:
            return None, _US_REGION_LISTS[sentinel]
    return _canonicalize(stripped, _STATE_KP), []


def _infer_seniority(raw_query: str, current_min_exp: Optional[int]) -> Optional[int]:
    """Return min_experience from seniority keywords if none was explicitly set."""
    if current_min_exp is not None:
        return current_min_exp
    hits = _SENIORITY_KP.extract_keywords(raw_query)
    if hits:
        return _SENIORITY_YEARS.get(hits[0])
    return None


def _infer_remote_status(raw_query: str, current: Optional[str]) -> Optional[str]:
    """Return remote_status from modality keywords if none was explicitly set."""
    if current is not None:
        return current
    hits = _REMOTE_KP.extract_keywords(raw_query)
    if hits:
        return hits[0]
    return None


def expand_role_abbreviations(query: str) -> str:
    """Expand role abbreviations (FlashText + lookahead-sensitive regex for DS/PM)."""
    query = _ROLE_KP.replace_keywords(query)
    query = _DS_RE.sub("data scientist", query)
    query = _PM_RE.sub("product manager", query)
    return query


def _is_state_abbreviation(value: str) -> bool:
    """Check if a value matches any known state abbreviation."""
    hits = _STATE_KP.extract_keywords(value, span_info=True)
    return bool(hits and hits[0][1] == 0 and hits[0][2] == len(value.strip()))


# ------------------------------------------------------------------
# Deterministic filter extractors — primary source for structured
# filters, run before any LLM call. Each function owns exactly one
# filter field and uses only the FlashText taxonomy above.
# ------------------------------------------------------------------

def extract_state(raw_query: str) -> tuple[Optional[str], list[str]]:
    """Returns (state, states[]) — states[] non-empty if a US region was named."""
    ql = raw_query.lower()
    region_hits = _US_REGION_KP.extract_keywords(ql)
    if region_hits:
        sentinel = region_hits[0]
        if sentinel in _US_REGION_LISTS:
            return None, _US_REGION_LISTS[sentinel]
    state_hits = _STATE_KP.extract_keywords(ql)
    return (state_hits[0] if state_hits else None), []


def extract_city(raw_query: str) -> tuple[Optional[str], list[str]]:
    """Returns (city, cities[]) — cities[] non-empty if a metro area was named."""
    ql = raw_query.lower()
    metro_hits = _METRO_KP.extract_keywords(ql)
    if metro_hits:
        sentinel = metro_hits[0]
        if sentinel in _METRO_LISTS:
            return None, _METRO_LISTS[sentinel]
    city_hits = _CITY_KP.extract_keywords(ql)
    return (city_hits[0] if city_hits else None), []


def extract_country(raw_query: str) -> tuple[Optional[str], list[str]]:
    """Returns (country, countries[]) — countries[] non-empty if a region was named."""
    ql = raw_query.lower()
    region_hits = _REGION_KP.extract_keywords(ql)
    if region_hits:
        sentinel = region_hits[0]
        if sentinel in _REGION_LISTS:
            return None, _REGION_LISTS[sentinel]
    country_hits = _COUNTRY_KP.extract_keywords(ql)
    return (country_hits[0] if country_hits else None), []


_MIN_EXP_RE = re.compile(
    r"(\d+)\s*\+?\s*(?:years?|yrs?)|"
    r"(?:at\s+least|more\s+than|min(?:imum)?|over)\s+(\d+)\s*(?:years?|yrs?)|"
    r"(\d+)\s*(?:years?|yrs?)\s+(?:or\s+more|\+)",
    re.IGNORECASE,
)

_MAX_EXP_RE = re.compile(
    r"(?:less\s+than|under|up\s+to|at\s+most|no\s+more\s+than|max(?:imum)?)\s+(\d+)\s*(?:years?|yrs?)",
    re.IGNORECASE,
)

_RANGE_EXP_RE = re.compile(
    r"(?:between\s+)?(\d+)\s*(?:to|-|–|and)\s*(\d+)\s*(?:years?|yrs?)",
    re.IGNORECASE,
)


def extract_experience(raw_query: str) -> tuple[Optional[int], Optional[int]]:
    """Returns (min_experience, max_experience). Range wins over single bounds."""
    range_m = _RANGE_EXP_RE.search(raw_query)
    if range_m:
        return int(range_m.group(1)), int(range_m.group(2))
    min_exp = None
    max_exp = None
    max_m = _MAX_EXP_RE.search(raw_query)
    if max_m:
        max_exp = int(max_m.group(1))
    min_m = _MIN_EXP_RE.search(raw_query)
    if min_m:
        min_exp = int(next(g for g in min_m.groups() if g is not None))
    return min_exp, max_exp


def extract_seniority_min_experience(raw_query: str) -> Optional[int]:
    """Returns implied min_experience from seniority keywords, or None."""
    hits = _SENIORITY_KP.extract_keywords(raw_query)
    if hits:
        return _SENIORITY_YEARS.get(hits[0])
    return None


def extract_remote_status(raw_query: str) -> Optional[str]:
    """Returns Remote, Hybrid, On-site, or None."""
    hits = _REMOTE_KP.extract_keywords(raw_query)
    return hits[0] if hits else None


def extract_degree_levels(raw_query: str) -> list[str]:
    """Returns canonical degree tokens explicitly named in the query."""
    hits = _DEGREE_KP.extract_keywords(raw_query)
    return sorted(set(hits))


def extract_certifications(raw_query: str) -> list[str]:
    """Returns canonical certification names explicitly named in the query."""
    hits = _CERT_KP.extract_keywords(raw_query)
    return sorted(set(hits))


def extract_fields_of_study(raw_query: str) -> list[str]:
    """Returns canonical fields of study explicitly named in the query."""
    hits = _FIELD_KP.extract_keywords(raw_query)
    return sorted(set(hits))


def extract_institutions(raw_query: str) -> list[str]:
    """Returns canonical institution names explicitly named in the query."""
    hits = _INSTITUTION_KP.extract_keywords(raw_query)
    return sorted(set(hits))


def extract_skills(raw_query: str) -> list[str]:
    """Returns canonical skill names found in the query via FlashText + synonym map."""
    hits = get_skill_kp().extract_keywords(raw_query)
    return sorted(set(hits))


def extract_deterministic_intent(query: str) -> dict:
    """Resolve every filter the FlashText/regex taxonomy can pin down precisely.

    These fields are never sent to the LLM — the deterministic result is authoritative.
    Seniority keywords are folded into total_experience_years_min via _infer_seniority,
    so an explicit year count always wins over an inferred seniority level.
    """
    city, cities = extract_city(query)
    state, states = extract_state(query)
    country, countries = extract_country(query)

    min_exp, _ = extract_experience(query)
    min_exp = _infer_seniority(query, min_exp)

    return {
        "skills": extract_skills(query),
        "location_city": cities if cities else city,
        "location_state": states if states else state,
        "location_country": countries if countries else country,
        "total_experience_years_min": min_exp,
        "remote_status": extract_remote_status(query),
        "certifications": extract_certifications(query),
        "degrees": extract_degree_levels(query),
        "fields_of_study": extract_fields_of_study(query),
        "institutions": extract_institutions(query),
    }


# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------
class GraphState(TypedDict):
    user_query: str
    parsed_intent: dict
    generated_sql: str
    validation_status: str  # "pass" | "fail" | "malicious" | ""
    error_reason: str
    results: list
    final_response: str


# ---------------------------------------------------------------------------
# LLM helper
# ---------------------------------------------------------------------------
_gemini_client = genai.Client(api_key=GEMINI_API_KEY)


def call_gemini(system_prompt: str, user_message: str, json_mode: bool = False, label: str = "") -> str:
    # temperature=0 keeps intent extraction and SQL generation deterministic —
    # the same recruiter query must always produce the same result.
    response = _gemini_client.models.generate_content(
        model="gemini-2.5-flash",
        contents=user_message,
        config=types.GenerateContentConfig(
            system_instruction=system_prompt,
            temperature=0,
            response_mime_type="application/json" if json_mode else None,
        ),
    )
    usage = response.usage_metadata
    _token_usage.append({
        "call": label,
        "input_tokens":    getattr(usage, "prompt_token_count",     0) or 0,
        "output_tokens":   getattr(usage, "candidates_token_count", 0) or 0,
        "thoughts_tokens": getattr(usage, "thoughts_token_count",   0) or 0,
        "total_tokens":    getattr(usage, "total_token_count",      0) or 0,
    })
    return response.text.strip()


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------
def _build_conn_str() -> str:
    return (
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={DB_SERVER};"
        f"DATABASE={DB_NAME};"
        f"UID={DB_USER};"
        f"PWD={DB_PASSWORD};"
    )


_skill_list_cache: Optional[list[str]] = None
_skill_kp_cache: Optional[KeywordProcessor] = None
_token_usage: list[dict] = []


def get_skill_list() -> list[str]:
    """Live Skill.SkillName values, fetched once and cached for the process."""
    global _skill_list_cache
    if _skill_list_cache is None:
        try:
            conn = pyodbc.connect(_build_conn_str(), timeout=30)
            cursor = conn.cursor()
            cursor.execute("SELECT SkillName FROM [Jobpost_DEV].[recruit].[Skill]")
            _skill_list_cache = sorted({r[0] for r in cursor.fetchall() if r[0]})
            cursor.close()
            conn.close()
        except Exception:
            _skill_list_cache = []
    return _skill_list_cache


def get_skill_kp() -> KeywordProcessor:
    """Build and cache a KeywordProcessor from _SKILL_SYNONYMS + live DB skills."""
    global _skill_kp_cache
    if _skill_kp_cache is not None:
        return _skill_kp_cache
    kp = KeywordProcessor(case_sensitive=False)
    kp.add_non_word_boundary(".")
    kp.add_non_word_boundary("+")
    kp.add_non_word_boundary("-")
    for variant, canonical in _SKILL_SYNONYMS.items():
        kp.add_keyword(variant, canonical)
    for name in get_skill_list():
        kp.add_keyword(name, name)
    _skill_kp_cache = kp
    return kp


# ---------------------------------------------------------------------------
# Node 1 — Intent Extraction
# ---------------------------------------------------------------------------
def intent_extract_node(state: GraphState) -> GraphState:
    # Expand role abbreviations (swe → software engineer) so both the deterministic
    # extractors and the LLM see canonical terms.
    query = expand_role_abbreviations(state["user_query"])

    # Deterministic layer — authoritative for the fields it can pin down precisely.
    deterministic = extract_deterministic_intent(query)

    # LLM layer — only the genuinely ambiguous fields (job_title, skill_experience_years_min, etc.).
    raw = call_gemini(build_intent_prompt(), query, json_mode=True, label="intent_extract")
    try:
        llm = json.loads(raw)
    except json.JSONDecodeError:
        llm = {}

    # The two halves cover disjoint keys, so the merge is a plain union.
    intent = {**EMPTY_INTENT, **deterministic, **llm}

    # Skill-specific experience wins over the deterministically inferred career total.
    if intent.get("skill_experience_years_min") is not None:
        intent["total_experience_years_min"] = None

    state["parsed_intent"] = intent
    return state


# ---------------------------------------------------------------------------
# Node 2 — Text2SQL
# ---------------------------------------------------------------------------
def text2sql_node(state: GraphState) -> GraphState:
    intent_str = json.dumps(state.get("parsed_intent", {}), indent=2)
    user_message = f"User query: {state['user_query']}\n\nParsed intent:\n{intent_str}"
    sql = call_gemini(TEXT2SQL_SYSTEM_PROMPT, user_message, label="text2sql")
    sql = re.sub(r"^```(?:sql)?\s*", "", sql, flags=re.IGNORECASE)
    sql = re.sub(r"\s*```$", "", sql)
    state["generated_sql"] = sql.strip()
    return state


# ---------------------------------------------------------------------------
# Node 3 — Validation
# ---------------------------------------------------------------------------
def validation_node(state: GraphState) -> GraphState:
    sql = state["generated_sql"]

    # LLM-based correctness check
    validation_prompt = (
        f"User query: {state['user_query']}\n\nGenerated SQL:\n{sql}"
    )
    raw = call_gemini(VALIDATION_SYSTEM_PROMPT, validation_prompt, json_mode=True, label="validation")

    # Parse JSON response
    try:
        result = json.loads(raw)
        if result.get("valid"):
            state["validation_status"] = "pass"
            state["error_reason"] = ""
        else:
            state["validation_status"] = "fail"
            state["error_reason"] = result.get("reason", "Validation failed")
            state["final_response"] = (
                f"Could not generate a valid SQL query: {state['error_reason']}"
            )
    except (json.JSONDecodeError, KeyError):
        state["validation_status"] = "fail"
        state["error_reason"] = f"Could not parse validation response: {raw[:200]}"
        state["final_response"] = (
            f"Could not generate a valid SQL query: {state['error_reason']}"
        )

    return state


# ---------------------------------------------------------------------------
# Conditional edge
# ---------------------------------------------------------------------------
def route_after_validation(state: GraphState) -> str:
    if state["validation_status"] == "pass":
        return "executor"
    return "end_error"


# ---------------------------------------------------------------------------
# Node 4 — Executor
# ---------------------------------------------------------------------------
def executor_node(state: GraphState) -> GraphState:
    try:
        conn = pyodbc.connect(_build_conn_str(), timeout=30)
        cursor = conn.cursor()
        cursor.execute(state["generated_sql"])
        columns = [col[0] for col in cursor.description]
        rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
        cursor.close()
        conn.close()
        state["results"] = rows
    except Exception as e:
        state["results"] = []
        state["final_response"] = f"Database error: {str(e)}"

    return state


# ---------------------------------------------------------------------------
# Node 5 — Response formatter
# ---------------------------------------------------------------------------
def response_node(state: GraphState) -> GraphState:
    # If executor already set final_response (error path), skip formatting
    if state.get("final_response"):
        return state

    rows = state.get("results", [])
    if not rows:
        state["final_response"] = "No candidates found matching your query."
        return state

    lines = [f"Found {len(rows)} candidate(s):\n"]
    for i, row in enumerate(rows, 1):
        name_parts = [
            row.get("FirstName", ""),
            row.get("MiddleName", "") or "",
            row.get("LastName", ""),
        ]
        name = " ".join(p for p in name_parts if p).strip() or f"Candidate #{i}"

        parts = [f"{i}. {name}"]
        if row.get("JobTitle"):
            parts.append(f"   Title: {row['JobTitle']}")
        if row.get("YearsOfExperience") is not None:
            parts.append(f"   Experience: {row['YearsOfExperience']} years")
        if row.get("CandidateStatus"):
            parts.append(f"   Status: {row['CandidateStatus']}")
        if row.get("EmploymentType"):
            parts.append(f"   Employment: {row['EmploymentType']}")
        if row.get("RemoteStatus"):
            parts.append(f"   Remote: {row['RemoteStatus']}")
        if row.get("WorkAuthorization"):
            parts.append(f"   Work Auth: {row['WorkAuthorization']}")
        location_parts = [row.get("City", ""), row.get("State", "")]
        location = ", ".join(p for p in location_parts if p)
        if location:
            parts.append(f"   Location: {location}")
        lines.append("\n".join(parts))

    state["final_response"] = "\n\n".join(lines)
    return state


# ---------------------------------------------------------------------------
# Build graph
# ---------------------------------------------------------------------------
def build_graph() -> StateGraph:
    builder = StateGraph(GraphState)

    builder.add_node("intent_extract", intent_extract_node)
    builder.add_node("text2sql", text2sql_node)
    builder.add_node("validation", validation_node)
    builder.add_node("executor", executor_node)
    builder.add_node("response", response_node)

    builder.set_entry_point("intent_extract")
    builder.add_edge("intent_extract", "text2sql")
    builder.add_edge("text2sql", "validation")
    builder.add_conditional_edges("validation", route_after_validation, {
        "executor": "executor",
        "end_error": END,
    })
    builder.add_edge("executor", "response")
    builder.add_edge("response", END)

    return builder.compile()


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------
def run_query(user_query: str) -> dict:
    """Run a natural language query through the pipeline. Returns a result dict."""
    global _token_usage
    _token_usage = []
    graph = build_graph()
    initial_state: GraphState = {
        "user_query": user_query,
        "parsed_intent": {},
        "generated_sql": "",
        "validation_status": "",
        "error_reason": "",
        "results": [],
        "final_response": "",
    }
    final_state = graph.invoke(initial_state)
    totals = {
        "input_tokens":    sum(u["input_tokens"]    for u in _token_usage),
        "output_tokens":   sum(u["output_tokens"]   for u in _token_usage),
        "thoughts_tokens": sum(u["thoughts_tokens"] for u in _token_usage),
        "total_tokens":    sum(u["total_tokens"]    for u in _token_usage),
    }
    return {
        "query": user_query,
        "parsed_intent": final_state.get("parsed_intent", {}),
        "sql": final_state.get("generated_sql", ""),
        "validation_status": final_state.get("validation_status", ""),
        "result_count": len(final_state.get("results", [])),
        "response": final_state.get("final_response", ""),
        "token_usage": {"per_call": list(_token_usage), "totals": totals},
    }


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import sys

    if len(sys.argv) < 2:
        print("Usage: python nlp2sql_agent.py \"your natural language query\"")
        sys.exit(1)

    query = " ".join(sys.argv[1:])
    print(f"\nQuery: {query}\n{'─' * 60}")

    output = run_query(query)

    print(f"Parsed Intent:\n{json.dumps(output['parsed_intent'], indent=2)}\n")
    print(f"Generated SQL:\n{output['sql']}\n")
    print(f"Validation: {output['validation_status']}")
    print(f"\n{'─' * 60}\n{output['response']}")

    usage = output.get("token_usage", {})
    per_call = usage.get("per_call", [])
    totals = usage.get("totals", {})
    if per_call:
        print(f"\n{'─' * 60}\nToken Usage:")
        for u in per_call:
            print(f"  {u['call']:<18} in={u['input_tokens']:<6} out={u['output_tokens']:<6} thoughts={u['thoughts_tokens']:<7} total={u['total_tokens']}")
        print(f"  {'─' * 55}")
        print(f"  {'TOTAL':<18} in={totals['input_tokens']:<6} out={totals['output_tokens']:<6} thoughts={totals['thoughts_tokens']:<7} total={totals['total_tokens']}")
