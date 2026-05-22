# NLP2SQL Agentic Search System

What it is
A multi-agent pipeline that takes a plain English query from a recruiter — like "Find me Java developers with 15 years experience in New York" — and automatically understands the recruiter's intent, converts it into a safe validated SQL query, executes it against the candidate database, and returns formatted results.

The key design goal is **intent-aware translation**, not blunt word-to-column mapping. A recruiter saying "senior Java developer" should trigger a YearsOfExperience filter, not a JobTitle LIKE search. "Based in New York" should join the Address table. "15 years experience" should map to total career experience, not skill-specific years.

## Tech stack

LLM: Gemini 2.5 Flash — intent extraction and SQL generation
Agent framework: LangGraph — orchestrates the agent pipeline
Database: SQL Server (Jobpost_DEV) — candidate records across multiple joined tables
API layer: FastAPI — exposes the system as an HTTP endpoint
Language: Python


## The 5 agents

**Agent 1** — IntentExtractAgent
Receives the recruiter's raw natural language query. Uses Gemini in native JSON mode to parse it into a structured intent object: skills, total_experience_years_min, skill_experience_years_min, location_city, location_state, seniority, employment_type, is_bench, rate_max, remote, certifications, result_limit. Handles recruiter vocabulary — synonyms (JS→JavaScript), seniority inference (senior→7+ years), experience disambiguation (total career vs skill-specific).

**Agent 2** — Text2SqlAgent
Receives both the original query AND the parsed intent JSON. Uses the intent fields as the authoritative filter source — not word-matching on the raw query. Applies a recruiter-domain mapping: skills/certifications → EXISTS subqueries (one row per candidate, no duplicates), location → Address join, seniority → YearsOfExperience range, is_bench → IsBench=1, etc. Results are limited with `TOP <N>` (intent.result_limit, default 50) and ordered most-experienced-first.

**Agent 3** — ValidationAgent
Acts as a security and quality gatekeeper. Fast regex check blocks destructive SQL (INSERT, UPDATE, DELETE, DROP, TRUNCATE, ALTER). LLM-based check verifies the SQL is logically correct, references real tables and columns, and actually answers the user's question. Validation is a binary gate — SQL either passes (to the executor) or fails (returns a clean error). There is no retry.

**Agent 4** — ExecutorAgent
Only runs after SQL passes validation. Connects to SQL Server via pyodbc and executes the SELECT query safely. Returns raw rows.

**Agent 5** — ResponseAgent
Takes the raw database rows and formats them into a clean, human-readable response including name, title, experience, status, location.

## How a query flows through the system

User query
    → IntentExtractAgent   (NL → structured intent JSON)
    → Text2SqlAgent        (intent JSON → SQL SELECT)
    → ValidationAgent      (safe? correct?)
         ├── pass           → ExecutorAgent → ResponseAgent → result
         ├── fail           → END with error message
         └── malicious SQL  → END with error message

## What makes it safe

- Malicious queries (INSERT, DROP, etc.) are blocked before the LLM even looks at them
- The LLM never has direct database access — only the ExecutorAgent touches the DB
- All queries are read-only SELECT only

## Intent extraction — recruiter vocabulary mapping

| Recruiter phrase | Extracted intent |
|---|---|
| "senior Java developer" | skills: ["Java"], seniority: "senior" |
| "Java dev with 15+ years" | skills: ["Java"], total_experience_years_min: 15 |
| "5 years in Java" | skill_experience_years_min: 5 |
| "based in New York" | location_city: "New York" |
| "on the bench" / "available" | is_bench: true |
| "remote" | remote: true |
| "contractor under $80/hr" | employment_type: "Contract", rate_max: 80 |
| "JS" / "Node" / ".NET" | normalized to "JavaScript" / "Node.js" / ".NET" |
| "top 10 Python developers" | skills: ["Python"], result_limit: 10 |


## The Database schema

**Recruit schema — [Jobpost_DEV].[recruit]**

Recruit.Candidate
       [CandidateId] (PK)
      ,[CandidateCode]
      ,[FirstName], [MiddleName], [LastName]
      ,[DateOfBirth]
      ,[Phone], [Mobile], [WhatsAppEnabled]
      ,[JobTitle]
      ,[YearsOfExperience]       -- total career experience
      ,[CandidateStatus]
      ,[WorkAuthorization]
      ,[SecurityClearance]
      ,[WillingToRelocate], [RelocationNotes]
      ,[RemoteStatus]
      ,[EmploymentType]
      ,[ExpectedRateFrom], [ExpectedRateTo], [ExpectedRateType]
      ,[CurrentRate], [CurrentRateType]
      ,[Gender], [MaritalStatus]
      ,[Industry]
      ,[ProfileSummary]
      ,[LinkedInUrl], [TwitterUrl], [FacebookUrl], [GitHubUrl], [VideoResumeUrl]
      ,[CreatedAtUtc], [UpdatedAtUtc]
      ,[IsDeleted]               -- always filter IsDeleted = 0
      ,[PrimaryAddressId]        -- FK → core.Address.AddressId (convenience; multi-address via core.EntityAddress)
      ,[IsBench]                 -- 1 = candidate is available/on bench
      ,[EmployeeId], [UserId]

**Address/location schema — [Jobpost_DEV].[core]**

core.Address
       [AddressId] (PK)
      ,[Line1], [Line2]
      ,[CityId]              -- FK → core.City
      ,[PostalCode]
      ,[Latitude], [Longitude]

core.City
       [CityId] (PK)
      ,[StateId]             -- FK → core.StateProvince
      ,[Name]                -- city name — use ci.Name AS City in SELECT

core.StateProvince
       [StateId] (PK)
      ,[CountryId]           -- FK → core.Country
      ,[Code]                -- e.g. IA, CA, TX
      ,[Name]                -- e.g. Iowa — use sp.Name AS State in SELECT

core.Country
       [CountryId] (PK)
      ,[Iso2]                -- e.g. US, CA, IN
      ,[Name]                -- e.g. United States — use co.Name AS Country in SELECT

core.EntityAddress            -- bridge for multi-address scenarios
       [EntityAddressId] (PK)
      ,[EntityType]          -- 'CANDIDATE'
      ,[EntityId]            -- CandidateId
      ,[AddressId]           -- FK → core.Address
      ,[AddressType]         -- HOME / BILLING / OFFICE
      ,[IsPrimary]

Location join chain (always use all four joins when filtering by location):
  Candidate.PrimaryAddressId → core.Address (a)
                             → core.City (ci) via a.CityId
                             → core.StateProvince (sp) via ci.StateId
                             → core.Country (co) via sp.CountryId

Recruit.CandidateSkill
       [CandidateId] (FK → Candidate)
      ,[SkillId]     (FK → Skill)
      ,[SkillType]
      ,[Years]       -- years of experience in THIS specific skill
      ,[Proficiency]
      ,[DocumentId]

Recruit.Skill
       [SkillId] (PK)
      ,[SkillName]

Recruit.CandidateEducation
       [EducationId] (PK)
      ,[CandidateId]
      ,[Institution], [Degree], [FieldOfStudy]
      ,[StartDate], [EndDate]
      ,[GPA], [Notes]

Recruit.CandidateWorkExperience
       [WorkExperienceId] (PK)
      ,[CandidateId]
      ,[Company], [JobTitle]
      ,[StartDate], [EndDate]
      ,[IsCurrent]
      ,[Description]
      ,[DocumentId]

Recruit.CandidateCertification
       [CertificationId] (PK)
      ,[CandidateId]
      ,[CertificationName], [IssuingOrganization]
      ,[IssueDate], [ExpiryDate]
      ,[CredentialId], [CredentialUrl]
      ,[DocumentId]
