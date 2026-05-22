## run1
Query: find me scrum engineer
────────────────────────────────────────────────────────────
Parsed Intent:
{
  "skills": [],
  "job_title": "Scrum Engineer",
  "total_experience_years_min": null,
  "skill_experience_years_min": null,
  "location_city": null,
  "location_state": null,
  "location_country": null,
  "employment_type": null,
  "is_bench": null,
  "rate_max": null,
  "remote_status": null,
  "certifications": [],
  "degrees": [],
  "fields_of_study": [],
  "institutions": [],
  "result_limit": null
}

Generated SQL:
SELECT TOP 50 c.CandidateId, c.FirstName, c.LastName, c.JobTitle, c.YearsOfExperience,
       c.CandidateStatus, c.EmploymentType, c.RemoteStatus
FROM [Jobpost_DEV].[recruit].[Candidate] c
WHERE c.IsDeleted = 0
  AND c.JobTitle LIKE '%Scrum Engineer%'
ORDER BY c.YearsOfExperience DESC;

Validation: pass

────────────────────────────────────────────────────────────
No candidates found matching your query.

## run2

Query: find me engineers skilled in jira,aws based on ny
────────────────────────────────────────────────────────────
Parsed Intent:
{
  "skills": [
    "Jira",
    "Aws"
  ],
  "job_title": null,
  "total_experience_years_min": null,
  "skill_experience_years_min": null,
  "location_city": null,
  "location_state": "New York",
  "location_country": null,
  "employment_type": null,
  "is_bench": null,
  "rate_max": null,
  "remote_status": null,
  "certifications": [],
  "degrees": [],
  "fields_of_study": [],
  "institutions": [],
  "result_limit": null
}

Generated SQL:
SELECT TOP 50 c.CandidateId, c.FirstName, c.LastName, c.JobTitle, c.YearsOfExperience,
       c.CandidateStatus, c.EmploymentType, c.RemoteStatus, ci.Name AS City, sp.Name AS State, co.Name AS Country
FROM [Jobpost_DEV].[recruit].[Candidate] c
INNER JOIN [Jobpost_DEV].[core].[Address]      a  ON c.PrimaryAddressId = a.AddressId
INNER JOIN [Jobpost_DEV].[core].[City]          ci ON a.CityId           = ci.CityId
INNER JOIN [Jobpost_DEV].[core].[StateProvince] sp ON ci.StateId         = sp.StateId
INNER JOIN [Jobpost_DEV].[core].[Country]       co ON sp.CountryId       = co.CountryId
WHERE c.IsDeleted = 0
  AND EXISTS (
    SELECT 1 FROM [Jobpost_DEV].[recruit].[CandidateSkill] cs
    JOIN [Jobpost_DEV].[recruit].[Skill] s ON cs.SkillId = s.SkillId
    WHERE cs.CandidateId = c.CandidateId AND s.SkillName = 'Jira'
  )
  AND EXISTS (
    SELECT 1 FROM [Jobpost_DEV].[recruit].[CandidateSkill] cs
    JOIN [Jobpost_DEV].[recruit].[Skill] s ON cs.SkillId = s.SkillId
    WHERE cs.CandidateId = c.CandidateId AND s.SkillName = 'Aws'
  )
  AND (sp.Name LIKE '%New York%' OR sp.Code = 'New York')
ORDER BY c.YearsOfExperience DESC;

Validation: fail

────────────────────────────────────────────────────────────
Could not generate a valid SQL query: The query is missing a filter on `c.JobTitle` to specifically find 'engineers' as requested by the user. It currently only filters by skills and location.

## run 3

Query: find me candidate who has pmp certification located in newyork
────────────────────────────────────────────────────────────
Parsed Intent:
{
  "skills": [
    "Pmp"
  ],
  "job_title": null,
  "total_experience_years_min": null,
  "skill_experience_years_min": null,
  "location_city": null,
  "location_state": null,
  "location_country": null,
  "employment_type": null,
  "is_bench": null,
  "rate_max": null,
  "remote_status": null,
  "certifications": [
    "pmp"
  ],
  "degrees": [],
  "fields_of_study": [],
  "institutions": [],
  "result_limit": null
}

Generated SQL:
SELECT TOP 50 c.CandidateId, c.FirstName, c.LastName, c.JobTitle, c.YearsOfExperience,
       c.CandidateStatus, c.EmploymentType, c.RemoteStatus
FROM [Jobpost_DEV].[recruit].[Candidate] c
WHERE c.IsDeleted = 0
  AND EXISTS (
    SELECT 1 FROM [Jobpost_DEV].[recruit].[CandidateSkill] cs
    JOIN [Jobpost_DEV].[recruit].[Skill] s ON cs.SkillId = s.SkillId
    WHERE cs.CandidateId = c.CandidateId AND s.SkillName = 'Pmp'
  )
  AND EXISTS (
    SELECT 1 FROM [Jobpost_DEV].[recruit].[CandidateCertification] cc
    WHERE cc.CandidateId = c.CandidateId AND cc.CertificationName LIKE '%pmp%'
  )
ORDER BY c.YearsOfExperience DESC

Validation: fail

────────────────────────────────────────────────────────────
Could not generate a valid SQL query: The query is missing the location filter for 'New York'. It needs to join with core.Address, core.City, core.StateProvince, and core.Country tables and filter by city name.

## run 4
Query: candidate with salesforce certification based on al
────────────────────────────────────────────────────────────
Parsed Intent:
{
  "skills": [
    "Salesforce"
  ],
  "job_title": null,
  "total_experience_years_min": null,
  "skill_experience_years_min": null,
  "location_city": null,
  "location_state": null,
  "location_country": null,
  "employment_type": null,
  "is_bench": null,
  "rate_max": null,
  "remote_status": null,
  "certifications": [],
  "degrees": [],
  "fields_of_study": [],
  "institutions": [],
  "result_limit": null
}

Generated SQL:
SELECT TOP 50 c.CandidateId, c.FirstName, c.LastName, c.JobTitle, c.YearsOfExperience,
       c.CandidateStatus, c.EmploymentType, c.RemoteStatus
FROM [Jobpost_DEV].[recruit].[Candidate] c
WHERE c.IsDeleted = 0
  AND EXISTS (
    SELECT 1 FROM [Jobpost_DEV].[recruit].[CandidateSkill] cs
    JOIN [Jobpost_DEV].[recruit].[Skill] s ON cs.SkillId = s.SkillId
    WHERE cs.CandidateId = c.CandidateId AND s.SkillName = 'Salesforce'
  )
ORDER BY c.YearsOfExperience DESC;

Validation: fail

────────────────────────────────────────────────────────────
Could not generate a valid SQL query: The query is missing the location filter based on 'al'. It should join with core.Address, core.City, core.StateProvince, and core.Country tables to filter by state name or code (e.g., 'Alabama' or 'AL').

## run 5
Query: find me python developer with 5+ years exp with gcp proficiency
────────────────────────────────────────────────────────────
Parsed Intent:
{
  "skills": [
    "Python",
    "Gcp"
  ],
  "job_title": null,
  "total_experience_years_min": null,
  "skill_experience_years_min": 5,
  "location_city": null,
  "location_state": null,
  "location_country": null,
  "employment_type": null,
  "is_bench": null,
  "rate_max": null,
  "remote_status": null,
  "certifications": [],
  "degrees": [],
  "fields_of_study": [],
  "institutions": [],
  "result_limit": null
}

Generated SQL:
SELECT TOP 50 c.CandidateId, c.FirstName, c.LastName, c.JobTitle, c.YearsOfExperience,
       c.CandidateStatus, c.EmploymentType, c.RemoteStatus
FROM [Jobpost_DEV].[recruit].[Candidate] c
WHERE c.IsDeleted = 0
  AND EXISTS (
    SELECT 1 FROM [Jobpost_DEV].[recruit].[CandidateSkill] cs
    JOIN [Jobpost_DEV].[recruit].[Skill] s ON cs.SkillId = s.SkillId
    WHERE cs.CandidateId = c.CandidateId AND s.SkillName = 'Python' AND cs.Years >= 5
  )
  AND EXISTS (
    SELECT 1 FROM [Jobpost_DEV].[recruit].[CandidateSkill] cs
    JOIN [Jobpost_DEV].[recruit].[Skill] s ON cs.SkillId = s.SkillId
    WHERE cs.CandidateId = c.CandidateId AND s.SkillName = 'Gcp' AND cs.Years >= 5
  )
ORDER BY c.YearsOfExperience DESC

Validation: pass

────────────────────────────────────────────────────────────
No candidates found matching your query.