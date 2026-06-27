# Enrichment Script — Current State

**Last updated:** 2026-06-18  
**Status:** Code fixes applied — awaiting fresh end-to-end run to confirm ZoomInfo enrich  
**Original spec:** SPEC.md

This document captures everything that has changed or been discovered since the original SPEC was written. Read this alongside SPEC.md, not instead of it.

---

## What changed from the SPEC

### Common Room — removed entirely
Common Room's REST API is write-only (for adding contacts/activities to Common Room). It has no endpoint for looking up whether a company exists in your room. The `/api/v2/organizations` endpoint the script originally used does not exist. Common Room was removed from the pipeline. Stage 3 in the SPEC no longer exists.

**Current pipeline stages:**
1. Name resolution (Anthropic web search) — only where company name == domain placeholder
2. ZoomInfo enrichment — all records, batches of 10
3. Web search fallback (Anthropic) — records still missing state or employee count
4. ICP flagging
5. Recommended action assignment

Activity data (`has_activity`, `last_activity_date`) is read from HubSpot at fetch time — not a separate pipeline stage.

### ZoomInfo authentication — completely different from SPEC assumption
The SPEC assumed ZoomInfo used a simple `client_id` + `private_key` JSON POST to `/authenticate`. This is the legacy Enterprise API authentication method.

**Actual auth for DevPortal apps (what we have):**
- Endpoint: `https://api.zoominfo.com/gtm/oauth/v1/token`
- Method: HTTP Basic Auth — base64 encode `client_id:client_secret` in Authorization header
- Body: form-encoded `grant_type=client_credentials` (NOT JSON)
- Response contains `access_token` (not `jwt`)
- Enrich requests use `Authorization: Bearer {access_token}`; 401 triggers re-authentication

**Credentials type:** The DevPortal issues Okta OAuth2 credentials. Client IDs start with `0oa`. These are NOT the same as legacy PKI credentials.

### ZoomInfo enrich endpoint — new GTM API
The SPEC used the legacy endpoint. The DevPortal app requires the new GTM API.

**Old (legacy, do not use):** `https://api.zoominfo.com/enrich/companies`  
**Correct:** `https://api.zoominfo.com/gtm/data/v1/companies/enrich`

### ZoomInfo request body — JSON:API format
The new GTM API uses JSON:API format, not plain JSON. **Implemented in code.**

**Old format (wrong):**
```json
{
  "matchCompanyInput": [...],
  "outputFields": [...]
}
```

**Correct format:**
```json
{
  "data": {
    "attributes": {
      "matchCompanyInput": [
        { "companyName": "Acme Corp", "companyWebsite": "acme.com" }
      ],
      "outputFields": ["name", "state", "country", "employeeCount", "employeeRange", "primaryIndustry", "type"]
    },
    "type": "CompanyEnrich"
  }
}
```

**Content-Type must be:** `application/vnd.api+json`

**matchCompanyInput rules (current code):**
- Only include fields that have real values — no empty strings
- `companyWebsite` is omitted entirely when domain is empty or None
- `companyName` is omitted when name is blank

**outputFields (current code — exact list):**
`name`, `state`, `country`, `employeeCount`, `employeeRange`, `primaryIndustry`, `type`

**Response format** (JSON:API):
```json
{
  "data": [
    {
      "id": "344589814",
      "type": "Company",
      "meta": { "matchStatus": "FULL_MATCH", "input": { ... } },
      "attributes": { "name": "...", "state": "...", "country": "...", "employeeCount": 500, ... }
    }
  ]
}
```

**Match status values:** `FULL_MATCH`, `NO_MATCH`, `LIMIT_EXCEEDED`, `INVALID_INPUT` (only `FULL_MATCH` with attributes is treated as a match)

**Field mapping from ZoomInfo attributes:**
| ZoomInfo field | CompanyRecord field | Notes |
|---|---|---|
| `name` | `final_name` | Only if currently empty |
| `state` | `state_region` | |
| `country` | `country` | |
| `employeeCount` | `employee_count` | |
| `employeeRange` | `employee_range` | |
| `primaryIndustry` | `industry` | API returns array; code takes first element |
| `type` | `company_type` | Company type (private/public/government/etc.) — **not** `companyStatus` |

Enrichment only fills empty fields; never overwrites existing values.

### HubSpot filter logic — OR not AND
SPEC said AND. Should be OR. A company needs enrichment if state is missing OR employees is missing — not requiring both to be missing simultaneously.

**Fix applied:** Two separate `filterGroups` in the HubSpot search payload.

### HubSpot field hydration — added
Because the filter is OR, a record may have state populated but missing employee count (or vice versa). On fetch, existing HubSpot values are loaded into `CompanyRecord`:
- `state` → `state_region`
- `numberofemployees` → `employee_count`
- `hs_lastactivitydate` → `has_activity` / `last_activity_date`

This prevents re-enriching fields HubSpot already has and keeps review/import data accurate.

### Company activity — simplified (replaces contact association lookup)
The SPEC looked up associated contacts and read each contact's `hs_lastactivitydate`. **Current code reads activity directly from the company record.**

On fetch, `hs_lastactivitydate` is included in the company search properties list:
- `has_activity`: `True` if the value is not null/empty
- `last_activity_date`: normalized to `YYYY-MM-DD` when parseable, else empty string

No association batch read or contact batch read. This uses HubSpot's company-level last activity date, not the most recent activity across associated contacts.

### Domain blocklist — added
Catches placeholder/test domains that should never have been in HubSpot.

Current blocklist: `example.com`, `test.com`, `placeholder.com`, `noreply.com`

Records matching the blocklist get `recommended_action = "flag_deletion"` and a note at fetch time. Enrichment still runs on these records (credits may be consumed).

### Government domain flagging — added
`.mil` and `.gov` domains are flagged at the domain level, not relying on ZoomInfo returning a government industry.

- Added to `icp_flag_reasons` as "Government domain (.mil/.gov)"
- If **no** company activity: `recommended_action = "manual_review"` with note "Government domain — verify actual employer before deleting"
- If company activity exists: stays eligible for `enrich` (contractor-at-agency scenario)

### Recommended action — three values now
Original SPEC had two: `enrich` and `flag_deletion`.  
Current: `enrich`, `flag_deletion`, `manual_review`

**Assignment logic (stage 5):**
- Skip if already `manual_review`
- `flag_deletion` if blocklisted domain
- `flag_deletion` if `icp_flag` and no company activity
- `enrich` otherwise

### ICP flagging — country normalization
ICP countries accepted: `United States`, `US`, `USA` (exact match on trimmed value).

Other ICP rules unchanged: employee count < 100, excluded industry keywords, government domain flag.

---

## Error handling (current behavior)

| Stage | On failure |
|---|---|
| HubSpot company fetch | Retries 3×, then aborts entire run |
| Stage 1 name resolution | Per-record degrade — returns `None`, continues |
| Stage 2 ZoomInfo | Per-**batch** try/except — logs error, continues to next batch |
| Stage 3 web fallback | Per-record degrade — returns `{}`, continues |
| Stages 4–5 (ICP + recommended action) | Local logic, no API calls |
| Top-level `main()` | Catches unhandled exceptions, writes partial outputs with failure traceback |

**Partial output:** Review CSV, HubSpot import CSV, and run log are written even on fatal failure (if `write_outputs` itself succeeds).

---

## Outputs

Each run writes three files to `output/YYYY-MM-DD/`:

| File | Purpose |
|---|---|
| `enriched-YYYY-MM-DD.csv` | Primary review file |
| `hubspot-import-YYYY-MM-DD.csv` | Filtered import file (excludes `flag_deletion` and `manual_review`; only rows with at least state or employees filled) |
| `run-log-YYYY-MM-DD.txt` | Stats, match rates, errors |

**Review CSV columns** (sorted: `enrich` → `manual_review` → `flag_deletion`):
`recommended_action`, `original_name`, `final_name`, `domain`, `state_region`, `employee_count`, `has_activity`, `last_activity_date`, `icp_flag`, `icp_flag_reasons`, `enrichment_source`

**Not exported to review CSV** (tracked internally only): `record_id`, `country`, `employee_range`, `industry`, `company_type`, `linkedin_url`, `notes`

**HubSpot import CSV columns** (only non-empty values included per row): `Record ID`, `Company name`, `Company Domain Name`, `State/Region`, `Number of Employees`, `Country/Region`, `Industry`

---

## Configuration (top of `enrichment.py`)

| Setting | Current value |
|---|---|
| `ICP_MIN_EMPLOYEES` | 100 |
| `ICP_COUNTRIES` | `["United States", "US", "USA"]` |
| `ICP_EXCLUDE_INDUSTRIES` | Government, Federal, Military, Public Sector |
| `ZI_BATCH_SIZE` | 10 (API max is 25) |
| `ANTHROPIC_MODEL` | `claude-sonnet-4-6` |
| `MAX_RETRIES` | 3 |
| `RETRY_BASE_DELAY_SEC` | 2.0 (exponential: 2s, 4s, 8s) |

---

## Confirmed working

- HubSpot company pull with OR filter — returns ~33 records
- HubSpot field hydration (state, employee count, last activity date from company record)
- Stage 1 name resolution via Anthropic + web search — resolves domain-placeholder names
- ZoomInfo OAuth2 authentication — token successfully obtained
- Partial output on failure — review CSV written with fetched records
- ZoomInfo request body structure — JSON:API format implemented per GTM docs
- CSV-only output to dated subfolders

## Not yet confirmed working

- **ZoomInfo enrich returning data** — last run (2026-06-18, pre-fix) failed with HTTP 400 on first batch; fixes applied since but not re-run
- Full end-to-end run with populated enrichment data
- HubSpot import CSV validated against a real import

---

## Environment

- Python 3.14
- Windows PowerShell
- Working directory: `C:\Users\casey\company-enrichment-V1`
- Output directory: `C:\Users\casey\company-enrichment-V1\output`

**Dependencies (`requirements.txt`):** anthropic, requests, python-dotenv, pandas

## Credentials (.env)

```
HUBSPOT_TOKEN=...
ZOOMINFO_CLIENT_ID=0oa124ky...   ← Okta OAuth2 format
ZOOMINFO_CLIENT_SECRET=...
ANTHROPIC_API_KEY=...
```

Note: `COMMON_ROOM_API_KEY` removed. `ZOOMINFO_PRIVATE_KEY` renamed to `ZOOMINFO_CLIENT_SECRET`.

---

## Known limitations

- Does not write back to HubSpot directly — output is CSV for manual review and import
- Does not delete companies or contacts
- ZoomInfo credits consumed per matched record (estimate logged in run log)
- Blocklisted domains still sent through enrichment stages (wastes credits)
- HubSpot `NOT_HAS_PROPERTY` filter may not match empty-string values — behavior depends on how HubSpot stores blank fields
- Activity uses company-level `hs_lastactivitydate`, not the latest date across associated contacts (differs from original SPEC)
- Script must be run manually — no scheduling in v1
- ICP country check is exact-string match only (no fuzzy normalization beyond US/USA/United States)
- Web fallback and ZoomInfo only fill gaps; no overwrite of existing HubSpot-hydrated values

---

## Open questions

- Does a fresh run succeed against ZoomInfo enrich with the current request body and outputFields?
- Are all seven outputFields entitled under our ZoomInfo contract? Use Lookup Enrich (`filter[entity]=company`, `filter[fieldType]=output`) to verify if 400s persist.
- HubSpot import column names — confirm against HubSpot import template before first production import.
- Is company-level `hs_lastactivitydate` sufficient for deletion decisions, or should contact-level activity be restored?

---

## Recent code fixes (2026-06-18)

1. Removed debug print that exposed credential fragments
2. Hydrate `state_region` and `employee_count` from HubSpot on fetch
3. Omit empty `companyWebsite` from ZoomInfo match input
4. Per-batch try/except on ZoomInfo enrich — failed batch no longer aborts entire run
5. Parse `primaryIndustry` as list (first element)
6. Map `type` → `company_type` instead of `companyStatus`
7. ICP countries expanded to include `US` and `USA`
8. Trimmed `ZOOMINFO_OUTPUT_FIELDS` to the seven entitled fields listed above
9. Review CSV trimmed, sorted by recommended action; XLSX output removed
10. Output files written to `output/YYYY-MM-DD/` subfolders
11. Activity simplified — read `hs_lastactivitydate` from company record at fetch; removed association/contact batch reads

---

## Upgrade path (unchanged from SPEC)

1. Git repo + scheduling (cron / GitHub Actions)
2. Contact-based company name resolution for ambiguous `.mil`/`.gov` records
3. Merge/duplicate flagging
4. Direct HubSpot write-back (requires write scopes)
