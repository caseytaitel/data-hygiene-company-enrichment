# HubSpot Company Enrichment Script — Spec

**Owner:** Realm Security Operations  
**Status:** Draft — pre-build review  
**Goal:** Replace the weekly manual enrichment task for the "No State or Number of Employees — Review" HubSpot view with a repeatable Python script that produces a reviewed CSV ready for HubSpot import.

---

## Problem being solved

Every week, ~30–40 HubSpot company records accumulate with blank State/Region and Number of Employees fields. Currently enriched manually by Googling, searching LinkedIn, and resolving domain names. Takes significant time. This script automates the enrichment, ICP flagging, and contact activity check — outputting a CSV for human review before anything touches HubSpot.

---

## What the script does NOT do

- Write directly back to HubSpot (human review required before import)
- Delete companies or contacts
- Make any judgment calls on borderline ICP cases (flags, doesn't decide)

---

## Inputs

### API credentials (stored in `.env`, never committed to git)
| Variable | Source |
|---|---|
| `HUBSPOT_TOKEN` | HubSpot Private App token (needs Company read + Contact read scopes) |
| `ZOOMINFO_CLIENT_ID` | ZoomInfo API credentials |
| `ZOOMINFO_CLIENT_SECRET` | ZoomInfo API credentials |
| `ANTHROPIC_API_KEY` | Anthropic console (console.anthropic.com) |

### Configuration (top of script, easy to edit)
| Setting | Default | Notes |
|---|---|---|
| `ICP_MIN_EMPLOYEES` | 100 | Flag if below this |
| `ICP_COUNTRIES` | `["United States"]` | Flag if not in this list |
| `ICP_EXCLUDE_INDUSTRIES` | `["Government", "Federal", "Military", "Public Sector"]` | Flag if matched |
| `ACTIVITY_LOOKBACK_DAYS` | `None` | None = any activity ever |
| `ZI_BATCH_SIZE` | 10 | ZoomInfo max per call |
| `ANTHROPIC_MODEL` | `claude-sonnet-4-6` | |

---

## Data source

Script pulls directly from HubSpot API — no manual CSV export needed.

**Filter:** Company records where `state` is empty AND `numberofemployees` is empty.  
**Fields pulled:** Record ID, Company name, Domain, State/Region, Number of Employees, LinkedIn URL.

---

## Processing pipeline

### Stage 1 — Name resolution
- **Scope:** Only records where Company name == Domain (domain used as name placeholder)
- **Method:** Anthropic API with web search tool
- **Prompt:** Given a domain, return the real company name
- **Output:** Updated `company_name` for matched records; original preserved in `original_name` column

### Stage 2 — ZoomInfo enrichment
- **Scope:** All records
- **Method:** ZoomInfo `/enrich/companies` endpoint, batches of 10
- **Input per record:** Cleaned company name + domain (both passed; ZoomInfo uses whichever matches)
- **Fields returned:** `name`, `state`, `country`, `employeeCount`, `employeeRange`, `primaryIndustry`, `companyType`
- **Update logic:** Only fill fields that are currently empty (never overwrite)
- **Tracking:** Log ZoomInfo match rate and estimated credits consumed

### Stage 3 — Common Room check
- **Scope:** All records
- **Method:** Common Room API — search organizations by name/domain
- **Output:** Boolean `in_common_room` field
- **Note:** Expected low hit rate; low-priority stage. Skip gracefully if API errors.

### Stage 4 — Web search fallback
- **Scope:** Only records still missing `state` OR `employeeCount` after Stage 2
- **Method:** Anthropic API with web search tool
- **Prompt:** Given company name + domain, return HQ state, country, and approximate employee count
- **Output:** Fills remaining gaps; source tagged as `"Web"` vs `"ZoomInfo"`

### Stage 5 — HubSpot contact activity check
- **Scope:** All records
- **Method:** HubSpot API — get associated contacts for each company, return most recent `hs_lastactivitydate`
- **Output:** `has_activity` (boolean), `last_activity_date` (YYYY-MM-DD), `contact_count`
- **Implementation note:** Batch contact lookups where possible to reduce API calls

### Stage 6 — ICP flagging
- **Scope:** All records (applied after enrichment)
- **Logic:**
  - Flag if `country` is not in `ICP_COUNTRIES`
  - Flag if `employeeCount` < `ICP_MIN_EMPLOYEES`
  - Flag if `industry` matches any term in `ICP_EXCLUDE_INDUSTRIES`
- **Output:** `icp_flag` (boolean), `icp_flag_reasons` (pipe-separated string)

### Stage 7 — Recommended action
- **Logic:**
  - `flag_deletion` if `icp_flag` is True AND `has_activity` is False
  - `enrich` otherwise
  - User can override in the CSV before import

---

## Outputs

### Primary output: `output/enriched-YYYY-MM-DD.csv`

| Column | Description |
|---|---|
| `record_id` | HubSpot Record ID (used for import matching) |
| `original_name` | Company name as it was in HubSpot |
| `final_name` | Cleaned/resolved name (edit before import if needed) |
| `domain` | Company domain |
| `state_region` | Enriched state (blank if not found) |
| `country` | Enriched country |
| `employee_count` | Enriched employee count |
| `employee_range` | Employee range band (e.g. "201-500") |
| `industry` | Primary industry |
| `in_common_room` | Yes / No |
| `has_activity` | Yes / No |
| `last_activity_date` | Most recent contact activity |
| `icp_flag` | Yes / No |
| `icp_flag_reasons` | Pipe-separated reasons |
| `enrichment_source` | ZoomInfo / Web / Not Found |
| `recommended_action` | enrich / flag_deletion |
| `notes` | Empty — for manual annotation during review |

### Secondary output: `output/hubspot-import-YYYY-MM-DD.csv`
A filtered, HubSpot-formatted version of enrichment-only records (excludes flagged-for-deletion rows), with columns mapped to HubSpot field names for direct import. Only includes records where `state_region` or `employee_count` was actually filled in.

### Log file: `output/run-log-YYYY-MM-DD.txt`
- Records processed count
- ZoomInfo match rate
- Web fallback match rate  
- Credits consumed estimate
- Any API errors encountered

---

## File structure

```
enrichment/
├── .env                  ← credentials (gitignored)
├── .env.example          ← template with placeholder values
├── requirements.txt      ← all dependencies
├── enrichment.py         ← main script (single file for now)
├── README.md             ← setup and run instructions
└── output/               ← all CSVs and logs land here
```

---

## Dependencies

```
anthropic
requests
python-dotenv
pandas
```

---

## Error handling expectations

- ZoomInfo rate limits: exponential backoff, max 3 retries
- ZoomInfo no-match: log and continue, mark source as "Not Found"
- Anthropic API errors: log and continue, leave fields blank
- HubSpot API errors: log and abort (can't trust output without activity data)
- Any unhandled exception: write partial output, log the failure point clearly

---

## How to run

```bash
cd enrichment
pip install -r requirements.txt
cp .env.example .env       # fill in credentials
python enrichment.py
```

Output lands in `/output`. Review the CSV, adjust any `recommended_action` values, then import the HubSpot-formatted file via HubSpot's import tool.

---

## Future upgrade path

Once this script is validated on a few weekly runs, the natural next step is scheduling it. Options in rough order of effort:

1. **Mac/Linux cron job** — runs locally, requires machine to be on
2. **GitHub Actions scheduled workflow** — runs in the cloud, credentials stored as secrets
3. **Proper scheduled Python job (Heroku, Railway, etc.)** — always-on, most reliable

Scheduling is out of scope for the initial build.

---

## Out of scope for v1

- Writing directly to HubSpot via API
- Creating a shared GitHub repo for teammates
- Deleting companies or contacts
- Slack/email notifications on completion
- Deduplication logic
- Scheduling