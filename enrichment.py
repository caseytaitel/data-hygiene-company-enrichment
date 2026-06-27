#!/usr/bin/env python3
"""
HubSpot company enrichment pipeline.

Pulls companies missing state and employee count from HubSpot, enriches via
ZoomInfo / Anthropic web search, checks contact activity, flags
ICP mismatches, and writes review + HubSpot import CSVs.
"""

from __future__ import annotations

import base64
import json
import os
import re
import sys
import time
import traceback
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable
import anthropic
import pandas as pd
import requests
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Configuration (edit as needed)
# ---------------------------------------------------------------------------

ICP_MIN_EMPLOYEES = 100
ICP_COUNTRIES = ["United States", "US", "USA"]
ICP_EXCLUDE_INDUSTRIES = ["Government", "Federal", "Military", "Public Sector"]
ZI_BATCH_SIZE = 10
ANTHROPIC_MODEL = "claude-sonnet-4-6"
DOMAIN_BLOCKLIST = {"example.com", "test.com", "placeholder.com", "noreply.com"}
GOVERNMENT_DOMAIN_NOTE = "Government domain — verify actual employer before deleting"

REVIEW_COLUMNS = [
    "recommended_action",
    "original_name",
    "final_name",
    "domain",
    "state_region",
    "employee_count",
    "has_activity",
    "last_activity_date",
    "icp_flag",
    "icp_flag_reasons",
    "enrichment_source",
]
RECOMMENDED_ACTION_SORT = {"Enrich": 0, "Review": 1, "Delete": 2}

HUBSPOT_IMPORT_COLUMNS = [
    "Recommended Action",
    "Record ID",
    "Company name",
    "Company Domain Name",
    "LinkedIn Company Page",
    "State/Region",
    "Country/Region",
    "Number of Employees",
    "Employee Range",
    "Industry",
]

MAX_RETRIES = 3
RETRY_BASE_DELAY_SEC = 2.0

HUBSPOT_BASE = "https://api.hubapi.com"
ZOOMINFO_AUTH_URL = "https://api.zoominfo.com/gtm/oauth/v1/token"
ZOOMINFO_ENRICH_URL = "https://api.zoominfo.com/gtm/data/v1/companies/enrich"

ZOOMINFO_OUTPUT_FIELDS = [
    "name",
    "state",
    "country",
    "employeeCount",
    "employeeRange",
    "primaryIndustry",
    "type",
]

WEB_SEARCH_TOOL = {
    "type": "web_search_20250305",
    "name": "web_search",
    "max_uses": 5,
}


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------


@dataclass
class CompanyRecord:
    record_id: str
    original_name: str
    final_name: str
    domain: str
    state_region: str = ""
    country: str = ""
    employee_count: str = ""
    employee_range: str = ""
    industry: str = ""
    company_type: str = ""
    linkedin_url: str = ""
    has_activity: bool = False
    last_activity_date: str = ""
    contact_count: int = 0
    icp_flag: bool = False
    icp_flag_reasons: str = ""
    enrichment_source: str = "Not Found"
    recommended_action: str = "Enrich"
    notes: str = ""
    # internal tracking
    _zi_matched: bool = field(default=False, repr=False)
    _web_matched: bool = field(default=False, repr=False)
    _state_filled_by: str = field(default="", repr=False)
    _employees_filled_by: str = field(default="", repr=False)


@dataclass
class RunStats:
    records_processed: int = 0
    zi_attempted: int = 0
    zi_matched: int = 0
    web_attempted: int = 0
    web_matched: int = 0
    zi_credits_estimate: int = 0
    errors: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------


def log(msg: str) -> None:
    print(msg, flush=True)


def normalize_domain(value: str) -> str:
    if not value:
        return ""
    domain = value.strip().lower()
    domain = re.sub(r"^https?://", "", domain)
    domain = re.sub(r"^www\.", "", domain)
    domain = domain.split("/")[0].split("?")[0].strip()
    return domain


def is_blocklisted_domain(domain: str) -> bool:
    return normalize_domain(domain) in DOMAIN_BLOCKLIST


def is_government_domain(domain: str) -> bool:
    normalized = normalize_domain(domain)
    return normalized.endswith(".mil") or normalized.endswith(".gov")


def domains_equivalent(name: str, domain: str) -> bool:
    """True when HubSpot name is just the domain placeholder."""
    n = normalize_domain(name)
    d = normalize_domain(domain)
    if not n or not d:
        return False
    return n == d or n.replace(".", "") == d.replace(".", "")


def parse_employee_count(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        n = int(value)
        return n if n >= 0 else None
    text = str(value).strip()
    if not text:
        return None
    digits = re.sub(r"[^\d]", "", text.split("-")[0])
    if not digits:
        return None
    return int(digits)


def industry_matches_exclude(industry: str, exclude_terms: list[str]) -> bool:
    if not industry:
        return False
    lower = industry.lower()
    return any(term.lower() in lower for term in exclude_terms)


def extract_json_object(text: str) -> dict[str, Any]:
    text = text.strip()
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass
    match = re.search(r"\{[\s\S]*\}", text)
    if match:
        return json.loads(match.group())
    raise ValueError("No JSON object found in model response")


def anthropic_text(response: anthropic.types.Message) -> str:
    parts: list[str] = []
    for block in response.content:
        if block.type == "text":
            parts.append(block.text)
    return "\n".join(parts).strip()


def retry_api(
    label: str,
    fn: Callable[[], Any],
    *,
    stats: RunStats,
    abort_on_failure: bool = False,
) -> Any:
    last_error: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            if attempt < MAX_RETRIES:
                delay = RETRY_BASE_DELAY_SEC ** attempt
                log(f"  [{label}] attempt {attempt} failed: {exc}. Retrying in {delay:.0f}s...")
                time.sleep(delay)
            else:
                msg = f"{label}: {exc}"
                stats.errors.append(msg)
                log(f"  ERROR — {msg}")
                if abort_on_failure:
                    raise
    if last_error is not None:
        raise last_error
    raise RuntimeError(f"{label}: unknown failure")


# ---------------------------------------------------------------------------
# HubSpot
# ---------------------------------------------------------------------------


class HubSpotClient:
    def __init__(self, token: str, stats: RunStats) -> None:
        self.session = requests.Session()
        self.session.headers.update(
            {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            }
        )
        self.stats = stats

    def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict | None = None,
        params: dict | None = None,
        label: str = "HubSpot",
    ) -> dict:
        url = f"{HUBSPOT_BASE}{path}"

        def call() -> dict:
            resp = self.session.request(method, url, json=json_body, params=params, timeout=60)
            if resp.status_code >= 400:
                raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:500]}")
            if not resp.text:
                return {}
            return resp.json()

        return retry_api(label, call, stats=self.stats, abort_on_failure=True)

    def fetch_companies_needing_enrichment(self) -> list[CompanyRecord]:
        log("Fetching companies from HubSpot (empty state OR empty employee count)...")
        records: list[CompanyRecord] = []
        after: str | None = None
        properties = [
            "name",
            "domain",
            "state",
            "numberofemployees",
            "linkedin_company_page",
        ]

        while True:
            body: dict[str, Any] = {
                "filterGroups": [
                    {"filters": [{"propertyName": "state", "operator": "NOT_HAS_PROPERTY"}]},
                    {"filters": [{"propertyName": "numberofemployees", "operator": "NOT_HAS_PROPERTY"}]},
                ],
                "properties": properties,
                "limit": 100,
            }
            if after:
                body["after"] = after

            data = self._request(
                "POST",
                "/crm/v3/objects/companies/search",
                json_body=body,
                label="HubSpot company search",
            )

            for row in data.get("results", []):
                props = row.get("properties", {}) or {}
                name = (props.get("name") or "").strip()
                domain = (props.get("domain") or "").strip()
                if not name and not domain:
                    continue
                state_region = (props.get("state") or "").strip()
                raw_employees = props.get("numberofemployees")
                employee_count = (
                    str(raw_employees).strip()
                    if raw_employees is not None and str(raw_employees).strip()
                    else ""
                )
                record = CompanyRecord(
                    record_id=str(row["id"]),
                    original_name=name or domain,
                    final_name=name or domain,
                    domain=domain,
                    state_region=state_region,
                    employee_count=employee_count,
                    linkedin_url=(props.get("linkedin_company_page") or "").strip(),
                )
                if is_blocklisted_domain(record.domain):
                    record.recommended_action = "Delete"
                    record.notes = "Placeholder/test domain"
                records.append(record)

            paging = data.get("paging", {}) or {}
            next_page = paging.get("next", {}) or {}
            after = next_page.get("after")
            if not after:
                break

        log(f"  Found {len(records)} companies to process.")
        return records

    def fetch_contact_activity(self, companies: list[CompanyRecord]) -> None:
        log("Stage 4 — HubSpot contact activity...")
        if not companies:
            log("  No companies to check.")
            return

        try:
            company_ids = [c.record_id for c in companies]
            company_contacts: dict[str, list[str]] = {cid: [] for cid in company_ids}

            for i in range(0, len(company_ids), 100):
                batch = company_ids[i : i + 100]
                data = self._request(
                    "POST",
                    "/crm/v4/associations/companies/contacts/batch/read",
                    json_body={"inputs": [{"id": cid} for cid in batch]},
                    label="HubSpot associations batch read",
                )
                for result in data.get("results", []):
                    from_id = str(result.get("from", {}).get("id", ""))
                    contact_ids = [
                        str(t.get("toObjectId"))
                        for t in result.get("to", [])
                        if t.get("toObjectId") is not None
                    ]
                    if from_id in company_contacts:
                        company_contacts[from_id].extend(contact_ids)

            all_contact_ids = sorted({cid for ids in company_contacts.values() for cid in ids})
            contact_activity: dict[str, datetime | None] = {}

            for i in range(0, len(all_contact_ids), 100):
                batch = all_contact_ids[i : i + 100]
                if not batch:
                    continue
                data = self._request(
                    "POST",
                    "/crm/v3/objects/contacts/batch/read",
                    json_body={
                        "properties": ["notes_last_updated"],
                        "inputs": [{"id": cid} for cid in batch],
                    },
                    label="HubSpot contacts batch read",
                )
                for row in data.get("results", []):
                    cid = str(row.get("id", ""))
                    raw = (row.get("properties") or {}).get("notes_last_updated")
                    if not raw or not str(raw).strip():
                        contact_activity[cid] = None
                        continue
                    text = str(raw).strip()
                    try:
                        if text.isdigit():
                            contact_activity[cid] = datetime.fromtimestamp(
                                int(text) / 1000, tz=timezone.utc
                            )
                        else:
                            contact_activity[cid] = datetime.fromisoformat(
                                text.replace("Z", "+00:00")
                            )
                    except (ValueError, OSError, OverflowError):
                        contact_activity[cid] = None

            active_count = 0
            for company in companies:
                cids = company_contacts.get(company.record_id, [])
                company.contact_count = len(cids)
                latest: datetime | None = None
                for cid in cids:
                    activity_dt = contact_activity.get(cid)
                    if activity_dt is None:
                        continue
                    if latest is None or activity_dt > latest:
                        latest = activity_dt

                if latest:
                    company.has_activity = True
                    company.last_activity_date = latest.date().isoformat()
                    active_count += 1

            log(f"  {active_count}/{len(companies)} companies have associated contact activity.")
        except Exception as exc:  # noqa: BLE001
            msg = f"HubSpot contact activity: {exc}"
            self.stats.errors.append(msg)
            log(f"  ERROR — {msg}")


# ---------------------------------------------------------------------------
# ZoomInfo
# ---------------------------------------------------------------------------


class ZoomInfoClient:
    def __init__(self, client_id: str, client_secret: str, stats: RunStats) -> None:
        self.client_id = client_id
        self.client_secret = client_secret
        self.stats = stats
        self._token: str | None = None

    def authenticate(self) -> None:
        log("Authenticating with ZoomInfo...")

        def call() -> str:
            headers = {
                "Authorization": "Basic "
                + base64.b64encode(
                    f"{self.client_id}:{self.client_secret}".encode()
                ).decode(),
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
            }
            resp = requests.post(
                ZOOMINFO_AUTH_URL,
                data="grant_type=client_credentials",
                headers=headers,
                timeout=60,
            )
            if resp.status_code >= 400:
                raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:500]}")
            payload = resp.json()
            token = payload.get("access_token")
            if not token:
                raise RuntimeError(f"No access_token in ZoomInfo auth response: {payload}")
            return str(token)

        self._token = retry_api("ZoomInfo auth", call, stats=self.stats)
        log("  ZoomInfo authentication successful.")

    def _enrich_headers(self) -> dict[str, str]:
        if not self._token:
            raise RuntimeError("ZoomInfo client is not authenticated")
        return {
            "Authorization": f"Bearer {self._token}",
            "Content-Type": "application/vnd.api+json",
            "Accept": "application/vnd.api+json",
        }

    def enrich_batch(self, batch: list[CompanyRecord]) -> None:
        if not batch:
            return

        match_inputs = []
        for rec in batch:
            match_input: dict[str, str] = {}
            if rec.final_name and rec.final_name.strip():
                match_input["companyName"] = rec.final_name.strip()
            website = normalize_domain(rec.domain) if rec.domain else ""
            if website:
                match_input["companyWebsite"] = website
            match_inputs.append(match_input)

        body = {
            "data": {
                "attributes": {
                    "matchCompanyInput": match_inputs,
                    "outputFields": ZOOMINFO_OUTPUT_FIELDS,
                },
                "type": "CompanyEnrich",
            }
        }

        def call() -> dict:
            resp = requests.post(
                ZOOMINFO_ENRICH_URL,
                json=body,
                headers=self._enrich_headers(),
                timeout=120,
            )
            if resp.status_code == 401:
                self.authenticate()
                resp = requests.post(
                    ZOOMINFO_ENRICH_URL,
                    json=body,
                    headers=self._enrich_headers(),
                    timeout=120,
                )
            if resp.status_code >= 400:
                raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:500]}")
            return resp.json()

        try:
            data = retry_api("ZoomInfo enrich", call, stats=self.stats)
            results = self._parse_enrich_results(data, len(batch))
        except Exception as exc:  # noqa: BLE001
            msg = f"ZoomInfo enrich batch ({len(batch)} records): {exc}"
            self.stats.errors.append(msg)
            log(f"  ERROR — {msg}")
            return

        for rec, result in zip(batch, results, strict=False):
            self.stats.zi_attempted += 1
            if not result.get("matched"):
                continue

            self.stats.zi_matched += 1
            self.stats.zi_credits_estimate += 1
            rec._zi_matched = True
            attrs = result.get("data", {})

            if not rec.final_name and attrs.get("name"):
                rec.final_name = str(attrs["name"])
            if not rec.state_region and attrs.get("state"):
                rec.state_region = str(attrs["state"])
                rec._state_filled_by = "ZoomInfo"
            if not rec.country and attrs.get("country"):
                rec.country = str(attrs["country"])
            if not rec.employee_count and attrs.get("employeeCount") is not None:
                rec.employee_count = str(attrs["employeeCount"])
                rec._employees_filled_by = "ZoomInfo"
            if not rec.employee_range and attrs.get("employeeRange"):
                rec.employee_range = str(attrs["employeeRange"])
            if not rec.industry and attrs.get("primaryIndustry"):
                raw_industry = attrs["primaryIndustry"]
                if isinstance(raw_industry, list):
                    rec.industry = str(raw_industry[0]).strip() if raw_industry else ""
                else:
                    rec.industry = str(raw_industry).strip()
            if not rec.company_type and attrs.get("type"):
                rec.company_type = str(attrs["type"])

            if rec._zi_matched:
                rec.enrichment_source = "ZoomInfo"

    @staticmethod
    def _parse_enrich_item(item: dict) -> dict:
        meta = item.get("meta", {}) or {}
        status = (item.get("matchStatus") or meta.get("matchStatus") or "").upper()

        if "attributes" in item:
            attrs = item.get("attributes", {}) or {}
            return {
                "matched": status == "FULL_MATCH" and bool(attrs),
                "data": attrs,
            }

        rows = item.get("data") or []
        if isinstance(rows, list) and rows:
            payload = rows[0] if isinstance(rows[0], dict) else {}
        elif isinstance(rows, dict):
            payload = rows
        else:
            payload = {}

        return {
            "matched": status == "FULL_MATCH" and bool(payload),
            "data": payload,
        }

    @staticmethod
    def _parse_enrich_results(data: dict, expected: int) -> list[dict]:
        """Normalize GTM and legacy ZoomInfo enrich responses."""
        results: list[dict] = []
        outer = data.get("data")

        if isinstance(outer, dict):
            inner = outer.get("data")
            items: list | None = None
            if isinstance(inner, dict) and isinstance(inner.get("result"), list):
                items = inner["result"]
            elif isinstance(inner, list):
                items = inner
            elif isinstance(outer.get("result"), list):
                items = outer["result"]

            if items is not None:
                for item in items:
                    results.append(ZoomInfoClient._parse_enrich_item(item))
                return _pad_results(results, expected)

        if isinstance(outer, dict) and isinstance(outer.get("result"), list):
            for item in outer["result"]:
                results.append(ZoomInfoClient._parse_enrich_item(item))
            return _pad_results(results, expected)

        if isinstance(outer, list):
            for item in outer:
                results.append(ZoomInfoClient._parse_enrich_item(item))
            return _pad_results(results, expected)

        if isinstance(data.get("result"), list):
            for item in data["result"]:
                results.append(ZoomInfoClient._parse_enrich_item(item))
            return _pad_results(results, expected)

        return [{"matched": False, "data": {}} for _ in range(expected)]


def _pad_results(results: list[dict], expected: int) -> list[dict]:
    if len(results) < expected:
        results.extend({"matched": False, "data": {}} for _ in range(expected - len(results)))
    return results[:expected]


# ---------------------------------------------------------------------------
# Anthropic
# ---------------------------------------------------------------------------


class AnthropicEnricher:
    def __init__(self, api_key: str, stats: RunStats) -> None:
        self.client = anthropic.Anthropic(api_key=api_key, timeout=60.0)
        self.stats = stats

    def resolve_company_name(self, domain: str) -> str | None:
        prompt = (
            f"The HubSpot company record uses the domain '{domain}' as the company name placeholder. "
            "Use web search to find the real legal or common company name for this domain. "
            "Respond with ONLY a JSON object: "
            '{"company_name": "<resolved name or null if unknown>"}'
        )

        def call() -> str | None:
            response = self.client.messages.create(
                model=ANTHROPIC_MODEL,
                max_tokens=1024,
                messages=[{"role": "user", "content": prompt}],
                tools=[WEB_SEARCH_TOOL],
            )
            parsed = extract_json_object(anthropic_text(response))
            name = parsed.get("company_name")
            if name and str(name).strip().lower() not in ("null", "none", ""):
                return str(name).strip()
            return None

        try:
            return retry_api(
                "Anthropic name resolution",
                call,
                stats=self.stats,
                abort_on_failure=False,
            )
        except Exception:
            return None

    def web_fallback(self, name: str, domain: str) -> dict[str, Any]:
        prompt = (
            f"Company name: {name}\nDomain: {domain}\n\n"
            "Use web search to find this company's headquarters state, country, and approximate "
            "employee count. Always respond with only a JSON object. If you cannot find the "
            "information, return:\n"
            '{"state": null, "country": null, "employee_count": null}\n'
            "Otherwise respond with:\n"
            '{"state": "<US state or region>", "country": "<country>", '
            '"employee_count": <integer or null>}'
        )

        def call_api() -> anthropic.types.Message:
            return self.client.messages.create(
                model=ANTHROPIC_MODEL,
                max_tokens=1024,
                messages=[{"role": "user", "content": prompt}],
                tools=[WEB_SEARCH_TOOL],
            )

        try:
            response = retry_api(
                "Anthropic web fallback",
                call_api,
                stats=self.stats,
                abort_on_failure=False,
            )
        except Exception:
            return {}

        return extract_json_object(anthropic_text(response))


# ---------------------------------------------------------------------------
# Pipeline stages
# ---------------------------------------------------------------------------


def stage1_name_resolution(records: list[CompanyRecord], ai: AnthropicEnricher) -> None:
    targets = [r for r in records if domains_equivalent(r.final_name, r.domain)]
    log(f"Stage 1 — Name resolution ({len(targets)} records where name == domain)...")
    if not targets:
        return

    resolved = 0
    for rec in targets:
        name = ai.resolve_company_name(rec.domain)
        if name:
            rec.final_name = name
            resolved += 1
            log(f"  Resolved {rec.domain} -> {name}")
    log(f"  Resolved {resolved}/{len(targets)} company names.")


def stage2_zoominfo(records: list[CompanyRecord], zi: ZoomInfoClient) -> None:
    log(f"Stage 2 — ZoomInfo enrichment ({len(records)} records, batches of {ZI_BATCH_SIZE})...")
    for i in range(0, len(records), ZI_BATCH_SIZE):
        batch = records[i : i + ZI_BATCH_SIZE]
        log(f"  Batch {i // ZI_BATCH_SIZE + 1}: enriching {len(batch)} companies...")
        zi.enrich_batch(batch)
    log(
        f"  ZoomInfo match rate: {zi.stats.zi_matched}/{zi.stats.zi_attempted} "
        f"({_pct(zi.stats.zi_matched, zi.stats.zi_attempted)})."
    )


def stage3_web_fallback(records: list[CompanyRecord], ai: AnthropicEnricher) -> None:
    targets = [
        r
        for r in records
        if (not r.state_region or not r.employee_count)
    ]
    log(f"Stage 3 — Web search fallback ({len(targets)} records still missing data)...")
    if not targets:
        return

    matched = 0
    for rec in targets:
        ai.stats.web_attempted += 1
        try:
            data = ai.web_fallback(rec.final_name, rec.domain)
        except ValueError as exc:
            log(f"  WARNING — Web fallback JSON parse failed for {rec.domain}: {exc}")
            continue

        filled = False

        state = data.get("state")
        country = data.get("country")
        employees = data.get("employee_count")

        if not rec.state_region and state:
            rec.state_region = str(state).strip()
            rec._state_filled_by = "Web"
            filled = True
        if not rec.country and country:
            rec.country = str(country).strip()
            filled = True
        if not rec.employee_count and employees is not None:
            rec.employee_count = str(employees).strip()
            rec._employees_filled_by = "Web"
            filled = True

        if filled:
            matched += 1
            ai.stats.web_matched += 1
            if rec.enrichment_source == "Not Found":
                rec.enrichment_source = "Web"

    log(f"  Web fallback filled gaps for {matched}/{len(targets)} records.")


def stage5_icp_flagging(records: list[CompanyRecord]) -> None:
    log("Stage 5 — ICP flagging...")
    flagged = 0
    for rec in records:
        reasons: list[str] = []

        if rec.country and rec.country.strip() not in ICP_COUNTRIES:
            reasons.append(f"Country not in ICP list ({rec.country})")

        emp = parse_employee_count(rec.employee_count)
        if emp is not None and emp < ICP_MIN_EMPLOYEES:
            reasons.append(f"Employee count below {ICP_MIN_EMPLOYEES} ({emp})")

        if industry_matches_exclude(rec.industry, ICP_EXCLUDE_INDUSTRIES):
            reasons.append(f"Excluded industry ({rec.industry})")

        if is_government_domain(rec.domain):
            reasons.append("Government domain (.mil/.gov)")
            if not rec.has_activity:
                rec.recommended_action = "Review"
                rec.notes = GOVERNMENT_DOMAIN_NOTE

        rec.icp_flag = bool(reasons)
        rec.icp_flag_reasons = " | ".join(reasons)
        if rec.icp_flag:
            flagged += 1

    log(f"  Flagged {flagged}/{len(records)} records.")


def stage6_recommended_action(records: list[CompanyRecord]) -> None:
    log("Stage 6 — Assigning recommended actions...")
    for rec in records:
        if rec.recommended_action == "Review":
            continue
        if is_blocklisted_domain(rec.domain):
            rec.recommended_action = "Delete"
        elif rec.icp_flag and not rec.has_activity:
            rec.recommended_action = "Delete"
        else:
            rec.recommended_action = "Enrich"

    for rec in records:
        if rec.recommended_action == "Enrich" and (
            not (rec.state_region or "").strip()
            or not (rec.employee_count or "").strip()
        ):
            rec.recommended_action = "Review"


def _pct(numerator: int, denominator: int) -> str:
    if denominator == 0:
        return "0%"
    return f"{100 * numerator / denominator:.1f}%"


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------


def record_to_review_row(rec: CompanyRecord) -> dict[str, Any]:
    return {
        "recommended_action": rec.recommended_action,
        "original_name": rec.original_name,
        "final_name": rec.final_name,
        "domain": rec.domain,
        "state_region": rec.state_region,
        "employee_count": rec.employee_count,
        "has_activity": "Yes" if rec.has_activity else "No",
        "last_activity_date": rec.last_activity_date,
        "icp_flag": "Yes" if rec.icp_flag else "No",
        "icp_flag_reasons": rec.icp_flag_reasons,
        "enrichment_source": rec.enrichment_source,
    }


def build_review_df(records: list[CompanyRecord]) -> pd.DataFrame:
    df = pd.DataFrame([record_to_review_row(r) for r in records], columns=REVIEW_COLUMNS)
    if df.empty:
        return df
    sort_key = df["recommended_action"].map(RECOMMENDED_ACTION_SORT).fillna(99)
    return df.iloc[sort_key.argsort()].reset_index(drop=True)


def build_hubspot_import_df(records: list[CompanyRecord]) -> pd.DataFrame:
    rows: list[dict[str, str]] = []
    for rec in records:
        rows.append(
            {
                "Recommended Action": rec.recommended_action,
                "Record ID": rec.record_id,
                "Company name": rec.final_name or "",
                "Company Domain Name": rec.domain or "",
                "LinkedIn Company Page": rec.linkedin_url or "",
                "State/Region": rec.state_region or "",
                "Country/Region": rec.country or "",
                "Number of Employees": rec.employee_count or "",
                "Employee Range": rec.employee_range or "",
                "Industry": rec.industry or "",
            }
        )
    return pd.DataFrame(rows, columns=HUBSPOT_IMPORT_COLUMNS)


def write_run_log(path: Path, stats: RunStats, run_date: str, failure: str | None = None) -> None:
    lines = [
        f"Run log — {run_date}",
        "=" * 60,
        f"Records processed: {stats.records_processed}",
        f"ZoomInfo attempted: {stats.zi_attempted}",
        f"ZoomInfo matched: {stats.zi_matched}",
        f"ZoomInfo match rate: {_pct(stats.zi_matched, stats.zi_attempted)}",
        f"ZoomInfo credits consumed (estimate): {stats.zi_credits_estimate}",
        f"Web fallback attempted: {stats.web_attempted}",
        f"Web fallback matched: {stats.web_matched}",
        f"Web fallback match rate: {_pct(stats.web_matched, stats.web_attempted)}",
        "",
    ]
    if failure:
        lines.extend(["FAILURE", failure, ""])
    if stats.errors:
        lines.append("Errors:")
        for err in stats.errors:
            lines.append(f"  - {err}")
    else:
        lines.append("Errors: none")
    path.write_text("\n".join(lines), encoding="utf-8")


def print_summary_table(records: list[CompanyRecord]) -> None:
    if not records:
        return

    sorted_records = sorted(
        records,
        key=lambda r: RECOMMENDED_ACTION_SORT.get(r.recommended_action, 99),
    )

    col_company, col_state, col_employees, col_activity, col_icp, col_action = (
        25,
        12,
        10,
        10,
        6,
        15,
    )
    header = (
        f"{'COMPANY':<{col_company}}  "
        f"{'STATE':<{col_state}}  "
        f"{'EMPLOYEES':<{col_employees}}  "
        f"{'ACTIVITY':<{col_activity}}  "
        f"{'ICP':<{col_icp}}  "
        f"{'ACTION':<{col_action}}"
    )
    log("")
    log(header)
    for rec in sorted_records:
        name = rec.final_name[:col_company]
        activity = "Yes" if rec.has_activity else "No"
        icp = "Yes" if rec.icp_flag else "No"
        log(
            f"{name:<{col_company}}  "
            f"{(rec.state_region or ''):<{col_state}}  "
            f"{(rec.employee_count or ''):<{col_employees}}  "
            f"{activity:<{col_activity}}  "
            f"{icp:<{col_icp}}  "
            f"{rec.recommended_action:<{col_action}}"
        )
    log("")


def write_outputs(
    records: list[CompanyRecord],
    stats: RunStats,
    output_dir: Path,
    run_date: str,
    failure: str | None = None,
) -> None:
    run_dir = output_dir / run_date
    run_dir.mkdir(parents=True, exist_ok=True)

    review_csv_path = run_dir / f"enriched-{run_date}.csv"
    import_path = run_dir / f"hubspot-import-{run_date}.csv"
    log_path = run_dir / f"run-log-{run_date}.txt"

    review_df = build_review_df(records)
    review_df.to_csv(review_csv_path, index=False)

    import_df = build_hubspot_import_df(records)
    import_df.to_csv(import_path, index=False)

    write_run_log(log_path, stats, run_date, failure=failure)

    log(f"Wrote review CSV: {review_csv_path}")
    log(f"Wrote HubSpot import CSV: {import_path} ({len(import_df)} rows)")
    log(f"Wrote run log: {log_path}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def load_credentials() -> dict[str, str]:
    load_dotenv()
    required = [
        "HUBSPOT_TOKEN",
        "ZOOMINFO_CLIENT_ID",
        "ZOOMINFO_CLIENT_SECRET",
        "ANTHROPIC_API_KEY",
    ]
    creds: dict[str, str] = {}
    missing = []
    for key in required:
        value = os.getenv(key, "").strip()
        if not value:
            missing.append(key)
        creds[key] = value
    if missing:
        raise RuntimeError(
            f"Missing required environment variables: {', '.join(missing)}. "
            "Copy .env.example to .env and fill in credentials."
        )
    return creds


def main() -> int:
    run_date = date.today().isoformat()
    output_dir = Path(__file__).resolve().parent / "output"
    stats = RunStats()
    records: list[CompanyRecord] = []
    failure_point: str | None = None

    log("=" * 60)
    log("HubSpot Company Enrichment")
    log(f"Run date: {run_date}")
    log("=" * 60)

    try:
        creds = load_credentials()

        hubspot = HubSpotClient(creds["HUBSPOT_TOKEN"], stats)
        records = hubspot.fetch_companies_needing_enrichment()
        stats.records_processed = len(records)

        if not records:
            log("No companies matched the filter. Writing empty outputs.")
            write_outputs(records, stats, output_dir, run_date)
            return 0

        ai = AnthropicEnricher(creds["ANTHROPIC_API_KEY"], stats)
        stage1_name_resolution(records, ai)

        zi = ZoomInfoClient(creds["ZOOMINFO_CLIENT_ID"], creds["ZOOMINFO_CLIENT_SECRET"], stats)
        zi.authenticate()
        stage2_zoominfo(records, zi)

        stage3_web_fallback(records, ai)

        hubspot.fetch_contact_activity(records)

        stage5_icp_flagging(records)
        stage6_recommended_action(records)

        write_outputs(records, stats, output_dir, run_date)
        print_summary_table(records)

        log("=" * 60)
        log("Enrichment complete.")
        log("=" * 60)
        return 0

    except Exception as exc:  # noqa: BLE001
        failure_point = f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}"
        log(f"\nFATAL ERROR — {exc}")
        try:
            write_outputs(records, stats, output_dir, run_date, failure=failure_point)
        except Exception as write_exc:  # noqa: BLE001
            log(f"Could not write partial output: {write_exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())