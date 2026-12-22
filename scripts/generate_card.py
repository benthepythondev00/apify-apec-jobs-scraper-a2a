#!/usr/bin/env python3
"""Generate the A2A v1.0 Agent Card, agents.json catalog and Actor snapshot for APEC Jobs Scraper.

Reads the public Apify Store API (no key required):
    GET https://api.apify.com/v2/acts/benthepythondev~apec-jobs-scraper

Usage:
    python3 scripts/generate_card.py --write
    python3 scripts/generate_card.py --check

--write regenerates data/apec-jobs-scraper-actor.json, agent-card.json and agents.json.
--check compares live Store metadata with the committed files and exits non-zero on drift.
Use --base-url (or A2A_PUBLIC_URL) to change the deployment origin baked into the files.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import pathlib
import urllib.error
import urllib.request
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
SNAPSHOT_PATH = ROOT / "data" / "apec-jobs-scraper-actor.json"
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

ACTOR_OWNER = "benthepythondev"
ACTOR_NAME = "apec-jobs-scraper"
ACTOR_API_URL = f"https://api.apify.com/v2/acts/{ACTOR_OWNER}~{ACTOR_NAME}"
ACTOR_PRODUCT_URL = f"https://apify.com/{ACTOR_OWNER}/{ACTOR_NAME}"
PROVIDER_ORG = "benthepythondev"
PROVIDER_URL = f"https://apify.com/{ACTOR_OWNER}"
REPO_URL = "https://github.com/benthepythondev00/apify-apec-jobs-scraper-a2a"
DEFAULT_BASE_URL = "https://apify-apec-jobs-scraper-a2a.example.com"
A2A_PATH = "/a2a"
CARD_VERSION = "1.0.0"

SKILL_SEARCH_ID = "apec.search_jobs"
SKILL_SUMMARY_ID = "apec.jobs_summary"

MAX_SEARCH_URLS = 20
MIN_RESULTS = 1
MAX_RESULTS = 1000
DEFAULT_MAX_RESULTS = 10
MAX_KEYWORD_LEN = 200
MAX_LOCATION_LEN = 100
DEFAULT_KEYWORD = "python"
CONTRACT_TYPES = ["CDI", "CDD", "STAGE", "INTERIM", "ALTERNANCE"]


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _fetch_json(url: str) -> dict:
    request = urllib.request.Request(
        url,
        method="GET",
        headers={"Accept": "application/json", "User-Agent": "apec-a2a-generator/1.0", "X-IE-Probe": "1"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_actor() -> dict:
    payload = _fetch_json(ACTOR_API_URL)
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or data.get("name") != ACTOR_NAME:
        raise RuntimeError(f"unexpected Apify Store response for {ACTOR_API_URL}")
    return data


def _current_pricing(actor: dict) -> dict:
    infos = actor.get("pricingInfos") or []
    if not infos:
        return {"model": "UNKNOWN", "events": []}
    current = infos[-1]
    events = []
    for key, event in (current.get("pricingPerEvent") or {}).get("actorChargeEvents", {}).items():
        tiered = event.get("eventTieredPricingUsd") or {}
        free_tier = tiered.get("FREE") or {}
        price = free_tier.get("tieredEventPriceUsd")
        if price is None:
            price = event.get("eventPriceUsd")
        events.append(
            {
                "key": key,
                "title": event.get("eventTitle") or key,
                "description": event.get("eventDescription") or "",
                "price_usd_free": price,
                "primary": bool(event.get("isPrimaryEvent")),
                "one_time": bool(event.get("isOneTimeEvent")),
            }
        )
    events.sort(key=lambda e: (not e["one_time"], e["key"]))
    return {"model": current.get("pricingModel") or "UNKNOWN", "events": events}


def _latest_version(actor: dict) -> str:
    latest = (actor.get("taggedBuilds") or {}).get("latest") or {}
    build = str(latest.get("buildNumber") or "").strip()
    if build and build.count(".") == 2:
        return build
    return CARD_VERSION


def _example_input(actor: dict) -> dict:
    raw = (actor.get("exampleRunInput") or {}).get("body") or "{}"
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = {}
    return parsed if isinstance(parsed, dict) else {}


def snapshot_from_actor(actor: dict) -> dict:
    stats = actor.get("stats") or {}
    return {
        "actor": f"{ACTOR_OWNER}/{ACTOR_NAME}",
        "actor_id": actor.get("id"),
        "name": actor.get("name"),
        "title": actor.get("title"),
        "username": actor.get("username"),
        "description": actor.get("description"),
        "categories": actor.get("categories") or [],
        "picture_url": actor.get("pictureUrl") or "",
        "store_url": ACTOR_PRODUCT_URL,
        "version": _latest_version(actor),
        "pricing": _current_pricing(actor),
        "example_input": _example_input(actor),
        "stats": {
            "total_runs": stats.get("totalRuns"),
            "total_users": stats.get("totalUsers"),
            "users_30d": stats.get("totalUsers30Days"),
        },
        "generated_at": _now(),
    }


def _input_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "searchUrls": {
                "type": "array",
                "items": {"type": "string", "format": "uri"},
                "maxItems": MAX_SEARCH_URLS,
                "default": [],
                "description": (
                    "Optional APEC search-result URLs on apec.fr (for example "
                    "https://www.apec.fr/candidat/recherche-emploi.html/emploi?motsCles=python&lieux=75). "
                    "Their keyword, location, contract, experience, sector, telework and salary query "
                    "parameters are preserved. When supplied, keyword, location and contractTypes are ignored."
                ),
            },
            "keyword": {
                "type": "string",
                "maxLength": MAX_KEYWORD_LEN,
                "default": DEFAULT_KEYWORD,
                "description": (
                    "French job title, role or skill, for example python, data engineer, directeur commercial "
                    "or cybersécurité. Empty or omitted falls back to python."
                ),
            },
            "location": {
                "type": "string",
                "maxLength": MAX_LOCATION_LEN,
                "default": "",
                "description": (
                    "Optional French city, department number or region, resolved with APEC's own location "
                    "suggestions. Empty searches all of France."
                ),
            },
            "contractTypes": {
                "type": "array",
                "items": {"type": "string", "enum": CONTRACT_TYPES},
                "uniqueItems": True,
                "maxItems": 10,
                "default": [],
                "description": "Optional contract filter; leave empty for all contract types.",
            },
            "includeDetails": {
                "type": "boolean",
                "default": False,
                "description": (
                    "Fetch each job's full description, candidate profile, company description, skills and "
                    "public recruiter identity. Defaults to false for fast summary responses."
                ),
            },
            "maxResults": {
                "type": "integer",
                "minimum": MIN_RESULTS,
                "maximum": MAX_RESULTS,
                "default": DEFAULT_MAX_RESULTS,
                "description": "Maximum unique jobs returned across all searches.",
            },
        },
        "additionalProperties": False,
        "required": [],
    }


def _search_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {
                "type": "array",
                "items": {
                    "type": "object",
                    "description": (
                        "One APEC job listing with fields id, reference, title, company, location, locations, "
                        "department, salary, salary_min_eur, salary_max_eur, currency, contract_type, "
                        "contract_type_id, experience_level_id, telework, telework_id, published_at, "
                        "first_published_at, updated_at, description, candidate_profile, company_description, "
                        "skills, skills_by_type, application_type, contact_name, contact_role, logo, "
                        "job_function_id, industry_id, positions, part_time, confidential, lead_score, url, "
                        "source, search and scraped_at."
                    ),
                },
            },
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
            "note": {"type": "string"},
        },
    }


def _summary_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {"type": "array", "items": {"type": "object"}},
            "summary": {
                "type": "object",
                "properties": {
                    "job_count": {"type": "integer"},
                    "company_count": {"type": "integer"},
                    "with_description_count": {"type": "integer"},
                    "with_location_count": {"type": "integer"},
                    "with_contract_type_count": {"type": "integer"},
                    "with_telework_count": {"type": "integer"},
                    "with_salary_count": {"type": "integer"},
                    "with_url_count": {"type": "integer"},
                    "salary_min_eur_lowest": {"type": ["number", "null"]},
                    "salary_max_eur_highest": {"type": ["number", "null"]},
                    "by_location": {"type": "object"},
                    "by_department": {"type": "object"},
                    "by_contract_type": {"type": "object"},
                    "by_telework": {"type": "object"},
                    "top_companies": {"type": "object"},
                    "note": {"type": "string"},
                },
            },
        },
    }


def _skills() -> list[dict]:
    return [
        {
            "id": SKILL_SEARCH_ID,
            "name": "Search APEC French executive jobs by keyword, location and contract type",
            "description": (
                "Read APEC, France's job board for cadres, and return one normalized row per unique job. Maps "
                "directly to the Apify Actor input schema: searchUrls (up to 20 APEC search-result URLs on "
                "apec.fr, preserving APEC query parameters), keyword (default python), location (French city, "
                "department or region resolved through APEC suggestions), contractTypes (CDI, CDD, STAGE, "
                "INTERIM, ALTERNANCE), includeDetails (default false; true fetches full advert text, candidate "
                "profile, company description, skills and public recruiter identity) and maxResults from 1 to "
                "1000 (default 10). Rows carry title, company, location, department, salary text and parsed "
                "annual EUR range, contract type, telework, publication dates, recruiter fields and listing URL."
            ),
            "tags": [
                "apec",
                "france",
                "french-jobs",
                "executive-jobs",
                "cadres",
                "jobs",
                "job-board",
                "apify",
                "job-search",
                "hiring",
            ],
            "examples": [
                "Search APEC for python jobs in Paris with details, maxResults 5",
                'Find "data engineer" jobs in Lyon with CDI, maxResults 25',
                '{"keyword": "cybersécurité", "location": "Toulouse", "contractTypes": ["CDI"], "includeDetails": true, "maxResults": 10}',
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
        {
            "id": SKILL_SUMMARY_ID,
            "name": "Summarize APEC job rows by company, location, department, contract and salary",
            "description": (
                "Run the same APEC search and return deterministic aggregates computed only from the returned "
                "rows: job count, distinct company count, description, location, contract type, telework, "
                "disclosed salary and URL coverage, lowest salary_min_eur and highest salary_max_eur among "
                "disclosed ranges, counts by location and department (top 15 each), contract type and telework "
                "label, and top companies (top 10). Counts are returned rows, not total APEC vacancies; "
                "undisclosed salaries are not inferred."
            ),
            "tags": [
                "apec",
                "france",
                "french-jobs",
                "salary",
                "hiring-trends",
                "statistics",
                "market-analysis",
                "companies",
                "contract-type",
                "telework",
            ],
            "examples": [
                "Summarize APEC salaries and contract types for data engineer jobs in Paris",
                "Breakdown of top companies and telework labels for CDI python jobs",
                '{"skill": "apec.jobs_summary", "keyword": "data engineer", "location": "Paris", "maxResults": 50}',
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
    ]


def build_card(snapshot: dict, base_url: str) -> dict:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    card = {
        "name": snapshot["title"],
        "description": snapshot["description"],
        "supportedInterfaces": [
            {"url": clean + A2A_PATH, "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}
        ],
        "provider": {"organization": PROVIDER_ORG, "url": PROVIDER_URL},
        "version": snapshot["version"],
        "documentationUrl": snapshot["store_url"],
        "capabilities": {"streaming": False, "pushNotifications": False, "extendedAgentCard": False},
        "defaultInputModes": ["application/json", "text/plain"],
        "defaultOutputModes": ["application/json", "text/plain"],
        "skills": _skills(),
    }
    if snapshot.get("picture_url"):
        card["iconUrl"] = snapshot["picture_url"]
    return card


def build_agents(snapshot: dict, base_url: str) -> list[dict]:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    input_schema = _input_schema()
    return [
        {
            "name": snapshot["title"],
            "description": snapshot["description"],
            "url": clean + A2A_PATH,
            "version": snapshot["version"],
            "capabilities": [
                {
                    "name": "search_jobs",
                    "description": (
                        "Search APEC French executive jobs by search URL or keyword, location and contract "
                        "type, and return normalized listing rows."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _search_output_schema(),
                },
                {
                    "name": "jobs_summary",
                    "description": (
                        "Aggregate returned APEC rows into company, location, department, contract type, "
                        "telework, disclosed salary and coverage counts."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _summary_output_schema(),
                },
            ],
            "authentication": {"type": "none"},
            "logo_url": snapshot.get("picture_url", ""),
            "agent_card_url": clean + "/.well-known/agent-card.json",
            "documentation_url": snapshot["store_url"],
        }
    ]


def _dump(path: pathlib.Path, payload) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _stable_snapshot(snapshot: dict) -> dict:
    data = copy.deepcopy(snapshot)
    data.pop("generated_at", None)
    data.pop("stats", None)
    return data


def _committed_base_url() -> str:
    if CARD_PATH.is_file():
        try:
            card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
            url = (card.get("supportedInterfaces") or [{}])[0].get("url") or ""
            if url.endswith(A2A_PATH):
                return url[: -len(A2A_PATH)]
        except ValueError:
            pass
    return os.environ.get("A2A_PUBLIC_URL") or DEFAULT_BASE_URL


def write_all(base_url: str | None = None) -> dict:
    base = (base_url or os.environ.get("A2A_PUBLIC_URL") or _committed_base_url()).rstrip("/")
    snapshot = snapshot_from_actor(fetch_actor())
    _dump(SNAPSHOT_PATH, snapshot)
    _dump(CARD_PATH, build_card(snapshot, base))
    _dump(AGENTS_PATH, build_agents(snapshot, base))
    return snapshot


def check(base_url: str | None = None) -> tuple[bool, str]:
    base = (base_url or _committed_base_url()).rstrip("/")
    live = snapshot_from_actor(fetch_actor())
    committed = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    agents = json.loads(AGENTS_PATH.read_text(encoding="utf-8"))

    problems = []
    if _stable_snapshot(live) != _stable_snapshot(committed):
        for key in sorted(set(_stable_snapshot(live)) | set(_stable_snapshot(committed))):
            if _stable_snapshot(live).get(key) != _stable_snapshot(committed).get(key):
                problems.append(f"snapshot field drift: {key}")
    if card != build_card(live, base):
        problems.append("agent-card.json does not match live Store metadata")
    if agents != build_agents(live, base):
        problems.append("agents.json does not match live Store metadata")
    if problems:
        return False, "FAILED: " + "; ".join(problems)
    return True, (
        f"ok: {live['title']} v{live['version']} matches the committed snapshot, "
        f"agent-card.json and agents.json (base {base})"
    )


def validate_card(card: dict) -> list[str]:
    errors = []
    for field in ("name", "description", "version"):
        if not isinstance(card.get(field), str) or not card[field].strip():
            errors.append(f"missing required field: {field}")
    interfaces = card.get("supportedInterfaces")
    if not isinstance(interfaces, list) or not interfaces:
        errors.append("supportedInterfaces must be a non-empty array")
    else:
        first = interfaces[0]
        if not isinstance(first, dict):
            errors.append("supportedInterfaces[0] must be an object")
        else:
            if not str(first.get("url", "")).startswith("https://"):
                errors.append("supportedInterfaces[0].url must be an https URL")
            if first.get("protocolBinding") != "JSONRPC":
                errors.append("supportedInterfaces[0].protocolBinding must be JSONRPC")
            if first.get("protocolVersion") != "1.0":
                errors.append("supportedInterfaces[0].protocolVersion must be 1.0")
    provider = card.get("provider")
    if not isinstance(provider, dict) or not provider.get("organization") or not provider.get("url"):
        errors.append("provider.organization and provider.url are required")
    caps = card.get("capabilities")
    if not isinstance(caps, dict) or not all(
        isinstance(caps.get(k), bool) for k in ("streaming", "pushNotifications", "extendedAgentCard")
    ):
        errors.append("capabilities must declare streaming, pushNotifications and extendedAgentCard booleans")
    for mode_field in ("defaultInputModes", "defaultOutputModes"):
        modes = card.get(mode_field)
        if not isinstance(modes, list) or not modes:
            errors.append(f"{mode_field} must be a non-empty array")
    skills = card.get("skills")
    if not isinstance(skills, list) or not skills:
        errors.append("skills must be a non-empty array")
    else:
        for idx, skill in enumerate(skills):
            if not isinstance(skill, dict):
                errors.append(f"skills[{idx}] must be an object")
                continue
            for key in ("id", "name", "description", "tags"):
                if not skill.get(key):
                    errors.append(f"skills[{idx}].{key} is required")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate A2A discovery files for APEC Jobs Scraper")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="regenerate the committed files from the live Store API")
    mode.add_argument("--check", action="store_true", help="verify the committed files match the live Store API")
    parser.add_argument(
        "--base-url", default=None, help="public deployment origin (default from agent-card.json or A2A_PUBLIC_URL)"
    )
    args = parser.parse_args(argv)

    if args.check:
        ok, message = check(args.base_url)
        print(message)
        return 0 if ok else 1

    snapshot = write_all(args.base_url)
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    errors = validate_card(card)
    if errors:
        print("generated card failed validation: " + "; ".join(errors))
        return 1
    print(
        f"wrote agent-card.json, agents.json and data/apec-jobs-scraper-actor.json for {snapshot['title']} "
        f"(v{snapshot['version']}, {len(card['skills'])} skills)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
