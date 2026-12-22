#!/usr/bin/env python3
"""A2A v1.0 Agent Card and JSON-RPC server for the APEC Jobs Scraper Apify Actor.

Serves the Agent-to-Agent discovery files and a working JSON-RPC 2.0 binding that
executes the public Apify Actor benthepythondev/apec-jobs-scraper and returns
APEC French executive job rows or deterministic job market summaries as A2A task artifacts.

Routes:
    GET  /.well-known/agent-card.json   A2A v1.0 AgentCard
    GET  /.well-known/agents.json       agents.json catalog (array of agents)
    POST /a2a                           A2A JSON-RPC 2.0 binding
    GET  /health                        health check
    GET  /                              endpoint index

Environment:
    APIFY_TOKEN          Apify API token used to run the Actor (required for searches)
    A2A_PUBLIC_URL       public origin for advertised URLs, e.g. https://agent.example.com
    APIFY_BASE_URL       override the Apify API base (default https://api.apify.com)
    A2A_ACTOR_ID         override the Actor id (default benthepythondev~apec-jobs-scraper)
    A2A_BEARER_TOKEN     when set, POST /a2a requires Authorization: Bearer <token>
    A2A_RUN_TIMEOUT      seconds to wait for an Actor run (default 240)
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import hmac
import json
import os
import pathlib
import re
import sys
import threading
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlparse
from urllib.request import Request, urlopen

ROOT = pathlib.Path(__file__).resolve().parent
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

PRODUCT_URL = "https://apify.com/benthepythondev/apec-jobs-scraper"
DEFAULT_ACTOR = "benthepythondev~apec-jobs-scraper"
DEFAULT_APIFY_BASE = "https://api.apify.com"
A2A_VERSION = "1.0"
MAX_BODY_BYTES = 1_000_000
MAX_TASKS = 500
MAX_DATASET_ITEMS = 1000
DEFAULT_MAX_RESULTS = 10
MIN_RESULTS = 1
MAX_RESULTS = 1000
MAX_SEARCH_URLS = 20
MAX_KEYWORD_LEN = 200
MAX_LOCATION_LEN = 100
DEFAULT_KEYWORD = "python"
CONTRACT_TYPES = ("CDI", "CDD", "STAGE", "INTERIM", "ALTERNANCE")

SKILL_SEARCH = "apec.search_jobs"
SKILL_SUMMARY = "apec.jobs_summary"
SKILL_IDS = (SKILL_SEARCH, SKILL_SUMMARY)

ALLOWED_INPUT_KEYS = (
    "searchUrls",
    "keyword",
    "location",
    "contractTypes",
    "includeDetails",
    "maxResults",
)

STOPWORD_TOKENS = {
    "apec",
    "france",
    "french",
    "jobs",
    "job",
    "public",
    "executive",
    "executives",
    "manager",
    "managers",
    "cadre",
    "cadres",
    "listing",
    "listings",
    "board",
    "boards",
    "the",
    "all",
    "new",
    "current",
    "open",
    "latest",
    "top",
    "best",
    "find",
    "search",
    "show",
    "get",
    "list",
    "fetch",
    "load",
    "download",
    "export",
    "collect",
    "scrape",
    "scraping",
    "a",
    "an",
    "this",
    "that",
    "these",
    "those",
    "and",
    "for",
    "at",
    "from",
    "on",
    "in",
    "of",
    "with",
    "page",
    "pages",
    "vacancies",
    "vacancy",
    "positions",
    "openings",
    "hiring",
    "full-time",
    "part-time",
    "contract",
    "remote",
    "telework",
}

TERMINAL_STATES = {
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_REJECTED",
}
TASK_STATES = {
    "TASK_STATE_SUBMITTED",
    "TASK_STATE_WORKING",
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_REJECTED",
    "TASK_STATE_INPUT_REQUIRED",
    "TASK_STATE_AUTH_REQUIRED",
}


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class A2AError(Exception):
    def __init__(self, code: int, message: str, reason: str = "", metadata: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.reason = reason
        self.metadata = metadata or {}


class InvalidParams(A2AError):
    def __init__(self, message: str, metadata: dict | None = None):
        super().__init__(-32602, message, "INVALID_PARAMS", metadata)


class ConfigError(Exception):
    pass


class ApifyRunError(Exception):
    pass


class TaskCanceled(Exception):
    def __init__(self, run_id: str = ""):
        super().__init__("task canceled")
        self.run_id = run_id


def _rpc_error(rpc_id, code: int, message: str, reason: str = "", metadata: dict | None = None) -> dict:
    err: dict = {"code": code, "message": message}
    if reason:
        err["data"] = [
            {
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": reason,
                "domain": "a2a-protocol.org",
                "metadata": metadata or {},
            }
        ]
    return {"jsonrpc": "2.0", "id": rpc_id, "error": err}


def _agent_message(text: str, task_id: str, context_id: str) -> dict:
    return {
        "messageId": uuid.uuid4().hex,
        "role": "ROLE_AGENT",
        "taskId": task_id,
        "contextId": context_id,
        "parts": [{"text": text, "mediaType": "text/plain"}],
    }


# ---- Input parsing ------------------------------------------------------------------------------------------------


def _maybe_json(text: str):
    text = (text or "").strip()
    if not text or text[0] not in "[{":
        return None
    try:
        return json.loads(text)
    except ValueError:
        return None


def _parse_text(text: str) -> dict:
    """Deterministically extract APEC search URLs, keyword, location, contracts and limits from plain text."""
    raw = text or ""
    low = raw.lower()
    out: dict = {}

    urls = re.findall(
        r"(?:https?://)?(?:[a-z0-9-]+\.)*apec\.fr(?:/[^\s\"',;)]*)?", raw, flags=re.I
    )
    search_urls: list[str] = []
    for url in urls:
        clean = url.strip().rstrip(".,);")
        if clean and not clean.startswith(("http://", "https://")):
            clean = "https://" + clean
        if clean and clean not in search_urls:
            search_urls.append(clean)
    if search_urls:
        out["searchUrls"] = search_urls[:MAX_SEARCH_URLS]

    quoted: list[str] = []
    quoted_location: str | None = None
    for match in re.finditer(r'"([^"\n]{1,200})"|\'([^\'\n]{1,200})\'', raw):
        value = " ".join((match.group(1) or match.group(2)).split())
        if not value or value.lower().startswith("http"):
            continue
        prefix = raw[max(0, match.start() - 12) : match.start()].lower()
        if re.search(r"\b(?:in|à|location\s*[:=])\s*$", prefix):
            if quoted_location is None:
                quoted_location = value
            continue
        quoted.append(value)

    keyword_text = ""
    explicit_keyword = re.search(
        r"(?:^|[;\n]|\s)keyword\s*[:=]\s*([^;\n]{1,200})", raw, flags=re.I
    )
    if explicit_keyword:
        keyword_text = " ".join(explicit_keyword.group(1).split()).lower()
    elif quoted:
        keyword_text = " ".join(quoted).lower()
    else:
        tokens: list[str] = []
        for match in re.finditer(
            r"\b([a-z0-9+#.-]{2,30})\s+(?:jobs?|vacanc(?:y|ies)|positions?|openings?)\b", low
        ):
            token = match.group(1).strip(".-")
            if token in STOPWORD_TOKENS:
                continue
            if token not in tokens:
                tokens.append(token)
        keyword_text = " ".join(tokens)
    if keyword_text:
        out["keyword"] = keyword_text[:MAX_KEYWORD_LEN]

    explicit_location = re.search(
        r"(?:^|[;\n]|\s)location\s*[:=]\s*([^;\n]{1,100})", raw, flags=re.I
    )
    location = ""
    if explicit_location:
        location = " ".join(explicit_location.group(1).split())
    elif quoted_location:
        location = quoted_location
    else:
        match = re.search(
            r"\b(?:in|à)\s+([A-ZÀ-Ÿ][A-Za-zÀ-ÿ'-]+(?:\s+[A-ZÀ-Ÿ][A-Za-zÀ-ÿ'-]+)?)", raw
        )
        if match:
            location = match.group(1)
    if location:
        out["location"] = location[:MAX_LOCATION_LEN]

    contracts: list[str] = []
    for token, value in (
        ("cdi", "CDI"),
        ("cdd", "CDD"),
        ("stage", "STAGE"),
        ("interim", "INTERIM"),
        ("alternance", "ALTERNANCE"),
    ):
        if re.search(rf"\b{token}\b", low) and value not in contracts:
            contracts.append(value)
    if contracts:
        out["contractTypes"] = contracts

    limit = re.search(r"(?:max(?:results)?|limit)\s*[:=]?\s*(\d{1,5})\b", low)
    if not limit:
        limit = re.search(r"\b(\d{1,5})\s+(?:jobs?|results|rows|records|listings?)\b", low)
    if limit:
        out["maxResults"] = int(limit.group(1))

    if re.search(r"\b(?:without|no|skip)\s+(?:job\s+)?details?\b|\b(?:include\s*)?details?\s+(?:off|false)\b", low):
        out["includeDetails"] = False
    elif re.search(
        r"\b(?:with|full|include|including)\s+(?:job\s+)?details?\b|\b(?:include\s*)?details?\s+(?:on|true)\b|\benrich(?:ed|ment)?\b",
        low,
    ):
        out["includeDetails"] = True
    return out


def _wants_summary(text: str) -> bool:
    low = (text or "").lower()
    keywords = (
        "summary",
        "summarize",
        "summarise",
        "statistics",
        "stats",
        "breakdown",
        "market summary",
        "jobs summary",
        "salary summary",
        "by location",
        "by contract",
        "by company",
        "by employer",
        "by telework",
        "by department",
        "top employers",
        "top companies",
        "contract type breakdown",
        "telework breakdown",
        "salary range",
        "average salary",
        "median salary",
        "how many jobs",
        "company count",
        "employer count",
        "who is hiring",
    )
    return any(k in low for k in keywords)


def parse_intent(message: dict) -> tuple[str, dict]:
    """Return (skill_id, raw_input) from an A2A Message."""
    data: dict = {}
    texts: list[str] = []
    for part in message.get("parts") or []:
        if not isinstance(part, dict):
            continue
        if isinstance(part.get("data"), dict):
            data.update(part["data"])
        elif isinstance(part.get("text"), str):
            texts.append(part["text"])
    text = " ".join(texts).strip()

    skill = data.pop("skill", None) or data.pop("skillId", None)
    if isinstance(data.get("arguments"), dict):
        args = dict(data.pop("arguments"))
        args.pop("skill", None)
        args.update({k: v for k, v in data.items() if k != "arguments"})
        data = args
    elif isinstance(data.get("input"), dict):
        args = dict(data.pop("input"))
        args.pop("skill", None)
        args.update({k: v for k, v in data.items() if k != "input"})
        data = args

    if text:
        parsed = _maybe_json(text)
        if isinstance(parsed, dict):
            if isinstance(parsed.get("skill"), str) and not skill:
                skill = parsed.pop("skill")
            merged = dict(parsed)
            merged.update(data)
            data = merged
        else:
            for key, value in _parse_text(text).items():
                data.setdefault(key, value)

    if skill is None:
        skill = SKILL_SUMMARY if (text and _wants_summary(text)) else SKILL_SEARCH
    if not isinstance(skill, str) or skill not in SKILL_IDS:
        raise InvalidParams(
            f"unknown skill: {skill!r}; supported skills: {', '.join(SKILL_IDS)}",
            {"skill": str(skill)},
        )
    return skill, data


def _string_list(value, field: str, max_items: int, max_len: int) -> list[str]:
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, list):
        raise InvalidParams(f"{field} must be an array of strings", {"field": field})
    if len(value) > max_items:
        raise InvalidParams(f"{field} supports at most {max_items} entries", {"field": field})
    items = []
    for entry in value:
        if not isinstance(entry, str):
            raise InvalidParams(f"{field} entries must be strings", {"field": field})
        text = " ".join(entry.split())
        if not text:
            continue
        if len(text) > max_len or any(ord(ch) < 32 for ch in text):
            raise InvalidParams(f"{field} entries must be 1 to {max_len} printable characters", {"field": field})
        items.append(text)
    return items


def _valid_apec_url(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    return parsed.scheme in ("http", "https") and (host == "apec.fr" or host.endswith(".apec.fr"))


def build_actor_input(raw: dict) -> dict:
    if not isinstance(raw, dict):
        raise InvalidParams("input must be a JSON object")
    unknown = [k for k in raw if k not in ALLOWED_INPUT_KEYS]
    if unknown:
        raise InvalidParams(
            f"unknown input field(s): {', '.join(sorted(map(str, unknown)))}",
            {"allowed": list(ALLOWED_INPUT_KEYS)},
        )

    search_urls = _string_list(raw.get("searchUrls", []), "searchUrls", MAX_SEARCH_URLS, 500)
    for url in search_urls:
        if not _valid_apec_url(url):
            raise InvalidParams("searchUrls entries must be http(s) URLs on apec.fr", {"field": "searchUrls"})

    keyword = raw.get("keyword", DEFAULT_KEYWORD)
    if keyword is None:
        keyword = DEFAULT_KEYWORD
    if not isinstance(keyword, str):
        raise InvalidParams("keyword must be a string", {"field": "keyword"})
    if any(ord(ch) < 32 for ch in keyword):
        raise InvalidParams("keyword must be a single-line string", {"field": "keyword"})
    keyword = " ".join(keyword.split())
    if len(keyword) > MAX_KEYWORD_LEN:
        raise InvalidParams(f"keyword must be at most {MAX_KEYWORD_LEN} characters", {"field": "keyword"})
    if not keyword:
        keyword = DEFAULT_KEYWORD

    location = raw.get("location", "")
    if location is None:
        location = ""
    if not isinstance(location, str):
        raise InvalidParams("location must be a string", {"field": "location"})
    if any(ord(ch) < 32 for ch in location):
        raise InvalidParams("location must be a single-line string", {"field": "location"})
    location = " ".join(location.split())
    if len(location) > MAX_LOCATION_LEN:
        raise InvalidParams(f"location must be at most {MAX_LOCATION_LEN} characters", {"field": "location"})

    raw_contracts = raw.get("contractTypes", [])
    if raw_contracts is None:
        raw_contracts = []
    contracts = _string_list(raw_contracts, "contractTypes", 10, 20)
    normalized: list[str] = []
    for value in contracts:
        upper = value.upper()
        if upper not in CONTRACT_TYPES:
            raise InvalidParams(
                f"contractTypes entries must be one of: {', '.join(CONTRACT_TYPES)}",
                {"field": "contractTypes"},
            )
        if upper not in normalized:
            normalized.append(upper)

    include_details = raw.get("includeDetails", False)
    if include_details is None:
        include_details = False
    if not isinstance(include_details, bool):
        raise InvalidParams("includeDetails must be a boolean", {"field": "includeDetails"})

    max_results = raw.get("maxResults", DEFAULT_MAX_RESULTS)
    if max_results is None:
        max_results = DEFAULT_MAX_RESULTS
    if isinstance(max_results, str) and max_results.strip().isdigit():
        max_results = int(max_results.strip())
    if isinstance(max_results, bool) or not isinstance(max_results, int):
        raise InvalidParams("maxResults must be an integer from 1 to 1000", {"field": "maxResults"})
    if max_results < MIN_RESULTS or max_results > MAX_RESULTS:
        raise InvalidParams("maxResults must be between 1 and 1000", {"field": "maxResults"})

    return {
        "searchUrls": search_urls,
        "keyword": keyword,
        "location": location,
        "contractTypes": normalized,
        "includeDetails": include_details,
        "maxResults": max_results,
    }


# ---- Deterministic aggregation over returned rows ------------------------------------------------------------------


def _job_rows(items: list) -> list[dict]:
    """Keep only real job rows; drop non-dict entries and the empty-run marker row."""
    rows = []
    for row in items:
        if not isinstance(row, dict):
            continue
        if row.get("status") == "no_results":
            continue
        if not str(row.get("title") or "").strip() and not str(row.get("url") or "").strip():
            continue
        rows.append(row)
    return rows


def _label(row: dict, key: str) -> str:
    value = row.get(key)
    if value is None:
        return "unknown"
    text = str(value).strip()
    return text or "unknown"


def _counts(counter: Counter, limit: int | None = None) -> dict:
    ordered = sorted(counter.items(), key=lambda kv: (-kv[1], kv[0]))
    if limit is not None:
        ordered = ordered[:limit]
    return dict(ordered)


def _num(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def summarize_jobs(items: list) -> dict:
    rows = _job_rows(items)
    companies: Counter = Counter()
    locations: Counter = Counter()
    departments: Counter = Counter()
    contract_types: Counter = Counter()
    telework_labels: Counter = Counter()
    with_description = 0
    with_location = 0
    with_contract_type = 0
    with_telework = 0
    with_salary = 0
    with_url = 0
    salary_mins = []
    salary_maxs = []

    for row in rows:
        company = str(row.get("company") or "").strip()
        if company:
            companies[company] += 1
        location = str(row.get("location") or "").strip()
        locations[_label(row, "location")] += 1
        departments[_label(row, "department")] += 1
        if location:
            with_location += 1
        contract_type = str(row.get("contract_type") or "").strip()
        contract_types[_label(row, "contract_type")] += 1
        if contract_type:
            with_contract_type += 1
        telework = str(row.get("telework") or "").strip()
        telework_labels[_label(row, "telework")] += 1
        if telework:
            with_telework += 1
        salary_min = _num(row.get("salary_min_eur"))
        salary_max = _num(row.get("salary_max_eur"))
        if salary_min is not None:
            salary_mins.append(salary_min)
        if salary_max is not None:
            salary_maxs.append(salary_max)
        if str(row.get("salary") or "").strip() or salary_min is not None or salary_max is not None:
            with_salary += 1
        if str(row.get("description") or "").strip():
            with_description += 1
        if str(row.get("url") or "").strip():
            with_url += 1

    return {
        "job_count": len(rows),
        "company_count": len(companies),
        "with_description_count": with_description,
        "with_location_count": with_location,
        "with_contract_type_count": with_contract_type,
        "with_telework_count": with_telework,
        "with_salary_count": with_salary,
        "with_url_count": with_url,
        "salary_min_eur_lowest": min(salary_mins) if salary_mins else None,
        "salary_max_eur_highest": max(salary_maxs) if salary_maxs else None,
        "by_location": _counts(locations, 15),
        "by_department": _counts(departments, 15),
        "by_contract_type": _counts(contract_types),
        "by_telework": _counts(telework_labels),
        "top_companies": _counts(companies, 10),
        "note": (
            "Computed only from the rows returned by the APEC Jobs Scraper run for the supplied filters; no "
            "figure is estimated or invented. Counts are returned rows, not a count of all APEC vacancies or "
            "the whole French job market. Salary figures come only from the salary_min_eur and salary_max_eur "
            "values parsed from listings that disclose pay; undisclosed salaries are not inferred. Rows may "
            "include a public recruiter name and role (contact_name, contact_role), which are personal data "
            "under GDPR."
        ),
    }


# ---- Apify API client ----------------------------------------------------------------------------------------------


class ApifyClient:
    def __init__(
        self,
        token: str | None = None,
        base_url: str | None = None,
        actor: str | None = None,
        timeout: float | None = None,
        poll_interval: float = 1.0,
    ):
        self.token = (token if token is not None else os.environ.get("APIFY_TOKEN", "")).strip()
        self.base_url = (base_url or os.environ.get("APIFY_BASE_URL") or DEFAULT_APIFY_BASE).rstrip("/")
        self.actor = actor or os.environ.get("A2A_ACTOR_ID") or DEFAULT_ACTOR
        if timeout is None:
            try:
                timeout = float(os.environ.get("A2A_RUN_TIMEOUT", "240"))
            except ValueError:
                timeout = 240.0
        self.timeout = timeout
        self.poll_interval = poll_interval

    def _request(self, method: str, path: str, payload: dict | None = None) -> dict:
        if not self.token:
            raise ConfigError(
                "APIFY_TOKEN is not set on the server; add it to the environment and restart so the agent can run the Actor."
            )
        query = urlencode({"token": self.token})
        url = f"{self.base_url}{path}?{query}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Accept": "application/json", "User-Agent": "apec-a2a/1.0"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = Request(url, data=data, method=method, headers=headers)
        try:
            with urlopen(request, timeout=30) as response:
                body = response.read()
        except HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")[:300]
            except Exception:
                pass
            raise ApifyRunError(f"Apify API returned HTTP {exc.code}: {detail or exc.reason}") from None
        except (URLError, TimeoutError, OSError) as exc:
            raise ApifyRunError(f"Apify API request failed: {exc}") from None
        try:
            return json.loads(body.decode("utf-8"))
        except ValueError:
            raise ApifyRunError("Apify API returned a non-JSON response") from None

    def start_run(self, actor_input: dict) -> dict:
        result = self._request("POST", f"/v2/acts/{quote(self.actor, safe='~')}/runs", actor_input)
        data = result.get("data") if isinstance(result, dict) else None
        if not isinstance(data, dict) or not data.get("id"):
            raise ApifyRunError("Apify API did not return a run object")
        return data

    def get_run(self, run_id: str) -> dict:
        result = self._request("GET", f"/v2/actor-runs/{quote(run_id)}")
        return result.get("data") or {}

    def abort_run(self, run_id: str) -> dict:
        result = self._request("POST", f"/v2/actor-runs/{quote(run_id)}/abort")
        return result.get("data") or {}

    def dataset_items(self, dataset_id: str, limit: int = 1000) -> list:
        query = urlencode({"token": self.token, "clean": "true", "limit": str(limit)})
        url = f"{self.base_url}/v2/datasets/{quote(dataset_id)}/items?{query}"
        request = Request(
            url,
            method="GET",
            headers={"Accept": "application/json", "User-Agent": "apec-a2a/1.0"},
        )
        try:
            with urlopen(request, timeout=60) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            raise ApifyRunError(f"Apify dataset request returned HTTP {exc.code}") from None
        except (URLError, TimeoutError, OSError, ValueError) as exc:
            raise ApifyRunError(f"Apify dataset request failed: {exc}") from None
        return payload if isinstance(payload, list) else []

    def run_and_collect(
        self, actor_input: dict, cancel_event: threading.Event | None = None, on_run=None
    ) -> tuple[dict, list]:
        run = self.start_run(actor_input)
        run_id = run["id"]
        if on_run:
            on_run(run)
        deadline = time.time() + self.timeout
        while True:
            if cancel_event is not None and cancel_event.is_set():
                try:
                    self.abort_run(run_id)
                except Exception:
                    pass
                raise TaskCanceled(run_id)
            status = run.get("status")
            if status == "SUCCEEDED":
                break
            if status in {"FAILED", "ABORTED", "TIMED-OUT"}:
                detail = str(run.get("statusMessage") or status)
                raise ApifyRunError(f"Actor run {run_id} ended with {status}: {detail}")
            if time.time() > deadline:
                try:
                    self.abort_run(run_id)
                except Exception:
                    pass
                raise ApifyRunError(f"Actor run {run_id} did not finish within {int(self.timeout)} seconds")
            time.sleep(self.poll_interval)
            run = self.get_run(run_id)
        dataset_id = run.get("defaultDatasetId")
        if not dataset_id:
            raise ApifyRunError(f"Actor run {run_id} succeeded without a default dataset")
        items = self.dataset_items(dataset_id, limit=MAX_DATASET_ITEMS)
        return run, items


# ---- In-memory task store ------------------------------------------------------------------------------------------


class TaskStore:
    def __init__(self, max_tasks: int = MAX_TASKS):
        self._lock = threading.Lock()
        self._tasks: dict[str, dict] = {}
        self._order: list[str] = []
        self._events: dict[str, threading.Event] = {}
        self._runs: dict[str, str] = {}
        self.max_tasks = max_tasks

    def create(self, context_id: str, message: dict) -> tuple[dict, threading.Event]:
        now = _now()
        task_id = uuid.uuid4().hex
        task = {
            "id": task_id,
            "contextId": context_id,
            "status": {"state": "TASK_STATE_SUBMITTED", "timestamp": now},
            "history": [message],
            "artifacts": [],
        }
        event = threading.Event()
        with self._lock:
            self._tasks[task_id] = task
            self._order.append(task_id)
            self._events[task_id] = event
            while len(self._order) > self.max_tasks:
                old = self._order.pop(0)
                self._tasks.pop(old, None)
                self._events.pop(old, None)
                self._runs.pop(old, None)
        return self._copy(task), event

    def _copy(self, task: dict) -> dict:
        return copy.deepcopy(task)

    def get(self, task_id: str) -> dict | None:
        with self._lock:
            task = self._tasks.get(task_id)
            return self._copy(task) if task else None

    def event(self, task_id: str) -> threading.Event | None:
        with self._lock:
            return self._events.get(task_id)

    def set_run(self, task_id: str, run_id: str) -> None:
        with self._lock:
            self._runs[task_id] = run_id

    def set_state(
        self,
        task_id: str,
        state: str,
        message: dict | None = None,
        artifacts: list | None = None,
        record_history: bool = False,
    ) -> None:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task:
                return
            if task["status"]["state"] in TERMINAL_STATES:
                return
            task["status"]["state"] = state
            task["status"]["timestamp"] = _now()
            if message is not None:
                task["status"]["message"] = message
                if record_history:
                    task["history"].append(message)
            if artifacts is not None:
                task["artifacts"] = artifacts

    def fail(self, task_id: str, text: str) -> None:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task or task["status"]["state"] in TERMINAL_STATES:
                return
            message = _agent_message(text, task_id, task["contextId"])
            task["status"]["state"] = "TASK_STATE_FAILED"
            task["status"]["timestamp"] = _now()
            task["status"]["message"] = message
            task["history"].append(message)

    def cancel(self, task_id: str) -> tuple[dict | None, bool]:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task:
                return None, False
            if task["status"]["state"] in TERMINAL_STATES:
                return self._copy(task), False
            event = self._events.get(task_id)
            if event is not None:
                event.set()
            message = _agent_message("Task canceled by the client.", task_id, task["contextId"])
            task["status"]["state"] = "TASK_STATE_CANCELED"
            task["status"]["timestamp"] = _now()
            task["status"]["message"] = message
            task["history"].append(message)
            return self._copy(task), True

    def list_tasks(
        self,
        context_id: str | None,
        status: str | None,
        page_size: int,
        offset: int,
        history_length: int | None,
        include_artifacts: bool,
    ) -> dict:
        with self._lock:
            tasks = [copy.deepcopy(t) for t in self._tasks.values()]
        tasks.sort(key=lambda t: t["status"].get("timestamp") or "", reverse=True)
        if context_id:
            tasks = [t for t in tasks if t.get("contextId") == context_id]
        if status:
            tasks = [t for t in tasks if t["status"].get("state") == status]
        total = len(tasks)
        page = tasks[offset : offset + page_size]
        rendered = []
        for task in page:
            if history_length is not None:
                if history_length <= 0:
                    task.pop("history", None)
                else:
                    task["history"] = (task.get("history") or [])[-history_length:]
            if not include_artifacts:
                task.pop("artifacts", None)
            rendered.append(task)
        next_offset = offset + page_size
        token = ""
        if next_offset < total:
            import base64

            token = base64.urlsafe_b64encode(str(next_offset).encode()).decode().rstrip("=")
        return {"tasks": rendered, "nextPageToken": token, "pageSize": page_size, "totalSize": total}


# ---- A2A service ---------------------------------------------------------------------------------------------------


class A2AService:
    def __init__(self, card_template: dict, agents_template: list, client: ApifyClient, store: TaskStore):
        self.card_template = card_template
        self.agents_template = agents_template
        self.client = client
        self.store = store
        self.public_url = ""
        self.bearer_token = ""

    def card_for(self, origin: str) -> dict:
        card = copy.deepcopy(self.card_template)
        interfaces = card.get("supportedInterfaces") or []
        if interfaces:
            interfaces[0]["url"] = origin.rstrip("/") + "/a2a"
        if self.bearer_token:
            card["securitySchemes"] = {
                "bearerAuth": {"httpAuthSecurityScheme": {"scheme": "Bearer"}}
            }
            card["securityRequirements"] = [{"schemes": {"bearerAuth": {"list": []}}}]
        return card

    def agents_for(self, origin: str) -> list:
        clean = origin.rstrip("/")
        catalog = copy.deepcopy(self.agents_template)
        for agent in catalog:
            agent["url"] = clean + "/a2a"
            if "agent_card_url" in agent:
                agent["agent_card_url"] = clean + "/.well-known/agent-card.json"
            if self.bearer_token:
                agent["authentication"] = {"type": "bearer", "header": "Authorization", "scheme": "Bearer"}
        return catalog

    def execute(self, task_id: str, context_id: str, skill: str, actor_input: dict, event: threading.Event) -> None:
        self.store.set_state(
            task_id,
            "TASK_STATE_WORKING",
            _agent_message("Running APEC Jobs Scraper on Apify for the requested French job search.", task_id, context_id),
        )
        try:
            run, items = self.client.run_and_collect(
                actor_input, cancel_event=event, on_run=lambda r: self.store.set_run(task_id, r.get("id", ""))
            )
        except TaskCanceled:
            return
        except ConfigError as exc:
            self.store.fail(task_id, str(exc))
            return
        except ApifyRunError as exc:
            self.store.fail(task_id, f"The APEC Jobs Scraper run failed: {exc}")
            return
        except Exception as exc:  # keep the task machine-readable on unexpected errors
            self.store.fail(task_id, f"Unexpected server error: {exc}")
            return

        if event.is_set():
            return

        jobs = _job_rows(items)
        payload = {
            "skill": skill,
            "input": actor_input,
            "count": len(jobs),
            "items": jobs,
            "runId": run.get("id"),
            "datasetId": run.get("defaultDatasetId"),
            "source": PRODUCT_URL,
        }
        if not jobs:
            run_message = str(run.get("statusMessage") or "").strip()
            if run_message:
                payload["note"] = run_message
        if skill == SKILL_SUMMARY:
            summary = summarize_jobs(jobs)
            payload["summary"] = summary
            text = _summary_text(summary, actor_input)
        else:
            text = _jobs_text(len(jobs), actor_input)
        artifact = {
            "artifactId": uuid.uuid4().hex,
            "name": "apec-jobs" if skill == SKILL_SEARCH else "apec-jobs-summary",
            "description": (
                "APEC French executive job rows returned by the APEC Jobs Scraper Apify Actor."
                if skill == SKILL_SEARCH
                else "Deterministic job market aggregates computed from the returned APEC job rows."
            ),
            "parts": [
                {"data": payload, "mediaType": "application/json"},
                {"text": text, "mediaType": "text/plain"},
            ],
            "metadata": {
                "provider": "benthepythondev",
                "actor": self.client.actor.replace("~", "/"),
                "product_url": PRODUCT_URL,
                "run_id": run.get("id"),
                "dataset_id": run.get("defaultDatasetId"),
            },
        }
        message = _agent_message(text, task_id, context_id)
        self.store.set_state(task_id, "TASK_STATE_COMPLETED", message, artifacts=[artifact], record_history=True)

    def handle_rpc(self, request: dict, headers: dict) -> dict | None:
        if not isinstance(request, dict):
            raise A2AError(-32600, "Request payload validation error", "INVALID_REQUEST")
        rpc_id = request.get("id")
        if request.get("jsonrpc") != "2.0":
            return _rpc_error(rpc_id, -32600, "Request payload validation error", "INVALID_REQUEST")
        method = request.get("method")
        if not isinstance(method, str) or not method:
            return _rpc_error(rpc_id, -32600, "Request payload validation error", "INVALID_REQUEST")
        params = request.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return _rpc_error(rpc_id, -32602, "Invalid parameters", "INVALID_PARAMS")

        version = (headers.get("A2A-Version") or headers.get("a2a-version") or "").strip()
        if version and version not in (A2A_VERSION, A2A_VERSION + ".0", "1"):
            return _rpc_error(
                rpc_id,
                -32009,
                f"Unsupported A2A protocol version: {version}",
                "VERSION_NOT_SUPPORTED",
                {"version": version},
            )

        try:
            result = self.dispatch(method, params)
        except A2AError as exc:
            return _rpc_error(rpc_id, exc.code, exc.message, exc.reason, exc.metadata)
        except Exception as exc:
            return _rpc_error(rpc_id, -32603, "Internal error", "INTERNAL_ERROR", {"detail": str(exc)})

        if "id" not in request:
            return None
        return {"jsonrpc": "2.0", "id": rpc_id, "result": result}

    def dispatch(self, method: str, params: dict):
        if method == "SendMessage":
            return self.send_message(params)
        if method == "GetTask":
            return self.get_task(params)
        if method == "ListTasks":
            return self.list_tasks(params)
        if method == "CancelTask":
            return self.cancel_task(params)
        if method in ("SendStreamingMessage", "SubscribeToTask", "GetExtendedAgentCard"):
            raise A2AError(
                -32004,
                f"{method} is not supported by this agent (streaming and extended cards are disabled)",
                "UNSUPPORTED_OPERATION",
            )
        if method in (
            "CreateTaskPushNotificationConfig",
            "GetTaskPushNotificationConfig",
            "ListTaskPushNotificationConfigs",
            "DeleteTaskPushNotificationConfig",
        ):
            raise A2AError(-32003, "Push notifications are not supported by this agent", "PUSH_NOTIFICATION_NOT_SUPPORTED")
        raise A2AError(-32601, f"Method not found: {method}", "METHOD_NOT_FOUND")

    def send_message(self, params: dict) -> dict:
        message = params.get("message")
        if not isinstance(message, dict):
            raise InvalidParams("message is required", {"field": "message"})
        message_id = message.get("messageId")
        if not isinstance(message_id, str) or not message_id.strip():
            raise InvalidParams("message.messageId is required", {"field": "message.messageId"})
        role = message.get("role")
        if not isinstance(role, str) or role.lower() not in ("role_user", "user"):
            raise InvalidParams("message.role must be ROLE_USER", {"field": "message.role"})
        parts = message.get("parts")
        if not isinstance(parts, list) or not parts:
            raise InvalidParams("message.parts must be a non-empty array", {"field": "message.parts"})
        for idx, part in enumerate(parts):
            if not isinstance(part, dict) or not any(k in part for k in ("text", "raw", "url", "data")):
                raise InvalidParams(
                    f"message.parts[{idx}] must contain text, raw, url or data",
                    {"field": f"message.parts[{idx}]"},
                )

        skill, raw_input = parse_intent(message)
        actor_input = build_actor_input(raw_input)

        context_id = message.get("contextId") or uuid.uuid4().hex
        user_message = {
            "messageId": message_id,
            "role": "ROLE_USER",
            "contextId": context_id,
            "parts": parts,
        }
        if message.get("taskId"):
            user_message["taskId"] = message["taskId"]
        task, event = self.store.create(context_id, user_message)
        configuration = params.get("configuration") or {}
        if not isinstance(configuration, dict):
            raise InvalidParams("configuration must be an object", {"field": "configuration"})
        return_immediately = bool(configuration.get("returnImmediately"))

        if return_immediately:
            thread = threading.Thread(
                target=self.execute, args=(task["id"], context_id, skill, actor_input, event), daemon=True
            )
            thread.start()
            return {"task": task}

        self.execute(task["id"], context_id, skill, actor_input, event)
        return {"task": self.store.get(task["id"]) or task}

    def get_task(self, params: dict) -> dict:
        task_id = params.get("id")
        if not isinstance(task_id, str) or not task_id:
            raise InvalidParams("id is required", {"field": "id"})
        task = self.store.get(task_id)
        if not task:
            raise A2AError(-32001, "Task not found", "TASK_NOT_FOUND", {"taskId": task_id})
        history_length = params.get("historyLength")
        if history_length is not None:
            if isinstance(history_length, bool) or not isinstance(history_length, int) or history_length < 0:
                raise InvalidParams("historyLength must be a non-negative integer", {"field": "historyLength"})
            if history_length == 0:
                task.pop("history", None)
            else:
                task["history"] = (task.get("history") or [])[-history_length:]
        return task

    def list_tasks(self, params: dict) -> dict:
        context_id = params.get("contextId")
        if context_id is not None and not isinstance(context_id, str):
            raise InvalidParams("contextId must be a string", {"field": "contextId"})
        status = params.get("status")
        if status is not None and (not isinstance(status, str) or status not in TASK_STATES):
            raise InvalidParams("status must be a valid TaskState name", {"field": "status"})
        page_size = params.get("pageSize", 20)
        if isinstance(page_size, bool) or not isinstance(page_size, int) or page_size < 1 or page_size > 100:
            raise InvalidParams("pageSize must be an integer from 1 to 100", {"field": "pageSize"})
        page_token = params.get("pageToken") or ""
        offset = 0
        if page_token:
            try:
                import base64

                padded = page_token + "=" * (-len(page_token) % 4)
                offset = int(base64.urlsafe_b64decode(padded.encode()).decode())
            except Exception:
                raise InvalidParams("pageToken is invalid", {"field": "pageToken"}) from None
            if offset < 0:
                raise InvalidParams("pageToken is invalid", {"field": "pageToken"})
        history_length = params.get("historyLength")
        if history_length is not None and (
            isinstance(history_length, bool) or not isinstance(history_length, int) or history_length < 0
        ):
            raise InvalidParams("historyLength must be a non-negative integer", {"field": "historyLength"})
        include_artifacts = bool(params.get("includeArtifacts", False))
        return self.store.list_tasks(context_id, status, page_size, offset, history_length, include_artifacts)

    def cancel_task(self, params: dict) -> dict:
        task_id = params.get("id")
        if not isinstance(task_id, str) or not task_id:
            raise InvalidParams("id is required", {"field": "id"})
        task, ok = self.store.cancel(task_id)
        if task is None:
            raise A2AError(-32001, "Task not found", "TASK_NOT_FOUND", {"taskId": task_id})
        if not ok:
            raise A2AError(-32002, "Task is not cancelable", "TASK_NOT_CANCELABLE", {"taskId": task_id})
        return task


def _params_text(actor_input: dict) -> str:
    parts: list[str] = []
    if actor_input.get("searchUrls"):
        parts.append("searchUrls: " + ", ".join(actor_input["searchUrls"]))
    else:
        parts.append("keyword: " + str(actor_input.get("keyword") or ""))
        if actor_input.get("location"):
            parts.append("location: " + str(actor_input["location"]))
        if actor_input.get("contractTypes"):
            parts.append("contractTypes: " + ", ".join(actor_input["contractTypes"]))
    if actor_input.get("includeDetails"):
        parts.append("includeDetails: true")
    parts.append(f"maxResults: {actor_input.get('maxResults')}")
    return "; ".join(parts)


def _jobs_text(count: int, actor_input: dict) -> str:
    if count == 0:
        return (
            f"APEC Jobs Scraper returned no job rows for {_params_text(actor_input)}. "
            "APEC may have no jobs matching these filters right now, or APEC's DataDome check may have blocked "
            "the run; read the Actor run status message, widen the filters or try again. "
            f"Actor page: {PRODUCT_URL}"
        )
    return (
        f"APEC Jobs Scraper returned {count} job row(s) for {_params_text(actor_input)}. "
        f"Rows are in the task artifact as JSON. Actor page: {PRODUCT_URL}"
    )


def _summary_text(summary: dict, actor_input: dict) -> str:
    if not summary.get("job_count"):
        return (
            f"No APEC job rows were returned for {_params_text(actor_input)}, so there is nothing to summarize. "
            "APEC may have no jobs matching these filters right now, or APEC's DataDome check may have blocked "
            f"the run; widen the filters or try again. Actor page: {PRODUCT_URL}"
        )
    parts = [f"Summary of {summary['job_count']} APEC job row(s) for {_params_text(actor_input)}."]
    parts.append(
        f"Companies: {summary['company_count']} distinct; rows with a location: {summary['with_location_count']}; "
        f"rows with a contract type: {summary['with_contract_type_count']}; rows with telework information: "
        f"{summary['with_telework_count']}; rows with disclosed salary: {summary['with_salary_count']}; rows with "
        f"a description: {summary['with_description_count']}."
    )
    if summary.get("salary_min_eur_lowest") is not None or summary.get("salary_max_eur_highest") is not None:
        parts.append(
            "Disclosed salary bounds across returned rows: lowest minimum "
            f"{summary.get('salary_min_eur_lowest')} EUR, highest maximum {summary.get('salary_max_eur_highest')} EUR."
        )
    locations = summary.get("by_location") or {}
    if locations:
        parts.append("By location: " + ", ".join(f"{name} ({count})" for name, count in locations.items()) + ".")
    contracts = summary.get("by_contract_type") or {}
    if contracts:
        parts.append("By contract type: " + ", ".join(f"{name} ({count})" for name, count in contracts.items()) + ".")
    telework = summary.get("by_telework") or {}
    if telework:
        parts.append("By telework: " + ", ".join(f"{name} ({count})" for name, count in telework.items()) + ".")
    companies = summary.get("top_companies") or {}
    if companies:
        parts.append("Top companies: " + ", ".join(f"{name} ({count})" for name, count in companies.items()) + ".")
    parts.append("Counts are returned rows, not total APEC vacancies.")
    parts.append(f"Actor page: {PRODUCT_URL}")
    return " ".join(parts)


# ---- HTTP layer ----------------------------------------------------------------------------------------------------


class A2AHandler(BaseHTTPRequestHandler):
    server_version = "ApecA2AServer/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # never log request paths that could carry tokens
        status = args[1] if len(args) > 1 else ""
        sys.stderr.write(f"[apec-a2a] {self.command} {status}\n")

    def _cors(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization, A2A-Version, A2A-Extensions")

    def _send_json(self, status: int, payload, extra_headers: dict | None = None) -> None:
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self._cors()
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _origin(self) -> str:
        public = (self.server.a2a.public_url or "").strip() if hasattr(self.server, "a2a") else ""
        if public:
            return public.rstrip("/")
        host = self.headers.get("Host") or "127.0.0.1"
        proto = self.headers.get("X-Forwarded-Proto") or (
            "http" if host.startswith(("127.0.0.1", "localhost", "[::1]")) else "https"
        )
        return f"{proto}://{host}"

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self._cors()
        self.end_headers()

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        path = urlparse(self.path).path
        service: A2AService = self.server.a2a
        if path in ("/.well-known/agent-card.json", "/agent-card.json"):
            card = service.card_for(self._origin())
            body = json.dumps(card, ensure_ascii=False, sort_keys=True).encode("utf-8")
            etag = '"' + hashlib.sha256(body).hexdigest()[:32] + '"'
            if self.headers.get("If-None-Match") == etag:
                self.send_response(304)
                self.send_header("ETag", etag)
                self.send_header("Cache-Control", "public, max-age=3600")
                self._cors()
                self.end_headers()
                return
            self._send_json(200, card, {"Cache-Control": "public, max-age=3600", "ETag": etag})
            return
        if path in ("/.well-known/agents.json", "/agents.json"):
            catalog = service.agents_for(self._origin())
            self._send_json(200, catalog, {"Cache-Control": "public, max-age=3600"})
            return
        if path == "/health":
            self._send_json(200, {"status": "healthy", "service": "apec-a2a", "a2a_version": A2A_VERSION})
            return
        if path in ("/", ""):
            origin = self._origin()
            self._send_json(
                200,
                {
                    "name": "APEC Jobs Scraper A2A agent",
                    "protocol": "A2A 1.0 (JSON-RPC 2.0 binding)",
                    "agent_card": origin + "/.well-known/agent-card.json",
                    "agents_catalog": origin + "/.well-known/agents.json",
                    "rpc_endpoint": origin + "/a2a",
                    "product_url": PRODUCT_URL,
                },
            )
            return
        if path == "/a2a":
            self._send_json(405, {"error": "method_not_allowed", "detail": "POST JSON-RPC 2.0 to /a2a"})
            return
        self._send_json(404, {"error": "not_found"})

    def do_POST(self):
        path = urlparse(self.path).path
        if path not in ("/a2a", "/"):
            self._send_json(404, {"error": "not_found"})
            return
        service: A2AService = self.server.a2a
        token = service.bearer_token
        if token:
            header = self.headers.get("Authorization") or ""
            expected = "Bearer " + token
            if not hmac.compare_digest(header.encode(), expected.encode()):
                self._send_json(
                    401, {"error": "unauthorized", "detail": "Bearer token required"}, {"WWW-Authenticate": "Bearer"}
                )
                return
        length_header = self.headers.get("Content-Length") or "0"
        try:
            length = int(length_header)
        except ValueError:
            length = -1
        if length < 0 or length > MAX_BODY_BYTES:
            self._send_json(413 if length > MAX_BODY_BYTES else 400, {"error": "invalid_body"})
            return
        raw = self.rfile.read(length) if length else b""
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else None
        except (ValueError, UnicodeDecodeError):
            self._send_json(200, _rpc_error(None, -32700, "Invalid JSON payload", "JSON_PARSE_ERROR"))
            return
        headers = {k: v for k, v in self.headers.items()}
        if isinstance(payload, list):
            if not payload:
                self._send_json(200, _rpc_error(None, -32600, "Request payload validation error", "INVALID_REQUEST"))
                return
            responses = []
            for item in payload:
                try:
                    response = service.handle_rpc(item, headers)
                except A2AError as exc:
                    response = _rpc_error(
                        item.get("id") if isinstance(item, dict) else None, exc.code, exc.message, exc.reason, exc.metadata
                    )
                if response is not None:
                    responses.append(response)
            if not responses:
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self._cors()
                self.end_headers()
                return
            self._send_json(200, responses)
            return
        if not isinstance(payload, dict):
            self._send_json(200, _rpc_error(None, -32600, "Request payload validation error", "INVALID_REQUEST"))
            return
        response = service.handle_rpc(payload, headers)
        if response is None:
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self._cors()
            self.end_headers()
            return
        self._send_json(200, response)


class A2AServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, service: A2AService, public_url: str = ""):
        self.a2a = service
        self.a2a.public_url = public_url
        super().__init__(address, A2AHandler)


def load_json(path: pathlib.Path):
    return json.loads(path.read_text(encoding="utf-8"))


def create_server(
    host: str = "127.0.0.1",
    port: int = 8787,
    *,
    client: ApifyClient | None = None,
    store: TaskStore | None = None,
    card: dict | None = None,
    agents: list | None = None,
    public_url: str | None = None,
    bearer_token: str | None = None,
) -> A2AServer:
    card_template = card if card is not None else load_json(CARD_PATH)
    agents_template = agents if agents is not None else load_json(AGENTS_PATH)
    service = A2AService(
        card_template,
        agents_template,
        client or ApifyClient(),
        store or TaskStore(),
    )
    service.bearer_token = (bearer_token if bearer_token is not None else os.environ.get("A2A_BEARER_TOKEN", "")).strip()
    resolved_public = public_url if public_url is not None else os.environ.get("A2A_PUBLIC_URL", "")
    return A2AServer((host, port), service, public_url=resolved_public)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="A2A v1.0 server for the APEC Jobs Scraper Apify Actor")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--actor", default=None, help="Apify Actor id (default benthepythondev~apec-jobs-scraper)")
    parser.add_argument("--apify-base", default=None, help="Apify API base URL (default https://api.apify.com)")
    parser.add_argument("--max-run-timeout", type=float, default=None, help="seconds to wait for one Actor run")
    args = parser.parse_args(argv)

    client = ApifyClient(actor=args.actor, base_url=args.apify_base, timeout=args.max_run_timeout)
    httpd = create_server(args.host, args.port, client=client)
    print(f"APEC Jobs Scraper A2A server on http://{args.host}:{args.port}")
    print(f"Agent Card: http://{args.host}:{args.port}/.well-known/agent-card.json")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
