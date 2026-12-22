# APEC Jobs Scraper A2A Agent

A self-hostable [Agent-to-Agent (A2A) protocol v1.0](https://a2a-protocol.org/latest/) Agent Card and JSON-RPC 2.0 server for the public [APEC Jobs Scraper Apify Actor](https://apify.com/benthepythondev/apec-jobs-scraper). AI agents discover the card at `/.well-known/agent-card.json`, read its skills, and send tasks to `POST /a2a`. The server runs the Apify Actor, maps the response to A2A task artifacts, and returns normalized APEC French executive job rows or a deterministic job market summary.

APEC (apec.fr) is France's specialist employment platform for cadres, managers, engineers, specialists and graduates entering executive careers. The Actor searches by keyword, location and contract type, or accepts complete APEC search URLs, then returns one normalized row per unique job with title, company, location, department, salary text and parsed annual EUR range, contract type, telework, publication dates, description, candidate profile, company description, skills, public recruiter identity and listing URL when detail enrichment is enabled.

Everything uses the Python standard library (Python 3.9 or newer). There are no third-party dependencies.

## What is in this repository

| File | Purpose |
| --- | --- |
| `server.py` | A2A v1.0 HTTP server: `GET /.well-known/agent-card.json`, `GET /.well-known/agents.json`, `POST /a2a` (JSON-RPC 2.0), `GET /health`. |
| `agent-card.json` | Committed A2A v1.0 Agent Card for the APEC agent. |
| `agents.json` | `agents.json` catalog entry (array format) with the agent's two capabilities and JSON Schemas. |
| `data/apec-jobs-scraper-actor.json` | Snapshot of the live Apify Store metadata used to build the card. |
| `scripts/generate_card.py` | Regenerates the card, catalog and snapshot from the public Apify Store API (`--write`, `--check`). |
| `tests/test_server.py` | Offline test suite: card schema, JSON-RPC methods, task lifecycle, cancellation, auth, text intent parsing, summary math and a local mock of the Apify API. |
| `Dockerfile` | Container entry point for the server. |

## Quick start

```bash
git clone https://github.com/benthepythondev00/apify-apec-jobs-scraper-a2a.git
cd apify-apec-jobs-scraper-a2a
python3 -m unittest discover -s tests -v

export APIFY_TOKEN=<your Apify API token>
export A2A_PUBLIC_URL=https://your-agent-host.example
python3 server.py --host 127.0.0.1 --port 8787
```

`GET /health` returns `{"status": "healthy"}`. The Agent Card is served at `http://127.0.0.1:8787/.well-known/agent-card.json`.

Environment variables:

| Variable | Required | Purpose |
| --- | --- | --- |
| `APIFY_TOKEN` | yes for searches | Apify API token used to run `benthepythondev/apec-jobs-scraper`. |
| `A2A_PUBLIC_URL` | recommended | Public HTTPS origin baked into the served card and catalog URLs. |
| `A2A_BEARER_TOKEN` | when exposed publicly | When set, `POST /a2a` requires `Authorization: Bearer <token>` and the served card declares the bearer scheme. |
| `APIFY_BASE_URL` | no | Override the Apify API base (default `https://api.apify.com`). |
| `A2A_ACTOR_ID` | no | Override the Actor id (default `benthepythondev~apec-jobs-scraper`). |
| `A2A_RUN_TIMEOUT` | no | Seconds to wait for one Actor run (default `240`). |

The committed `agent-card.json` and `agents.json` use the RFC 2606 reserved host `https://apify-apec-jobs-scraper-a2a.example.com` as the deployment placeholder. The server replaces that origin at request time with `A2A_PUBLIC_URL` (or the request `Host` header), so the card served at `/.well-known/agent-card.json` always advertises the real endpoint. If you deploy at `https://agent.example.org`, set `A2A_PUBLIC_URL=https://agent.example.org` and the served interface URL becomes `https://agent.example.org/a2a`.

## Agent Card

The card at `GET /.well-known/agent-card.json` follows the A2A v1.0 AgentCard shape:

- `supportedInterfaces`: one JSON-RPC interface (`protocolBinding: "JSONRPC"`, `protocolVersion: "1.0"`) at `/a2a`.
- `provider`: `benthepythondev`, `https://apify.com/benthepythondev`.
- `documentationUrl` and skill links: the live product page on apify.com.
- `capabilities`: `streaming`, `pushNotifications` and `extendedAgentCard` are `false`.
- `skills`: `apec.search_jobs` and `apec.jobs_summary`.
- Caching headers: `Cache-Control: public, max-age=3600` and an `ETag` (conditional `If-None-Match` returns 304).

The same server serves `GET /.well-known/agents.json`, an array-based multi-agent catalog entry with each capability's `input_schema` and `output_schema` (see [agents.json spec](https://www.a2a-registry.org/resources/agents-json-spec)).

## Skills

### `apec.search_jobs`

Reads APEC listings and returns normalized job rows. The input maps directly to the Apify Actor input:

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `searchUrls` | array of strings | `[]` | Up to 20 APEC search-result URLs on `apec.fr`. APEC query parameters for keyword, location, function, sector, contract, experience, telework and salary are preserved. When supplied, `keyword`, `location` and `contractTypes` are ignored. |
| `keyword` | string | `"python"` | French job title, role or skill, such as `python`, `data engineer`, `directeur commercial` or `cybersécurité`. Empty or omitted falls back to `python`. |
| `location` | string | `""` | Optional French city, department or region, resolved with APEC's own location suggestions. Empty searches all of France. |
| `contractTypes` | array of strings | `[]` | Optional values from `CDI`, `CDD`, `STAGE`, `INTERIM`, `ALTERNANCE`. Leave empty for all contract types. |
| `includeDetails` | boolean | `false` | `true` fetches each job's full description, candidate profile, company description, skills and public recruiter identity. |
| `maxResults` | integer | `10` | 1 to 1000 unique jobs across all searches. |

Output artifact: JSON with `skill`, `input`, `count`, `items`, `runId`, `datasetId` and `source` (the apify.com product URL), plus a plain-text summary part. Row fields include `id`, `reference`, `title`, `company`, `location`, `locations`, `department`, `salary`, `salary_min_eur`, `salary_max_eur`, `currency`, `contract_type`, `telework`, `published_at`, `description`, `candidate_profile`, `company_description`, `skills`, `contact_name`, `contact_role`, `lead_score`, `url`, `source` (`APEC`), `search` and `scraped_at`.

Notes from the Actor's documented behavior:

- APEC sits behind DataDome protection. The Actor uses residential proxies and a visitor rotation; a run can fail outright when APEC refuses the requests, or return fewer rows than requested when part of the run is blocked or detail enrichment runs out of time. An empty or partial result is returned as saved rows plus the Actor run status message, never as invented jobs.
- When a search finds no rows, the Actor ends `SUCCEEDED` with one marker row `{"status": "no_results", "message": "..."}`. The server drops that marker row and completes the task with `count: 0`, `items: []` and the run status message in `note`.
- `salary_min_eur` and `salary_max_eur` are parsed only from disclosed salary text. Row counts are returned rows, not total APEC vacancies.
- `contact_name` and `contact_role` are public recruiter identity. Treat them as personal data under GDPR and use them only with a lawful basis.

### `apec.jobs_summary`

Runs the same search and computes aggregates from the returned rows only:

- `job_count`, `company_count`
- `with_description_count`, `with_location_count`, `with_contract_type_count`, `with_telework_count`, `with_salary_count`, `with_url_count`
- `salary_min_eur_lowest` and `salary_max_eur_highest` across rows that disclose a numeric salary range
- `by_location` and `by_department` (top 15 each), `by_contract_type`, `by_telework`
- `top_companies` (top 10 by row count)
- `note` reminding that counts are returned rows, salary bounds come only from disclosed values, and recruiter fields are personal data

No figure is estimated or invented. Rows from an empty run are left out of the counts.

## JSON-RPC endpoint

Send JSON-RPC 2.0 requests to `POST /a2a` with the A2A `A2A-Version: 1.0` header. Methods implemented:
`SendMessage`, `GetTask`, `ListTasks`, `CancelTask`. Unsupported capabilities return the A2A error codes:
`-32004` for streaming and extended card requests, `-32003` for push notification configuration, `-32001` for unknown tasks, `-32002` for canceling a finished task, `-32009` for an unsupported `A2A-Version`.

Search example:

```bash
curl -s -X POST http://127.0.0.1:8787/a2a \
  -H 'Content-Type: application/json' \
  -H 'A2A-Version: 1.0' \
  -d '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "SendMessage",
    "params": {
      "message": {
        "messageId": "msg-1",
        "role": "ROLE_USER",
        "parts": [
          {"data": {"keyword": "data engineer", "location": "Paris", "contractTypes": ["CDI"], "includeDetails": true, "maxResults": 10}}
        ]
      }
    }
  }'
```

The response is `{"result": {"task": {...}}}` with `status.state` set to `TASK_STATE_COMPLETED` and the rows in `artifacts[0].parts[0].data`. A plain-text part also works: `Search APEC for python jobs` maps to `keyword="python"` with the default France search, `Find billing jobs in Lyon` maps to `keyword="billing"` and `location="Lyon"`, `Find "data engineer" jobs in Paris with CDI, details on, maxResults 5` maps to that keyword, location, contract, detail flag and limit, and `Fetch jobs from https://www.apec.fr/candidat/recherche-emploi.html/emploi?motsCles=python&lieux=75, maxResults 7` maps to `searchUrls` with `maxResults=7`. Add `configuration.returnImmediately: true` to return the task before the Actor finishes, then poll `GetTask` or call `CancelTask`.

Summary example: include `"skill": "apec.jobs_summary"` in the data part, or write a request such as `Summarize APEC salaries and contract types for data engineer jobs in Paris` or `Breakdown of top companies and telework labels for CDI python jobs`.

A task is kept in process memory (last 500 tasks) and is not persisted across restarts. Use `historyLength` and `includeArtifacts` on `GetTask` and `ListTasks` to control response size.

## Deploying

Run behind an HTTPS reverse proxy and set `A2A_PUBLIC_URL` to the public origin. Set `A2A_BEARER_TOKEN` whenever the endpoint is reachable from the public internet, because every request runs the paid Apify Actor on the server's Apify account.

```bash
docker build -t apec-a2a .
docker run --rm -p 8787:8787 \
  -e APIFY_TOKEN=<your Apify token> \
  -e A2A_PUBLIC_URL=https://your-agent-host.example \
  -e A2A_BEARER_TOKEN=<random token> \
  apec-a2a
```

## Registry discovery

- Agent Card: `https://<your-host>/.well-known/agent-card.json`
- Multi-agent catalog: `https://<your-host>/.well-known/agents.json`
- Public A2A registries can index the card URL once the server is reachable; the A2A protocol discovery guide lists well-known URI and registry mechanisms: https://a2a-protocol.org/latest/topics/agent-discovery/

## Keeping the card current

```bash
python3 scripts/generate_card.py --check   # compares live Apify Store metadata with the committed files
python3 scripts/generate_card.py --write   # refreshes data/apec-jobs-scraper-actor.json, agent-card.json and agents.json
```

The generator reads the public Apify Store API and needs no key. `--check` exits non-zero if the Actor title, description, version, icon, categories, pricing model or example input drifts from the committed snapshot.

## Pricing and terms

The APEC Jobs Scraper Actor is pay-per-event on Apify. The committed snapshot of the live Store metadata records the pricing record that started 2026-12-17: $0.005 for the Actor Start event and $0.004 per saved result on the Free plan, with tiered plan discounts. Live prices, plan discounts, limits and terms are on the product page:
https://apify.com/benthepythondev/apec-jobs-scraper

This project is an independent A2A wrapper around the public Apify Actor. It is not endorsed by Apify or by APEC. The Actor page on apify.com is the authoritative source for pricing and terms. Listings come from publicly visible apec.fr pages; handle job and recruiter data under applicable data-protection law (including GDPR) and the source site's terms.

## License

MIT. See `LICENSE`.
