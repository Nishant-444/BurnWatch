# CostGuard — Real-time cloud waste guard with human-approved fixes

Date: 2026-12-12 · Target: Streamhouse Builders Day 2026 (Confluent) · Deadline: **Dec 13, 11:59 PM PST**

## 1. Intent

Cloud bills arrive monthly (or a day late). A forgotten job, an idle resource or a runaway
autoscale burns money the whole time until a human notices. CostGuard watches usage as it
streams, catches waste within minutes, has a **Streaming Agent** decide whether it is real
waste and what to do, and lets a **human approve the fix** from a live UI. Every approval
stops the waste and adds to a live "dollars saved" counter.

Hero moment of the demo: CostGuard catches the *real* Flink statements that have been idling on
our own Confluent Cloud account for 9 days, a human clicks **Approve stop**, the statement stops
via the Confluent API, and savings start counting.

Judging criteria and how we hit them:
- **Business impact** — dollars at risk per day, time-to-detect, dollars saved; shown live.
- **Use of Streaming Agents / Lightning Tables** — both are load-bearing: Flink computes state
  into Lightning Tables; the agent judges every anomaly; the UI reads only from Lightning Tables.
- **Completeness** — end-to-end loop, visible in Stream Lineage: usage → state → anomaly →
  agent → incident → human decision → action → feedback.

## 2. Goals, non-goals, anti-goals

Goals
- Real data (Confluent Metrics + Flink Statements API for our env) plus simulated multi-team usage.
- Deterministic cost math in Flink; LLM only classifies, explains and recommends.
- Human-in-the-loop decisions as Kafka events (audit trail, lineage, feedback loop).
- A UI that makes the agent's decision and the human's decision visible.
- Public GitHub repo with README, Flink SQL, Avro schemas, run instructions.

Non-goals
- Real AWS/GCP/Azure billing ingestion. UI auth. Production hardening, HA, tests beyond smoke.
- Ingesting the Confluent Billing API (hours of lag; not useful for "minutes").

Anti-goals (failure even if it "works")
- The LLM invents dollar figures.
- Anything is stopped without an explicit human approval.
- The executor touches a real resource not on the allowlist.
- UI work starves the Confluent pipeline (UI is timeboxed ~4h).

## 3. Constraints / environment

- Confluent Cloud env `streamhouse-a17c3fa3-env` (`env-0mxq86`), cluster
  `streamhouse-a17c3fa3-cluster` (`lkc-v79zovn`, Standard, AWS us-east-1), compute pool
  `streamhouse-a17c3fa3-compute-pool`. Lightning Tables are available here (already Active on
  cold-chain topics). All new topics prefixed `costguard_`.
- Lightning Tables require a registered schema (Avro chosen); upsert mode needs a compacted topic
  with a record key. Enabling takes minutes; query only when status is Active.
- Lightning query API: `POST https://sql.us-east-1.aws.confluent.cloud/query/v1`, Basic auth
  with a Global API key, body `{catalog_name: env-0mxq86, database_name: lkc-v79zovn, query}`;
  SELECT/WHERE/ORDER BY/LIMIT on one table. Treat as no joins/aggregates (unverified).
- Streaming Agent output is a free-text `response` STRING (`ROW<status, response>`); structure
  must be requested in the prompt and parsed in Flink.
- Credentials (live in `.env`, never committed; `.env.example` committed):
  Kafka API key + Schema Registry key (produce/consume), Global API key (Lightning query),
  Cloud API key with MetricsViewer (Metrics API), Flink/resource API key (statements list/stop).
  **The user creates these keys in the console**; the builder only reads them from `.env`.
- Windows dev machine; Python 3.11+.

## 4. Approaches considered

| | Approach | Trade-off | Outcome |
|---|---|---|---|
| A | Python services + all intelligence in Flink SQL + FastAPI/htmx UI | Fewest moving parts; Flink SQL/schemas map straight to the form | **Chosen** |
| B | Same pipeline, Next.js UI | More polish, more hours, little judging value | Rejected |
| C | Logic in Python, Kafka only as transport | Undercuts the judged features | Rejected |

Data source: **real Confluent data + simulation** (chosen over sim-only and real-only).
Agent authority: **recommend + human approval** (chosen over recommend-only and auto-fix).
UI: required, focused on making agent + human decisions visible (user's call), built with
FastAPI + htmx + Chart.js (my call), timeboxed.

## 5. Architecture

```
 Confluent Metrics API ─┐
 Flink Statements API ──┤ collector.py (real) ─┐
                        │                      ├─► costguard_usage ─┐
 simulator.py (sim teams + scenarios) ─────────┘                    │
 registry seed ───────────────────────────────► costguard_resources │ (LT)
                                                                    ▼
                                        Flink: costguard_resource_state (LT)
                                                                    ▼
                    costguard_suppressions (LT) ──► Flink: costguard_anomalies
                                                                    ▼
                                        Flink: AI_RUN_AGENT(costguard_agent)
                                                                    ▼
                                             costguard_incidents (LT)
                                                                    ▼
                             UI (FastAPI) ── Approve/Reject/Snooze ─► costguard_decisions (LT)
                                                                    ▼
                                    executor.py ─► Flink REST PATCH stop / sim stop
                                                                    ▼
                                              costguard_actions (LT)
            costguard_decisions(REJECT/SNOOZE) ─► Flink ─► costguard_suppressions (feedback)
LT = Lightning Table enabled
```

## 6. Data model (Avro; key → value)

- **costguard_usage** (append; key `resource_id`) — one event per resource per minute:
  `event_ts, source (REAL|SIM), resource_id, resource_name, resource_type
  (FLINK_STATEMENT|KAFKA_CLUSTER|CONNECTOR|COMPUTE|DB), units, unit (CFU|CKU|TASK|VCPU),
  unit_price_usd_per_hour, records_in, records_out, status (RUNNING|STOPPED)`.
- **costguard_resources** (compacted, upsert LT; key `resource_id`) — owner registry:
  `resource_id, resource_name, resource_type, source, owner, team, env (PROD|DEV|DEMO),
  expected_pattern (nullable text, e.g. "nightly batch 01:00–03:00 UTC"),
  action_allowlisted (bool)`.
- **costguard_resource_state** (Flink upsert, LT; key `resource_id`):
  `cost_per_hour_usd, baseline_cost_per_hour_usd, spend_ratio, records_in_15m, idle_minutes,
  running_since, last_seen_ts`.
- **costguard_anomalies** (Flink append; key `anomaly_id`):
  `anomaly_id, resource_id, kind (IDLE|SPIKE|ORPHAN), cost_per_hour_usd, usd_at_risk_per_day,
  evidence (deterministic text built in SQL), owner, team, env, expected_pattern, detected_at`.
- **costguard_incidents** (Flink upsert, LT; key `incident_id` = `anomaly_id`):
  all anomaly fields + `verdict (WASTE|EXPECTED|UNSURE), recommended_action
  (STOP_STATEMENT|SCALE_DOWN|NOTIFY_OWNER|NONE), rationale, confidence, agent_status,
  raw_response`. Dollar fields are copied from the anomaly, never from the LLM.
- **costguard_decisions** (append, LT; key `incident_id`):
  `incident_id, resource_id, decision (APPROVE|REJECT|SNOOZE), reason, decided_by, decided_at`.
- **costguard_actions** (append, LT; key `incident_id`):
  `incident_id, resource_id, action, result (DONE|DRY_RUN|BLOCKED|FAILED), detail,
  usd_per_hour_saved, executed_at`.
- **costguard_suppressions** (Flink upsert, LT; key `resource_id`):
  `resource_id, reason, until_ts` — from REJECT (24h → "expected" context) and SNOOZE (24h).

## 7. Components

### 7.1 collector.py (real data)
- Every 60s: list statements in `env-0mxq86` (Flink SQL API v1 `GET .../statements`), and for
  each RUNNING statement query Metrics API `io.confluent.flink/num_records_in` /
  `num_records_out` (PT1M, last 15 min, filter `resource.flink_statement.name`).
- Units per statement: **1 CFU** per running statement (Confluent bills a 1 CFU minimum per
  statement; per-statement CFU from the API is a stretch goal — builder may use it if the
  statements API or metrics expose it).
- Price: `CFU_PRICE_USD_PER_HOUR` in config. **Builder must look up the actual AWS us-east-1
  Flink CFU price** on the Confluent pricing page / console cost estimator; UI displays the rate
  used so the number is honest.
- Upserts each real statement into `costguard_resources` (owner = statement principal, team
  "platform", env DEMO, `action_allowlisted` true only for names matching `ALLOWLIST_PREFIXES`
  in config — default `coldchain-`).
- Excludes CostGuard's own statements (prefix `costguard-`) from detection.

### 7.2 simulator.py (simulated teams)
- ~5 teams (payments, search, ml-platform, data-eng, growth), ~20 resources with diurnal
  baselines and realistic prices; emits to `costguard_usage` every 60s (time can be accelerated
  with a `--speed` flag for demo), seeds `costguard_resources`.
- Scenarios, triggerable from CLI and from a UI "demo controls" panel:
  1. `forgotten-dev-cluster` — DEV cluster idle, 0 records, still billed → expect WASTE/STOP.
  2. `runaway-autoscale` — compute units jump 6× with flat traffic → expect WASTE/SCALE_DOWN.
  3. `nightly-batch` — spike that matches `expected_pattern` → expect EXPECTED (shows judgment).
- Consumes `costguard_actions` for SIM resources and stops/scales the simulated resource, so the
  burn chart visibly drops.

### 7.3 Flink SQL (`flink/*.sql`, run in order; statement names prefixed `costguard-`)
1. Source tables over topics (Avro, Schema Registry).
2. `costguard_resource_state`: windowed aggregation over usage (cost/hour from latest units ×
   price; 15-min records_in; idle minutes; 24h/rolling baseline — for the demo a 60-min baseline
   is acceptable).
3. `costguard_anomalies`: rules — IDLE (RUNNING, records_in_15m = 0, idle ≥ threshold;
   threshold 10 min for sim, any real statement idle ≥ 60 min), SPIKE (spend_ratio ≥ 3 with
   records not up proportionally); join `costguard_resources` for owner/env/pattern; exclude
   active `costguard_suppressions`; dedupe so one open anomaly per resource+kind.
4. Model + agent: `CREATE MODEL costguard_llm` (reuse the env's existing LLM connection —
   check `SHOW MODELS` / connections; the F1 sample created one) and
   `CREATE AGENT costguard_agent USING MODEL costguard_llm USING PROMPT '...'
   WITH ('max_iterations'='5')`. Prompt demands strict JSON:
   `{"verdict","recommended_action","rationale","confidence"}` and forbids stating dollar
   amounts other than those given.
5. `costguard_incidents`: `LATERAL TABLE(AI_RUN_AGENT('costguard_agent', prompt, anomaly_id))`
   where `prompt` is built from the anomaly + owner context + evidence; parse with `JSON_VALUE`;
   unparseable or FAILED → `verdict = UNSURE`, `recommended_action = NOTIFY_OWNER`.
6. `costguard_suppressions` from `costguard_decisions` (REJECT/SNOOZE).

**Agent tools (stretch, unverified):** preferred story is the agent querying Lightning Tables
itself through the Real-Time Context Engine MCP server
(`https://mcp.us-east-1.aws.confluent.cloud/mcp/v1/context-engine/organizations/<org>/environments/env-0mxq86/kafka-clusters/lkc-v79zovn`,
tools `listTopics,getMetadata,queryData`) via `CREATE CONNECTION ... 'type'='mcp_server'` +
`CREATE TOOL ... 'type'='mcp'` — e.g. to look up the resource's owner record and past decisions.
Unverified: how to pass the Basic auth header in CREATE CONNECTION. **Timebox 1h**; if it fails,
the baseline (context joined in Flink before the agent call) stands and the README says so.

### 7.4 executor.py
- Consumes `costguard_decisions`; on APPROVE looks up the incident (Lightning query).
- REAL + `STOP_STATEMENT` + `action_allowlisted` + `EXECUTE_REAL_ACTIONS=true` →
  `PATCH .../statements/<name>` JSON Patch `[{"op":"replace","path":"/spec/stopped","value":true}]`
  (shape inferred from docs; verify with one manual call first) → `DONE`.
- Not allowlisted → `BLOCKED`. `EXECUTE_REAL_ACTIONS=false` (default) → `DRY_RUN`.
- SIM → emits action; simulator applies it.
- Writes `costguard_actions` with `usd_per_hour_saved` = incident cost/hour (or the delta for
  SCALE_DOWN). Idempotent per incident_id.

### 7.5 UI (FastAPI + Jinja + htmx + Chart.js) — timebox ~4h
- Backend proxies all Lightning Table queries (keys stay server-side); htmx polls every 3s.
- Since Lightning queries are single-table without aggregates (assume), totals are computed in
  Python from row results.
- Layout:
  - Header: live burn $/hr (sum of `cost_per_hour_usd`), saved today, open incidents.
  - Burn chart per team (last 30 min, from usage samples kept in memory or `resource_state`).
  - **Incident cards**: resource, REAL/SIM badge, evidence, $/day at risk, owner/team, agent
    verdict + rationale + confidence, recommended action; buttons **Approve**, **Reject
    (reason)**, **Snooze 24h** → POST → produce to `costguard_decisions`.
  - **Decision log**: decisions joined with actions (DONE / DRY_RUN / BLOCKED).
  - **Demo controls**: trigger the 3 sim scenarios.
- No auth (local demo); `decided_by` from a config name.

## 8. Repo layout

```
README.md            problem, architecture diagram, lineage screenshot, run steps, form answers
.env.example
requirements.txt
schemas/*.avsc
flink/01_sources.sql ... 06_suppressions.sql
costguard/config.py, kafka_io.py, lightning.py, confluent_api.py
collector.py simulator.py executor.py
ui/app.py, ui/templates/, ui/static/
scripts/enable_lightning_tables.(sh|ps1)   # confluent rtce rtce-topic create ...
docs/superpowers/specs/ (this file)
```

## 9. Form deliverables mapping

| Form field | Source |
|---|---|
| GitHub repo (public) | this repo — user pushes / makes public |
| Business problem `[do not use AI]` | **user writes** |
| Stream Lineage screenshot `[do not use AI]` | **user takes** from console after pipeline runs |
| Streaming Agents / Lightning Tables | both |
| Connectors | none (custom producers via Kafka client) — say so |
| Flink query | `flink/05_incidents.sql` (agent) + anomaly SQL |
| Schema | `schemas/*.avsc` (incidents + usage) |

## 10. Build order (cut list from the bottom)

1. Keys + `.env`; topics + schemas; simulator → usage flowing.
2. Flink state + anomalies; enable Lightning Tables.
3. Model + agent + incidents (JSON parse, UNSURE fallback).
4. UI read-only (cards, burn, log).
5. Decisions → executor (sim) → actions → suppressions.
6. Real collector + real stop (dry run first, then one real stop on an allowlisted cold-chain statement).
7. README, lineage screenshot, form.
8. Stretch: MCP tool for agent; per-statement CFU; nicer charts.

## 11. Risks

- Lightning Tables enable latency / schema issues → enable right after topics exist.
- Agent emits invalid JSON → UNSURE fallback; keep prompt short and strict.
- Metrics API latency / auth → simulator carries the demo; real is the hero bonus.
- Statements PATCH shape wrong → verify by hand on one allowlisted statement before wiring.
- Cost: CostGuard's own statements consume CFUs; stop all `costguard-` and `coldchain-`
  statements after judging.

## 12. Calls made by the designer (check these)

- Name "CostGuard"; topic prefix `costguard_`; env `env-0mxq86`.
- Avro schemas; Python 3.11; FastAPI + htmx + Chart.js.
- 1 CFU per running statement approximation; price from config, shown in UI.
- Allowlist default `coldchain-` prefix; real actions off by default.
- Reject/Snooze suppress a resource for 24h.
- UI unauthenticated, local only.

## 13. Left to the builder

Exact SQL windowing, prompt wording, chart styling, scenario numbers, retry/backoff details,
whether real usage events are emitted per minute or per poll.
