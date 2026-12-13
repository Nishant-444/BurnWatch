# Burnwatch

**A real-time cloud-waste guard on Confluent Cloud, with human-approved fixes.**

Cloud bills show up a month (or at best a day) late. A forgotten job, an idle cluster or a runaway
autoscale burns money the whole time until someone notices. Burnwatch watches usage as it streams,
catches waste within minutes, has a **Streaming Agent** decide whether it is real waste and what to do,
and lets a **human approve the fix** from a live UI. Each approval stops the waste and adds to a
live "saved" counter. Usage comes from two sources: the *real* Flink statements in our own Confluent
Cloud environment (Statements API + Metrics API) and a simulator for five teams. In the demo,
Burnwatch catches real `coldchain-` statements on our account that are running but processing no
records, a human clicks **Approve**, and the statement is stopped through the Confluent API.

![Burnwatch dashboard](docs/img/burnwatch-dashboard.jpg)

Stream Lineage of the whole loop in Confluent Cloud (last 4 hours; open the image for full size):

![Stream Lineage](docs/img/stream-lineage.png)

## Architecture

Every hop is a Kafka topic, so Stream Lineage shows the whole loop: usage → state → anomaly →
agent → incident → human decision → action → feedback.

```
 Confluent Metrics API ─┐
 Flink Statements API ──┤ collector.py (REAL) ─┐
                        │                      ├─► costguard_usage ──┐
 simulator.py (SIM teams + scenarios) ─────────┘                     │
 collector + simulator ───────────────────────► costguard_resources (LT, owner registry)
                                                                     ▼
                                   Flink 02: costguard_resource_state (LT)   live $/h per resource
                                                                     ▼
              costguard_suppressions (LT) ──► Flink 03: costguard_anomalies  IDLE / SPIKE, $ at risk
                                                                     ▼
                       Flink 05: AI_RUN_AGENT(costguard_agent)  ◄── MCP tool (07): reads
                                                                     │   costguard_decisions (LT)
                                                                     ▼
                                                 costguard_incidents (LT)  verdict + action + why
                                                                     ▼
              UI (FastAPI + htmx) ── Approve / Reject / Snooze ─► costguard_decisions (LT)
                                                                     ▼
                         executor.py ─► Flink REST stop (REAL) / simulator applies (SIM)
                                                                     ▼
                                                    costguard_actions (LT) ─► UI log, saved $
         costguard_decisions (REJECT / SNOOZE) ─► Flink 06 ─► costguard_suppressions (feedback)

 LT = Lightning Table enabled. The UI reads only Lightning Tables.
```

### Topics / tables

All tables are created by Flink (`flink/01_tables.sql`), which creates the topic and registers the
Avro key/value schemas in Schema Registry. Exported schemas: [`schemas/`](schemas/).

| Topic | Mode (key) | Written by | Lightning Table | What it holds |
|---|---|---|---|---|
| `costguard_usage` | append (`resource_id`) | collector, simulator | | one usage sample per resource: units, unit price, records in/out, status |
| `costguard_resources` | upsert (`resource_id`) | collector, simulator | ✔ | owner registry: owner, team, env, expected pattern, `action_allowlisted` |
| `costguard_resource_state` | upsert (`resource_id`) | Flink 02 | ✔ | live cost/h, 30-min baseline, spend ratio, 5-min records |
| `costguard_anomalies` | append (`anomaly_id`) | Flink 03 | | IDLE / SPIKE with deterministic evidence and $ at risk per day |
| `costguard_incidents` | upsert (`incident_id`) | Flink 05 (agent) | ✔ | anomaly + agent verdict, recommended action, rationale, confidence, raw reply |
| `costguard_decisions` | append (`incident_id`) | UI | ✔ | human APPROVE / REJECT / SNOOZE with reason and who |
| `costguard_actions` | append (`incident_id`) | executor | ✔ | DONE / DRY_RUN / BLOCKED / FAILED, $/h saved |
| `costguard_suppressions` | upsert (`resource_id`) | Flink 06 | ✔ | 24h suppression after a REJECT / SNOOZE |
| `costguard_sim_commands` | append (`command_id`) | UI demo buttons, `simulator.py --trigger` | | scenario triggers for the simulator |

### Flink SQL

| File | Statement | Purpose |
|---|---|---|
| `flink/01_tables.sql` | DDL | the 9 tables above (topics + Avro schemas) |
| `flink/02_resource_state.sql` | streaming | nested OVER windows per resource: 5-min activity, 30-min baseline, `cost_per_hour_usd = units × unit_price_usd_per_hour` |
| `flink/03_anomalies.sql` | streaming | IDLE (RUNNING, 0 records over 5 min) and SPIKE (spend ≥ 3× baseline); one per resource+kind+hour; temporal joins to the owner registry and to suppressions |
| `flink/07_mcp_tool.sql` | DDL | MCP connection + tool for the agent (run **before** 04) |
| `flink/04_agent.sql` | DDL | `CREATE MODEL costguard_llm` + `CREATE AGENT costguard_agent ... USING TOOLS costguard_context_tool` |
| `flink/05_incidents.sql` | streaming | `LATERAL TABLE(AI_RUN_AGENT(...))` per anomaly, JSON parsed with safe fallbacks |
| `flink/06_suppressions.sql` | streaming | REJECT / SNOOZE → 24h suppression (the feedback loop) |

## How Streaming Agents are used

- `costguard_agent` (`flink/04_agent.sql`) runs on every anomaly through `AI_RUN_AGENT` in
  `flink/05_incidents.sql`. It gets the anomaly kind, resource, owner, team, env, the resource's
  `expected_pattern` and the deterministic evidence, and replies with strict JSON:
  `verdict` (WASTE / EXPECTED / UNSURE), `recommended_action` (STOP_STATEMENT / SCALE_DOWN /
  NOTIFY_OWNER / NONE), `rationale`, `confidence`.
- **It checks history before deciding.** Through an MCP tool (`flink/07_mcp_tool.sql`) the agent calls
  `queryData` on the `costguard_decisions` Lightning Table for the resource, so a past human REJECT
  "planned batch" counts as evidence for EXPECTED. Its `history` field (kept in `raw_response`)
  records what it found. If the tool call fails, it decides from the evidence alone.
- **The LLM never produces money.** Every dollar figure is computed in Flink SQL from
  `units × unit_price_usd_per_hour` and copied onto the incident. The agent only classifies,
  explains and recommends.
- **Bad replies fail safe.** A non-SUCCESS run, non-JSON reply or out-of-set value becomes
  `verdict = UNSURE`, `recommended_action = NOTIFY_OWNER` (no fix to approve), with the raw text kept.
  Markdown-fenced JSON is unwrapped with `REGEXP_EXTRACT`.
- Observed verdicts: forgotten DEV cluster → WASTE / STOP_STATEMENT; runaway autoscale → WASTE /
  SCALE_DOWN; nightly batch that matches its expected pattern → EXPECTED / NONE; idle real
  `coldchain-` statements → WASTE / STOP_STATEMENT.

## How Lightning Tables are used

- Six topics are Lightning Tables (`scripts/enable_lightning.py`): resources, resource_state,
  incidents, decisions, actions, suppressions.
- **The UI reads only Lightning Tables**, through the query API
  (`POST https://sql.<region>.<cloud>.confluent.cloud/query/v1`, `burnwatch/lightning.py`), polled
  every 3s. Keys stay server-side.
- **The executor** looks up the incident and the resource's allowlist flag in Lightning Tables before
  it acts, and seeds its "already acted" set from `costguard_actions` on start.
- **The Streaming Agent** queries `costguard_decisions` over the Real-Time Context Engine MCP server.
- Findings (verified 2026-12-12): single-table `SELECT … WHERE … ORDER BY … LIMIT` works; `COUNT`,
  `SUM` and `GROUP BY` return HTTP 400 `QE_UNSUPPORTED_AGGREGATION`, so the UI sums in Python.
  A table still being set up returns 404: the UI shows "warming up" and keeps polling. 429 is retried
  once. Timestamps come back as strings such as `2026-12-12 08:01:44.499000+00`.
- MCP auth: the connection uses HTTP Basic with the Global (Lightning) API key as
  `username`/`password`. `flink/07_mcp_tool.sql` holds `${LIGHTNING_API_KEY}`-style placeholders that
  `scripts/run_flink.py` fills from `.env` at submit time; Confluent stores the statement with the
  credentials redacted.

## Safety model

Nothing is stopped without a human, and real resources need three more gates:

1. **Human approval.** The agent only recommends. Only an APPROVE event in `costguard_decisions`
   (a button in the UI) makes the executor act.
2. **Allowlist.** A REAL resource is actionable only if its name starts with one of the
   *executor's own* `ALLOWLIST_PREFIXES` (default `coldchain-`) **and** the owner registry marks it
   `action_allowlisted`. Anything else → `BLOCKED`, no API call. If the registry cannot be read, the
   result is `BLOCKED` with that reason; nothing is ever acted on by guesswork.
   Burnwatch never tracks its own statements (`costguard-`) or SQL-workspace ones (`workspace-`).
3. **Dry run by default.** With `EXECUTE_REAL_ACTIONS=false` (the default), an approved REAL stop is
   recorded as `DRY_RUN` ("dry run: would stop …") and no API call is made.
4. **Supported actions only.** For REAL resources the only action is stopping a Flink statement;
   SCALE_DOWN on a REAL resource → `BLOCKED`.
5. **At most once.** The executor acts at most once per incident (duplicate decisions or a
   double-clicked Approve are ignored, also across restarts). The UI also drops a repeat decision for
   the same incident within 2 minutes.

6. **Visible mode.** The UI header shows the mode the executor is actually running in (it writes a
   heartbeat file, `.burnwatch/executor_status.json`): red **REAL ACTIONS ENABLED**, "real actions:
   dry run", or "executor not running".
7. **No silent loss.** If the executor cannot read an approved incident from Lightning Tables (after
   retrying ~30s), it records a `FAILED` action saying so instead of dropping the approval.

REJECT and SNOOZE suppress the resource for 24h (Flink 06 → 03), so the same alert does not return.

## Setup

Requirements: Windows + PowerShell (the scripts are PowerShell; the Python runs anywhere), Python 3.11+,
a Confluent Cloud environment with a Kafka cluster, Schema Registry, a Flink compute pool and Lightning
Tables available.

1. **Keys** (create them in the Confluent Cloud console):
   - Kafka API key for the cluster → `KAFKA_API_KEY/SECRET`
   - Schema Registry API key → `SR_URL`, `SR_API_KEY/SECRET`
   - Cloud API key for a service account with **MetricsViewer** + **CloudClusterAdmin** → `CLOUD_API_KEY/SECRET`
   - Flink API key for the environment and region → `FLINK_API_KEY/SECRET`
   - Global API key with **DeveloperRead** on the `costguard_` topics and Schema Registry → `LIGHTNING_API_KEY/SECRET`
   - `CONFLUENT_ORG_ID`, `FLINK_COMPUTE_POOL_ID` (`lfcp-…`), `KAFKA_BOOTSTRAP`, and
     `CFU_PRICE_USD_PER_HOUR` (Flink price per CFU-hour for your cloud/region, from the Confluent
     pricing page; we used 0.21 for AWS us-east-1).
2. **Environment**
   ```powershell
   copy .env.example .env      # then fill it in; .env is gitignored
   python -m venv .venv
   .venv\Scripts\pip install -r requirements.txt
   .venv\Scripts\pytest -q
   ```
3. **Flink** (each file is split into statements named `costguard-<file>-<n>`; DDL waits for
   COMPLETED, streaming inserts for RUNNING). Order matters: 07 before 04.
   ```powershell
   .venv\Scripts\python scripts\run_flink.py flink\01_tables.sql
   .venv\Scripts\python scripts\run_flink.py flink\02_resource_state.sql
   .venv\Scripts\python scripts\run_flink.py flink\03_anomalies.sql
   .venv\Scripts\python scripts\run_flink.py flink\07_mcp_tool.sql
   .venv\Scripts\python scripts\run_flink.py flink\04_agent.sql
   .venv\Scripts\python scripts\run_flink.py flink\05_incidents.sql
   .venv\Scripts\python scripts\run_flink.py flink\06_suppressions.sql
   ```
   `04_agent.sql` uses a Confluent-hosted model (provider `confluent`), so no LLM key is needed. If
   your environment has no such model, point `CREATE MODEL` at your own connection.
4. **Lightning Tables**: `.venv\Scripts\python scripts\enable_lightning.py` (waits until all six are Active).
5. **Run**: `.\scripts\run_all.ps1` starts the simulator, collector, executor and UI, each in its own
   window. Then open http://localhost:8080.
   - `-Only executor`, `-Only ui,simulator`: start only some components.
   - `-ExecuteReal`: start the executor with `EXECUTE_REAL_ACTIONS=true` for that window only.
   - `-Port 9090`: UI port. `-DryRun`: show the commands without starting anything.
   - Without the script: `python simulator.py`, `python collector.py`, `python executor.py`,
     `uvicorn ui.app:app --port 8080` (all with `.venv\Scripts\`).
   - Scenarios from the CLI: `python simulator.py --trigger runaway-autoscale` (also
     `forgotten-dev-cluster`, `nightly-batch`), or use the UI's demo buttons.
6. Optional: `.venv\Scripts\python scripts\export_schemas.py` re-exports `schemas/*.avsc` from Schema Registry.

**Cost:** the Burnwatch statements use CFUs while they run. When you are done, stop all
`costguard-` statements (and any `coldchain-` ones) in the console.

## Demo script (≈2 min)

1. **Steady state.** The burn chart by team is flat; KPIs show live burn $/h, saved today and open
   incidents. The CFU rate in use is shown in the header.
2. **Runaway autoscale.** Click *runaway-autoscale*. Within about a minute an incident card for
   `sim-ml-platform-feature-job` shows SPIKE, $ at risk per day, and the agent's verdict
   **WASTE → SCALE_DOWN** with its rationale.
3. **Approve.** The log shows **DONE**, the chart drops, and "saved today" starts counting.
4. **Judgment.** Click *nightly-batch*. The agent says **EXPECTED → NONE** (it matches the job's
   expected pattern, and it can see past decisions). Reject it with the reason "planned batch" →
   the resource is suppressed for 24h.
5. **The real thing.** A **REAL** card: a `coldchain-` Flink statement on our own account, idle with
   0 records, **WASTE → STOP_STATEMENT**. Close the executor window, run
   `.\scripts\run_all.ps1 -Only executor -ExecuteReal` (the header turns red: **REAL ACTIONS
   ENABLED**), and click **Approve**: the action is
   **DONE** and the statement shows as stopped in the Confluent console; its burn drops to $0 on the
   collector's next cycle.

**Resource names.** The project was first called CostGuard, and its live Confluent Cloud resources
keep that prefix: topics and tables `costguard_*`, Flink statements `costguard-*`, `costguard_agent`,
`costguard_llm`, `costguard_rtce_mcp` / `costguard_context_tool`, and consumer groups `costguard-*`.
Renaming them would mean recreating the topics and redeploying the pipeline, so they stay as they are.

## Repository layout

```
burnwatch/            config, Avro Kafka I/O, Lightning client, Confluent APIs, decisions,
                      executor + collector logic, simulator (sim/)
flink/                01–07 Flink SQL (see table above)
schemas/              Avro key/value schemas exported from Schema Registry
scripts/              run_flink.py, enable_lightning.py, export_schemas.py, run_all.ps1
simulator.py collector.py executor.py
ui/                   FastAPI app, view model, Jinja/htmx templates, CSS
tests/                pytest suite (no network: Confluent APIs are mocked)
docs/superpowers/     design spec and implementation plan
```

## Limitations

- **1 CFU per running statement.** Confluent bills at least 1 CFU per statement; per-statement CFU
  usage is not used, so a busy statement is under-priced.
- **Price comes from config** (`CFU_PRICE_USD_PER_HOUR`), not the Billing API (which lags by hours).
  The UI shows the rate it uses.
- **Simulated teams.** The 20 sim resources (Flink statements, Kafka clusters, connectors, compute,
  DBs for five teams) are synthetic; only the `platform` team's Flink statements are real. Simulator state is in memory, so restarting it brings
  stopped sim resources back.
- **Demo-tuned windows**: 5-min activity and 30-min baseline instead of hours or days; anomalies are
  bucketed per hour, so a resource that stays idle raises a fresh incident each hour (the UI groups
  them).
- **REAL metrics window**: the collector sums the last 5 minutes of records each cycle, so REAL
  record totals are inflated, but zero stays zero, which is what IDLE needs. If the Metrics API fails,
  that cycle's REAL usage is skipped rather than reported as 0.
- **REAL idle threshold is demo-tuned**: a real statement is IDLE after 3 collector samples (~3 min)
  with 0 records, not the 60 minutes a production setup would use, and the evidence states the
  5-minute window, not how long the statement has really been idle. A quiet-but-legitimate statement
  can therefore get a WASTE card; the human approval and the allowlist are what stop a wrong stop.
- **Real actions**: only stopping a Flink statement. SCALE_DOWN is simulated only.
- **MCP**: working. The agent queries `costguard_decisions` over the Real-Time Context Engine MCP
  server with Basic auth (Global API key).
- **UI**: local and unauthenticated; the burn chart history lives in the UI process.
