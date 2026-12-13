# CostGuard Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A real-time cloud-waste guard on Confluent Cloud: usage streams in (real Confluent Flink statements + simulated teams), Flink computes live cost state into Lightning Tables, a Streaming Agent judges each anomaly, and a human approves fixes from a web UI that stops the waste.

**Architecture:** Flink SQL owns all tables (creating topics + Avro schemas in Schema Registry); Python processes (simulator, collector, executor, UI) produce/consume Avro using the registered latest schema. The UI reads only Lightning Tables over the query API and writes human decisions to Kafka; the executor turns approved decisions into real/simulated actions. Every hop is a topic, so Stream Lineage shows the whole loop.

**Tech Stack:** Python 3.11, confluent-kafka[avro,schemaregistry], httpx, pydantic-settings, FastAPI + Jinja2 + htmx + Chart.js (CDN), pytest; Confluent Cloud Flink SQL (CREATE MODEL/AGENT, AI_RUN_AGENT), Lightning Tables, Metrics API, Flink SQL REST API v1.

**Spec:** `docs/superpowers/specs/2026-12-12-costguard-design.md`

## Global Constraints

- Deadline: Dec 13, 11:59 PM PST. Build order = task order; Tasks 11–12 are cuttable stretch.
- Confluent: env `env-0mxq86`, cluster `lkc-v79zovn`, AWS `us-east-1`, compute pool `streamhouse-a17c3fa3-compute-pool` (id looked up in Task 1, stored as `FLINK_COMPUTE_POOL_ID`).
- Topic/table prefix `costguard_`; Flink statement name prefix `costguard-`.
- All secrets in `.env` (gitignored); `.env.example` committed. **The user creates API keys**; code never prints secrets.
- Dollar figures come only from deterministic math (`units × unit_price_usd_per_hour`); the LLM never produces numbers that are displayed or stored as money.
- No real resource is stopped unless: decision = APPROVE, resource `source = REAL`, `action_allowlisted = true`, and `EXECUTE_REAL_ACTIONS=true`. Default `EXECUTE_REAL_ACTIONS=false`.
- Allowlist default: `ALLOWLIST_PREFIXES=coldchain-`. CostGuard never tracks statements starting with `costguard-`.
- Reject/Snooze suppress a resource for 24h.
- UI work timeboxed ~4h; unauthenticated, local only.
- Windows dev box: commands given for PowerShell; Python via `.venv\Scripts\python`.

## Review Focus

1. **Agent returns non-JSON / FAILED status** → incident still appears with `verdict='UNSURE'`, `recommended_action='NOTIFY_OWNER'`, raw text kept. Pinned in Task 6 verification + Task 10 view-model test (`test_unsure_incident_renders_without_rationale_json`).
2. **Double-click Approve / duplicate decision events** → executor acts at most once per `incident_id`. Pinned in Task 8 (`test_executor_idempotent_per_incident`).
3. **Approve on a REAL resource that is not allowlisted, or with real actions disabled** → `BLOCKED` / `DRY_RUN`, never an API call. Pinned in Task 8 (`test_not_allowlisted_blocks`, `test_real_disabled_is_dry_run`).
4. **Lightning Table not yet Active (404) or rate-limited (429)** → UI shows "warming up" and keeps polling instead of 500-ing. Pinned in Task 5 (`test_query_404_returns_empty_and_flags_not_ready`) and Task 10 (`test_dashboard_renders_when_tables_not_ready`).
5. **Statement API pagination / statements in other compute pools / CostGuard's own statements** → collector tracks every RUNNING non-`costguard-` statement across pages. Pinned in Task 9 (`test_list_statements_follows_page_token`, `test_should_track_excludes_costguard_and_stopped`).

---

## File Structure

```
.gitignore  .env.example  requirements.txt  pytest.ini  README.md
costguard/__init__.py
costguard/config.py            Settings (env-driven)
costguard/kafka_io.py          Avro producer/consumer using SR latest schema
costguard/lightning.py         Lightning Tables query client
costguard/confluent_api.py     FlinkApi (statements submit/list/get/stop) + MetricsApi
costguard/sqlfiles.py          split .sql files into statements
costguard/sim/catalog.py       simulated teams/resources
costguard/sim/engine.py        SimEngine: ticks, scenarios, actions
costguard/collector_logic.py   real statements → usage/resource records
costguard/executor_logic.py    decision → ActionPlan
flink/01_tables.sql            all CREATE TABLE (creates topics + schemas)
flink/02_resource_state.sql
flink/03_anomalies.sql
flink/04_agent.sql             CREATE MODEL + CREATE AGENT
flink/05_incidents.sql
flink/06_suppressions.sql
flink/07_mcp_tool.sql          (stretch, Task 11)
scripts/run_flink.py           submit a .sql file via REST, wait for status
scripts/enable_lightning.py    enable LT on topics via rtce API
scripts/export_schemas.py      dump SR schemas → schemas/*.avsc
scripts/run_all.ps1            start simulator, collector, executor, UI
simulator.py  collector.py  executor.py
ui/app.py  ui/view_model.py  ui/templates/index.html  ui/templates/_dashboard.html  ui/static/app.css
schemas/*.avsc                 (generated)
tests/test_*.py
```

### Shared record shapes (field names used by every task)

- `costguard_usage` (append, key `resource_id`): `resource_id STRING, event_ts TIMESTAMP_LTZ(3), source STRING (REAL|SIM), resource_name, resource_type (FLINK_STATEMENT|KAFKA_CLUSTER|CONNECTOR|COMPUTE|DB), team, units DOUBLE, unit STRING (CFU|CKU|TASK|VCPU), unit_price_usd_per_hour DOUBLE, records_in BIGINT, records_out BIGINT, status STRING (RUNNING|STOPPED), running_since TIMESTAMP_LTZ(3) NULL`
- `costguard_resources` (upsert PK `resource_id`): `resource_id, resource_name, resource_type, source, owner, team, env (PROD|DEV|DEMO), expected_pattern STRING NULL, action_allowlisted BOOLEAN, updated_at TIMESTAMP_LTZ(3)`
- `costguard_resource_state` (upsert PK `resource_id`): `resource_id, resource_name, team, source, status, cost_per_hour_usd DOUBLE, baseline_cost_per_hour_usd DOUBLE, spend_ratio DOUBLE, records_in_short BIGINT, avg_records_short DOUBLE, avg_records_baseline DOUBLE, samples_short BIGINT, running_since, last_seen_ts`
- `costguard_anomalies` (append, key `anomaly_id`): `anomaly_id, resource_id, resource_name, resource_type, source, kind (IDLE|SPIKE), cost_per_hour_usd, usd_at_risk_per_day, evidence, owner, team, env, expected_pattern, detected_at`
- `costguard_incidents` (upsert PK `incident_id`): `incident_id` (= anomaly_id) + all anomaly fields except anomaly_id + `verdict, recommended_action (STOP_STATEMENT|SCALE_DOWN|NOTIFY_OWNER|NONE), rationale, confidence DOUBLE, agent_status, raw_response`
- `costguard_decisions` (append, key `incident_id`): `incident_id, resource_id, decision (APPROVE|REJECT|SNOOZE), reason, decided_by, decided_at`
- `costguard_actions` (append, key `incident_id`): `incident_id, resource_id, source, action, result (DONE|DRY_RUN|BLOCKED|FAILED), detail, usd_per_hour_saved DOUBLE, executed_at`
- `costguard_suppressions` (upsert PK `resource_id`): `resource_id, reason, until_ts, updated_at`
- `costguard_sim_commands` (append, key `command_id`): `command_id, command (TRIGGER), scenario, issued_at`

Lightning Tables enabled on: `costguard_resources, costguard_resource_state, costguard_incidents, costguard_decisions, costguard_actions, costguard_suppressions`.

---

### Task 0: Prerequisites (USER, ~20 min)

- [x] Create in Confluent Cloud console and paste into `.env` (from `.env.example`, Task 1):
  - Kafka API key for `lkc-v79zovn` → `KAFKA_API_KEY/SECRET`
  - Schema Registry API key for the env → `SR_URL`, `SR_API_KEY/SECRET`
  - Cloud API key (service account with **MetricsViewer** + **CloudClusterAdmin** on the cluster) → `CLOUD_API_KEY/SECRET`
  - Flink API key for env `env-0mxq86`, region aws/us-east-1 → `FLINK_API_KEY/SECRET`
  - Global API key with **DeveloperRead** on the costguard_ topics + SR → `LIGHTNING_API_KEY/SECRET`
  - `CONFLUENT_ORG_ID` (console → org settings), `FLINK_COMPUTE_POOL_ID` (lfcp-…), `KAFKA_BOOTSTRAP`.
- [x] Look up the AWS us-east-1 Flink price per CFU-hour on the Confluent pricing page / console cost estimator → `CFU_PRICE_USD_PER_HOUR`.
- [ ] Create an empty public GitHub repo (e.g. `costguard`).

### Task 1: Scaffold, config, SQL splitting, Flink submitter

**Files:**
- Create: `.gitignore`, `.env.example`, `requirements.txt`, `pytest.ini`, `costguard/__init__.py`, `costguard/config.py`, `costguard/sqlfiles.py`, `costguard/confluent_api.py` (FlinkApi part), `scripts/run_flink.py`
- Test: `tests/test_config.py`, `tests/test_sqlfiles.py`, `tests/test_flink_api.py`

**Interfaces:**
- Produces:
  - `Settings` (pydantic-settings, reads `.env`): `kafka_bootstrap, kafka_api_key, kafka_api_secret, sr_url, sr_api_key, sr_api_secret, cloud_api_key, cloud_api_secret, flink_api_key, flink_api_secret, lightning_api_key, lightning_api_secret, confluent_org_id, env_id='env-0mxq86', cluster_id='lkc-v79zovn', cloud='aws', region='us-east-1', flink_compute_pool_id, cfu_price_usd_per_hour: float, allowlist_prefixes: list[str]=['coldchain-'], execute_real_actions: bool=False, decided_by='demo-operator', sim_interval_s: int=15, collector_interval_s: int=60`; `get_settings() -> Settings` (cached).
  - `split_sql(text: str) -> list[str]` — splits on `;` at end of statement, ignores `;` inside single-quoted strings and `--` comment lines, drops empties, returns trimmed statements without trailing `;`.
  - `FlinkApi(settings, http: httpx.Client | None = None)`; base `https://flink.{region}.{cloud}.confluent.cloud/sql/v1/organizations/{org}/environments/{env}`; Basic auth flink key.
    - `submit_statement(name: str, sql: str, properties: dict[str,str]) -> dict` — POST `/statements` body `{"name": name, "spec": {"statement": sql, "compute_pool_id": pool, "properties": {"sql.current-catalog": env_id, "sql.current-database": cluster_id, **properties}}}`.
    - `get_statement(name: str) -> dict`; `wait_until(name: str, phases: set[str], timeout_s: int = 300) -> dict` (polls `status.phase`; raises `RuntimeError` with `status.detail` on `FAILED`).
    - `list_statements() -> list[dict]` (follows `metadata.next` / `page_token`, page_size 100).
    - `stop_statement(name: str) -> None` — PATCH `/statements/{name}`, header `Content-Type: application/json-patch+json`, body `[{"op":"replace","path":"/spec/stopped","value":true}]`.
  - `scripts/run_flink.py <file.sql> [--prefix costguard-<stem>]`: names statements `costguard-<stem>-<n>`, submits in order, waits for `COMPLETED` (DDL) or `RUNNING` (INSERT/streaming), prints name + phase. Adds property `sql.tables.scan.idle-timeout=30 s` to every statement.

- [x] **Step 1: Write failing tests**

```python
# tests/test_sqlfiles.py
def test_split_ignores_semicolons_in_strings_and_comments():
    text = "-- a; comment\nCREATE TABLE a (x STRING);\nINSERT INTO a SELECT 'x;y';\n\n"
    assert split_sql(text) == ["CREATE TABLE a (x STRING)", "INSERT INTO a SELECT 'x;y'"]

# tests/test_flink_api.py  (httpx.MockTransport capturing requests)
def test_stop_statement_sends_json_patch():
    req = captured_request_of(lambda api: api.stop_statement("coldchain-x"))
    assert req.method == "PATCH"
    assert req.url.path.endswith("/environments/env-0mxq86/statements/coldchain-x")
    assert req.headers["content-type"] == "application/json-patch+json"
    assert json.loads(req.content) == [{"op": "replace", "path": "/spec/stopped", "value": True}]

def test_list_statements_follows_page_token():
    # page 1 returns metadata.next with page_token=abc, page 2 returns none
    assert [s["name"] for s in api_with_two_pages().list_statements()] == ["a", "b", "c"]

def test_submit_sets_catalog_database_and_pool():
    body = json.loads(captured_request_of(lambda a: a.submit_statement("n", "SELECT 1", {})).content)
    assert body["spec"]["properties"]["sql.current-catalog"] == "env-0mxq86"
    assert body["spec"]["properties"]["sql.current-database"] == "lkc-v79zovn"
    assert body["spec"]["compute_pool_id"] == "lfcp-test"

# tests/test_config.py
def test_allowlist_parses_comma_list(monkeypatch):
    monkeypatch.setenv("ALLOWLIST_PREFIXES", "coldchain-,demo-")
    assert Settings(_env_file=None, **REQUIRED).allowlist_prefixes == ["coldchain-", "demo-"]
```

- [x] **Step 2:** `python -m venv .venv; .venv\Scripts\pip install -r requirements.txt; .venv\Scripts\pytest -q` → FAIL (imports missing).
- [x] **Step 3:** Implement the interfaces above. `git init`, `.gitignore` covers `.env`, `.venv/`, `__pycache__/`.
- [x] **Step 4:** `.venv\Scripts\pytest -q` → all pass.
- [x] **Step 5:** Live smoke (needs Task 0): `.venv\Scripts\python -c "from costguard.confluent_api import FlinkApi; from costguard.config import get_settings; print([s['name'] for s in FlinkApi(get_settings()).list_statements()][:5])"` → prints existing `coldchain-…` names.
- [x] **Step 6:** Commit `feat: scaffold config, sql splitter, flink api`.

### Task 2: Flink tables (topics + schemas) and Avro Kafka I/O

**Files:**
- Create: `flink/01_tables.sql`, `costguard/kafka_io.py`, `scripts/export_schemas.py`
- Test: `tests/test_kafka_io.py`

**Interfaces:**
- Consumes: `run_flink.py`, `Settings`.
- Produces:
  - All 9 tables from "Shared record shapes". Append tables: `DISTRIBUTED BY HASH(<key>) INTO 1 BUCKETS` with `'changelog.mode'='append'`. Upsert tables: `PRIMARY KEY (<key>) NOT ENFORCED`, `'changelog.mode'='upsert'`, `'kafka.cleanup-policy'='compact'`. All: `'key.format'='avro-registry','value.format'='avro-registry'`. Event-time tables declare `WATERMARK FOR <ts> AS <ts> - INTERVAL '5' SECOND` (usage: `event_ts`; decisions: `decided_at`; suppressions/resources: `updated_at`).
  - `AvroProducer(settings, topic: str)` with `.send(key: str, value: dict) -> None`, `.flush() -> None`. Uses `AvroSerializer(sr_client, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True})` for value; key serialized with the topic's registered key schema the same way (key record `{"<key_field>": key}`).
  - `consume(settings, topic: str, group_id: str, from_beginning: bool = False) -> Iterator[dict]` (AvroDeserializer; yields value dicts).
  - `to_avro_ts(dt: datetime) -> datetime` (ensures tz-aware UTC; Flink TIMESTAMP_LTZ(3) maps to `timestamp-millis`).
  - `scripts/export_schemas.py` writes `schemas/<topic>-value.avsc` for every `costguard_*` subject.

- [x] **Step 1: Write failing test** — `test_key_record_wraps_key_field`: `key_record("costguard_usage", "r1") == {"resource_id": "r1"}` and for `costguard_decisions` → `{"incident_id": ...}` (mapping `KEY_FIELDS: dict[str,str]` in `kafka_io.py`). `test_to_avro_ts_makes_naive_utc`.
- [x] **Step 2:** `pytest tests/test_kafka_io.py -q` → FAIL.
- [x] **Step 3:** Implement; write `flink/01_tables.sql`.
- [x] **Step 4:** `pytest -q` → PASS. Then `.venv\Scripts\python scripts\run_flink.py flink\01_tables.sql` → 9 statements `COMPLETED`; console Topics page lists 9 `costguard_*` topics with schemas.
- [x] **Step 5:** Smoke: produce one usage record via `AvroProducer` and `SELECT * FROM costguard_usage` in the SQL workspace shows it. If the key serializer rejects the record, inspect the key subject in SR and adjust `KEY_FIELDS` (Flink names the key record field after the PK/distribution column).
- [x] **Step 6:** `python scripts\export_schemas.py` → `schemas/*.avsc` present. Commit `feat: flink tables and avro kafka io`.

### Task 3: Simulator

**Files:**
- Create: `costguard/sim/catalog.py`, `costguard/sim/engine.py`, `simulator.py`
- Test: `tests/test_sim.py`

**Interfaces:**
- Consumes: `AvroProducer`, `consume`, `Settings`.
- Produces:
  - `SimResource` dataclass: `resource_id, resource_name, resource_type, team, owner, env, unit, base_units: float, unit_price_usd_per_hour: float, base_records_per_sample: int, expected_pattern: str | None, units: float, records_multiplier: float = 1.0, running: bool = True, running_since: datetime`.
  - `build_catalog(now: datetime) -> list[SimResource]` — 5 teams (`payments, search, ml-platform, data-eng, growth`), 20 resources, ids `sim-<team>-<name>`. Must include: `sim-data-eng-nightly-etl` (COMPUTE, `expected_pattern="nightly batch; large spikes expected during scheduled runs"`), `sim-growth-dev-kafka` (KAFKA_CLUSTER, env DEV), `sim-ml-platform-feature-job` (COMPUTE, env PROD).
  - `SCENARIOS = {"forgotten-dev-cluster": "sim-growth-dev-kafka", "runaway-autoscale": "sim-ml-platform-feature-job", "nightly-batch": "sim-data-eng-nightly-etl"}`.
  - `SimEngine(catalog, rng: random.Random)`: `.tick(now) -> list[dict]` usage records (one per resource; `records_in = int(base_records_per_sample * records_multiplier * diurnal * noise)` with noise ±10%; STOPPED resources emit `status="STOPPED", units=0`); `.trigger(scenario: str) -> str` (forgotten-dev-cluster → `records_multiplier=0`; runaway-autoscale → `units = base_units*6`, records unchanged; nightly-batch → `units = base_units*5, records_multiplier=5`; unknown → `ValueError`); `.apply_action(action: dict) -> None` (only `source=="SIM"` and `result=="DONE"`: STOP_STATEMENT/NOTIFY_OWNER→ ignore for NOTIFY; STOP→`running=False`; SCALE_DOWN→`units=base_units`); `.registry_records(now) -> list[dict]` (`source="SIM"`, `action_allowlisted=True`).
  - `simulator.py`: every `sim_interval_s` produce `tick()` to `costguard_usage` and `registry_records()` to `costguard_resources`; background thread consumes `costguard_sim_commands` (→ `trigger`) and `costguard_actions` (→ `apply_action`); CLI `python simulator.py [--trigger <scenario>]` (`--trigger` produces one command and exits).

- [x] **Step 1: Write failing tests**

```python
def test_tick_emits_one_record_per_resource_with_cost_fields(): ...
    # len == 20; every record has unit_price_usd_per_hour > 0 and status RUNNING
def test_forgotten_dev_cluster_zeroes_records():
    eng.trigger("forgotten-dev-cluster"); rec = by_id(eng.tick(now))["sim-growth-dev-kafka"]
    assert rec["records_in"] == 0 and rec["units"] > 0
def test_runaway_autoscale_multiplies_units_not_records():
    assert after["units"] == pytest.approx(before["units"] * 6)
def test_apply_stop_action_stops_resource():
    eng.apply_action({"resource_id": "sim-growth-dev-kafka", "source": "SIM", "action": "STOP_STATEMENT", "result": "DONE"})
    assert by_id(eng.tick(now))["sim-growth-dev-kafka"]["status"] == "STOPPED"
def test_apply_action_ignores_real_and_non_done(): ...
def test_unknown_scenario_raises(): ...
```

- [x] **Step 2:** `pytest tests/test_sim.py -q` → FAIL. **Step 3:** implement. **Step 4:** PASS.
- [x] **Step 5:** Live: `python simulator.py` for 1 min → SQL workspace `SELECT COUNT(*) FROM costguard_usage` grows by 20 per interval.
- [x] **Step 6:** Commit `feat: simulator with scenarios`.

### Task 4: Resource state + anomalies (Flink)

**Files:** Create `flink/02_resource_state.sql`, `flink/03_anomalies.sql`

**Interfaces:**
- Consumes: tables from Task 2, data from Task 3.
- Produces: rows in `costguard_resource_state` and `costguard_anomalies` per shapes above.

Window constants (demo-tuned, sim samples every 15s): short window `INTERVAL '5' MINUTE`, baseline `INTERVAL '30' MINUTE`.

`02_resource_state.sql` (OVER aggregation, append → upsert sink):
```sql
INSERT INTO costguard_resource_state
SELECT resource_id, resource_name, team, source, status,
  units * unit_price_usd_per_hour AS cost_per_hour_usd,
  AVG(units * unit_price_usd_per_hour) OVER b AS baseline_cost_per_hour_usd,
  (units * unit_price_usd_per_hour) / NULLIF(AVG(units * unit_price_usd_per_hour) OVER b, 0) AS spend_ratio,
  SUM(records_in) OVER s AS records_in_short,
  AVG(CAST(records_in AS DOUBLE)) OVER s AS avg_records_short,
  AVG(CAST(records_in AS DOUBLE)) OVER b AS avg_records_baseline,
  COUNT(*) OVER s AS samples_short,
  running_since, event_ts AS last_seen_ts
FROM costguard_usage
WINDOW s AS (PARTITION BY resource_id ORDER BY event_ts RANGE BETWEEN INTERVAL '5' MINUTE PRECEDING AND CURRENT ROW),
       b AS (PARTITION BY resource_id ORDER BY event_ts RANGE BETWEEN INTERVAL '30' MINUTE PRECEDING AND CURRENT ROW);
```
(If Flink rejects two differently-ranged OVER windows in one query, split into two statements via a `costguard_usage_enriched` view/table — same output columns.)

`03_anomalies.sql` rules, computed per usage event (same OVER windows), then joined:
- IDLE: `status='RUNNING' AND records_in_short = 0 AND samples_short >= 10` (sim) — for `source='REAL'`, `samples_short >= 3` (collector samples per 60s).
- SPIKE: `spend_ratio >= 3 AND avg_records_short <= 1.5 * avg_records_baseline` **or** spend_ratio >= 3 with records up proportionally (still emitted; the agent decides EXPECTED vs WASTE using `expected_pattern`).
- `anomaly_id = resource_id || ':' || kind || ':' || DATE_FORMAT(event_ts, 'yyyyMMddHH')`; dedup with `ROW_NUMBER() OVER (PARTITION BY anomaly_id ORDER BY event_ts ASC) = 1` (insert-only).
- `usd_at_risk_per_day`: IDLE → `cost_per_hour_usd * 24`; SPIKE → `(cost_per_hour_usd - baseline_cost_per_hour_usd) * 24`.
- `evidence` built with CONCAT, e.g. `'RUNNING with 0 records in last 5 min; running since ' || CAST(running_since AS STRING) || '; cost $' || CAST(ROUND(cost_per_hour_usd, 2) AS STRING) || '/h'`.
- Enrich via temporal joins `FOR SYSTEM_TIME AS OF a.event_ts` on `costguard_resources` (owner, team, env, expected_pattern) and LEFT temporal join on `costguard_suppressions`, keeping rows where `s.until_ts IS NULL OR s.until_ts < a.event_ts`. Statement property `sql.tables.scan.idle-timeout=30 s` (set by run_flink) prevents an empty suppressions table from stalling watermarks.

- [x] **Step 1:** `python scripts\run_flink.py flink\02_resource_state.sql` → RUNNING. With simulator running, `SELECT * FROM costguard_resource_state` → 20 rows, `spend_ratio ≈ 1`.
- [x] **Step 2:** `python scripts\run_flink.py flink\03_anomalies.sql` → RUNNING. `SELECT * FROM costguard_anomalies` → 0 rows at steady state (if non-zero, tighten noise/thresholds; record the change).
- [x] **Step 3:** `python simulator.py --trigger runaway-autoscale` → within ~1 min one SPIKE anomaly for `sim-ml-platform-feature-job`, `usd_at_risk_per_day > 0`.
- [x] **Step 4:** `--trigger forgotten-dev-cluster` → within ~3 min one IDLE anomaly for `sim-growth-dev-kafka`.
- [x] **Step 5:** Commit `feat: flink resource state and anomaly detection`.

### Task 5: Lightning Tables enablement + query client

**Files:** Create `scripts/enable_lightning.py`, `costguard/lightning.py`; Test `tests/test_lightning.py`

**Interfaces:**
- Produces:
  - `scripts/enable_lightning.py` — for each LT topic in the list above: POST `https://api.confluent.cloud/rtce/v1/rtce-topics` (Basic cloud key) body `{"spec": {"cloud": "AWS", "region": "us-east-1", "environment": {"id": env}, "kafka_cluster": {"id": cluster}, "topic_name": t, "description": <one-line description per table>}}`; treats 409 as already enabled; then polls `GET /rtce/v1/rtce-topics?environment=…&spec.kafka_cluster=…` until each is `Active` (timeout 15 min).
  - `build_query_body(env_id, cluster_id, sql, max_rows) -> dict` → `{"catalog_name": env_id, "database_name": cluster_id, "query": sql, "options": {"max_result_rows": max_rows, "result_format": "JSON"}}`.
  - `rows_from_response(payload: dict) -> list[dict]` — zips `result.schema.columns[*].name` with each `result.data` row.
  - `LightningClient(settings, http=None)`: `.query(sql: str, max_rows: int = 500) -> QueryResult` where `QueryResult(rows: list[dict], ready: bool)`. POST `https://sql.us-east-1.aws.confluent.cloud/query/v1`, Basic lightning key. 200 → rows; 202 → poll `Location` until SUCCEEDED then GET each `result_urls` (no auth header) and merge; 404 → `QueryResult([], ready=False)`; 429 → one retry after 1s, then `QueryResult([], ready=False)`; other errors raise.

- [x] **Step 1: failing tests** — `test_build_query_body_shape`, `test_rows_from_response_zips_columns`, `test_query_404_returns_empty_and_flags_not_ready`, `test_query_429_retries_once`, `test_query_202_polls_and_downloads` (MockTransport).
- [x] **Step 2:** FAIL → **Step 3:** implement → **Step 4:** PASS.
- [x] **Step 5:** `python scripts\enable_lightning.py` → 6 topics Active (console Topics page "Lightning Tables" column = Active).
- [x] **Step 6:** `python -c "...LightningClient(get_settings()).query('SELECT * FROM costguard_resource_state LIMIT 5')"` → 5 rows, `ready=True`. Note in README whether `COUNT`/`SUM` work (likely not; UI aggregates in Python regardless).
- [x] **Step 7:** Commit `feat: lightning tables enablement and query client`.

### Task 6: Model, Streaming Agent, incidents (Flink)

**Files:** Create `flink/04_agent.sql`, `flink/05_incidents.sql`

**Interfaces:**
- Consumes: `costguard_anomalies`.
- Produces: `costguard_incidents` rows; model `costguard_llm`; agent `costguard_agent`.

- [x] **Step 1:** In SQL workspace run `SHOW MODELS;` then `SHOW CREATE MODEL <the pit-decisions text-gen model>;` and `SHOW CONNECTIONS;`. Write `flink/04_agent.sql` with `CREATE MODEL costguard_llm` reusing that connection/provider options (`'task'='text_generation'`). If no usable connection exists, stop and ask the user to create one (their LLM key) — do not invent credentials.
- [x] **Step 2:** Agent:
```sql
CREATE AGENT costguard_agent
USING MODEL costguard_llm
USING PROMPT 'You are CostGuard, a FinOps analyst. You receive one cost anomaly about a cloud resource, with owner, environment, an optional expected usage pattern and deterministic evidence. Decide if it is WASTE (money burned with no business value), EXPECTED (explained by the expected pattern or normal operation) or UNSURE. Choose one action: STOP_STATEMENT (idle or orphaned resource), SCALE_DOWN (over-provisioned spike with flat traffic), NOTIFY_OWNER (needs human context), NONE (expected). Never state or compute dollar amounts. Reply with ONLY a JSON object: {"verdict":"WASTE|EXPECTED|UNSURE","recommended_action":"STOP_STATEMENT|SCALE_DOWN|NOTIFY_OWNER|NONE","rationale":"<= 2 sentences citing the evidence","confidence":0.0-1.0}'
COMMENT 'Judges cost anomalies and recommends a fix for human approval'
WITH ('max_iterations' = '3');
```
(Escape inner single quotes per Flink SQL — `''`.)
- [x] **Step 3:** `05_incidents.sql`:
```sql
INSERT INTO costguard_incidents
SELECT a.anomaly_id AS incident_id, a.resource_id, a.resource_name, a.resource_type, a.source, a.kind,
  a.cost_per_hour_usd, a.usd_at_risk_per_day, a.evidence, a.owner, a.team, a.env, a.expected_pattern, a.detected_at,
  COALESCE(JSON_VALUE(r.response, '$.verdict'), 'UNSURE') AS verdict,
  CASE WHEN r.status = 'SUCCESS' AND JSON_VALUE(r.response, '$.recommended_action') IS NOT NULL
       THEN JSON_VALUE(r.response, '$.recommended_action') ELSE 'NOTIFY_OWNER' END AS recommended_action,
  COALESCE(JSON_VALUE(r.response, '$.rationale'), 'Agent response could not be parsed; owner review needed.') AS rationale,
  COALESCE(CAST(JSON_VALUE(r.response, '$.confidence') AS DOUBLE), 0.0) AS confidence,
  r.status AS agent_status, r.response AS raw_response
FROM costguard_anomalies a,
LATERAL TABLE(AI_RUN_AGENT('costguard_agent',
  CONCAT('kind=', a.kind, '; resource=', a.resource_name, ' (', a.resource_type, ', source ', a.source, ')',
         '; owner=', a.owner, ' team=', a.team, ' env=', a.env,
         '; expected_pattern=', COALESCE(a.expected_pattern, 'none'),
         '; evidence=', a.evidence),
  a.anomaly_id)) AS r(status, response);
```
If the model wraps JSON in markdown fences, strip with `REGEXP_EXTRACT(r.response, '\{.*\}', 0)` before `JSON_VALUE` (use a CTE/view).
- [x] **Step 4:** Run both files. Trigger all 3 scenarios. Verify via `LightningClient`/workspace: runaway-autoscale → `WASTE`/`SCALE_DOWN`; forgotten-dev-cluster → `WASTE`/`STOP_STATEMENT`; nightly-batch → `EXPECTED`/`NONE`. Any row with unparseable response → `UNSURE`/`NOTIFY_OWNER` (Review Focus 1). If verdicts are wrong, tune the prompt (not the thresholds) and re-create the agent (`CREATE OR REPLACE`/drop+create).
- [x] **Step 5:** Commit `feat: streaming agent and incidents`.

### Task 7: Decisions producer (UI backend piece) + suppressions (Flink)

**Files:** Create `costguard/decisions.py`, `flink/06_suppressions.sql`; Test `tests/test_decisions.py`

**Interfaces:**
- Produces:
  - `make_decision(incident_id: str, resource_id: str, decision: str, reason: str, decided_by: str, now: datetime) -> dict` — validates `decision in {"APPROVE","REJECT","SNOOZE"}` (else `ValueError`); REJECT requires non-empty reason; SNOOZE default reason `"snoozed 24h"`.
  - `publish_decision(producer: AvroProducer, record: dict) -> None` (key `incident_id`).
  - `06_suppressions.sql`: `INSERT INTO costguard_suppressions SELECT resource_id, CONCAT(decision, ': ', reason), decided_at + INTERVAL '24' HOUR, decided_at FROM costguard_decisions WHERE decision IN ('REJECT','SNOOZE');`

- [x] **Step 1: failing tests** — `test_reject_requires_reason`, `test_invalid_decision_raises`, `test_snooze_default_reason`.
- [x] **Step 2–4:** FAIL → implement → PASS; run `06_suppressions.sql` → RUNNING.
- [x] **Step 5:** Live: publish a REJECT for the nightly-batch incident → `costguard_suppressions` row appears; re-trigger nightly-batch next hour bucket → no new anomaly while suppressed.
- [x] **Step 6:** Commit `feat: human decisions and suppression feedback loop`.

### Task 8: Executor

**Files:** Create `costguard/executor_logic.py`, `executor.py`; Test `tests/test_executor.py`

**Interfaces:**
- Consumes: `consume`, `AvroProducer`, `LightningClient`, `FlinkApi.stop_statement`.
- Produces:
  - `ActionPlan` dataclass: `kind: Literal["STOP_REAL","SIM","NONE"], action: str, result: Literal["DONE","DRY_RUN","BLOCKED","SKIPPED"], usd_per_hour_saved: float, detail: str`.
  - `plan_action(decision: dict, incident: dict, resource: dict, execute_real: bool) -> ActionPlan`:
    - decision ≠ APPROVE → `NONE/SKIPPED`, saved 0.
    - action `NONE` or `NOTIFY_OWNER` → `NONE/DONE`, saved 0, detail "owner notified".
    - SIM → `SIM/DONE`; saved = `cost_per_hour_usd` for STOP_STATEMENT, `usd_at_risk_per_day / 24` for SCALE_DOWN.
    - REAL and not `resource["action_allowlisted"]` → `NONE/BLOCKED`, saved 0.
    - REAL allowlisted, `execute_real=False` → `NONE/DRY_RUN`, saved 0, detail "dry run: would stop <name>".
    - REAL allowlisted, `execute_real=True`, action STOP_STATEMENT → `STOP_REAL/DONE`, saved = `cost_per_hour_usd`.
    - REAL with SCALE_DOWN → `NONE/BLOCKED` (not supported for real).
  - `executor.py`: consumes `costguard_decisions` (group `costguard-executor`); keeps `done: set[str]` seeded on start by reading `SELECT incident_id FROM costguard_actions`; looks up incident (`SELECT * FROM costguard_incidents WHERE incident_id = '<id>'`) and resource (`costguard_resources`) via Lightning; on `STOP_REAL` calls `stop_statement(resource_name)`, on exception writes `FAILED` with message; produces to `costguard_actions` with `source` from incident.

- [x] **Step 1: failing tests** — one per bullet above, plus `test_not_allowlisted_blocks`, `test_real_disabled_is_dry_run`, `test_executor_idempotent_per_incident` (drive the executor's `handle(decision)` with fakes twice for the same id → exactly one action produced and at most one `stop_statement` call).
- [x] **Step 2–4:** FAIL → implement (`handle(decision: dict) -> ActionPlan | None` as the testable unit in `executor.py` with injected fakes) → PASS.
- [x] **Step 5:** Live (sim): approve the forgotten-dev-cluster incident by `publish_decision` → `costguard_actions` row `DONE`, simulator shows the resource STOPPED, `costguard_resource_state.cost_per_hour_usd` for it drops to 0.
- [x] **Step 6:** Commit `feat: executor with allowlist and dry-run guard`.

### Task 9: Real collector

**Files:** Create `costguard/collector_logic.py`, `collector.py`, add `MetricsApi` to `costguard/confluent_api.py`; Test `tests/test_collector.py`

**Interfaces:**
- Produces:
  - `MetricsApi(settings, http=None).records_by_statement(names: list[str], minutes: int = 5) -> dict[str, tuple[int, int]]` — POST `https://api.telemetry.confluent.cloud/v2/metrics/cloud/query` (Basic cloud key), one query per metric (`io.confluent.flink/num_records_in`, `io.confluent.flink/num_records_out`), `group_by: ["resource.flink_statement.name"]`, filter `resource.compute_pool.id` for each pool seen, `granularity: "PT1M"`, `intervals: ["<now-minutes>/<now>"]`; sums per statement; missing → `(0, 0)`.
  - `should_track(stmt: dict) -> bool` — `status.phase == "RUNNING"` and name not starting with `costguard-` and not `workspace-`.
  - `statement_to_usage(stmt: dict, records: tuple[int, int], now: datetime, cfu_price: float) -> dict` — `resource_id = "real-flink-" + name`, `resource_type="FLINK_STATEMENT"`, `source="REAL"`, `team="platform"`, `units=1.0`, `unit="CFU"`, `unit_price_usd_per_hour=cfu_price`, `status="RUNNING"`, `running_since = metadata.created_at`.
  - `statement_to_resource(stmt: dict, allowlist_prefixes: list[str], now: datetime) -> dict` — `owner = spec.principal` (fallback `"unknown"`), `env="DEMO"`, `expected_pattern=None`, `action_allowlisted = any(name.startswith(p) for p in allowlist_prefixes)`, `resource_name = name`.
  - `collector.py`: every `collector_interval_s`: list → filter → metrics → produce resources then usage.

- [x] **Step 1: failing tests** — `test_should_track_excludes_costguard_and_stopped`, `test_statement_to_usage_uses_one_cfu_and_config_price`, `test_allowlist_prefix_marks_coldchain_only`, `test_records_by_statement_sums_and_defaults_zero` (MockTransport), plus `test_list_statements_follows_page_token` already in Task 1.
- [x] **Step 2–4:** FAIL → implement → PASS.
- [x] **Step 5:** Live: `python collector.py` → within ~4 min IDLE anomalies → incidents for the running `coldchain-guardian-actions-…` and `coldchain-shipment-health-…` statements with verdict WASTE/STOP_STATEMENT.
- [x] **Step 6:** Real stop rehearsal: with `EXECUTE_REAL_ACTIONS=false` approve a coldchain incident → `DRY_RUN`, no API call. Do **not** stop a real statement yet; `EXECUTE_REAL_ACTIONS=true` is set only for the final demo recording (Task 12). If the PATCH shape fails then, fix `stop_statement` (fallback: `PUT` the full statement with `spec.stopped: true`) and update the Task 1 test to the corrected shape.
- [x] **Step 7:** Commit `feat: real confluent statements collector`.

### Task 10: UI (timebox ~4h)

**Files:** Create `ui/view_model.py`, `ui/app.py`, `ui/templates/index.html`, `ui/templates/_dashboard.html`, `ui/static/app.css`; Test `tests/test_ui.py`

**Interfaces:**
- Consumes: `LightningClient`, `make_decision`/`publish_decision`, `AvroProducer` (`costguard_sim_commands`).
- Produces:
  - `build_dashboard(state: list[dict], resources: list[dict], incidents: list[dict], decisions: list[dict], actions: list[dict], now: datetime) -> Dashboard` with: `burn_per_hour: float` (sum `cost_per_hour_usd` where status RUNNING), `burn_by_team: dict[str, float]`, `saved_today_usd: float` (Σ over actions DONE of `usd_per_hour_saved × hours since executed_at`, executed today UTC), `saved_per_hour: float`, `open_incidents: list[IncidentCard]` (incidents with no decision, newest first), `log: list[LogEntry]` (decision + matching action result, newest first), `ready: bool`.
  - `IncidentCard`: `incident_id, resource_id, resource_name, source, kind, evidence, usd_at_risk_per_day, cost_per_hour_usd, owner, team, env, verdict, recommended_action, rationale, confidence, actionable: bool` (`actionable = recommended_action in {STOP_STATEMENT, SCALE_DOWN}`), `badge` ("REAL"/"SIM").
  - Routes: `GET /` (shell with htmx `hx-get="/partials/dashboard" hx-trigger="load, every 3s"`), `GET /partials/dashboard`, `POST /incidents/{incident_id}/decision` (form `decision`, `reason`; looks up resource_id from incident; returns refreshed partial), `POST /demo/{scenario}` (produces sim command), `GET /api/burn` (JSON ring buffer, last 30 min, sampled per poll, per team for Chart.js).
  - Layout per spec §7.5 sketch: header KPIs (live burn $/h, saved today, open incidents, CFU rate shown "priced at $X/CFU-h"), burn chart by team, incident cards with Approve / Reject (reason input) / Snooze, decision log with result chips (DONE green, DRY_RUN grey, BLOCKED amber, FAILED red), demo controls (3 buttons). REAL badge visually distinct.

- [x] **Step 1: failing tests** — `test_burn_sums_running_only`, `test_saved_today_accrues_from_done_actions` (one DONE action $2/h executed 30 min ago → 1.0), `test_decided_incident_leaves_open_list`, `test_unsure_incident_renders_without_rationale_json`, `test_dashboard_renders_when_tables_not_ready` (FastAPI TestClient with fake LightningClient returning `ready=False` → 200 and "warming up" in body), `test_decision_post_publishes_record` (fake producer captures one APPROVE record with correct incident_id/resource_id).
- [x] **Step 2–4:** FAIL → implement → PASS.
- [x] **Step 5:** Live: `uvicorn ui.app:app --port 8080`, open http://localhost:8080, run full loop with all 3 scenarios + the real coldchain incident (dry run). Screenshot for README.
- [x] **Step 6:** Commit `feat: decision UI`.

### Task 11 (stretch, timebox 1h): Agent queries Lightning Tables via MCP

**Files:** Create `flink/07_mcp_tool.sql`; modify `flink/04_agent.sql` (agent `USING TOOLS costguard_context_tool`, prompt: "before deciding, call queryData on costguard_decisions for this resource_id to check past human decisions").

- [x] **Step 1:** `CREATE CONNECTION costguard_rtce_mcp WITH ('type'='mcp_server','endpoint'='https://mcp.us-east-1.aws.confluent.cloud/mcp/v1/context-engine/organizations/<org>/environments/env-0mxq86/kafka-clusters/lkc-v79zovn','transport-type'='STREAMABLE_HTTP', <auth option per CREATE CONNECTION docs>)`; `CREATE TOOL costguard_context_tool USING CONNECTION costguard_rtce_mcp WITH ('type'='mcp','allowed_tools'='getMetadata,queryData')`.
- [x] **Step 2:** Re-create agent; trigger a scenario; `AI_RUN_AGENT(..., MAP['debug','true'])` shows a tool call. If auth cannot be passed within the timebox, revert and note "context joined in Flink" in README.
- [x] **Step 3:** Commit `feat: agent reads lightning tables via mcp` (only if working).

### Task 12: README, run script, demo, submission

**Files:** Create `README.md`, `scripts/run_all.ps1`

- [x] **Step 1:** `scripts/run_all.ps1` starts simulator, collector, executor, UI in separate windows (`Start-Process`).
- [x] **Step 2:** README: one-paragraph summary (user may rewrite), architecture diagram (from spec §5), table/topic list, how Streaming Agents and Lightning Tables are used, setup (Task 0 keys, `.env`, run order: `run_flink.py` 01→06, `enable_lightning.py`, `run_all.ps1`), demo script (below), safety model (allowlist, dry run, human approval), limitations (1 CFU approximation, price from config, MCP status).
- [ ] **Step 3:** Demo rehearsal (≤2 min): burn chart steady → trigger runaway-autoscale → incident card appears with agent rationale → Approve → log DONE, burn drops, savings tick → trigger nightly-batch → agent says EXPECTED → Reject "planned batch" → suppressed → real coldchain incident (REAL badge) → set `EXECUTE_REAL_ACTIONS=true`, restart executor, Approve → statement stops in console.
- [ ] **Step 4 (USER):** Stream Lineage screenshot from console → upload publicly → link.
- [ ] **Step 5:** `pytest -q` all green; push to the public GitHub repo; verify it opens logged-out.
- [ ] **Step 6 (USER):** Fill the form. Prepared (non-`[do not use AI]`) fields: connectors = "None — custom Kafka producers (Python, Avro via Schema Registry)"; Flink query = `flink/03_anomalies.sql` + `flink/05_incidents.sql`; schema = `schemas/costguard_incidents-value.avsc` + `schemas/costguard_usage-value.avsc`; uses = Streaming Agents ✔, Lightning Tables ✔. **User writes the business-problem answer and takes the screenshot.**
- [ ] **Step 7:** After judging: stop all `costguard-` statements (and confirm `coldchain-` ones are stopped) to stop CFU billing.
