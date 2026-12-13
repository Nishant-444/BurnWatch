# CostGuard

Real-time cloud-waste guard on Confluent Cloud (full README in progress — see `docs/superpowers/`).

## Lightning Tables notes

- Enable: `.venv\Scripts\python scripts\enable_lightning.py` — enables the 6 queryable topics
  (`costguard_resources`, `_resource_state`, `_incidents`, `_decisions`, `_actions`, `_suppressions`)
  and waits until each is `ACTIVE` (took under a minute on 2026-12-12).
- Query: `LightningClient(get_settings()).query(sql)` → `QueryResult(rows, ready)`. Values are
  typed from the result schema (DOUBLE/BIGINT/BOOLEAN); timestamps arrive as strings such as
  `2026-12-12 08:01:44.499000+00`.
- Verified 2026-12-12: single-table `SELECT … WHERE … ORDER BY … LIMIT` works.
  `COUNT(*)` / `SUM(...)` / `GROUP BY` do **not** work — HTTP 400 `QE_UNSUPPORTED_AGGREGATION`
  ("GROUP BY and aggregation functions are not supported."). The UI aggregates in Python.
- A table that is still being set up returns 404 → `ready=False` ("warming up"); 429 is retried once.

## Streaming Agent reads Lightning Tables over MCP

- `flink/07_mcp_tool.sql` creates `costguard_rtce_mcp` (`'type'='mcp_server'`, the Real-Time Context
  Engine endpoint `https://mcp.us-east-1.aws.confluent.cloud/mcp/v1/context-engine/organizations/<org>/environments/<env>/kafka-clusters/<lkc>`,
  `STREAMABLE_HTTP`, Basic auth = the Lightning Global API key as `username`/`password`) and
  `costguard_context_tool` (`'type'='mcp'`, `allowed_tools` `getMetadata,queryData`).
- The file holds `${LIGHTNING_API_KEY}`-style placeholders; `scripts/run_flink.py` fills them from
  `.env` at submit time (any setting, upper-cased). Confluent stores the statement with the
  credentials redacted (`'******'`).
- Run order: `07_mcp_tool.sql` **before** `04_agent.sql` (the agent is `USING TOOLS costguard_context_tool`).
- Before judging, the agent calls `queryData` on `costguard_decisions` for the anomaly's
  `resource_id` and weighs past human decisions (e.g. a REJECT "planned batch" → EXPECTED). Its
  reply carries a `history` field, kept in `costguard_incidents.raw_response`. If the tool fails,
  it decides from the evidence alone.

## Decision UI

`.venv\Scripts\uvicorn ui.app:app --port 8080` → http://localhost:8080 (local, unauthenticated).
Reads only Lightning Tables (polled every 3s via htmx), writes decisions to `costguard_decisions`
and demo triggers to `costguard_sim_commands`.

![CostGuard UI](docs/img/costguard-ui.png)
