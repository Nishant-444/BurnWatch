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

## Decision UI

`.venv\Scripts\uvicorn ui.app:app --port 8080` → http://localhost:8080 (local, unauthenticated).
Reads only Lightning Tables (polled every 3s via htmx), writes decisions to `costguard_decisions`
and demo triggers to `costguard_sim_commands`.

![CostGuard UI](docs/img/costguard-ui.png)
