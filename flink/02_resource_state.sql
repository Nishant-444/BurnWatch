-- Live cost state per resource: one upsert row per resource_id, refreshed on every usage sample.
-- Short window (5 min) = recent activity; baseline window (30 min) = normal spend for this resource.
-- Dollars are deterministic math only: units x unit_price_usd_per_hour.
--
-- Flink requires all aggregates of one OVER aggregation to share a window, so the two windows are
-- nested: the inner query computes the 5-min aggregates, the outer one the 30-min baseline. Both
-- are per usage event (append-only) and event_ts stays the rowtime attribute throughout.
-- costguard_usage_enriched is also the input of flink/03_anomalies.sql (same windows by construction).
CREATE VIEW IF NOT EXISTS costguard_usage_enriched AS
SELECT
  resource_id, event_ts, source, resource_name, resource_type, team,
  units, unit, unit_price_usd_per_hour, records_in, records_out, status, running_since,
  cost_per_hour_usd,
  AVG(cost_per_hour_usd) OVER b AS baseline_cost_per_hour_usd,
  cost_per_hour_usd / NULLIF(AVG(cost_per_hour_usd) OVER b, 0) AS spend_ratio,
  records_in_short,
  avg_records_short,
  AVG(CAST(records_in AS DOUBLE)) OVER b AS avg_records_baseline,
  samples_short
FROM (
  SELECT
    resource_id, event_ts, source, resource_name, resource_type, team,
    units, unit, unit_price_usd_per_hour, records_in, records_out, status, running_since,
    cost_per_hour_usd,
    SUM(records_in) OVER s AS records_in_short,
    AVG(CAST(records_in AS DOUBLE)) OVER s AS avg_records_short,
    COUNT(*) OVER s AS samples_short
  FROM (
    SELECT *, units * unit_price_usd_per_hour AS cost_per_hour_usd FROM costguard_usage
  )
  WINDOW s AS (PARTITION BY resource_id ORDER BY event_ts
               RANGE BETWEEN INTERVAL '5' MINUTE PRECEDING AND CURRENT ROW)
)
WINDOW b AS (PARTITION BY resource_id ORDER BY event_ts
             RANGE BETWEEN INTERVAL '30' MINUTE PRECEDING AND CURRENT ROW);

INSERT INTO costguard_resource_state
SELECT resource_id, resource_name, team, source, status,
  cost_per_hour_usd, baseline_cost_per_hour_usd, spend_ratio,
  records_in_short, avg_records_short, avg_records_baseline, samples_short,
  running_since, event_ts AS last_seen_ts
FROM costguard_usage_enriched;
