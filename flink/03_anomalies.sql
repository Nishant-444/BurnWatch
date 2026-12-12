-- Deterministic cost anomalies, evaluated on every usage event over the same windows as
-- costguard_resource_state (the costguard_usage_enriched view from flink/02_resource_state.sql).
--   IDLE : RUNNING with 0 records over the whole 5-min window (>= 10 samples for SIM @15s,
--          >= 3 for REAL @60s).
--   SPIKE: spend >= 3x its 30-min baseline. Emitted whether or not records rose with it; the
--          Streaming Agent decides EXPECTED vs WASTE using expected_pattern.
-- One anomaly per resource, kind and hour (anomaly_id), deduplicated keep-first (insert-only).
-- Enriched with the owner registry as of the event, and dropped while the resource is suppressed.
-- Dollars are deterministic math only.
INSERT INTO costguard_anomalies
SELECT anomaly_id, resource_id, resource_name, resource_type, source, kind,
  cost_per_hour_usd, usd_at_risk_per_day, evidence, owner, team, env, expected_pattern, detected_at
FROM (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY anomaly_id ORDER BY event_ts ASC) AS rn
  FROM (
    SELECT
      a.resource_id || ':' || a.kind || ':' || DATE_FORMAT(a.event_ts, 'yyyyMMddHH') AS anomaly_id,
      a.resource_id, a.resource_name, a.resource_type, a.source, a.kind,
      a.cost_per_hour_usd,
      CASE a.kind
        WHEN 'IDLE' THEN a.cost_per_hour_usd * 24
        ELSE (a.cost_per_hour_usd - a.baseline_cost_per_hour_usd) * 24
      END AS usd_at_risk_per_day,
      CASE a.kind
        WHEN 'IDLE' THEN
          'RUNNING with 0 records in last 5 min (' || CAST(a.samples_short AS STRING) || ' samples); '
          || 'running since ' || COALESCE(CAST(a.running_since AS STRING), 'unknown')
          || '; cost $' || CAST(CAST(a.cost_per_hour_usd AS DECIMAL(12, 2)) AS STRING) || '/h'
        ELSE
          'spend $' || CAST(CAST(a.cost_per_hour_usd AS DECIMAL(12, 2)) AS STRING) || '/h is '
          || CAST(CAST(a.spend_ratio AS DECIMAL(10, 1)) AS STRING) || 'x the 30-min baseline $'
          || CAST(CAST(a.baseline_cost_per_hour_usd AS DECIMAL(12, 2)) AS STRING) || '/h; '
          || 'records per sample: ' || CAST(CAST(a.avg_records_short AS DECIMAL(18, 0)) AS STRING)
          || ' in last 5 min vs ' || CAST(CAST(a.avg_records_baseline AS DECIMAL(18, 0)) AS STRING)
          || ' over 30 min'
      END AS evidence,
      r.owner, r.team, r.env, r.expected_pattern,
      a.event_ts AS detected_at,
      a.event_ts
    FROM (
      SELECT *,
        CASE
          WHEN status = 'RUNNING' AND records_in_short = 0
               AND samples_short >= (CASE WHEN source = 'REAL' THEN 3 ELSE 10 END) THEN 'IDLE'
          WHEN spend_ratio >= 3 THEN 'SPIKE'
        END AS kind
      FROM costguard_usage_enriched
    ) AS a
    JOIN costguard_resources FOR SYSTEM_TIME AS OF a.event_ts AS r
      ON a.resource_id = r.resource_id
    LEFT JOIN costguard_suppressions FOR SYSTEM_TIME AS OF a.event_ts AS s
      ON a.resource_id = s.resource_id
    WHERE a.kind IS NOT NULL
      AND (s.until_ts IS NULL OR s.until_ts < a.event_ts)
  )
)
WHERE rn = 1;
