-- CostGuard tables. Flink owns every costguard_* table: each CREATE TABLE creates the Kafka
-- topic and registers the Avro key/value schemas in Schema Registry.
-- Append tables: DISTRIBUTED BY the key, changelog append.
-- Upsert tables: PRIMARY KEY, changelog upsert, compacted topic (needed for Lightning Tables).
-- 'value.fields-include' = 'all' keeps the key column in the value record as well, so every
-- consumer (Python, Lightning Tables, exported .avsc) sees self-contained records.

-- Usage events from the simulator (SIM) and the collector (REAL).
CREATE TABLE IF NOT EXISTS costguard_usage (
  resource_id STRING NOT NULL,
  event_ts TIMESTAMP_LTZ(3),
  source STRING,
  resource_name STRING,
  resource_type STRING,
  team STRING,
  units DOUBLE,
  unit STRING,
  unit_price_usd_per_hour DOUBLE,
  records_in BIGINT,
  records_out BIGINT,
  status STRING,
  running_since TIMESTAMP_LTZ(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) DISTRIBUTED BY HASH(resource_id) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'all'
);

-- Owner registry: who owns a resource, its environment, expected pattern, allowlist flag.
CREATE TABLE IF NOT EXISTS costguard_resources (
  resource_id STRING NOT NULL,
  resource_name STRING,
  resource_type STRING,
  source STRING,
  owner STRING,
  team STRING,
  env STRING,
  expected_pattern STRING,
  action_allowlisted BOOLEAN,
  updated_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (resource_id) NOT ENFORCED,
  WATERMARK FOR updated_at AS updated_at - INTERVAL '5' SECOND
) WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'all'
);

-- Live cost state per resource (written by flink/02_resource_state.sql).
CREATE TABLE IF NOT EXISTS costguard_resource_state (
  resource_id STRING NOT NULL,
  resource_name STRING,
  team STRING,
  source STRING,
  status STRING,
  cost_per_hour_usd DOUBLE,
  baseline_cost_per_hour_usd DOUBLE,
  spend_ratio DOUBLE,
  records_in_short BIGINT,
  avg_records_short DOUBLE,
  avg_records_baseline DOUBLE,
  samples_short BIGINT,
  running_since TIMESTAMP_LTZ(3),
  last_seen_ts TIMESTAMP_LTZ(3),
  PRIMARY KEY (resource_id) NOT ENFORCED
) WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'all'
);

-- Deterministic cost anomalies (written by flink/03_anomalies.sql).
CREATE TABLE IF NOT EXISTS costguard_anomalies (
  anomaly_id STRING NOT NULL,
  resource_id STRING,
  resource_name STRING,
  resource_type STRING,
  source STRING,
  kind STRING,
  cost_per_hour_usd DOUBLE,
  usd_at_risk_per_day DOUBLE,
  evidence STRING,
  owner STRING,
  team STRING,
  env STRING,
  expected_pattern STRING,
  detected_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(anomaly_id) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'all'
);

-- Anomalies judged by the Streaming Agent (written by flink/05_incidents.sql).
CREATE TABLE IF NOT EXISTS costguard_incidents (
  incident_id STRING NOT NULL,
  resource_id STRING,
  resource_name STRING,
  resource_type STRING,
  source STRING,
  kind STRING,
  cost_per_hour_usd DOUBLE,
  usd_at_risk_per_day DOUBLE,
  evidence STRING,
  owner STRING,
  team STRING,
  env STRING,
  expected_pattern STRING,
  detected_at TIMESTAMP_LTZ(3),
  verdict STRING,
  recommended_action STRING,
  rationale STRING,
  confidence DOUBLE,
  agent_status STRING,
  raw_response STRING,
  PRIMARY KEY (incident_id) NOT ENFORCED
) WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'all'
);

-- Human decisions from the UI.
CREATE TABLE IF NOT EXISTS costguard_decisions (
  incident_id STRING NOT NULL,
  resource_id STRING,
  decision STRING,
  reason STRING,
  decided_by STRING,
  decided_at TIMESTAMP_LTZ(3),
  WATERMARK FOR decided_at AS decided_at - INTERVAL '5' SECOND
) DISTRIBUTED BY HASH(incident_id) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'all'
);

-- Executor results.
CREATE TABLE IF NOT EXISTS costguard_actions (
  incident_id STRING NOT NULL,
  resource_id STRING,
  source STRING,
  action STRING,
  `result` STRING,
  detail STRING,
  usd_per_hour_saved DOUBLE,
  executed_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(incident_id) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'all'
);

-- Resources suppressed after REJECT / SNOOZE (written by flink/06_suppressions.sql).
CREATE TABLE IF NOT EXISTS costguard_suppressions (
  resource_id STRING NOT NULL,
  reason STRING,
  until_ts TIMESTAMP_LTZ(3),
  updated_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (resource_id) NOT ENFORCED,
  WATERMARK FOR updated_at AS updated_at - INTERVAL '5' SECOND
) WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact',
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'all'
);

-- Demo scenario triggers from the UI / CLI to the simulator.
CREATE TABLE IF NOT EXISTS costguard_sim_commands (
  command_id STRING NOT NULL,
  command STRING,
  scenario STRING,
  issued_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(command_id) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'all'
);
