-- Feedback loop: a human REJECT or SNOOZE suppresses the resource for 24h.
-- costguard_anomalies (03) LEFT temporal-joins this table and drops events while until_ts is ahead.
-- Upsert on resource_id: the latest REJECT/SNOOZE for a resource wins.
INSERT INTO costguard_suppressions
SELECT resource_id,
  CONCAT(decision, ': ', COALESCE(reason, '')) AS reason,
  decided_at + INTERVAL '24' HOUR AS until_ts,
  decided_at AS updated_at
FROM costguard_decisions
WHERE decision IN ('REJECT', 'SNOOZE') AND resource_id IS NOT NULL;
