-- One incident per anomaly: the Streaming Agent's verdict joined to the deterministic anomaly.
-- costguard_anomalies is append-only, as AI_RUN_AGENT requires; anomaly_id is the request id.
-- The reply is reduced to its outermost {...} (models sometimes wrap JSON in markdown fences),
-- then parsed field by field. Anything unusable falls back safely:
--   non-SUCCESS status or verdict not in the allowed set   -> verdict 'UNSURE'
--   verdict UNSURE, or action not in the allowed set       -> recommended_action 'NOTIFY_OWNER'
--   non-SUCCESS status, or missing rationale / confidence  -> fixed text / 0.0
-- raw_response keeps the agent's full reply for debugging.
INSERT INTO costguard_incidents
WITH judged AS (
  SELECT a.*, r.agent_status, r.response,
    REGEXP_EXTRACT(r.response, '(?s)\{.*\}', 0) AS reply_json
  FROM costguard_anomalies a,
  LATERAL TABLE(AI_RUN_AGENT('costguard_agent',
    CONCAT('kind=', a.kind, '; resource_id=', COALESCE(a.resource_id, 'unknown'),
           '; resource=', COALESCE(a.resource_name, a.resource_id),
           ' (', COALESCE(a.resource_type, 'unknown'), ', source ', COALESCE(a.source, 'unknown'), ')',
           '; owner=', COALESCE(a.owner, 'unknown'), ' team=', COALESCE(a.team, 'unknown'),
           ' env=', COALESCE(a.env, 'unknown'),
           '; expected_pattern=', COALESCE(a.expected_pattern, 'none'),
           '; evidence=', COALESCE(a.evidence, 'none')),
    a.anomaly_id)) AS r(agent_status, response)
),
parsed AS (
  SELECT *,
    CASE WHEN agent_status = 'SUCCESS'
              AND UPPER(TRIM(JSON_VALUE(reply_json, '$.verdict'))) IN ('WASTE', 'EXPECTED', 'UNSURE')
         THEN UPPER(TRIM(JSON_VALUE(reply_json, '$.verdict'))) ELSE 'UNSURE' END AS verdict_v,
    UPPER(TRIM(JSON_VALUE(reply_json, '$.recommended_action'))) AS action_raw
  FROM judged
)
SELECT anomaly_id AS incident_id, resource_id, resource_name, resource_type, source, kind,
  cost_per_hour_usd, usd_at_risk_per_day, evidence, owner, team, env, expected_pattern, detected_at,
  verdict_v AS verdict,
  CASE WHEN verdict_v <> 'UNSURE'
            AND action_raw IN ('STOP_STATEMENT', 'SCALE_DOWN', 'NOTIFY_OWNER', 'NONE')
       THEN action_raw ELSE 'NOTIFY_OWNER' END AS recommended_action,
  COALESCE(CASE WHEN agent_status = 'SUCCESS' THEN NULLIF(TRIM(JSON_VALUE(reply_json, '$.rationale')), '') END,
           'Agent response could not be parsed; owner review needed.') AS rationale,
  COALESCE(CASE WHEN agent_status = 'SUCCESS' THEN TRY_CAST(JSON_VALUE(reply_json, '$.confidence') AS DOUBLE) END,
           0.0) AS confidence,
  agent_status,
  response AS raw_response
FROM parsed;
