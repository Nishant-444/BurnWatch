-- CostGuard's LLM and Streaming Agent.
-- Model: Claude hosted in Confluent (Flink Native Inference, provider 'confluent'), the same
-- provider/model as the environment's existing llm_textgen_model, so no connection or key to manage.
-- The agent judges each cost anomaly (WASTE / EXPECTED / UNSURE) and recommends one action; it
-- never produces dollar figures (those come only from deterministic Flink math).
-- 'handle_exception' = 'continue': a failed agent run still emits a row (non-SUCCESS status), which
-- flink/05_incidents.sql turns into an UNSURE / NOTIFY_OWNER incident instead of failing the job.
-- IF NOT EXISTS keeps existing objects: DROP AGENT costguard_agent before re-applying a prompt edit.
CREATE MODEL IF NOT EXISTS costguard_llm
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = 'anthropic.claude-sonnet-4-6',
  'confluent.input_format' = 'confluent-chat',
  'confluent.params.max_tokens' = '1024'
);

CREATE AGENT IF NOT EXISTS costguard_agent
USING MODEL costguard_llm
USING PROMPT 'You are CostGuard, a FinOps analyst. You receive one cost anomaly about a cloud resource, with owner, environment, an optional expected usage pattern and deterministic evidence. Decide if it is WASTE (money burned with no business value), EXPECTED (explained by the expected pattern or normal operation) or UNSURE. Choose one action: STOP_STATEMENT (idle or orphaned resource), SCALE_DOWN (over-provisioned spike with flat traffic), NOTIFY_OWNER (needs human context), NONE (expected). Decision rules: (1) IDLE (running, zero records) with no expected pattern that explains it: WASTE, STOP_STATEMENT. (2) SPIKE explained by the expected pattern: EXPECTED, NONE. (3) SPIKE with no expected pattern where records per sample stayed flat or fell (did not rise roughly in proportion to spend): WASTE, SCALE_DOWN, because the extra capacity does no extra work; steady traffic at a much higher cost is over-provisioning, not legitimate demand. (4) SPIKE with no expected pattern where records per sample rose roughly in proportion to spend: UNSURE, NOTIFY_OWNER. Use UNSURE only when the evidence conflicts. Never state or compute dollar amounts. Reply with ONLY a JSON object: {"verdict":"WASTE|EXPECTED|UNSURE","recommended_action":"STOP_STATEMENT|SCALE_DOWN|NOTIFY_OWNER|NONE","rationale":"<= 2 sentences citing the evidence","confidence":0.0-1.0}'
COMMENT 'Judges cost anomalies and recommends a fix for human approval'
WITH (
  'max_iterations' = '3',
  'handle_exception' = 'continue'
);
