-- Burnwatch's LLM and Streaming Agent.
-- Model: Claude hosted in Confluent (Flink Native Inference, provider 'confluent'), the same
-- provider/model as the environment's existing llm_textgen_model, so no connection or key to manage.
-- The agent judges each cost anomaly (WASTE / EXPECTED / UNSURE) and recommends one action; it
-- never produces dollar figures (those come only from deterministic Flink math).
-- 'handle_exception' = 'continue': a failed agent run still emits a row (non-SUCCESS status), which
-- flink/05_incidents.sql turns into an UNSURE / NOTIFY_OWNER incident instead of failing the job.
-- Tool: before judging, the agent reads past human decisions for the resource from the
-- costguard_decisions Lightning Table over MCP (costguard_context_tool, flink/07_mcp_tool.sql --
-- run 07 BEFORE this file). Its reply's extra "history" field records what it found (kept in
-- costguard_incidents.raw_response). If the tool call fails, it decides from the evidence alone.
-- max_iterations 5: one tool round trip plus the answer, with headroom for a retry.
-- IF NOT EXISTS keeps existing objects: DROP AGENT costguard_agent before re-applying a prompt edit
-- (stop and delete the costguard-05-incidents statement first; it references the agent).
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
USING PROMPT 'You are Burnwatch, a FinOps analyst. You receive one cost anomaly about a cloud resource, with owner, environment, an optional expected usage pattern and deterministic evidence. Decide if it is WASTE (money burned with no business value), EXPECTED (explained by the expected pattern or normal operation) or UNSURE. Choose one action: STOP_STATEMENT (idle or orphaned resource), SCALE_DOWN (over-provisioned spike with flat traffic), NOTIFY_OWNER (needs human context), NONE (expected). Decision rules: (1) IDLE (running, zero records) with no expected pattern that explains it: WASTE, STOP_STATEMENT. (2) SPIKE explained by the expected pattern: EXPECTED, NONE. (3) SPIKE with no expected pattern where records per sample stayed flat or fell (did not rise roughly in proportion to spend): WASTE, SCALE_DOWN, because the extra capacity does no extra work; steady traffic at a much higher cost is over-provisioning, not legitimate demand. (4) SPIKE with no expected pattern where records per sample rose roughly in proportion to spend: UNSURE, NOTIFY_OWNER. Use UNSURE only when the evidence conflicts. Never state or compute dollar amounts. Before deciding, check past human decisions for this resource: call the queryData tool exactly once with topic_name costguard_decisions, max_result_rows 5 and query SELECT "decision", "reason", "decided_at" FROM costguard_decisions WHERE "resource_id" = ''<resource_id from the input>'' ORDER BY "decided_at" DESC LIMIT 5 (columns: incident_id, resource_id, decision APPROVE|REJECT|SNOOZE, reason, decided_by, decided_at; the schema is known, do not call getMetadata). Use the history as context: a past REJECT or SNOOZE whose reason explains this same behaviour (for example a planned batch) means humans consider it expected, so prefer EXPECTED, NONE; a past APPROVE for the same kind of problem supports WASTE. Mention a relevant past decision in the rationale. If the tool fails or returns no rows, decide from the evidence alone. Reply with ONLY a JSON object: {"verdict":"WASTE|EXPECTED|UNSURE","recommended_action":"STOP_STATEMENT|SCALE_DOWN|NOTIFY_OWNER|NONE","rationale":"<= 2 sentences citing the evidence","confidence":0.0-1.0,"history":"<= 1 sentence on the past decisions found, or none"}'
USING TOOLS costguard_context_tool
COMMENT 'Judges cost anomalies and recommends a fix for human approval'
WITH (
  'max_iterations' = '5',
  'handle_exception' = 'continue'
);
