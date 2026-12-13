-- MCP tool that lets costguard_agent read Lightning Tables through the Real-Time Context Engine MCP
-- server, so it can check past human decisions for a resource before judging a new anomaly.
-- Run BEFORE flink/04_agent.sql: the agent is created USING TOOLS costguard_context_tool.
-- Auth: HTTP Basic with the Global (Lightning) API key. The key never appears in this file:
-- scripts/run_flink.py fills the placeholders from .env at submit time.
-- Tools: queryData (SELECT/WHERE/ORDER BY/LIMIT on one topic, <= 200 rows) and getMetadata (schema).
-- IF NOT EXISTS keeps existing objects: DROP TOOL, then DROP CONNECTION, to change either.
CREATE CONNECTION IF NOT EXISTS costguard_rtce_mcp
COMMENT 'Lightning Tables (Real-Time Context Engine) MCP server for this cluster'
WITH (
  'type' = 'mcp_server',
  'endpoint' = 'https://mcp.${REGION}.${CLOUD}.confluent.cloud/mcp/v1/context-engine/organizations/${CONFLUENT_ORG_ID}/environments/${ENV_ID}/kafka-clusters/${CLUSTER_ID}',
  'username' = '${LIGHTNING_API_KEY}',
  'password' = '${LIGHTNING_API_SECRET}',
  'transport-type' = 'STREAMABLE_HTTP'
);

CREATE TOOL IF NOT EXISTS costguard_context_tool
USING CONNECTION costguard_rtce_mcp
COMMENT 'Read-only queries over Burnwatch Lightning Tables (past human decisions)'
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'getMetadata,queryData',
  'request_timeout' = '30'
);
