-- Step 1: Register Confluent-Hosted LLM (no external API keys required)
-- Catalog: payguard-hackathon | Database: payguard-cluster

CREATE MODEL IF NOT EXISTS payguard_llm
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
    'provider' = 'confluent',
    'task' = 'text_generation',
    'confluent.model' = 'anthropic.claude-haiku-4-5'
);
