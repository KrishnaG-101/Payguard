-- Step 4: Stage 2 Streaming Agent Triage (Enrich + AI_RUN_AGENT)
-- Joins flagged anomalies with customer_profiles and streams decisions to fraud_decisions.

CREATE TABLE fraud_decisions
WITH (
    'value.format' = 'json-registry',
    'changelog.mode' = 'append'
) AS
SELECT
    a.tx_id,
    a.customer_id,
    c.customer_name,
    c.tier AS customer_tier,
    c.home_country,
    c.lifetime_value,
    c.prior_chargebacks,
    a.merchant,
    a.merchant_category,
    a.country AS tx_country,
    a.channel,
    a.amount,
    a.expected_amount,
    a.event_ts,
    ag.status AS agent_status,
    ag.response AS agent_response_json
FROM tx_anomalies AS a
JOIN customer_profiles AS c
    ON a.customer_id = c.customer_id,
LATERAL TABLE(
    AI_RUN_AGENT(
        'payguard_triage_agent',
        CONCAT(
            'Transaction ID: ', a.tx_id,
            ' | Amount: $', CAST(a.amount AS STRING),
            ' (Expected baseline: $', CAST(ROUND(a.expected_amount, 2) AS STRING), ')',
            ' | Merchant: ', a.merchant, ' (', a.merchant_category, ')',
            ' | Tx Country: ', a.country,
            ' | Channel: ', a.channel,
            ' | Card Present: ', CAST(a.card_present AS STRING),
            ' || Customer: ', c.customer_name,
            ' | Tier: ', c.tier,
            ' | Home Country: ', c.home_country,
            ' | Avg Spend: $', CAST(c.avg_spend AS STRING),
            ' | Lifetime Value: $', CAST(c.lifetime_value AS STRING),
            ' | Prior Chargebacks: ', CAST(c.prior_chargebacks AS STRING)
        ),
        a.tx_id
    )
) AS ag(status, response);
