-- Step 3: Stage 1 ML Anomaly Funnel (ARIMA via ML_DETECT_ANOMALIES)
-- Filters out 90%+ of normal payment traffic before invoking the LLM agent.

CREATE TABLE tx_anomalies
WITH (
    'value.format' = 'json-registry',
    'changelog.mode' = 'append'
) AS
WITH scored AS (
    SELECT
        tx_id,
        customer_id,
        merchant,
        merchant_category,
        country,
        channel,
        amount,
        card_present,
        event_ts,
        ML_DETECT_ANOMALIES(
            CAST(amount AS DOUBLE),
            `$rowtime`,
            JSON_OBJECT(
                'minTrainingSize' VALUE 12,
                'confidencePercentage' VALUE 95.0
            )
        ) OVER (
            ORDER BY `$rowtime`
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS anomaly_result
    FROM transactions
)
SELECT
    tx_id,
    customer_id,
    merchant,
    merchant_category,
    country,
    channel,
    amount,
    card_present,
    event_ts,
    COALESCE(anomaly_result.forecast_value, 0.0) AS expected_amount,
    COALESCE(anomaly_result.upper_bound, 0.0) AS upper_bound,
    anomaly_result.is_anomaly AS is_anomaly
FROM scored
WHERE anomaly_result.is_anomaly = TRUE;
