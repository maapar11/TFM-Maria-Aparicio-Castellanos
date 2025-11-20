-- Crear tabla principal si no existe
CREATE TABLE IF NOT EXISTS transaction_summary (
    id              SERIAL PRIMARY KEY,
    transaction_id  VARCHAR(100),
    event_time      TIMESTAMP,
    amount          NUMERIC(18, 2),
    country         VARCHAR(10),
    channel         VARCHAR(50),
    aml_risk_level  VARCHAR(50),
    risk_score      NUMERIC(10, 4),
    is_fraud        SMALLINT,
    model_version   VARCHAR(20)
);

-- Vista histórico completo
CREATE OR REPLACE VIEW hist_vw_events AS
SELECT
    transaction_id,
    event_time,
    amount,
    country,
    channel,
    aml_risk_level,
    risk_score,
    is_fraud,
    model_version
FROM transaction_summary
ORDER BY event_time DESC;

-- Vista fraudes por minuto
CREATE OR REPLACE VIEW v_fraude_por_minuto AS
SELECT
    date_trunc('minute', event_time) AS minuto,
    COUNT(*)::bigint AS total_transacciones,
    SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END)::bigint AS fraudes,
    CASE
        WHEN COUNT(*) = 0 THEN 0
        ELSE ROUND(
            100.0 * SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END) / COUNT(*),
            2
        )
    END AS fraude_pct
FROM transaction_summary
GROUP BY date_trunc('minute', event_time)
ORDER BY minuto;

-- Vista risk score medio por minuto
CREATE OR REPLACE VIEW v_risk_score_por_minuto AS
SELECT
    date_trunc('minute', event_time) AS minuto,
    ROUND(AVG(risk_score)::numeric, 4) AS risk_score_medio
FROM transaction_summary
GROUP BY date_trunc('minute', event_time)
ORDER BY minuto;
