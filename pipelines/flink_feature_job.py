"""Production PyFlink / Flink SQL reference pipeline for Super-App DSP.

Consumes Kafka multi-domain event topics, applies Two-Phase Salted Aggregation
for hot keys, and writes materialized features to Redis (Online) & ClickHouse (OLAP).
Run inside a Flink 1.19+ cluster with Kafka & JDBC/Redis connectors.
"""

FLINK_TWO_PHASE_SALTED_SQL = """
-- Source table backed by Kafka / Redpanda
CREATE TABLE commerce_events (
    event_id STRING,
    entity_pseudo STRING,
    event_type STRING,
    price DOUBLE,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'events.commerce.activity.v1',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'properties.group.id' = 'dsp-flink-commerce-v1',
    'format' = 'json'
);

-- Phase 1: Local pre-aggregation with dynamic salt bucket [0..11]
CREATE TEMPORARY VIEW local_salted_agg AS
SELECT
    entity_pseudo,
    MOD(ABS(HASH_CODE(event_id)), 12) AS salt_bucket,
    TUMBLE_END(event_time, INTERVAL '5' MINUTE) AS window_end,
    COUNT(*) AS partial_cnt,
    SUM(price) AS partial_sum
FROM commerce_events
GROUP BY
    entity_pseudo,
    MOD(ABS(HASH_CODE(event_id)), 12),
    TUMBLE(event_time, INTERVAL '5' MINUTE);

-- Phase 2: Global merge removing salt_bucket
SELECT
    entity_pseudo,
    window_end,
    SUM(partial_cnt) AS commerce_events_5m,
    SUM(partial_sum) AS cart_value_sum_5m
FROM local_salted_agg
GROUP BY entity_pseudo, window_end;
"""

if __name__ == "__main__":
    print(FLINK_TWO_PHASE_SALTED_SQL)
