-- =============================================================================
-- VoltTel OCS — Real-Time 5G Online Charging & Policy Control Schema (VoltDB)
-- Showcases:
--   1. Replicated reference tables (zero-network-hop local joins per partition)
--   2. Co-located partitioned tables on BIGINT subscriber_id
--   3. Native TTL row expiration (60s velocity window + 600s hot CDR buffer)
--   4. Inline synchronous Materialized Views (zero lag aggregations)
--   5. Export Stream for async Kafka / HMAC-webhook policy fan-out
--   6. Single-partition & multi-partition deterministic Java stored procedures
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. REPLICATED REFERENCE TABLES (Full copy on every partition site)
-- -----------------------------------------------------------------------------
CREATE TABLE tariff_plans (
    plan_id               VARCHAR(24)  NOT NULL,
    plan_name             VARCHAR(64)  NOT NULL,
    data_rate_micros_mb   BIGINT       NOT NULL,   -- integer micros ($1 = 1,000,000)
    voice_rate_micros_sec BIGINT       NOT NULL,
    roam_multiplier_bps   INTEGER      NOT NULL,   -- 10000 = 1.0x, 25000 = 2.5x
    throttle_kbps         INTEGER      NOT NULL,
    priority_tier         VARCHAR(16)  NOT NULL,
    PRIMARY KEY (plan_id)
);

CREATE TABLE policy_rules (
    rule_id          VARCHAR(32)  NOT NULL,
    rule_name        VARCHAR(64)  NOT NULL,
    service_type     VARCHAR(16)  NOT NULL,        -- ALL, DATA, VOICE
    condition_type   VARCHAR(32)  NOT NULL,        -- BURST_EVENTS, BURST_UNITS, IMPOSSIBLE_TRAVEL, ROAMING_BLOCK, LOW_BALANCE
    threshold_value  BIGINT       NOT NULL,
    action           VARCHAR(24)  NOT NULL,        -- THROTTLE, SURCHARGE, BLOCK
    enabled          TINYINT      NOT NULL,        -- 1 = enabled, 0 = disabled
    description      VARCHAR(200) NOT NULL,
    PRIMARY KEY (rule_id)
);

CREATE TABLE cell_towers (
    tower_id         VARCHAR(24)  NOT NULL,
    region           VARCHAR(32)  NOT NULL,
    country_code     VARCHAR(8)   NOT NULL,
    is_roaming       TINYINT      NOT NULL,        -- 0 = home, 1 = roaming
    max_mbps         INTEGER      NOT NULL,
    PRIMARY KEY (tower_id)
);

-- -----------------------------------------------------------------------------
-- 2. CO-LOCATED PARTITIONED TABLES (Sharded on BIGINT subscriber_id)
-- -----------------------------------------------------------------------------
CREATE TABLE subscribers (
    subscriber_id    BIGINT       NOT NULL,
    msisdn           VARCHAR(24)  NOT NULL,
    imsi             VARCHAR(24)  NOT NULL,
    full_name        VARCHAR(64)  NOT NULL,
    plan_id          VARCHAR(24)  NOT NULL,
    wallet_micros    BIGINT       NOT NULL,
    data_quota_kb    BIGINT       NOT NULL,
    voice_quota_sec  BIGINT       NOT NULL,
    used_data_kb     BIGINT       NOT NULL,
    used_voice_sec   BIGINT       NOT NULL,
    roaming_enabled  TINYINT      NOT NULL,
    throttle_kbps    INTEGER      NOT NULL,
    status           VARCHAR(16)  NOT NULL,        -- ACTIVE, THROTTLED, SUSPENDED
    last_tower_id    VARCHAR(24)  NOT NULL,
    last_country     VARCHAR(8)   NOT NULL,
    last_event_ts    TIMESTAMP    NOT NULL,
    PRIMARY KEY (subscriber_id)
);
PARTITION TABLE subscribers ON COLUMN subscriber_id;

CREATE TABLE active_sessions (
    session_id       VARCHAR(48)  NOT NULL,
    subscriber_id    BIGINT       NOT NULL,
    service_type     VARCHAR(16)  NOT NULL,        -- DATA, VOICE
    tower_id         VARCHAR(24)  NOT NULL,
    country_code     VARCHAR(8)   NOT NULL,
    reserved_units   BIGINT       NOT NULL,        -- KB for DATA, sec for VOICE
    reserved_micros  BIGINT       NOT NULL,
    consumed_units   BIGINT       NOT NULL,
    consumed_micros  BIGINT       NOT NULL,
    state            VARCHAR(16)  NOT NULL,        -- ACTIVE, CLOSED
    qos_class        VARCHAR(16)  NOT NULL,        -- 5QI-1, 5QI-5, 5QI-9, THROTTLED
    started_ts       TIMESTAMP    NOT NULL,
    updated_ts       TIMESTAMP    NOT NULL,
    PRIMARY KEY (subscriber_id, session_id)
);
PARTITION TABLE active_sessions ON COLUMN subscriber_id;
CREATE INDEX idx_sessions_sub_state ON active_sessions (subscriber_id, state);

CREATE TABLE cdr_events (
    event_id             VARCHAR(48)  NOT NULL,
    subscriber_id        BIGINT       NOT NULL,
    session_id           VARCHAR(48)  NOT NULL,
    event_type           VARCHAR(16)  NOT NULL,    -- CCR-I, CCR-U, CCR-T, TRANSFER
    service_type         VARCHAR(16)  NOT NULL,    -- DATA, VOICE, WALLET
    tower_id             VARCHAR(24)  NOT NULL,
    country_code         VARCHAR(8)   NOT NULL,
    requested_units      BIGINT       NOT NULL,
    granted_units        BIGINT       NOT NULL,
    charge_micros        BIGINT       NOT NULL,
    balance_after_micros BIGINT       NOT NULL,
    decision             VARCHAR(24)  NOT NULL,    -- GRANTED, GRANTED_THROTTLED, ROAMING_SURCHARGE, REJECTED_QUOTA, BLOCKED_POLICY
    policy_reason        VARCHAR(128) NOT NULL,
    event_ts             TIMESTAMP    NOT NULL,
    PRIMARY KEY (subscriber_id, event_id)
) USING TTL 600 SECONDS ON COLUMN event_ts;
PARTITION TABLE cdr_events ON COLUMN subscriber_id;
CREATE INDEX idx_cdr_sub_ts ON cdr_events (subscriber_id, event_ts);

-- 60-second sliding-window telemetry table — VoltDB automatically deletes expired rows!
CREATE TABLE usage_window_events (
    subscriber_id    BIGINT       NOT NULL,
    event_id         VARCHAR(48)  NOT NULL,
    tower_id         VARCHAR(24)  NOT NULL,
    country_code     VARCHAR(8)   NOT NULL,
    service_type     VARCHAR(16)  NOT NULL,
    units            BIGINT       NOT NULL,
    is_roaming       TINYINT      NOT NULL,
    event_ts         TIMESTAMP    NOT NULL
) USING TTL 60 SECONDS ON COLUMN event_ts;
PARTITION TABLE usage_window_events ON COLUMN subscriber_id;
CREATE INDEX idx_window_sub_ts ON usage_window_events (subscriber_id, event_ts);

CREATE TABLE policy_alerts (
    alert_id         VARCHAR(48)  NOT NULL,
    subscriber_id    BIGINT       NOT NULL,
    session_id       VARCHAR(48)  NOT NULL,
    alert_type       VARCHAR(32)  NOT NULL,        -- BURST_STORM, IMPOSSIBLE_TRAVEL, ROAMING_SURCHARGE, ROAMING_BLOCK, LOW_BALANCE, QUOTA_EXHAUSTED
    severity         VARCHAR(16)  NOT NULL,        -- LOW, MEDIUM, HIGH, CRITICAL
    action           VARCHAR(24)  NOT NULL,        -- THROTTLE, SURCHARGE, BLOCK
    tower_id         VARCHAR(24)  NOT NULL,
    country_code     VARCHAR(8)   NOT NULL,
    details          VARCHAR(256) NOT NULL,
    exported         TINYINT      NOT NULL,
    created_ts       TIMESTAMP    NOT NULL,
    PRIMARY KEY (subscriber_id, alert_id)
);
PARTITION TABLE policy_alerts ON COLUMN subscriber_id;
CREATE INDEX idx_alerts_sub_ts ON policy_alerts (subscriber_id, created_ts);

-- -----------------------------------------------------------------------------
-- 3. INLINE MATERIALIZED VIEWS (Synchronously updated inside every transaction)
-- -----------------------------------------------------------------------------
CREATE VIEW mv_decision_stats (
    decision,
    service_type,
    event_count,
    total_charge_micros,
    total_granted_units
) AS
SELECT
    decision,
    service_type,
    COUNT(*),
    SUM(charge_micros),
    SUM(granted_units)
FROM cdr_events
GROUP BY decision, service_type;

CREATE VIEW mv_tower_load (
    tower_id,
    country_code,
    event_count,
    total_units,
    total_charge_micros
) AS
SELECT
    tower_id,
    country_code,
    COUNT(*),
    SUM(granted_units),
    SUM(charge_micros)
FROM cdr_events
GROUP BY tower_id, country_code;

CREATE VIEW mv_alert_summary (
    alert_type,
    severity,
    action,
    alert_count
) AS
SELECT
    alert_type,
    severity,
    action,
    COUNT(*)
FROM policy_alerts
GROUP BY alert_type, severity, action;

CREATE VIEW mv_subscriber_tier (
    plan_id,
    status,
    sub_count,
    total_wallet_micros,
    total_used_data_kb
) AS
SELECT
    plan_id,
    status,
    COUNT(*),
    SUM(wallet_micros),
    SUM(used_data_kb)
FROM subscribers
GROUP BY plan_id, status;

-- -----------------------------------------------------------------------------
-- 4. EXPORT STREAM (Async durable handoff to policy_export CSV / Kafka bridge)
-- -----------------------------------------------------------------------------
CREATE STREAM policy_event_stream
EXPORT TO TARGET policy_export (
    alert_id         VARCHAR(48)  NOT NULL,
    subscriber_id    BIGINT       NOT NULL,
    session_id       VARCHAR(48)  NOT NULL,
    alert_type       VARCHAR(32)  NOT NULL,
    severity         VARCHAR(16)  NOT NULL,
    action           VARCHAR(24)  NOT NULL,
    tower_id         VARCHAR(24)  NOT NULL,
    country_code     VARCHAR(8)   NOT NULL,
    details          VARCHAR(256) NOT NULL,
    created_ts       TIMESTAMP    NOT NULL
);

-- -----------------------------------------------------------------------------
-- 5. STORED PROCEDURES (Single-Partition & Multi-Partition)
-- Note: For Java class procedures, VoltDB derives the procedure name from the class.
-- -----------------------------------------------------------------------------
CREATE PROCEDURE
    PARTITION ON TABLE subscribers COLUMN subscriber_id
    FROM CLASS com.volttel.procs.ReserveQuota;

CREATE PROCEDURE
    PARTITION ON TABLE subscribers COLUMN subscriber_id
    FROM CLASS com.volttel.procs.CommitUsage;

CREATE PROCEDURE
    PARTITION ON TABLE subscribers COLUMN subscriber_id
    FROM CLASS com.volttel.procs.TopUpSubscriber;

CREATE PROCEDURE
    PARTITION ON TABLE subscribers COLUMN subscriber_id
    FROM CLASS com.volttel.procs.GetSubscriberInspector;

-- Multi-partition ACID procedures (no single partition key)
CREATE PROCEDURE FROM CLASS com.volttel.procs.TransferFamilyQuota;
CREATE PROCEDURE FROM CLASS com.volttel.procs.TogglePolicyRule;
CREATE PROCEDURE FROM CLASS com.volttel.procs.GetNetworkSnapshot;
CREATE PROCEDURE FROM CLASS com.volttel.procs.GetRecentEvents;
