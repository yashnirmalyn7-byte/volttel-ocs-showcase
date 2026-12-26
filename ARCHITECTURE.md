# VoltTel OCS — Architecture, Process Flow & ER Diagrams

## 1. Solution Architecture

```mermaid
flowchart LR
    subgraph UI["Web Operations Console (localhost:8090)"]
        DASH["Live Telemetry SVG Charts<br/>& 1-Click Scenario Launcher"]
        SQL["@AdHoc SQL Lab &<br/>Policy Rule Toggles"]
        INS["Subscriber & 60s TTL<br/>Window Inspector"]
    end

    subgraph APP["VoltTel Java 21 Backend"]
        API["ApiHandler (HTTP/JSON)"]
        SIM["TrafficSimulator<br/>(Auto Real-Time Engine + Scenarios)"]
        MET["TelemetryMetrics<br/>(60s Ring Buffers, SP vs MP µs)"]
        ENG["HybridOcsEngine<br/>(VoltDbOcsEngine / SimulatedOcsEngine)"]
        BRG["EventStreamBridge<br/>(CSV Tailer + HMAC-SHA256)"]
    end

    subgraph VDB["Volt Active Data 15.2.0 Cluster"]
        P0["Partition 0..3 / kfactor=1<br/>subscribers, active_sessions,<br/>cdr_events, usage_window_events"]
        REP["Replicated Tables<br/>tariff_plans, policy_rules, cell_towers"]
        MV["Inline Materialized Views<br/>mv_decision_stats, mv_tower_load,<br/>mv_alert_summary, mv_subscriber_tier"]
        EXP["Export Stream<br/>policy_event_stream"]
    end

    subgraph DOWN["Async Downstream Consumers"]
        KAF["Apache Kafka (KRaft)<br/>volttel.policy.events"]
        WH["Webhook Sink<br/>/api/webhook/sink"]
    end

    DASH <--> API
    SQL <--> API
    INS <--> API
    API --> SIM
    API --> ENG
    SIM --> ENG
    SIM --> MET
    ENG <-->|"Binary Wire Protocol<br/>21212 / 21213"| P0
    REP -.->|"Zero-Hop Local Join"| P0
    P0 -->|"Same-Txn Update"| MV
    P0 -->|"Off Critical Path"| EXP
    EXP -->|"Rolling CSV"| BRG
    BRG --> KAF
    BRG --> WH
```

## 2. Charging & Policy Process Flow (`ReserveQuota` CCR-I)

```mermaid
sequenceDiagram
    participant Sim as TrafficSimulator / Client
    participant Eng as VoltDbOcsEngine
    participant Part as VoltDB Partition (subscriber_id)
    participant Stream as policy_event_stream
    participant Bridge as EventStreamBridge

    Sim->>Eng: ReserveQuota(subId, svc, tower, units)
    Eng->>Part: Single-partition wire call (no locks)
    Note over Part: 1. Read subscriber + local replicated<br/>tariff_plans, cell_towers, policy_rules<br/>2. Query 60s TTL usage_window_events<br/>3. Evaluate ROAMING_BLOCK, IMPOSSIBLE_TRAVEL,<br/>BURST_THROTTLE/BLOCK, LOW_BALANCE<br/>4. Deduct wallet micros & quota atomically<br/>5. Write cdr_events, active_sessions, window<br/>6. Update inline Materialized Views
    Part-->>Eng: Decision + QoS + balance + window count
    Eng-->>Sim: Return latency (µs) -> TelemetryMetrics
    Part--)Stream: Async emit alert (if THROTTLE/SURCHARGE/BLOCK)
    Stream--)Bridge: Tail CSV -> HMAC-SHA256 sign
    Bridge--)Bridge: Dispatch Kafka + Webhook POST
```

## 3. Entity Relationship Diagram

```mermaid
erDiagram
    TARIFF_PLANS ||--o{ SUBSCRIBERS : "replicated join (plan_id)"
    CELL_TOWERS ||--o{ CDR_EVENTS : "replicated join (tower_id)"
    SUBSCRIBERS ||--o{ ACTIVE_SESSIONS : "co-located (subscriber_id)"
    SUBSCRIBERS ||--o{ CDR_EVENTS : "co-located (subscriber_id)"
    SUBSCRIBERS ||--o{ USAGE_WINDOW_EVENTS : "co-located TTL 60s"
    SUBSCRIBERS ||--o{ POLICY_ALERTS : "co-located (subscriber_id)"

    TARIFF_PLANS {
        varchar plan_id PK
        varchar plan_name
        bigint data_rate_micros_mb
        bigint voice_rate_micros_sec
        int roam_multiplier_bps
        int throttle_kbps
        varchar priority_tier
    }

    POLICY_RULES {
        varchar rule_id PK
        varchar rule_name
        varchar service_type
        varchar condition_type
        bigint threshold_value
        varchar action
        tinyint enabled
    }

    CELL_TOWERS {
        varchar tower_id PK
        varchar region
        varchar country_code
        tinyint is_roaming
        int max_mbps
    }

    SUBSCRIBERS {
        bigint subscriber_id PK
        varchar msisdn
        varchar imsi
        varchar plan_id FK
        bigint wallet_micros
        bigint data_quota_kb
        bigint voice_quota_sec
        varchar status
        varchar last_tower_id
        varchar last_country
        timestamp last_event_ts
    }

    ACTIVE_SESSIONS {
        varchar session_id PK
        bigint subscriber_id PK
        varchar service_type
        varchar tower_id
        bigint reserved_units
        bigint reserved_micros
        varchar state
        varchar qos_class
    }

    CDR_EVENTS {
        varchar event_id PK
        bigint subscriber_id PK
        varchar session_id
        varchar event_type
        varchar service_type
        varchar tower_id
        bigint requested_units
        bigint granted_units
        bigint charge_micros
        varchar decision
        varchar policy_reason
        timestamp event_ts "TTL 600s"
    }

    USAGE_WINDOW_EVENTS {
        bigint subscriber_id
        varchar event_id
        varchar tower_id
        varchar country_code
        varchar service_type
        bigint units
        tinyint is_roaming
        timestamp event_ts "TTL 60s"
    }

    POLICY_ALERTS {
        varchar alert_id PK
        bigint subscriber_id PK
        varchar session_id
        varchar alert_type
        varchar severity
        varchar action
        varchar tower_id
        varchar country_code
        varchar details
        timestamp created_ts
    }
```
