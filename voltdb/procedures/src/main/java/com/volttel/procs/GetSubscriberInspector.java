package com.volttel.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;
import org.voltdb.types.TimestampType;

/**
 * Single-partition deep subscriber inspector — returns profile, active sessions,
 * recent CDRs, recent policy alerts, and exact live 60s TTL sliding-window rows.
 */
public class GetSubscriberInspector extends VoltProcedure {

    public final SQLStmt getSub = new SQLStmt(
        "SELECT subscriber_id, msisdn, imsi, full_name, plan_id, wallet_micros, data_quota_kb, voice_quota_sec, " +
        "       used_data_kb, used_voice_sec, roaming_enabled, throttle_kbps, status, last_tower_id, last_country, last_event_ts " +
        "FROM subscribers WHERE subscriber_id = ?;"
    );

    public final SQLStmt getSessions = new SQLStmt(
        "SELECT session_id, service_type, tower_id, country_code, reserved_units, reserved_micros, consumed_units, state, qos_class, updated_ts " +
        "FROM active_sessions WHERE subscriber_id = ? ORDER BY updated_ts DESC LIMIT 12;"
    );

    public final SQLStmt getCdrs = new SQLStmt(
        "SELECT event_id, session_id, event_type, service_type, tower_id, country_code, requested_units, granted_units, charge_micros, decision, policy_reason, event_ts " +
        "FROM cdr_events WHERE subscriber_id = ? ORDER BY event_ts DESC LIMIT 20;"
    );

    public final SQLStmt getAlerts = new SQLStmt(
        "SELECT alert_id, alert_type, severity, action, tower_id, country_code, details, created_ts " +
        "FROM policy_alerts WHERE subscriber_id = ? ORDER BY created_ts DESC LIMIT 10;"
    );

    public final SQLStmt getWindowRows = new SQLStmt(
        "SELECT event_id, tower_id, country_code, service_type, units, is_roaming, event_ts " +
        "FROM usage_window_events WHERE subscriber_id = ? AND event_ts >= ? ORDER BY event_ts DESC LIMIT 30;"
    );

    public VoltTable[] run(long subscriberId) throws VoltAbortException {
        final long nowMs = getTransactionTime().getTime();
        final TimestampType windowStart = new TimestampType((nowMs - 60_000L) * 1000L);

        voltQueueSQL(getSub, subscriberId);
        voltQueueSQL(getSessions, subscriberId);
        voltQueueSQL(getCdrs, subscriberId);
        voltQueueSQL(getAlerts, subscriberId);
        voltQueueSQL(getWindowRows, subscriberId, windowStart);
        return voltExecuteSQL(true);
    }
}
