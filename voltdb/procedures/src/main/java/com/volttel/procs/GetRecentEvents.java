package com.volttel.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;

/**
 * Fetches recent global CDR events, policy alerts, and subscriber list for the dashboard.
 */
public class GetRecentEvents extends VoltProcedure {

    public final SQLStmt recentCdrs = new SQLStmt(
        "SELECT event_id, subscriber_id, session_id, event_type, service_type, tower_id, country_code, " +
        "       requested_units, granted_units, charge_micros, balance_after_micros, decision, policy_reason, event_ts " +
        "FROM cdr_events ORDER BY event_ts DESC LIMIT 40;"
    );

    public final SQLStmt recentAlerts = new SQLStmt(
        "SELECT alert_id, subscriber_id, session_id, alert_type, severity, action, tower_id, country_code, details, created_ts " +
        "FROM policy_alerts ORDER BY created_ts DESC LIMIT 25;"
    );

    public final SQLStmt subscriberList = new SQLStmt(
        "SELECT subscriber_id, msisdn, full_name, plan_id, wallet_micros, data_quota_kb, voice_quota_sec, " +
        "       status, throttle_kbps, last_tower_id, last_country " +
        "FROM subscribers ORDER BY subscriber_id LIMIT 50;"
    );

    public VoltTable[] run() throws VoltAbortException {
        voltQueueSQL(recentCdrs);
        voltQueueSQL(recentAlerts);
        voltQueueSQL(subscriberList);
        return voltExecuteSQL(true);
    }
}
