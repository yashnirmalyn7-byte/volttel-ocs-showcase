package com.volttel.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;

/**
 * Multi-partition snapshot reading all inline Materialized Views + policy rules + window row count.
 */
public class GetNetworkSnapshot extends VoltProcedure {

    public final SQLStmt decisionStats = new SQLStmt(
        "SELECT decision, service_type, event_count, total_charge_micros, total_granted_units " +
        "FROM mv_decision_stats ORDER BY decision, service_type;"
    );

    public final SQLStmt towerLoad = new SQLStmt(
        "SELECT tower_id, country_code, event_count, total_units, total_charge_micros " +
        "FROM mv_tower_load ORDER BY tower_id;"
    );

    public final SQLStmt alertSummary = new SQLStmt(
        "SELECT alert_type, severity, action, alert_count " +
        "FROM mv_alert_summary ORDER BY alert_count DESC, alert_type;"
    );

    public final SQLStmt subscriberTier = new SQLStmt(
        "SELECT plan_id, status, sub_count, total_wallet_micros, total_used_data_kb " +
        "FROM mv_subscriber_tier ORDER BY plan_id, status;"
    );

    public final SQLStmt rules = new SQLStmt(
        "SELECT rule_id, rule_name, service_type, condition_type, threshold_value, action, enabled, description " +
        "FROM policy_rules ORDER BY rule_id;"
    );

    public final SQLStmt ttlWindowCount = new SQLStmt(
        "SELECT COUNT(*) AS window_rows FROM usage_window_events;"
    );

    public VoltTable[] run() throws VoltAbortException {
        voltQueueSQL(decisionStats);
        voltQueueSQL(towerLoad);
        voltQueueSQL(alertSummary);
        voltQueueSQL(subscriberTier);
        voltQueueSQL(rules);
        voltQueueSQL(ttlWindowCount);
        return voltExecuteSQL(true);
    }
}
