package com.volttel.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;

/**
 * Multi-partition update of a replicated PCRF policy_rules row.
 * Instantaneously visible to every partition site on the very next transaction.
 */
public class TogglePolicyRule extends VoltProcedure {

    public final SQLStmt updateRule = new SQLStmt(
        "UPDATE policy_rules SET enabled = ?, threshold_value = ? WHERE rule_id = ?;"
    );

    public final SQLStmt getRule = new SQLStmt(
        "SELECT rule_id, rule_name, service_type, condition_type, threshold_value, action, enabled, description " +
        "FROM policy_rules WHERE rule_id = ?;"
    );

    public VoltTable run(String ruleId, byte enabled, long thresholdValue) throws VoltAbortException {
        voltQueueSQL(updateRule, enabled, thresholdValue, ruleId);
        voltQueueSQL(getRule, ruleId);
        VoltTable[] out = voltExecuteSQL(true);
        return out[1];
    }
}
