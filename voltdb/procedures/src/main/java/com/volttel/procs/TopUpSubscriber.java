package com.volttel.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;

/**
 * Single-partition wallet top-up & quota replenishment.
 */
public class TopUpSubscriber extends VoltProcedure {

    public final SQLStmt topUp = new SQLStmt(
        "UPDATE subscribers " +
        "SET wallet_micros = wallet_micros + ?, " +
        "    data_quota_kb = data_quota_kb + ?, " +
        "    voice_quota_sec = voice_quota_sec + ?, " +
        "    throttle_kbps = 0, " +
        "    status = 'ACTIVE' " +
        "WHERE subscriber_id = ?;"
    );

    public final SQLStmt getSub = new SQLStmt(
        "SELECT subscriber_id, msisdn, wallet_micros, data_quota_kb, voice_quota_sec, status, throttle_kbps " +
        "FROM subscribers WHERE subscriber_id = ?;"
    );

    public VoltTable run(long subscriberId, long addMicros, long addDataKb, long addVoiceSec) throws VoltAbortException {
        voltQueueSQL(topUp, addMicros, addDataKb, addVoiceSec, subscriberId);
        voltQueueSQL(getSub, subscriberId);
        VoltTable[] res = voltExecuteSQL(true);
        return res[1];
    }
}
