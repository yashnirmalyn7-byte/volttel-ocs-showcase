package com.volttel.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;
import org.voltdb.VoltType;
import org.voltdb.types.TimestampType;

/**
 * Single-partition ACID Diameter CCR-U / CCR-T session reconciliation & refund.
 */
public class CommitUsage extends VoltProcedure {

    public final SQLStmt getSession = new SQLStmt(
        "SELECT session_id, service_type, tower_id, country_code, reserved_units, reserved_micros, state " +
        "FROM active_sessions WHERE subscriber_id = ? AND session_id = ?;"
    );

    public final SQLStmt getSubscriber = new SQLStmt(
        "SELECT wallet_micros, data_quota_kb, voice_quota_sec, used_data_kb, used_voice_sec " +
        "FROM subscribers WHERE subscriber_id = ?;"
    );

    public final SQLStmt closeSession = new SQLStmt(
        "UPDATE active_sessions SET consumed_units = ?, consumed_micros = ?, state = 'CLOSED', updated_ts = ? " +
        "WHERE subscriber_id = ? AND session_id = ?;"
    );

    public final SQLStmt refundSubscriber = new SQLStmt(
        "UPDATE subscribers " +
        "SET wallet_micros = ?, data_quota_kb = ?, voice_quota_sec = ?, used_data_kb = ?, used_voice_sec = ?, last_event_ts = ? " +
        "WHERE subscriber_id = ?;"
    );

    public final SQLStmt insertCdr = new SQLStmt(
        "INSERT INTO cdr_events VALUES (?, ?, ?, 'CCR-T', ?, ?, ?, ?, ?, ?, ?, 'GRANTED', ?, ?);"
    );

    public VoltTable run(long subscriberId, String eventId, String sessionId, long actualUnits) throws VoltAbortException {
        final TimestampType now = new TimestampType(getTransactionTime());

        voltQueueSQL(getSession, subscriberId, sessionId);
        voltQueueSQL(getSubscriber, subscriberId);
        VoltTable[] batch = voltExecuteSQL();

        VoltTable sessTbl = batch[0];
        if (!sessTbl.advanceRow()) {
            throw new VoltAbortException("Session not found: " + sessionId);
        }
        if (!"ACTIVE".equals(sessTbl.getString("state"))) {
            throw new VoltAbortException("Session already closed: " + sessionId);
        }
        String serviceType = sessTbl.getString("service_type");
        String towerId = sessTbl.getString("tower_id");
        String countryCode = sessTbl.getString("country_code");
        long reservedUnits = sessTbl.getLong("reserved_units");
        long reservedMicros = sessTbl.getLong("reserved_micros");

        VoltTable subTbl = batch[1];
        if (!subTbl.advanceRow()) {
            throw new VoltAbortException("Subscriber not found: " + subscriberId);
        }
        long wallet = subTbl.getLong("wallet_micros");
        long dataQuota = subTbl.getLong("data_quota_kb");
        long voiceQuota = subTbl.getLong("voice_quota_sec");
        long usedData = subTbl.getLong("used_data_kb");
        long usedVoice = subTbl.getLong("used_voice_sec");

        long clampedUnits = Math.max(0L, Math.min(actualUnits, reservedUnits));
        long actualMicros = reservedUnits > 0L ? (reservedMicros * clampedUnits) / reservedUnits : 0L;
        long refundUnits = reservedUnits - clampedUnits;
        long refundMicros = reservedMicros - actualMicros;

        long newWallet = wallet + refundMicros;
        if ("DATA".equals(serviceType)) {
            dataQuota += refundUnits;
            usedData = Math.max(0L, usedData - refundUnits);
        } else {
            voiceQuota += refundUnits;
            usedVoice = Math.max(0L, usedVoice - refundUnits);
        }

        voltQueueSQL(closeSession, clampedUnits, actualMicros, now, subscriberId, sessionId);
        voltQueueSQL(refundSubscriber, newWallet, dataQuota, voiceQuota, usedData, usedVoice, now, subscriberId);
        voltQueueSQL(insertCdr, eventId, subscriberId, sessionId, serviceType, towerId, countryCode,
            actualUnits, clampedUnits, actualMicros, newWallet, "RECONCILED_REFUND:" + refundUnits, now);
        voltExecuteSQL(true);

        VoltTable res = new VoltTable(
            new VoltTable.ColumnInfo("session_id", VoltType.STRING),
            new VoltTable.ColumnInfo("consumed_units", VoltType.BIGINT),
            new VoltTable.ColumnInfo("refund_units", VoltType.BIGINT),
            new VoltTable.ColumnInfo("refund_micros", VoltType.BIGINT),
            new VoltTable.ColumnInfo("balance_after_micros", VoltType.BIGINT)
        );
        res.addRow(sessionId, clampedUnits, refundUnits, refundMicros, newWallet);
        return res;
    }
}
