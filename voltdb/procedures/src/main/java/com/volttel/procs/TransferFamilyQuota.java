package com.volttel.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;
import org.voltdb.VoltType;
import org.voltdb.types.TimestampType;

/**
 * Multi-partition ACID Family Wallet & Data Quota Transfer.
 * Coordinates atomically across two subscriber partitions with strict serializability.
 */
public class TransferFamilyQuota extends VoltProcedure {

    public final SQLStmt getSub = new SQLStmt(
        "SELECT subscriber_id, wallet_micros, data_quota_kb, last_tower_id, last_country " +
        "FROM subscribers WHERE subscriber_id = ?;"
    );

    public final SQLStmt updateSub = new SQLStmt(
        "UPDATE subscribers SET wallet_micros = ?, data_quota_kb = ?, last_event_ts = ? " +
        "WHERE subscriber_id = ?;"
    );

    public final SQLStmt insertCdr = new SQLStmt(
        "INSERT INTO cdr_events VALUES (?, ?, ?, 'TRANSFER', 'WALLET', ?, ?, ?, ?, ?, ?, ?, ?, ?);"
    );

    public VoltTable run(
            String eventId,
            long fromSubscriberId,
            long toSubscriberId,
            long amountMicros,
            long quotaKb) throws VoltAbortException {

        if (fromSubscriberId == toSubscriberId) {
            throw new VoltAbortException("Source and target subscriber must differ");
        }
        if (amountMicros < 0L || quotaKb < 0L || (amountMicros == 0L && quotaKb == 0L)) {
            throw new VoltAbortException("Transfer amount must be positive");
        }

        final TimestampType now = new TimestampType(getTransactionTime());

        voltQueueSQL(getSub, fromSubscriberId);
        voltQueueSQL(getSub, toSubscriberId);
        VoltTable[] batch = voltExecuteSQL();

        VoltTable fromTbl = batch[0];
        VoltTable toTbl = batch[1];
        if (!fromTbl.advanceRow()) {
            throw new VoltAbortException("Source subscriber not found: " + fromSubscriberId);
        }
        if (!toTbl.advanceRow()) {
            throw new VoltAbortException("Target subscriber not found: " + toSubscriberId);
        }

        long fromWallet = fromTbl.getLong("wallet_micros");
        long fromData = fromTbl.getLong("data_quota_kb");
        String fromTower = fromTbl.getString("last_tower_id");
        String fromCountry = fromTbl.getString("last_country");

        long toWallet = toTbl.getLong("wallet_micros");
        long toData = toTbl.getLong("data_quota_kb");
        String toTower = toTbl.getString("last_tower_id");
        String toCountry = toTbl.getString("last_country");

        if (fromWallet < amountMicros || fromData < quotaKb) {
            voltQueueSQL(insertCdr, eventId + "-R", fromSubscriberId, eventId, fromTower, fromCountry,
                quotaKb, 0L, 0L, fromWallet, "REJECTED_QUOTA", "TRANSFER_INSUFFICIENT_FUNDS", now);
            voltExecuteSQL(true);
            VoltTable rejected = new VoltTable(
                new VoltTable.ColumnInfo("event_id", VoltType.STRING),
                new VoltTable.ColumnInfo("status", VoltType.STRING),
                new VoltTable.ColumnInfo("from_balance_micros", VoltType.BIGINT),
                new VoltTable.ColumnInfo("to_balance_micros", VoltType.BIGINT)
            );
            rejected.addRow(eventId, "REJECTED_QUOTA", fromWallet, toWallet);
            return rejected;
        }

        long newFromWallet = fromWallet - amountMicros;
        long newFromData = fromData - quotaKb;
        long newToWallet = toWallet + amountMicros;
        long newToData = toData + quotaKb;

        voltQueueSQL(updateSub, newFromWallet, newFromData, now, fromSubscriberId);
        voltQueueSQL(updateSub, newToWallet, newToData, now, toSubscriberId);
        voltQueueSQL(insertCdr, eventId + "-D", fromSubscriberId, eventId, fromTower, fromCountry,
            quotaKb, quotaKb, amountMicros, newFromWallet, "GRANTED", "MULTI_PART_DEBIT->SUB-" + toSubscriberId, now);
        voltQueueSQL(insertCdr, eventId + "-C", toSubscriberId, eventId, toTower, toCountry,
            quotaKb, quotaKb, 0L, newToWallet, "GRANTED", "MULTI_PART_CREDIT<-SUB-" + fromSubscriberId, now);
        voltExecuteSQL(true);

        VoltTable res = new VoltTable(
            new VoltTable.ColumnInfo("event_id", VoltType.STRING),
            new VoltTable.ColumnInfo("status", VoltType.STRING),
            new VoltTable.ColumnInfo("from_balance_micros", VoltType.BIGINT),
            new VoltTable.ColumnInfo("to_balance_micros", VoltType.BIGINT)
        );
        res.addRow(eventId, "MULTI_PARTITION_ACID", newFromWallet, newToWallet);
        return res;
    }
}
