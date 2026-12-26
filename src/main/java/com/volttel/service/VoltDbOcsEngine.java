package com.volttel.service;

import com.volttel.model.Models.*;
import com.volttel.util.SeedData;
import org.voltdb.VoltTable;
import org.voltdb.VoltType;
import org.voltdb.client.Client;
import org.voltdb.client.ClientConfig;
import org.voltdb.client.ClientFactory;
import org.voltdb.client.ClientResponse;
import org.voltdb.types.TimestampType;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Live VoltDB Java Client engine connecting to one or more Volt Active Data 15.2.0 nodes.
 * Supports automatic HA client failover (VOLTDB_HOSTS=host1:21212,host2:21213),
 * @SystemInformation version introspection, @Statistics partition telemetry, and @AdHoc SQL.
 */
public class VoltDbOcsEngine implements OcsEngine {

    private final List<String> hosts;
    private final Client client;
    private final AtomicLong seq = new AtomicLong(System.currentTimeMillis() % 100000);
    private volatile String version = "unknown";
    private volatile String edition = "VoltDB";
    private volatile int hostCount = 1;
    private volatile int partitionCount = 4;
    private volatile int kfactor = 0;

    public VoltDbOcsEngine(List<String> hosts) throws Exception {
        this.hosts = hosts;
        ClientConfig cfg = new ClientConfig();
        cfg.setMaxOutstandingTxns(4096);
        this.client = ClientFactory.createClient(cfg);
        int connected = 0;
        Exception lastErr = null;
        for (String h : hosts) {
            try {
                String[] parts = h.split(":");
                String host = parts[0].trim();
                int port = parts.length > 1 ? Integer.parseInt(parts[1].trim()) : 21212;
                this.client.createConnection(host, port);
                connected++;
            } catch (Exception e) {
                lastErr = e;
            }
        }
        if (connected == 0) {
            throw lastErr != null ? lastErr : new IllegalStateException("Could not connect to any VoltDB host");
        }
        refreshClusterMetadata();
    }

    private void refreshClusterMetadata() {
        try {
            ClientResponse r = client.callProcedure("@SystemInformation", "OVERVIEW");
            if (r.getStatus() == ClientResponse.SUCCESS && r.getResults().length > 0) {
                VoltTable t = r.getResults()[0];
                while (t.advanceRow()) {
                    String key = t.getString("KEY");
                    String val = t.getString("VALUE");
                    if ("BUILDSTRING".equalsIgnoreCase(key) || "VERSION".equalsIgnoreCase(key)) {
                        version = val;
                    } else if ("EDITION".equalsIgnoreCase(key)) {
                        edition = val;
                    } else if ("CLUSTERSTATE".equalsIgnoreCase(key)) {
                        // ok
                    }
                }
            }
        } catch (Exception ignored) {}

        try {
            ClientResponse dep = client.callProcedure("@SystemInformation", "DEPLOYMENT");
            if (dep.getStatus() == ClientResponse.SUCCESS && dep.getResults().length > 0) {
                VoltTable t = dep.getResults()[0];
                while (t.advanceRow()) {
                    String prop = t.getString("PROPERTY");
                    String val = t.getString("VALUE");
                    if ("hostcount".equalsIgnoreCase(prop)) {
                        try { hostCount = Integer.parseInt(val); } catch (Exception ignored) {}
                    } else if ("kfactor".equalsIgnoreCase(prop)) {
                        try { kfactor = Integer.parseInt(val); } catch (Exception ignored) {}
                    }
                }
            }
        } catch (Exception ignored) {}

        try {
            ClientResponse pc = client.callProcedure("@Statistics", "TABLE", 0);
            if (pc.getStatus() == ClientResponse.SUCCESS && pc.getResults().length > 0) {
                Set<Integer> parts = new HashSet<>();
                VoltTable t = pc.getResults()[0];
                while (t.advanceRow()) {
                    if ("SUBSCRIBERS".equalsIgnoreCase(t.getString("TABLE_NAME"))) {
                        parts.add((int) t.getLong("PARTITION_ID"));
                    }
                }
                if (!parts.isEmpty()) partitionCount = parts.size();
            }
        } catch (Exception ignored) {}
    }

    @Override
    public String mode() { return "VOLTDB_LIVE"; }

    @Override
    public int partitionCount() { return partitionCount; }

    @Override
    public ReserveResult reserveQuota(ReserveRequest req) {
        String eventId = req.eventId() != null ? req.eventId() : "VTX-" + seq.incrementAndGet();
        String sessionId = req.sessionId() != null ? req.sessionId() : "SES-" + req.subscriberId() + "-" + seq.get();
        String svc = "VOICE".equalsIgnoreCase(req.serviceType()) ? "VOICE" : "DATA";
        long startNs = System.nanoTime();
        try {
            ClientResponse resp = client.callProcedure("ReserveQuota",
                req.subscriberId(), eventId, sessionId, svc, req.towerId(), req.requestedUnits());
            long latUs = Math.max(1L, (System.nanoTime() - startNs) / 1000L);
            if (resp.getStatus() != ClientResponse.SUCCESS) {
                throw new RuntimeException("ReserveQuota failed: " + resp.getStatusString());
            }
            VoltTable t = resp.getResults()[0];
            t.advanceRow();
            return new ReserveResult(
                t.getString("event_id"),
                t.getString("session_id"),
                t.getLong("subscriber_id"),
                t.getString("decision"),
                t.getString("policy_reason"),
                t.getString("qos_class"),
                t.getLong("granted_units"),
                t.getLong("charge_micros"),
                t.getLong("balance_after_micros"),
                t.getLong("window_event_count"),
                t.getLong("window_units"),
                t.getLong("exported") == 1L,
                t.getString("country_code"),
                t.getString("status"),
                latUs,
                partitionHint(req.subscriberId()),
                mode()
            );
        } catch (Exception e) {
            throw new RuntimeException("VoltDB ReserveQuota error: " + e.getMessage(), e);
        }
    }

    @Override
    public CommitResult commitUsage(long subscriberId, String eventId, String sessionId, long actualUnits) {
        long startNs = System.nanoTime();
        try {
            ClientResponse resp = client.callProcedure("CommitUsage", subscriberId, eventId, sessionId, actualUnits);
            long latUs = Math.max(1L, (System.nanoTime() - startNs) / 1000L);
            if (resp.getStatus() != ClientResponse.SUCCESS) {
                throw new RuntimeException(resp.getStatusString());
            }
            VoltTable t = resp.getResults()[0];
            t.advanceRow();
            return new CommitResult(
                t.getString("session_id"),
                t.getLong("consumed_units"),
                t.getLong("refund_units"),
                t.getLong("refund_micros"),
                t.getLong("balance_after_micros"),
                latUs
            );
        } catch (Exception e) {
            throw new RuntimeException("VoltDB CommitUsage error: " + e.getMessage(), e);
        }
    }

    @Override
    public TransferResult transferFamilyQuota(String eventId, long fromId, long toId, long amountMicros, long quotaKb) {
        long startNs = System.nanoTime();
        try {
            ClientResponse resp = client.callProcedure("TransferFamilyQuota", eventId, fromId, toId, amountMicros, quotaKb);
            long latUs = Math.max(1L, (System.nanoTime() - startNs) / 1000L);
            if (resp.getStatus() != ClientResponse.SUCCESS) {
                throw new RuntimeException(resp.getStatusString());
            }
            VoltTable t = resp.getResults()[0];
            t.advanceRow();
            return new TransferResult(
                t.getString("event_id"),
                t.getString("status"),
                fromId, toId,
                t.getLong("from_balance_micros"),
                t.getLong("to_balance_micros"),
                latUs, mode()
            );
        } catch (Exception e) {
            throw new RuntimeException("VoltDB TransferFamilyQuota error: " + e.getMessage(), e);
        }
    }

    @Override
    public PolicyRule togglePolicyRule(String ruleId, boolean enabled, long thresholdValue) {
        try {
            ClientResponse resp = client.callProcedure("TogglePolicyRule", ruleId, (byte) (enabled ? 1 : 0), thresholdValue);
            if (resp.getStatus() != ClientResponse.SUCCESS) throw new RuntimeException(resp.getStatusString());
            VoltTable t = resp.getResults()[0];
            t.advanceRow();
            return new PolicyRule(
                t.getString("rule_id"),
                t.getString("rule_name"),
                t.getString("service_type"),
                t.getString("condition_type"),
                t.getLong("threshold_value"),
                t.getString("action"),
                t.getLong("enabled") == 1L,
                t.getString("description")
            );
        } catch (Exception e) {
            throw new RuntimeException("VoltDB TogglePolicyRule error: " + e.getMessage(), e);
        }
    }

    @Override
    public Map<String, Object> topUpSubscriber(long subscriberId, long addMicros, long addDataKb, long addVoiceSec) {
        try {
            ClientResponse resp = client.callProcedure("TopUpSubscriber", subscriberId, addMicros, addDataKb, addVoiceSec);
            if (resp.getStatus() != ClientResponse.SUCCESS) throw new RuntimeException(resp.getStatusString());
            List<Map<String, Object>> rows = tableToMaps(resp.getResults()[0]);
            return rows.isEmpty() ? Map.of() : rows.get(0);
        } catch (Exception e) {
            throw new RuntimeException("VoltDB TopUpSubscriber error: " + e.getMessage(), e);
        }
    }

    @Override
    public Map<String, Object> getSubscriberInspector(long subscriberId) {
        try {
            ClientResponse resp = client.callProcedure("GetSubscriberInspector", subscriberId);
            if (resp.getStatus() != ClientResponse.SUCCESS) throw new RuntimeException(resp.getStatusString());
            VoltTable[] r = resp.getResults();
            List<Map<String, Object>> profile = tableToMaps(r[0]);
            List<Map<String, Object>> win = tableToMaps(r[4]);
            long nowMs = System.currentTimeMillis();
            for (Map<String, Object> m : win) {
                Object ts = m.get("event_ts");
                if (ts instanceof String s) {
                    try {
                        long ageSec = Math.max(0L, (nowMs - Instant.parse(s).toEpochMilli()) / 1000L);
                        m.put("ttl_remaining_sec", Math.max(0L, 60L - ageSec));
                    } catch (Exception ignored) {}
                }
            }
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("profile", profile.isEmpty() ? Map.of() : profile.get(0));
            out.put("sessions", tableToMaps(r[1]));
            out.put("cdrs", tableToMaps(r[2]));
            out.put("alerts", tableToMaps(r[3]));
            out.put("windowEvents", win);
            out.put("partitionHint", partitionHint(subscriberId));
            return out;
        } catch (Exception e) {
            throw new RuntimeException("VoltDB GetSubscriberInspector error: " + e.getMessage(), e);
        }
    }

    @Override
    public Map<String, Object> getNetworkSnapshot() {
        try {
            ClientResponse resp = client.callProcedure("GetNetworkSnapshot");
            if (resp.getStatus() != ClientResponse.SUCCESS) throw new RuntimeException(resp.getStatusString());
            VoltTable[] r = resp.getResults();
            List<Map<String, Object>> winRowsTbl = tableToMaps(r[5]);
            long winRows = 0L;
            if (!winRowsTbl.isEmpty() && winRowsTbl.get(0).get("window_rows") instanceof Number n) {
                winRows = n.longValue();
            }
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("decisionStats", tableToMaps(r[0]));
            out.put("towerLoad", tableToMaps(r[1]));
            out.put("alertSummary", tableToMaps(r[2]));
            out.put("subscriberTier", tableToMaps(r[3]));
            out.put("rules", tableToMaps(r[4]));
            out.put("windowRows", winRows);
            out.put("towers", SeedData.CELL_TOWERS);
            return out;
        } catch (Exception e) {
            throw new RuntimeException("VoltDB GetNetworkSnapshot error: " + e.getMessage(), e);
        }
    }

    @Override
    public Map<String, Object> getRecentEvents() {
        try {
            ClientResponse resp = client.callProcedure("GetRecentEvents");
            if (resp.getStatus() != ClientResponse.SUCCESS) throw new RuntimeException(resp.getStatusString());
            VoltTable[] r = resp.getResults();
            return Map.of(
                "cdrs", tableToMaps(r[0]),
                "alerts", tableToMaps(r[1]),
                "subscribers", tableToMaps(r[2])
            );
        } catch (Exception e) {
            throw new RuntimeException("VoltDB GetRecentEvents error: " + e.getMessage(), e);
        }
    }

    @Override
    public SqlResult runAdHocSql(String sql) {
        long startNs = System.nanoTime();
        try {
            ClientResponse resp;
            String trimmed = sql.trim();
            if (trimmed.toLowerCase().startsWith("exec ")) {
                String procCall = trimmed.substring(5).replace(";", "").trim();
                String[] tokens = procCall.split("[\\s,]+");
                Object[] args = Arrays.copyOfRange(tokens, 1, tokens.length, Object[].class);
                resp = client.callProcedure(tokens[0], args);
            } else {
                resp = client.callProcedure("@AdHoc", trimmed);
            }
            long latUs = Math.max(1L, (System.nanoTime() - startNs) / 1000L);
            if (resp.getStatus() != ClientResponse.SUCCESS) {
                return new SqlResult(List.of(), List.of(), latUs, 0, resp.getStatusString());
            }
            if (resp.getResults().length == 0) {
                return new SqlResult(List.of("status"), List.of(List.of("OK")), latUs, 1, null);
            }
            VoltTable t = resp.getResults()[0];
            List<String> cols = new ArrayList<>();
            for (int i = 0; i < t.getColumnCount(); i++) cols.add(t.getColumnName(i));
            List<List<Object>> rows = new ArrayList<>();
            while (t.advanceRow() && rows.size() < 200) {
                List<Object> row = new ArrayList<>();
                for (int i = 0; i < t.getColumnCount(); i++) row.add(readValue(t, i));
                rows.add(row);
            }
            return new SqlResult(cols, rows, latUs, rows.size(), null);
        } catch (Exception e) {
            long latUs = Math.max(1L, (System.nanoTime() - startNs) / 1000L);
            return new SqlResult(List.of(), List.of(), latUs, 0, e.getMessage());
        }
    }

    @Override
    public ClusterStatus getClusterStatus() {
        List<Map<String, Object>> partStats = new ArrayList<>();
        List<Map<String, Object>> nodes = new ArrayList<>();
        try {
            ClientResponse resp = client.callProcedure("@Statistics", "TABLE", 0);
            if (resp.getStatus() == ClientResponse.SUCCESS && resp.getResults().length > 0) {
                VoltTable t = resp.getResults()[0];
                Map<String, Map<String, Object>> byPartTable = new TreeMap<>();
                while (t.advanceRow()) {
                    String tbl = t.getString("TABLE_NAME");
                    if ("SUBSCRIBERS".equalsIgnoreCase(tbl) || "CDR_EVENTS".equalsIgnoreCase(tbl) || "USAGE_WINDOW_EVENTS".equalsIgnoreCase(tbl)) {
                        int pid = (int) t.getLong("PARTITION_ID");
                        long tuples = t.getLong("TUPLE_COUNT");
                        long memKb = t.getLong("TUPLE_ALLOCATED_MEMORY");
                        String key = tbl + "#" + pid;
                        byPartTable.putIfAbsent(key, Map.of(
                            "partition", pid, "table", tbl, "tuple_count", tuples, "memory_kb", memKb
                        ));
                    }
                }
                partStats.addAll(byPartTable.values());
            }
        } catch (Exception ignored) {}

        try {
            ClientResponse st = client.callProcedure("@SystemInformation", "OVERVIEW");
            if (st.getStatus() == ClientResponse.SUCCESS && st.getResults().length > 0) {
                VoltTable t = st.getResults()[0];
                Map<Integer, Map<String, Object>> nodeMap = new TreeMap<>();
                while (t.advanceRow()) {
                    int hid = (int) t.getLong("HOST_ID");
                    String key = t.getString("KEY");
                    String val = t.getString("VALUE");
                    Map<String, Object> nm = nodeMap.computeIfAbsent(hid, k -> {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("hostId", hid);
                        m.put("status", "LIVE");
                        return m;
                    });
                    if ("IPADDRESS".equalsIgnoreCase(key)) nm.put("ip", val);
                    if ("HOSTNAME".equalsIgnoreCase(key)) nm.put("host", val);
                    if ("CLUSTERSTATE".equalsIgnoreCase(key)) nm.put("role", val);
                }
                nodes.addAll(nodeMap.values());
            }
        } catch (Exception ignored) {}

        if (nodes.isEmpty()) {
            for (String h : hosts) nodes.add(Map.of("host", h, "status", "LIVE", "role", "ACTIVE"));
        }

        return new ClusterStatus("VOLTDB_LIVE", version, edition, hosts, Math.max(hostCount, nodes.size()),
            partitionCount, kfactor, true, partStats, nodes);
    }

    private List<Map<String, Object>> tableToMaps(VoltTable t) {
        List<Map<String, Object>> rows = new ArrayList<>();
        while (t.advanceRow()) {
            Map<String, Object> m = new LinkedHashMap<>();
            for (int i = 0; i < t.getColumnCount(); i++) {
                m.put(t.getColumnName(i).toLowerCase(Locale.ROOT), readValue(t, i));
            }
            rows.add(m);
        }
        return rows;
    }

    private Object readValue(VoltTable t, int col) {
        VoltType type = t.getColumnType(col);
        Object val = t.get(col, type);
        if (val == null || t.wasNull()) return null;
        if (val instanceof TimestampType ts) {
            return Instant.ofEpochMilli(ts.getTime() / 1000L).toString();
        }
        return val;
    }

    @Override
    public void close() {
        try { client.close(); } catch (Exception ignored) {}
    }
}
