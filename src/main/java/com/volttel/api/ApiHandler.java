package com.volttel.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.volttel.model.Models.*;
import com.volttel.service.*;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

public class ApiHandler implements HttpHandler {

    private final HybridOcsEngine engine;
    private final TelemetryMetrics metrics;
    private final TrafficSimulator simulator;
    private final EventStreamBridge streamBridge;
    private final ObjectMapper mapper = new ObjectMapper();

    public ApiHandler(HybridOcsEngine engine, TelemetryMetrics metrics, TrafficSimulator simulator, EventStreamBridge streamBridge) {
        this.engine = engine;
        this.metrics = metrics;
        this.simulator = simulator;
        this.streamBridge = streamBridge;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        String method = ex.getRequestMethod();
        String path = ex.getRequestURI().getPath();
        if ("OPTIONS".equalsIgnoreCase(method)) {
            sendJson(ex, 204, "");
            return;
        }
        try {
            if (path.startsWith("/api/")) {
                handleApi(ex, method, path);
            } else {
                serveStatic(ex, path);
            }
        } catch (IllegalArgumentException e) {
            sendJsonObj(ex, 400, Map.of("error", e.getMessage()));
        } catch (Exception e) {
            sendJsonObj(ex, 500, Map.of("error", e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName()));
        }
    }

    private void handleApi(HttpExchange ex, String method, String path) throws IOException {
        switch (path) {
            case "/api/dashboard" -> {
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("cluster", engine.getClusterStatus());
                out.put("telemetry", metrics.snapshot(engine.partitionCount()));
                out.put("simulator", simulator.status());
                out.put("network", engine.getNetworkSnapshot());
                out.put("recent", engine.getRecentEvents());
                out.put("benchmarks", simulator.getBenchmarkHistory());
                out.put("streams", streamBridge.snapshot());
                out.put("connectError", engine.getLastConnectError());
                sendJsonObj(ex, 200, out);
            }
            case "/api/cluster/reconnect" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                ClusterStatus cs = engine.reconnect(streamBridge);
                sendJsonObj(ex, 200, Map.of("cluster", cs, "error", engine.getLastConnectError() == null ? "" : engine.getLastConnectError()));
            }
            case "/api/simulator/toggle" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                JsonNode body = readJson(ex);
                boolean run = body.has("running") ? body.get("running").asBoolean() : !(Boolean) simulator.status().get("running");
                simulator.setRunning(run);
                sendJsonObj(ex, 200, simulator.status());
            }
            case "/api/simulator/config" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                JsonNode b = readJson(ex);
                simulator.configure(
                    b.path("targetTps").asInt(20),
                    b.path("roamPct").asInt(15),
                    b.path("transferPct").asInt(8),
                    b.path("voicePct").asInt(25)
                );
                sendJsonObj(ex, 200, simulator.status());
            }
            case "/api/simulator/scenario" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                JsonNode b = readJson(ex);
                String id = b.path("scenarioId").asText("");
                if ("STOP".equalsIgnoreCase(id)) {
                    simulator.stopScenario();
                    sendJsonObj(ex, 200, simulator.status());
                } else {
                    int dur = b.path("durationSec").asInt(0);
                    sendJsonObj(ex, 200, simulator.launchScenario(id, dur));
                }
            }
            case "/api/benchmark" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                JsonNode b = readJson(ex);
                BenchmarkResult br = simulator.runBenchmark(
                    b.path("label").asText(""),
                    b.path("totalRequests").asInt(300),
                    b.path("concurrency").asInt(12),
                    b.path("multiPartPct").asInt(10),
                    b.path("hotKeyPct").asInt(0)
                );
                sendJsonObj(ex, 200, Map.of("result", br, "history", simulator.getBenchmarkHistory()));
            }
            case "/api/reserve" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                JsonNode b = readJson(ex);
                ReserveRequest req = new ReserveRequest(
                    b.path("subscriberId").asLong(1001L),
                    b.path("serviceType").asText("DATA"),
                    b.path("towerId").asText("US-WEST-01"),
                    b.path("requestedUnits").asLong(1024L),
                    null, null
                );
                ReserveResult rr = engine.reserveQuota(req);
                metrics.recordSinglePartition(rr.decision(), rr.latencyUs(), rr.partitionHint());
                sendJsonObj(ex, 200, rr);
            }
            case "/api/commit" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                JsonNode b = readJson(ex);
                CommitResult cr = engine.commitUsage(
                    b.path("subscriberId").asLong(1001L),
                    "CMT-" + System.nanoTime() % 1_000_000L,
                    b.path("sessionId").asText(""),
                    b.path("actualUnits").asLong(512L)
                );
                metrics.recordSinglePartition("GRANTED", cr.latencyUs(), engine.partitionHint(b.path("subscriberId").asLong(1001L)));
                sendJsonObj(ex, 200, cr);
            }
            case "/api/transfer" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                JsonNode b = readJson(ex);
                TransferResult tr = engine.transferFamilyQuota(
                    "TRF-" + System.currentTimeMillis() % 1_000_000L,
                    b.path("fromSubscriberId").asLong(1001L),
                    b.path("toSubscriberId").asLong(1002L),
                    b.path("amountMicros").asLong(1_000_000L),
                    b.path("quotaKb").asLong(4096L)
                );
                metrics.recordMultiPartition(tr.status(), tr.latencyUs());
                sendJsonObj(ex, 200, tr);
            }
            case "/api/topup" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                JsonNode b = readJson(ex);
                sendJsonObj(ex, 200, engine.topUpSubscriber(
                    b.path("subscriberId").asLong(1001L),
                    b.path("addMicros").asLong(25_000_000L),
                    b.path("addDataKb").asLong(5_242_880L),
                    b.path("addVoiceSec").asLong(7200L)
                ));
            }
            case "/api/policy/toggle" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                JsonNode b = readJson(ex);
                sendJsonObj(ex, 200, engine.togglePolicyRule(
                    b.path("ruleId").asText(""),
                    b.path("enabled").asBoolean(true),
                    b.path("thresholdValue").asLong(6L)
                ));
            }
            case "/api/subscriber" -> {
                String q = ex.getRequestURI().getQuery();
                long id = 1001L;
                if (q != null) {
                    for (String p : q.split("&")) {
                        if (p.startsWith("id=")) {
                            try { id = Long.parseLong(p.substring(3)); } catch (NumberFormatException ignored) {}
                        }
                    }
                }
                sendJsonObj(ex, 200, engine.getSubscriberInspector(id));
            }
            case "/api/sql" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                JsonNode b = readJson(ex);
                sendJsonObj(ex, 200, engine.runAdHocSql(b.path("sql").asText("SELECT * FROM mv_decision_stats;")));
            }
            case "/api/webhook/sink" -> {
                if ("GET".equals(method)) {
                    sendJsonObj(ex, 200, Map.of("info", "VoltTel built-in HMAC-SHA256 webhook sink (POST endpoint)", "webhookLog", streamBridge.snapshot().get("webhookLog")));
                    return;
                }
                String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String sig = ex.getRequestHeaders().getFirst("X-VoltTel-Signature");
                boolean ok = streamBridge.recordWebhookSink(body, sig);
                sendJsonObj(ex, 200, Map.of("received", true, "hmacVerified", ok));
            }
            case "/api/stream/test" -> {
                if (!"POST".equals(method)) { methodNotAllowed(ex); return; }
                StreamEvent ev = new StreamEvent(
                    "ALT-TEST-" + (System.currentTimeMillis() % 100000), 1001L, "SES-TEST",
                    "MANUAL_TEST", "MEDIUM", "ALERT", "JP-TOK-01", "JP",
                    "Manual verification event published to Kafka & HMAC webhook sink.",
                    java.time.Instant.now().toString(), "API_TEST", ""
                );
                streamBridge.publish(ev);
                sendJsonObj(ex, 200, Map.of("published", true, "event", ev));
            }
            default -> sendJsonObj(ex, 404, Map.of("error", "Not found: " + path));
        }
    }

    private void serveStatic(HttpExchange ex, String path) throws IOException {
        String resource = path.equals("/") ? "/web/index.html" : "/web" + path;
        if (resource.contains("..")) {
            sendJsonObj(ex, 403, Map.of("error", "Forbidden"));
            return;
        }
        try (InputStream is = ApiHandler.class.getResourceAsStream(resource)) {
            if (is == null) {
                sendJsonObj(ex, 404, Map.of("error", "Asset not found: " + resource));
                return;
            }
            byte[] bytes = is.readAllBytes();
            ex.getResponseHeaders().set("Content-Type", contentType(resource));
            ex.getResponseHeaders().set("Cache-Control", "no-store");
            ex.sendResponseHeaders(200, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.getResponseBody().close();
        }
    }

    private static String contentType(String path) {
        if (path.endsWith(".html")) return "text/html; charset=utf-8";
        if (path.endsWith(".css")) return "text/css; charset=utf-8";
        if (path.endsWith(".js")) return "application/javascript; charset=utf-8";
        if (path.endsWith(".svg")) return "image/svg+xml";
        return "application/octet-stream";
    }

    private JsonNode readJson(HttpExchange ex) throws IOException {
        String raw = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        return raw.isBlank() ? mapper.createObjectNode() : mapper.readTree(raw);
    }

    private void methodNotAllowed(HttpExchange ex) throws IOException {
        sendJsonObj(ex, 405, Map.of("error", "Method not allowed"));
    }

    private void sendJsonObj(HttpExchange ex, int status, Object obj) throws IOException {
        sendJson(ex, status, mapper.writeValueAsString(obj));
    }

    private void sendJson(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
        ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
        if (status == 204) {
            ex.sendResponseHeaders(204, -1);
            ex.close();
            return;
        }
        ex.sendResponseHeaders(status, bytes.length);
        ex.getResponseBody().write(bytes);
        ex.getResponseBody().close();
    }
}
