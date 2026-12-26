package com.volttel.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.volttel.config.AppConfig;
import com.volttel.model.Models.StreamEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Async downstream bridge for VoltDB Export Stream (policy_event_stream).
 *  - Tails rolling CSV files from voltdb/export/ (including node1/node2 HA subdirs)
 *  - Signs every event with HMAC-SHA256 (X-VoltTel-Signature)
 *  - Dispatches HTTP POST webhooks asynchronously (with built-in sink /api/webhook/sink)
 *  - Automatically activates real Kafka Producer + Consumer when localhost:9092 is reachable
 */
public class EventStreamBridge {

    private final AppConfig cfg;
    private final ObjectMapper mapper = new ObjectMapper();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final ScheduledExecutorService poller = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "volttel-export-poller"); t.setDaemon(true); return t;
    });
    private final ExecutorService webhookPool = Executors.newFixedThreadPool(2, r -> {
        Thread t = new Thread(r, "volttel-webhook"); t.setDaemon(true); return t;
    });

    private final Deque<StreamEvent> streamEvents = new ArrayDeque<>();
    private final Deque<Map<String, Object>> webhookLog = new ArrayDeque<>();
    private final Deque<Map<String, Object>> kafkaLog = new ArrayDeque<>();
    private final Map<Path, Long> fileOffsets = new ConcurrentHashMap<>();
    private final Set<String> seenAlertIds = ConcurrentHashMap.newKeySet();

    private final AtomicLong totalExported = new AtomicLong();
    private final AtomicLong totalWebhooksSent = new AtomicLong();
    private final AtomicLong totalWebhooksOk = new AtomicLong();
    private final AtomicLong totalKafkaProduced = new AtomicLong();
    private final AtomicLong totalKafkaConsumed = new AtomicLong();
    private final AtomicBoolean kafkaActive = new AtomicBoolean(false);
    private volatile KafkaProducer<String, String> producer;
    private volatile boolean closed = false;

    public EventStreamBridge(AppConfig cfg) {
        this.cfg = cfg;
    }

    public void start() {
        poller.scheduleWithFixedDelay(this::pollExportDirs, 2, 2, TimeUnit.SECONDS);
        poller.scheduleWithFixedDelay(this::ensureKafka, 1, 10, TimeUnit.SECONDS);
    }

    private boolean isKafkaPortOpen() {
        try {
            String[] hp = cfg.kafkaBootstrap.split(":");
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress(hp[0].trim(), Integer.parseInt(hp[1].trim())), 400);
                return true;
            }
        } catch (Exception e) {
            return false;
        }
    }

    private void ensureKafka() {
        if (closed || kafkaActive.get()) return;
        if (!isKafkaPortOpen()) return;
        try {
            Properties p = new Properties();
            p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.kafkaBootstrap);
            p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            p.put(ProducerConfig.ACKS_CONFIG, "1");
            p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
            this.producer = new KafkaProducer<>(p);
            kafkaActive.set(true);
            startKafkaConsumer();
            System.out.println("✔ Kafka bridge ACTIVE on " + cfg.kafkaBootstrap + " topic=" + cfg.kafkaTopic);
        } catch (Exception e) {
            kafkaActive.set(false);
        }
    }

    private void startKafkaConsumer() {
        Thread t = new Thread(() -> {
            Properties c = new Properties();
            c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.kafkaBootstrap);
            c.put(ConsumerConfig.GROUP_ID_CONFIG, "volttel-dashboard-" + UUID.randomUUID().toString().substring(0, 6));
            c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(c)) {
                consumer.subscribe(List.of(cfg.kafkaTopic));
                while (!closed && kafkaActive.get()) {
                    ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(500));
                    for (ConsumerRecord<String, String> r : recs) {
                        totalKafkaConsumed.incrementAndGet();
                        synchronized (kafkaLog) {
                            Map<String, Object> entry = new LinkedHashMap<>();
                            entry.put("topic", r.topic());
                            entry.put("partition", r.partition());
                            entry.put("offset", r.offset());
                            entry.put("key", r.key());
                            entry.put("payload", r.value());
                            entry.put("ts", Instant.now().toString());
                            kafkaLog.addFirst(entry);
                            while (kafkaLog.size() > 30) kafkaLog.removeLast();
                        }
                    }
                }
            } catch (Exception e) {
                kafkaActive.set(false);
            }
        }, "volttel-kafka-consumer");
        t.setDaemon(true);
        t.start();
    }

    private void pollExportDirs() {
        if (!Files.exists(cfg.exportDir)) return;
        try (var stream = Files.walk(cfg.exportDir, 2)) {
            stream.filter(p -> Files.isRegularFile(p) && p.toString().endsWith(".csv"))
                .forEach(this::tailCsv);
        } catch (IOException ignored) {}
    }

    private void tailCsv(Path file) {
        try {
            long size = Files.size(file);
            long offset = fileOffsets.getOrDefault(file, 0L);
            if (size <= offset) return;
            List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
            long lineIdx = 0;
            for (String line : lines) {
                lineIdx++;
                if (line.isBlank()) continue;
                String[] cols = parseCsvLine(line);
                // VoltDB export CSV prepends 6 metadata columns (TXN_ID, TXN_TS, SEQ, PART_ID, SITE_ID, EXPORT_OP)
                if (cols.length < 16) continue;
                String alertId = cols[6];
                if (!alertId.startsWith("ALT-") || !seenAlertIds.add(alertId)) continue;
                StreamEvent ev = new StreamEvent(
                    alertId,
                    parseLongSafe(cols[7]),
                    cols[8],
                    cols[9],
                    cols[10],
                    cols[11],
                    cols[12],
                    cols[13],
                    cols[14],
                    cols[15],
                    "VOLTDB_EXPORT_CSV",
                    ""
                );
                publish(ev);
            }
            fileOffsets.put(file, size);
        } catch (Exception ignored) {}
    }

    public void publish(StreamEvent ev) {
        if (ev == null) return;
        try {
            String json = mapper.writeValueAsString(ev);
            String sig = hmacSha256(json, cfg.webhookSecret);
            StreamEvent signed = new StreamEvent(
                ev.alertId(), ev.subscriberId(), ev.sessionId(), ev.alertType(),
                ev.severity(), ev.action(), ev.towerId(), ev.countryCode(),
                ev.details(), ev.createdTs(), ev.source(), sig
            );
            totalExported.incrementAndGet();
            synchronized (streamEvents) {
                streamEvents.addFirst(signed);
                while (streamEvents.size() > 50) streamEvents.removeLast();
            }
            if (kafkaActive.get() && producer != null) {
                producer.send(new ProducerRecord<>(cfg.kafkaTopic, String.valueOf(ev.subscriberId()), json),
                    (meta, err) -> { if (err == null) totalKafkaProduced.incrementAndGet(); });
            }
            webhookPool.submit(() -> dispatchWebhook(json, sig, ev.alertId()));
        } catch (Exception ignored) {}
    }

    private void dispatchWebhook(String json, String sig, String alertId) {
        totalWebhooksSent.incrementAndGet();
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(cfg.webhookUrl))
                .timeout(Duration.ofSeconds(2))
                .header("Content-Type", "application/json")
                .header("X-VoltTel-Signature", "sha256=" + sig)
                .header("X-VoltTel-Event-Id", alertId)
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                totalWebhooksOk.incrementAndGet();
            }
        } catch (Exception ignored) {}
    }

    public boolean recordWebhookSink(String body, String sigHeader) {
        String expected = "sha256=" + hmacSha256(body, cfg.webhookSecret);
        boolean verified = expected.equals(sigHeader);
        synchronized (webhookLog) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("verified", verified);
            m.put("signature", sigHeader != null ? sigHeader.substring(0, Math.min(24, sigHeader.length())) + "..." : "");
            m.put("payload", body);
            m.put("ts", Instant.now().toString());
            webhookLog.addFirst(m);
            while (webhookLog.size() > 30) webhookLog.removeLast();
        }
        return verified;
    }

    public Map<String, Object> snapshot() {
        synchronized (this) {
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("kafkaActive", kafkaActive.get());
            out.put("kafkaBootstrap", cfg.kafkaBootstrap);
            out.put("kafkaTopic", cfg.kafkaTopic);
            out.put("webhookUrl", cfg.webhookUrl);
            out.put("totalExported", totalExported.get());
            out.put("totalWebhooksSent", totalWebhooksSent.get());
            out.put("totalWebhooksOk", totalWebhooksOk.get());
            out.put("totalKafkaProduced", totalKafkaProduced.get());
            out.put("totalKafkaConsumed", totalKafkaConsumed.get());
            synchronized (streamEvents) { out.put("events", new ArrayList<>(streamEvents)); }
            synchronized (webhookLog) { out.put("webhookLog", new ArrayList<>(webhookLog)); }
            synchronized (kafkaLog) { out.put("kafkaLog", new ArrayList<>(kafkaLog)); }
            return out;
        }
    }

    private static String hmacSha256(String data, String secret) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] raw = mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(raw.length * 2);
            for (byte b : raw) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (Exception e) {
            return "err";
        }
    }

    private static long parseLongSafe(String s) {
        try { return Long.parseLong(s.trim()); } catch (Exception e) { return 0L; }
    }

    private static String[] parseCsvLine(String line) {
        List<String> out = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        boolean inQuotes = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"') {
                inQuotes = !inQuotes;
            } else if (c == ',' && !inQuotes) {
                out.add(cur.toString());
                cur.setLength(0);
            } else {
                cur.append(c);
            }
        }
        out.add(cur.toString());
        return out.toArray(new String[0]);
    }

    public void close() {
        closed = true;
        poller.shutdownNow();
        webhookPool.shutdownNow();
        if (producer != null) {
            try { producer.close(Duration.ofSeconds(1)); } catch (Exception ignored) {}
        }
    }
}
