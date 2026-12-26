package com.volttel.config;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

public final class AppConfig {
    public final int port;
    public final List<String> voltdbHosts;
    public final String kafkaBootstrap;
    public final String kafkaTopic;
    public final String webhookUrl;
    public final String webhookSecret;
    public final Path exportDir;

    public AppConfig(
            int port,
            List<String> voltdbHosts,
            String kafkaBootstrap,
            String kafkaTopic,
            String webhookUrl,
            String webhookSecret,
            Path exportDir) {
        this.port = port;
        this.voltdbHosts = voltdbHosts;
        this.kafkaBootstrap = kafkaBootstrap;
        this.kafkaTopic = kafkaTopic;
        this.webhookUrl = webhookUrl;
        this.webhookSecret = webhookSecret;
        this.exportDir = exportDir;
    }

    public static AppConfig fromEnv() {
        int port = parseInt(env("PORT", "8090"), 8090);
        String hostsRaw = env("VOLTDB_HOSTS", "127.0.0.1:21212");
        List<String> hosts = Arrays.stream(hostsRaw.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .toList();
        String kafkaBootstrap = env("KAFKA_BOOTSTRAP", "localhost:9092");
        String kafkaTopic = env("KAFKA_TOPIC", "volttel.policy.events");
        String webhookUrl = env("WEBHOOK_URL", "http://127.0.0.1:" + port + "/api/webhook/sink");
        String webhookSecret = env("WEBHOOK_SECRET", "volttel-demo-hmac-secret");
        Path exportDir = Path.of(env("VOLTDB_EXPORT_DIR", "voltdb/export"));
        return new AppConfig(port, hosts, kafkaBootstrap, kafkaTopic, webhookUrl, webhookSecret, exportDir);
    }

    private static String env(String key, String fallback) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? fallback : v.trim();
    }

    private static int parseInt(String raw, int fallback) {
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }
}
