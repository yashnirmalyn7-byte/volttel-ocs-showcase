package com.volttel;

import com.sun.net.httpserver.HttpServer;
import com.volttel.api.ApiHandler;
import com.volttel.config.AppConfig;
import com.volttel.service.EventStreamBridge;
import com.volttel.service.HybridOcsEngine;
import com.volttel.service.TelemetryMetrics;
import com.volttel.service.TrafficSimulator;

import java.net.InetSocketAddress;
import java.util.concurrent.Executors;

public class Main {
    public static void main(String[] args) throws Exception {
        AppConfig cfg = AppConfig.fromEnv();
        EventStreamBridge streamBridge = new EventStreamBridge(cfg);
        HybridOcsEngine engine = new HybridOcsEngine(cfg.voltdbHosts, streamBridge);
        TelemetryMetrics metrics = new TelemetryMetrics();
        TrafficSimulator simulator = new TrafficSimulator(engine, metrics);

        streamBridge.start();
        simulator.start();

        HttpServer server = HttpServer.create(new InetSocketAddress(cfg.port), 0);
        server.createContext("/", new ApiHandler(engine, metrics, simulator, streamBridge));
        server.setExecutor(Executors.newFixedThreadPool(16));
        server.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            simulator.close();
            streamBridge.close();
            engine.close();
            server.stop(0);
        }));

        System.out.println("============================================================");
        System.out.println("  VoltTel OCS — Automated 5G Charging & Policy Showcase");
        System.out.println("  Dashboard : http://localhost:" + cfg.port);
        System.out.println("  Engine    : " + engine.mode() + " (" + cfg.voltdbHosts + ")");
        System.out.println("  Kafka     : " + cfg.kafkaBootstrap + " / " + cfg.kafkaTopic);
        System.out.println("============================================================");
    }
}
