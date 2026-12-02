package org.ulpgc.bigdata.search;

import com.google.gson.Gson;
import com.hazelcast.map.IMap;
import io.javalin.Javalin;
import io.javalin.json.JavalinGson;
import org.ulpgc.bigdata.discovery.ConsulServiceRegistry;
import org.ulpgc.bigdata.hazelcast.HazelcastClusterManager;
import org.ulpgc.bigdata.hazelcast.PartitionTopologyInspector;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

public class DesignBSearchNode {

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault(
                "SEARCH_PORT", args.length > 0 ? args[0] : "8081"));
        String nodeId = System.getenv().getOrDefault(
                "NODE_ID", "search-node-" + port + "-" + UUID.randomUUID().toString().substring(0, 4));
        String consulUrl = System.getenv().getOrDefault("CONSUL_URL", "http://127.0.0.1:8500");
        String hzConfigPath = System.getenv().getOrDefault("HAZELCAST_CONFIG", "deploy/design_b/hazelcast.xml");

        HazelcastClusterManager clusterManager = new HazelcastClusterManager(hzConfigPath);
        PartitionTopologyInspector inspector = new PartitionTopologyInspector(clusterManager.getInstance());
        IMap<String, List<String>> invertedIndex = clusterManager.getInvertedIndexMap();

        // Datos semilla temporales si el mapa en RAM esta vacio para poder probar consultas
        invertedIndex.putIfAbsent("bigdata", List.of("doc_1", "doc_2"));
        invertedIndex.putIfAbsent("hazelcast", List.of("doc_2", "doc_3"));

        AtomicBoolean manualReady = new AtomicBoolean(true);
        Gson gson = new Gson();

        Javalin app = Javalin.create(config -> {
            config.http.defaultContentType = "application/json";
            config.jsonMapper(new JavalinGson(gson, true));
        });

        // 1. Readiness check para Consul (200 solo si Hazelcast esta activo y listo)
        app.get("/internal/health/ready", ctx -> {
            boolean hzRunning = clusterManager.getInstance().getLifecycleService().isRunning();
            if (hzRunning && manualReady.get()) {
                ctx.status(200).result("READY");
            } else {
                ctx.status(503).result("NOT_READY");
            }
        });

        // 2. Endpoint para simular perdida/recuperacion de readiness en pruebas de failover
        app.get("/internal/toggle-ready", ctx -> {
            boolean current = !manualReady.get();
            manualReady.set(current);
            ctx.status(200).result(current ? "READY (200)" : "NOT_READY (503)");
        });

        // 3. Consulta interna sobre el mapa distribuido de Hazelcast (enrutada desde /api/search por Nginx)
        app.get("/internal/search", ctx -> {
            if (!manualReady.get()) {
                ctx.status(503).json(Map.of("error", "Node not ready to serve index"));
                return;
            }
            String query = ctx.queryParam("q");
            if (query == null || query.isBlank()) {
                ctx.status(400).json(Map.of("error", "Missing query parameter 'q'"));
                return;
            }

            String normalizedTerm = query.trim().toLowerCase();
            List<String> postings = invertedIndex.getOrDefault(normalizedTerm, Collections.emptyList());

            Map<String, Object> response = new LinkedHashMap<>();
            response.put("query", normalizedTerm);
            response.put("served_by", nodeId);
            response.put("port", port);
            response.put("cluster_members", inspector.getActiveMemberCount());
            response.put("partition_info", inspector.inspectTermPlacement(normalizedTerm));
            response.put("results", postings);

            ctx.header("X-Backend-Node", nodeId + ":" + port);
            ctx.json(response);
        });

        // 4. Inspeccion interna de topologia y estado del cluster en RAM
        app.get("/internal/cluster/status", ctx -> {
            String term = ctx.queryParamAsClass("term", String.class).getOrDefault("bigdata");
            Map<String, Object> status = new LinkedHashMap<>();
            status.put("nodeId", nodeId);
            status.put("port", port);
            status.put("activeMembers", inspector.getActiveMemberCount());
            status.put("indexedTermsCount", invertedIndex.size());
            status.put("sampleTermPlacement", inspector.inspectTermPlacement(term));
            ctx.json(status);
        });

        app.start("127.0.0.1", port);

        ConsulServiceRegistry registry = new ConsulServiceRegistry(
                consulUrl,
                "search-service",
                nodeId,
                "127.0.0.1",
                port,
                "/internal/health/ready",
                List.of("design-b", "worker", "hazelcast")
        );
        registry.register();
    }
}