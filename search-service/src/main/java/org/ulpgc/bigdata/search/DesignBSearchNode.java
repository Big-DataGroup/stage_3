package org.ulpgc.bigdata.search;

import com.google.gson.Gson;
import com.hazelcast.map.IMap;
import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.json.JavalinGson;
import org.ulpgc.bigdata.discovery.ConsulServiceRegistry;
import org.ulpgc.bigdata.hazelcast.HazelcastClusterManager;
import org.ulpgc.bigdata.hazelcast.PartitionTopologyInspector;
import org.ulpgc.bigdata.model.DocumentMetadata;
import org.ulpgc.bigdata.model.Posting;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

public class DesignBSearchNode {

    public static void main(String[] args) throws Exception {
        int port = resolvePort(args);
        String nodeId = System.getenv().getOrDefault(
                "NODE_ID", "search-node-" + port + "-" + UUID.randomUUID().toString().substring(0, 4));
        String consulUrl = System.getenv().getOrDefault("CONSUL_URL", "http://127.0.0.1:8500");
        String hzConfigPath = System.getenv().getOrDefault("HAZELCAST_CONFIG", "deploy/design_b/hazelcast.xml");

        HazelcastClusterManager clusterManager = new HazelcastClusterManager(hzConfigPath);
        PartitionTopologyInspector inspector = new PartitionTopologyInspector(clusterManager.getInstance());

        IMap<String, List<Posting>> invertedIndex = clusterManager.getTypedInvertedIndexMap();
        IMap<String, DocumentMetadata> docMetadata = clusterManager.getTypedDocMetadataMap();

        seedSampleDataIfEmpty(invertedIndex, docMetadata);

        AtomicBoolean manualReady = new AtomicBoolean(true);
        Gson gson = new Gson();

        Javalin app = Javalin.create(config -> {
            config.http.defaultContentType = "application/json";
            config.jsonMapper(new JavalinGson(gson, true));
        });

        app.get("/internal/health/ready", ctx -> {
            boolean hzRunning = clusterManager.getInstance().getLifecycleService().isRunning();
            if (hzRunning && manualReady.get()) {
                ctx.status(200).result("READY");
            } else {
                ctx.status(503).result("NOT_READY");
            }
        });

        app.get("/internal/toggle-ready", ctx -> {
            boolean current = !manualReady.get();
            manualReady.set(current);
            ctx.status(200).result(current ? "READY (200)" : "NOT_READY (503)");
        });

        app.get("/api/search", ctx -> handleSearch(ctx, manualReady, inspector, invertedIndex, docMetadata, nodeId, port));
        app.get("/internal/search", ctx -> handleSearch(ctx, manualReady, inspector, invertedIndex, docMetadata, nodeId, port));

        app.get("/internal/cluster/status", ctx -> {
            String term = ctx.queryParamAsClass("term", String.class).getOrDefault("bigdata");
            var status = new LinkedHashMap<>();
            status.put("node_id", nodeId);
            status.put("port", port);
            status.put("active_members", inspector.getActiveMemberCount());
            status.put("indexed_terms_count", invertedIndex.size());
            status.put("indexed_docs_count", docMetadata.size());
            status.put("sample_term_placement", inspector.inspectTermPlacement(term));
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

    private static void handleSearch(Context ctx,
                                     AtomicBoolean manualReady,
                                     PartitionTopologyInspector inspector,
                                     IMap<String, List<Posting>> invertedIndex,
                                     IMap<String, DocumentMetadata> docMetadata,
                                     String nodeId,
                                     int port) {
        if (!manualReady.get()) {
            ctx.status(503).json(Map.of("error", "Node not ready to serve index"));
            return;
        }

        String rawQuery = ctx.queryParam("q");
        String authorFilter = ctx.queryParam("author");
        String languageFilter = ctx.queryParam("language");
        Integer yearFilter = parseInteger(ctx.queryParam("year"));
        Integer offsetParam = parseInteger(ctx.queryParam("offset"));
        Integer limitParam = parseInteger(ctx.queryParam("limit"));

        if (rawQuery == null || rawQuery.isBlank()
                || (ctx.queryParam("year") != null && yearFilter == null)
                || (ctx.queryParam("offset") != null && offsetParam == null)
                || (ctx.queryParam("limit") != null && limitParam == null)
                || (offsetParam != null && offsetParam < 0)
                || (limitParam != null && (limitParam < 1 || limitParam > 100))) {
            ctx.status(400).json(Map.of("error", "Invalid search parameters"));
            return;
        }

        int offset = offsetParam == null ? 0 : offsetParam;
        int limit = limitParam == null ? 20 : limitParam;

        List<String> terms = Arrays.stream(rawQuery.trim().toLowerCase(Locale.ROOT).split("\\s+"))
                .filter(t -> !t.isBlank())
                .distinct()
                .toList();

        Map<String, Integer> scoreByDoc = new HashMap<>();
        var partitionsConsulted = new ArrayList<>();

        for (String term : terms) {
            partitionsConsulted.add(inspector.inspectTermPlacement(term));
            List<Posting> postings = invertedIndex.getOrDefault(term, Collections.emptyList());
            for (Posting posting : postings) {
                scoreByDoc.merge(posting.getDocumentId(), posting.getTermFrequency(), Integer::sum);
            }
        }

        var matchedDocs = new ArrayList<SearchResultItem>();
        for (Map.Entry<String, Integer> entry : scoreByDoc.entrySet()) {
            String docId = entry.getKey();
            DocumentMetadata meta = docMetadata.get(docId);

            if (!matchesFilters(meta, authorFilter, languageFilter, yearFilter)) {
                continue;
            }

            matchedDocs.add(new SearchResultItem(docId, entry.getValue(), meta));
        }

        matchedDocs.sort(Comparator.comparingInt(SearchResultItem::score).reversed()
                .thenComparing(SearchResultItem::document_id));

        int total = matchedDocs.size();
        int fromIndex = Math.min(offset, total);
        int toIndex = Math.min(offset + limit, total);
        var paginatedResults = matchedDocs.subList(fromIndex, toIndex);

        var response = new LinkedHashMap<>();
        response.put("query", rawQuery.trim());
        response.put("terms", terms);
        response.put("total", total);
        response.put("offset", offset);
        response.put("limit", limit);
        response.put("served_by", nodeId);
        response.put("port", port);
        response.put("cluster_members", inspector.getActiveMemberCount());
        response.put("partitions_consulted", partitionsConsulted);
        response.put("results", paginatedResults);

        ctx.header("X-Backend-Node", "127.0.0.1:" + port);
        ctx.header("X-Node-Id", nodeId);
        ctx.json(response);
    }

    private static int resolvePort(String[] args) {
        for (String arg : args) {
            if (arg.startsWith("--port=")) {
                return Integer.parseInt(arg.substring("--port=".length()));
            }
        }
        String envPort = System.getenv("SE_PORT");
        if (envPort == null || envPort.isBlank()) {
            envPort = System.getenv("SEARCH_PORT");
        }
        if (envPort != null && !envPort.isBlank()) {
            return Integer.parseInt(envPort.trim());
        }
        if (args.length > 0 && !args[0].startsWith("--")) {
            return Integer.parseInt(args[0]);
        }
        return 8081;
    }

    private static boolean matchesFilters(DocumentMetadata meta, String author, String language, Integer year) {
        if (author == null && language == null && year == null) {
            return true;
        }
        if (meta == null) {
            return false;
        }
        if (author != null && !author.isBlank()
                && (meta.getAuthor() == null || !meta.getAuthor().equalsIgnoreCase(author.trim()))) {
            return false;
        }
        if (language != null && !language.isBlank()
                && (meta.getLanguage() == null || !meta.getLanguage().equalsIgnoreCase(language.trim()))) {
            return false;
        }
        return year == null || year.equals(meta.getYear());
    }

    private static Integer parseInteger(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Integer.valueOf(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static void seedSampleDataIfEmpty(IMap<String, List<Posting>> invertedIndex,
                                              IMap<String, DocumentMetadata> docMetadata) {
        docMetadata.putIfAbsent("doc_1", new DocumentMetadata(
                "doc_1", "Distributed Search Engines", "Dean", "en", 2024, 1500));
        docMetadata.putIfAbsent("doc_2", new DocumentMetadata(
                "doc_2", "In-Memory Data Grids with Hazelcast", "Johns", "en", 2025, 2100));
        docMetadata.putIfAbsent("doc_3", new DocumentMetadata(
                "doc_3", "Arquitecturas Escalables en Big Data", "Morales", "es", 2026, 1800));

        invertedIndex.putIfAbsent("bigdata", List.of(
                new Posting("doc_1", 5, List.of(10, 42, 88, 120, 300)),
                new Posting("doc_3", 8, List.of(5, 19, 33, 70, 91, 110, 140, 200))
        ));
        invertedIndex.putIfAbsent("hazelcast", List.of(
                new Posting("doc_2", 12, List.of(2, 14, 28, 45))
        ));
    }

    private record SearchResultItem(
            String document_id,
            int score,
            String title,
            String author,
            String language,
            Integer year,
            Integer word_count
    ) {
        SearchResultItem(String documentId, int score, DocumentMetadata meta) {
            this(
                    documentId,
                    score,
                    meta != null ? meta.getTitle() : null,
                    meta != null ? meta.getAuthor() : null,
                    meta != null ? meta.getLanguage() : null,
                    meta != null ? meta.getYear() : null,
                    meta != null ? meta.getWordCount() : null
            );
        }
    }
}