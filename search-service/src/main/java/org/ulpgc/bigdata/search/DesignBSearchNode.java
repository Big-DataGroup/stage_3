package org.ulpgc.bigdata.search;

import com.google.gson.Gson;
import com.hazelcast.map.IMap;
import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.json.JavalinGson;
import org.ulpgc.bigdata.discovery.ConsulServiceRegistry;
import org.ulpgc.bigdata.hazelcast.HazelcastClusterManager;
import org.ulpgc.bigdata.hazelcast.PartitionTopologyInspector;
import org.ulpgc.bigdata.indexing.BookDocument;
import org.ulpgc.bigdata.indexing.MetadataParser;
import org.ulpgc.bigdata.indexing.QueryEngine;
import org.ulpgc.bigdata.indexing.SearchResult;
import org.ulpgc.bigdata.indexing.Tokenizer;
import org.ulpgc.bigdata.model.DocumentMetadata;
import org.ulpgc.bigdata.model.Posting;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class DesignBSearchNode {

    private record IngestRequest(List<Integer> book_ids) { }

    public static void main(String[] args) throws Exception {
        int port = resolvePort(args);
        String gutenbergUrl = resolveArg(args, "--gutenberg-url=",
                System.getenv().getOrDefault("GUTENBERG_URL", "http://127.0.0.1:9000"));
        String nodeId = System.getenv().getOrDefault(
                "NODE_ID", "search-node-" + port + "-" + UUID.randomUUID().toString().substring(0, 4));
        String consulUrl = System.getenv().getOrDefault("CONSUL_URL", "http://127.0.0.1:8500");
        String hzConfigPath = System.getenv().getOrDefault("HAZELCAST_CONFIG", "deploy/design_b/hazelcast.xml");

        HazelcastClusterManager clusterManager = new HazelcastClusterManager(hzConfigPath);
        PartitionTopologyInspector inspector = new PartitionTopologyInspector(clusterManager.getInstance());

        IMap<String, List<Posting>> invertedIndex = clusterManager.getTypedInvertedIndexMap();
        IMap<String, DocumentMetadata> docMetadata = clusterManager.getTypedDocMetadataMap();

        Tokenizer tokenizer = new Tokenizer();
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();

        AtomicBoolean manualReady = new AtomicBoolean(true);
        AtomicLong indexVersion = new AtomicLong(0);
        Gson gson = new Gson();

        String initialBooks = resolveArg(args, "--books=", "");
        if (!initialBooks.isBlank()) {
            List<Integer> ids = new ArrayList<>();
            for (String part : initialBooks.split(",")) {
                if (!part.isBlank()) {
                    ids.add(Integer.parseInt(part.trim()));
                }
            }
            ingestBooks(ids, gutenbergUrl, httpClient, tokenizer, invertedIndex, docMetadata, indexVersion);
        }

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

        app.post("/internal/ingest", ctx -> {
            IngestRequest req = gson.fromJson(ctx.body(), IngestRequest.class);
            if (req == null || req.book_ids() == null || req.book_ids().isEmpty()) {
                ctx.status(400).json(Map.of("error", "Expected {\"book_ids\":[1000,1001]}"));
                return;
            }
            Map<String, String> outcomes = ingestBooks(
                    req.book_ids(), gutenbergUrl, httpClient, tokenizer, invertedIndex, docMetadata, indexVersion);
            ctx.status(202).json(Map.of("books", outcomes, "index_version", indexVersion.get()));
        });

        app.get("/api/search", ctx -> handleSearch(
                ctx, manualReady, inspector, invertedIndex, docMetadata, nodeId, port, indexVersion, gson));
        app.get("/internal/search", ctx -> handleSearch(
                ctx, manualReady, inspector, invertedIndex, docMetadata, nodeId, port, indexVersion, gson));

        app.get("/internal/cluster/status", ctx -> {
            String term = ctx.queryParamAsClass("term", String.class).getOrDefault("alice");
            Map<String, Object> status = new LinkedHashMap<>();
            status.put("design", "B");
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

    private static Map<String, String> ingestBooks(List<Integer> bookIds,
                                                   String gutenbergUrl,
                                                   HttpClient httpClient,
                                                   Tokenizer tokenizer,
                                                   IMap<String, List<Posting>> invertedIndex,
                                                   IMap<String, DocumentMetadata> docMetadata,
                                                   AtomicLong indexVersion) {
        String base = gutenbergUrl.endsWith("/")
                ? gutenbergUrl.substring(0, gutenbergUrl.length() - 1)
                : gutenbergUrl;
        Map<String, String> outcomes = new LinkedHashMap<>();

        for (Integer bookId : bookIds) {
            if (bookId == null) {
                continue;
            }
            String docKey = String.valueOf(bookId);
            try {
                String url = base + "/cache/epub/" + bookId + "/pg" + bookId + ".txt";
                HttpRequest request = HttpRequest.newBuilder()
                        .uri(URI.create(url))
                        .timeout(Duration.ofSeconds(10))
                        .GET()
                        .build();
                HttpResponse<byte[]> response = httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
                if (response.statusCode() != 200) {
                    outcomes.put(docKey, "error_http_" + response.statusCode());
                    continue;
                }

                String text = new String(response.body(), StandardCharsets.UTF_8);
                BookDocument parsed = MetadataParser.parse(bookId, text);
                Set<String> tokens = tokenizer.tokenize(text);

                DocumentMetadata meta = new DocumentMetadata(
                        docKey,
                        parsed.title(),
                        parsed.author(),
                        parsed.language(),
                        parsed.year(),
                        tokens.size()
                );
                docMetadata.put(docKey, meta);

                for (String term : tokens) {
                    invertedIndex.compute(term, (k, existing) -> {
                        List<Posting> updated = existing == null ? new ArrayList<>() : new ArrayList<>(existing);
                        updated.removeIf(p -> docKey.equals(p.getDocumentId()));
                        updated.add(new Posting(docKey, 1, List.of()));
                        return updated;
                    });
                }
                indexVersion.incrementAndGet();
                outcomes.put(docKey, "indexed");
            } catch (Exception e) {
                outcomes.put(docKey, "failed: " + e.getMessage());
            }
        }
        return outcomes;
    }

    private static void handleSearch(Context ctx,
                                     AtomicBoolean manualReady,
                                     PartitionTopologyInspector inspector,
                                     IMap<String, List<Posting>> invertedIndex,
                                     IMap<String, DocumentMetadata> docMetadata,
                                     String nodeId,
                                     int port,
                                     AtomicLong indexVersion,
                                     Gson gson) {
        String requestId = ctx.header("X-Request-Id");
        if (requestId == null || requestId.isBlank()) {
            requestId = UUID.randomUUID().toString();
        }
        ctx.header("X-Request-Id", requestId);
        ctx.header("X-Backend-Node", "127.0.0.1:" + port);
        ctx.header("X-Node-Id", nodeId);
        ctx.header("X-Cluster-Members", String.valueOf(inspector.getActiveMemberCount()));
        ctx.header("X-Index-Version", String.valueOf(Math.max(indexVersion.get(), docMetadata.isEmpty() ? 0 : 1)));

        String rawQuery = ctx.queryParam("q");
        Integer yearFilter = parseInteger(ctx.queryParam("year"));
        Integer offsetParam = parseInteger(ctx.queryParam("offset"));
        Integer limitParam = parseInteger(ctx.queryParam("limit"));

        if (rawQuery == null || rawQuery.isBlank()
                || (ctx.queryParam("year") != null && yearFilter == null)
                || (ctx.queryParam("offset") != null && offsetParam == null)
                || (ctx.queryParam("limit") != null && limitParam == null)
                || (offsetParam != null && offsetParam < 0)
                || (limitParam != null && (limitParam < 1 || limitParam > 100))
                || (yearFilter != null && (yearFilter < 1 || yearFilter > 3000))) {
            ctx.status(400).json(Map.of("error", "Invalid search parameters"));
            return;
        }

        if (!manualReady.get() || docMetadata.isEmpty()) {
            ctx.status(503).json(Map.of("error", "Node not ready to search"));
            return;
        }

        String normalizedTerm = rawQuery.trim().toLowerCase(Locale.ROOT);
        inspector.inspectTermPlacement(normalizedTerm);

        List<Posting> postings = invertedIndex.getOrDefault(normalizedTerm, Collections.emptyList());
        Set<Integer> matchingBookIds = new LinkedHashSet<>();
        Map<Integer, BookDocument> documents = new LinkedHashMap<>();

        for (Posting posting : postings) {
            try {
                int bookId = Integer.parseInt(posting.getDocumentId());
                matchingBookIds.add(bookId);
                DocumentMetadata meta = docMetadata.get(posting.getDocumentId());
                if (meta != null) {
                    documents.put(bookId, new BookDocument(
                            bookId,
                            meta.getTitle(),
                            meta.getAuthor(),
                            meta.getLanguage(),
                            meta.getYear()
                    ));
                }
            } catch (NumberFormatException ignored) {
            }
        }

        SearchResult result = QueryEngine.search(
                matchingBookIds,
                documents,
                rawQuery,
                ctx.queryParam("author"),
                ctx.queryParam("language"),
                yearFilter,
                offsetParam == null ? 0 : offsetParam,
                limitParam == null ? 20 : limitParam
        );

        ctx.status(200);
        ctx.result(gson.toJson(result));
    }

    private static String resolveArg(String[] args, String prefix, String defaultValue) {
        for (String arg : args) {
            if (arg.startsWith(prefix)) {
                return arg.substring(prefix.length());
            }
        }
        return defaultValue;
    }

    private static int resolvePort(String[] args) {
        String byFlag = resolveArg(args, "--port=", "");
        if (!byFlag.isBlank()) {
            return Integer.parseInt(byFlag);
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
}