package org.ulpgc.bigdata.node;

import com.google.gson.Gson;
import io.javalin.Javalin;
import io.javalin.http.Context;
import org.ulpgc.bigdata.cluster.CoordinatorClient;
import org.ulpgc.bigdata.cluster.EventLog;
import org.ulpgc.bigdata.cluster.Json;
import org.ulpgc.bigdata.cluster.NodeConfig;
import org.ulpgc.bigdata.cluster.Role;

import java.io.IOException;
import java.net.http.HttpResponse;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Semaphore;

/** An interchangeable application worker and its HTTP interface. */
class WorkerNode {

    private final NodeConfig config;
    private final EventLog events;
    private final CoordinatorClient coordinator;
    private final RoleManager roles;
    private final Semaphore searchSlots;
    /** Public results keep the Stage 2 JSON format (camelCase). */
    private final Gson resultGson = new Gson();
    private Javalin app;

    private record RoleRequest(String roles) { }

    WorkerNode(NodeConfig config) throws IOException {
        this.config = config;
        this.events = new EventLog(config.dataDir(), config.hostname(), config.workerId());
        this.coordinator = new CoordinatorClient(config.coordinatorUrl());
        this.roles = new RoleManager(config, events, coordinator);
        this.searchSlots = new Semaphore(config.searchThreads(), true);
    }

    void start() {
        this.app = Javalin.create(javalin ->
                javalin.http.defaultContentType = "application/json");

        // Public API: the only route the gateway may expose.
        app.get("/api/search", this::search);

        // Internal API: reachable only inside the cluster network.
        app.get("/internal/health/ready", this::ready);
        app.post("/internal/ingest", ctx -> forward(ctx, "/internal/ingest"));
        app.post("/internal/index", ctx -> forward(ctx, "/internal/index"));
        app.get("/internal/index/status", ctx -> json(ctx, 200, roles.search().status()));
        app.get("/internal/cluster/partitions",
                ctx -> json(ctx, 200, roles.search().partitions()));
        app.get("/internal/roles", ctx -> json(ctx, 200, Map.of("roles", roles.active())));
        app.put("/internal/roles", this::changeRoles);
        app.get("/internal/events", ctx -> {
            ctx.contentType("application/x-ndjson");
            ctx.result(events.readAll());
        });

        app.start(config.port());     // fails here, before claiming work, if the port is taken

        events.log("worker_started", "design", config.design(), "port", config.port(),
                "roles", List.copyOf(config.roles()),
                "ingest_threads", config.ingestThreads(),
                "index_threads", config.indexThreads(),
                "search_threads", config.searchThreads(),
                "cpus", Runtime.getRuntime().availableProcessors(),
                "max_heap_mb", Runtime.getRuntime().maxMemory() / (1024 * 1024),
                "coordinator", config.coordinatorUrl());
        roles.apply(config.roles());
    }

    void close() {
        roles.apply(Set.of());
        if (app != null) {
            app.stop();
        }
    }

    private void search(Context ctx) throws InterruptedException {
        long start = System.nanoTime();
        String requestId = ctx.header("X-Request-Id");
        if (requestId == null || requestId.isBlank()) requestId = UUID.randomUUID().toString();
        ctx.header("X-Request-Id", requestId);
        ctx.header("X-Backend-Node", config.hostname() + ":" + config.port());

        long version = roles.search().version();
        int hits = -1;
        String query = ctx.queryParam("q");
        Integer year = parseInteger(ctx.queryParam("year"));
        Integer offset = parseInteger(ctx.queryParam("offset"));
        Integer limit = parseInteger(ctx.queryParam("limit"));

        if (query == null || query.isBlank()
                || (ctx.queryParam("year") != null && year == null)
                || (ctx.queryParam("offset") != null && offset == null)
                || (ctx.queryParam("limit") != null && limit == null)
                || (offset != null && offset < 0)
                || (limit != null && (limit < 1 || limit > 100))
                || (year != null && (year < 1 || year > 3000))) {
            json(ctx, 400, Map.of("error", "Invalid search parameters"));
        } else if (!roles.isActive(Role.SEARCH) || !roles.search().isReady()) {
            json(ctx, 503, Map.of("error", "Node not ready to search"));
        } else {
            searchSlots.acquire();
            try {
                var answer = roles.search().search(query, ctx.queryParam("author"),
                        ctx.queryParam("language"), year,
                        offset == null ? 0 : offset, limit == null ? 20 : limit);
                version = answer.version();
                hits = answer.result().total();
                ctx.status(200);
                ctx.result(resultGson.toJson(answer.result()));
            } finally {
                searchSlots.release();
            }
        }
        ctx.header("X-Index-Version", String.valueOf(version));
        if (config.logSearch()) {
            events.log("search_request", "request_id", requestId,
                    "status", ctx.status().getCode(), "query", query,
                    "index_version", version, "total", hits,
                    "duration_us", (System.nanoTime() - start) / 1_000);
        }
    }

    private void ready(Context ctx) {
        boolean searching = roles.isActive(Role.SEARCH);
        boolean ready = searching && roles.search().isReady();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ready", ready);
        body.put("design", config.design());
        body.put("roles", roles.active());
        body.put("index_version", roles.search().version());
        body.put("reason", searching ? roles.search().readinessReason()
                : "Search role is not active");
        ctx.header("X-Backend-Node", config.hostname() + ":" + config.port());
        ctx.header("X-Index-Version", String.valueOf(roles.search().version()));
        json(ctx, ready ? 200 : 503, body);
    }

    private void changeRoles(Context ctx) {
        try {
            RoleRequest request = Json.GSON.fromJson(ctx.body(), RoleRequest.class);
            if (request == null || request.roles() == null) {
                throw new IllegalArgumentException("Expected {\"roles\":\"ingest,index,search\"}");
            }
            roles.apply(NodeConfig.parseRoles(request.roles()));
            json(ctx, 200, Map.of("roles", roles.active()));
        } catch (IllegalArgumentException | com.google.gson.JsonSyntaxException e) {
            json(ctx, 400, Map.of("error", String.valueOf(e.getMessage())));
        }
    }

    /** Any worker accepts submissions; the coordinator owns the queue. */
    private void forward(Context ctx, String path) throws InterruptedException {
        try {
            HttpResponse<byte[]> response = coordinator.forward(path, ctx.bodyAsBytes());
            ctx.status(response.statusCode());
            ctx.result(response.body());
        } catch (IOException e) {
            json(ctx, 502, Map.of("error", "Coordinator unavailable"));
        }
    }

    private static void json(Context ctx, int status, Object value) {
        ctx.status(status);
        ctx.contentType("application/json");
        ctx.result(Json.GSON.toJson(value));
    }

    private static Integer parseInteger(String value) {
        if (value == null || value.isBlank()) return null;
        try {
            return Integer.valueOf(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}