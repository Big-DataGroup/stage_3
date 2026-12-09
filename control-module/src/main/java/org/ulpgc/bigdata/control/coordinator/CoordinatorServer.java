package org.ulpgc.bigdata.control.coordinator;

import com.google.gson.JsonSyntaxException;
import io.javalin.Javalin;
import io.javalin.http.Context;
import org.ulpgc.bigdata.cluster.CoordinatorClient;
import org.ulpgc.bigdata.cluster.EventLog;
import org.ulpgc.bigdata.cluster.IndexManifest;
import org.ulpgc.bigdata.cluster.Json;
import org.ulpgc.bigdata.cluster.LeaseLostException;
import org.ulpgc.bigdata.cluster.NodeConfig;
import org.ulpgc.bigdata.cluster.TaskType;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** HTTP interface of the coordinator. Every route is internal to the cluster. */
public class CoordinatorServer implements AutoCloseable {

    private static final long MAX_UPLOAD_BYTES = 64L * 1024 * 1024;

    private final NodeConfig config;
    private final EventLog events;
    private final CoordinatorService service;
    private final ScheduledExecutorService background = Executors.newScheduledThreadPool(1);
    private Javalin app;
    private final java.util.Set<String> hazelcastMembers = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private record MemberRegistration(String member) { }
    private record Submission(List<Integer> bookIds) { }

    private record Claim(String type, String workerId, String hostname) { }

    private record Failure(String error, boolean retryable) { }

    public CoordinatorServer(NodeConfig config) throws IOException {
        this.config = config;
        this.events = new EventLog(config.dataDir(), config.hostname(), config.workerId());
        this.service = new CoordinatorService(config.dataDir().resolve("state"),
                new CoordinatorService.Settings(config.leaseMillis(), config.maxAttempts(),
                        config.retryBackoffMillis(), config.keepSnapshots()),
                events, System::currentTimeMillis);
    }

    public void start() {
        app = Javalin.create(javalin -> {
            javalin.http.defaultContentType = "application/json";
            javalin.http.maxRequestSize = MAX_UPLOAD_BYTES;
        });

        app.get("/internal/health/ready", ctx -> json(ctx, 200,
                Map.of("ready", true, "role", "coordinator")));

        app.post("/internal/ingest", ctx -> guard(ctx, () -> json(ctx, 202, Map.of(
                "books", service.submitIngest(body(ctx, Submission.class).bookIds())))));
        app.post("/internal/index", ctx -> guard(ctx, () -> json(ctx, 202, Map.of(
                "books", service.submitIndex(body(ctx, Submission.class).bookIds())))));

        app.post("/internal/tasks/claim", ctx -> guard(ctx, () -> {
            Claim claim = body(ctx, Claim.class);
            var task = service.claim(TaskType.valueOf(claim.type()),
                    claim.workerId(), claim.hostname());
            if (task.isPresent()) json(ctx, 200, task.get());
            else ctx.status(204);
        }));
        app.post("/internal/tasks/{book_id}/heartbeat", ctx -> guard(ctx, () -> {
            service.heartbeat(bookId(ctx), token(ctx));
            json(ctx, 200, Map.of("status", "renewed"));
        }));
        app.post("/internal/tasks/{book_id}/fail", ctx -> guard(ctx, () -> {
            Failure failure = body(ctx, Failure.class);
            service.fail(bookId(ctx), token(ctx), failure.error(), failure.retryable());
            json(ctx, 200, Map.of("status", "recorded"));
        }));

        app.put("/internal/documents/{book_id}", ctx -> guard(ctx, () -> {
            service.commitDocument(bookId(ctx), token(ctx), ctx.bodyAsBytes(),
                    ctx.header(CoordinatorClient.CHECKSUM_HEADER));
            json(ctx, 200, Map.of("status", "stored"));
        }));
        app.get("/internal/documents/{book_id}", ctx -> guard(ctx, () ->
                bytes(ctx, service.document(bookId(ctx)), "text/plain; charset=utf-8")));
        app.put("/internal/segments/{book_id}", ctx -> guard(ctx, () -> {
            service.commitSegment(bookId(ctx), token(ctx), ctx.bodyAsBytes(),
                    ctx.header(CoordinatorClient.CHECKSUM_HEADER));
            json(ctx, 200, Map.of("status", "committed"));
        }));

        app.get("/internal/index/latest", ctx -> {
            IndexManifest manifest = service.latestManifest();
            if (manifest == null) json(ctx, 404, Map.of("error", "No version published"));
            else json(ctx, 200, manifest);
        });
        app.get("/internal/index/versions/{version}/manifest", ctx -> guard(ctx, () ->
                bytes(ctx, service.manifestBytes(Long.parseLong(ctx.pathParam("version"))),
                        "application/json")));
        app.get("/internal/index/versions/{version}/snapshot", ctx -> guard(ctx, () ->
                bytes(ctx, service.snapshot(Long.parseLong(ctx.pathParam("version"))),
                        "application/gzip")));

        app.get("/internal/inventory", ctx -> guard(ctx, () -> json(ctx, 200,
                service.inventory("true".equals(ctx.queryParam("verify"))))));
        app.post("/internal/cluster/hazelcast-members", ctx -> guard(ctx, () -> {
            MemberRegistration reg = body(ctx, MemberRegistration.class);
            if (reg.member() != null && !reg.member().isBlank()) {
                hazelcastMembers.add(reg.member().trim());
            }
            json(ctx, 200, Map.of("members", List.copyOf(hazelcastMembers)));
        }));
        app.get("/internal/cluster/hazelcast-members", ctx ->
                json(ctx, 200, Map.of("members", List.copyOf(hazelcastMembers))));
        app.get("/internal/events", ctx -> guard(ctx, () ->
                bytes(ctx, events.readAll(), "application/x-ndjson")));

        app.start(config.port());

        background.scheduleWithFixedDelay(this::expire, 500, 500, TimeUnit.MILLISECONDS);
        if (config.design().equals("A")) {
            background.scheduleWithFixedDelay(this::publish,
                    config.publishMillis(), config.publishMillis(), TimeUnit.MILLISECONDS);
        }
        events.log("coordinator_started", "design", config.design(), "port", config.port(),
                "lease_ms", config.leaseMillis(), "max_attempts", config.maxAttempts(),
                "publish_ms", config.publishMillis());
    }

    // A scheduled task that throws is never run again, so failures are logged and swallowed.
    private void expire() {
        try {
            service.expireLeases();
        } catch (Exception e) {
            events.log("lease_expiry_failed", "error", String.valueOf(e));
        }
    }

    private void publish() {
        try {
            service.publishIfDirty();
        } catch (Exception e) {
            events.log("publication_failed", "error", String.valueOf(e));
        }
    }

    @FunctionalInterface
    private interface Action {
        void run() throws Exception;
    }

    private void guard(Context ctx, Action action) {
        try {
            action.run();
        } catch (LeaseLostException e) {
            json(ctx, 409, Map.of("error", e.getMessage()));
        } catch (IllegalArgumentException | JsonSyntaxException e) {
            json(ctx, 400, Map.of("error", String.valueOf(e.getMessage())));
        } catch (Exception e) {
            events.log("request_failed", "path", ctx.path(), "error", String.valueOf(e));
            json(ctx, 500, Map.of("error", String.valueOf(e.getMessage())));
        }
    }

    private static <T> T body(Context ctx, Class<T> type) {
        T value = Json.GSON.fromJson(ctx.body(), type);
        if (value == null) throw new IllegalArgumentException("Missing request body");
        return value;
    }

    private static int bookId(Context ctx) {
        return Integer.parseInt(ctx.pathParam("book_id"));
    }

    private static String token(Context ctx) {
        return ctx.header(CoordinatorClient.LEASE_HEADER);
    }

    private static void json(Context ctx, int status, Object value) {
        ctx.status(status);
        ctx.contentType("application/json");
        ctx.result(Json.GSON.toJson(value));
    }

    private static void bytes(Context ctx, byte[] content, String type) {
        if (content == null) {
            json(ctx, 404, Map.of("error", "Not found"));
            return;
        }
        ctx.status(200);
        ctx.contentType(type);
        ctx.result(content);
    }

    @Override
    public void close() throws IOException {
        background.shutdownNow();
        if (app != null) app.stop();
        events.close();
    }
}
