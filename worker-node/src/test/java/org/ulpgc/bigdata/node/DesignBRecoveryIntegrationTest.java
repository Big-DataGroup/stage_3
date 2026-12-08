package org.ulpgc.bigdata.node;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.ulpgc.bigdata.cluster.NodeConfig;
import org.ulpgc.bigdata.control.coordinator.CoordinatorServer;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DesignBRecoveryIntegrationTest {

    private HttpServer mockGutenberg;
    private CoordinatorServer coordinator;
    private WorkerNode worker1;
    private WorkerNode worker2;
    private int coordinatorPort;

    @AfterEach
    void tearDown() throws Exception {
        if (worker2 != null) worker2.close();
        if (worker1 != null) worker1.close();
        if (coordinator != null) coordinator.close();
        if (mockGutenberg != null) mockGutenberg.stop(0);
    }

    @Test
    void restoresIndexAfterEveryHazelcastMemberRestarts(@TempDir Path tempDir) throws Exception {
        int gutenbergPort = freePort();
        coordinatorPort = freePort();
        int worker1Port = freePort();
        int worker2Port = freePort();

        String bookText = """
                Title: Wonderland Adventures
                Author: Lewis Carroll
                Language: English
                Release Date: November, 1994
                *** START OF THE PROJECT GUTENBERG EBOOK WONDERLAND ***
                Alice followed the white rabbit down the rabbit hole.
                *** END OF THE PROJECT GUTENBERG EBOOK WONDERLAND ***
                """;
        mockGutenberg = HttpServer.create(new InetSocketAddress("127.0.0.1", gutenbergPort), 0);
        mockGutenberg.createContext("/cache/epub/11/pg11.txt", exchange -> {
            byte[] payload = bookText.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, payload.length);
            exchange.getResponseBody().write(payload);
            exchange.close();
        });
        mockGutenberg.start();

        coordinator = new CoordinatorServer(NodeConfig.parse(new String[]{
                "--role=coordinator",
                "--port=" + coordinatorPort,
                "--data-dir=" + tempDir.resolve("coord")
        }, Map.of()));
        coordinator.start();

        worker1 = startWorker(tempDir, worker1Port, gutenbergPort, "all", "w1");
        worker2 = startWorker(tempDir, worker2Port, gutenbergPort, "search", "w2");

        HttpClient client = HttpClient.newHttpClient();
        HttpResponse<String> ingest = post(client, worker1Port, "/internal/ingest", "{\"book_ids\":[11]}");
        assertEquals(202, ingest.statusCode(), ingest.body());
        waitUntil(Duration.ofSeconds(15), () -> get(client, coordinatorPort,
                "/internal/documents/11").statusCode() == 200);

        HttpResponse<String> index = post(client, worker1Port, "/internal/index", "{\"book_ids\":[11]}");
        assertEquals(202, index.statusCode());
        waitUntil(Duration.ofSeconds(20), () -> get(client, coordinatorPort,
                "/internal/index/latest").statusCode() == 200);
        waitUntil(Duration.ofSeconds(20), () -> get(client, worker1Port,
                "/internal/health/ready").statusCode() == 200);
        waitUntil(Duration.ofSeconds(20), () -> get(client, worker2Port,
                "/internal/health/ready").statusCode() == 200);

        HttpResponse<String> beforeRestart = get(client, worker1Port, "/api/search?q=rabbit");
        assertEquals(200, beforeRestart.statusCode());
        assertTrue(beforeRestart.body().contains("\"bookId\":11"));

        worker2.close();
        worker2 = null;
        worker1.close();
        worker1 = null;

        int recoveredWorkerPort = freePort();
        worker2 = startWorker(tempDir, recoveredWorkerPort, gutenbergPort, "search", "recovered");
        waitUntil(Duration.ofSeconds(30), () -> get(client, recoveredWorkerPort,
                "/internal/health/ready").statusCode() == 200);

        HttpResponse<String> afterRestart = get(client, recoveredWorkerPort, "/api/search?q=rabbit");
        assertEquals(200, afterRestart.statusCode());
        assertEquals(beforeRestart.body(), afterRestart.body());
    }

    private WorkerNode startWorker(Path tempDir, int port, int gutenbergPort,
                                   String roles, String name) throws Exception {
        NodeConfig config = NodeConfig.parse(new String[]{
                "--design=B",
                "--role=" + roles,
                "--port=" + port,
                "--coordinator=http://127.0.0.1:" + coordinatorPort,
                "--gutenberg-url=http://127.0.0.1:" + gutenbergPort,
                "--poll-ms=100",
                "--sync-ms=100",
                "--data-dir=" + tempDir.resolve(name)
        }, Map.of());
        WorkerNode worker = new WorkerNode(config);
        worker.start();
        return worker;
    }

    private HttpResponse<String> get(HttpClient client, int port, String path) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(HttpClient client, int port, String path, String body)
            throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    @FunctionalInterface
    private interface Check {
        boolean evaluate() throws Exception;
    }

    private static void waitUntil(Duration timeout, Check check) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (check.evaluate()) return;
            Thread.sleep(100);
        }
        throw new AssertionError("Timed out waiting for condition");
    }
}
