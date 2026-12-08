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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DesignBIntegrationTest {

    private HttpServer mockGutenberg;
    private CoordinatorServer coordinator;
    private WorkerNode worker1;
    private WorkerNode worker2;

    @AfterEach
    void tearDown() throws Exception {
        if (worker2 != null) worker2.close();
        if (worker1 != null) worker1.close();
        if (coordinator != null) coordinator.close();
        if (mockGutenberg != null) mockGutenberg.stop(0);
    }

    @Test
    void ingestsIndexesSeparatelyStripsGutenbergMarkersAndServesEquivalentResults(@TempDir Path tempDir) throws Exception {
        int gutenbergPort = freePort();
        int coordinatorPort = freePort();
        int worker1Port = freePort();
        int worker2Port = freePort();

        String bookText = """
                Title: Wonderland Adventures
                Author: Lewis Carroll
                Language: English
                Release Date: November, 1994
                HeaderNoiseToken should not be indexed
                *** START OF THE PROJECT GUTENBERG EBOOK WONDERLAND ***
                Alice followed the white rabbit down the rabbit hole.
                *** END OF THE PROJECT GUTENBERG EBOOK WONDERLAND ***
                FooterNoiseToken should not be indexed
                """;

        mockGutenberg = HttpServer.create(new InetSocketAddress("127.0.0.1", gutenbergPort), 0);
        mockGutenberg.createContext("/cache/epub/11/pg11.txt", exchange -> {
            byte[] payload = bookText.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, payload.length);
            exchange.getResponseBody().write(payload);
            exchange.close();
        });
        mockGutenberg.start();

        NodeConfig coordConfig = NodeConfig.parse(new String[]{
                "--role=coordinator",
                "--port=" + coordinatorPort,
                "--data-dir=" + tempDir.resolve("coord")
        }, Map.of());
        coordinator = new CoordinatorServer(coordConfig);
        coordinator.start();

        NodeConfig w1Config = NodeConfig.parse(new String[]{
                "--design=B",
                "--role=all",
                "--port=" + worker1Port,
                "--coordinator=http://127.0.0.1:" + coordinatorPort,
                "--gutenberg-url=http://127.0.0.1:" + gutenbergPort,
                "--poll-ms=100",
                "--data-dir=" + tempDir.resolve("w1")
        }, Map.of());
        worker1 = new WorkerNode(w1Config);
        worker1.start();

        NodeConfig w2Config = NodeConfig.parse(new String[]{
                "--design=B",
                "--role=search",
                "--port=" + worker2Port,
                "--coordinator=http://127.0.0.1:" + coordinatorPort,
                "--data-dir=" + tempDir.resolve("w2")
        }, Map.of());
        worker2 = new WorkerNode(w2Config);
        worker2.start();

        HttpClient client = HttpClient.newHttpClient();

        // 1. Fase de INGEST separada
        HttpResponse<String> ingestResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker1Port + "/internal/ingest"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"bookIds\":[11]}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(202, ingestResp.statusCode());

        waitUntil(Duration.ofSeconds(10), () -> {
            HttpResponse<String> docResp = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + coordinatorPort + "/internal/documents/11"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            return docResp.statusCode() == 200;
        });

        // 2. Fase de INDEX separada
        HttpResponse<String> indexResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker1Port + "/internal/index"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"bookIds\":[11]}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(202, indexResp.statusCode());

        waitUntil(Duration.ofSeconds(15), () -> {
            HttpResponse<String> readyResp = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker2Port + "/internal/health/ready"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            return readyResp.statusCode() == 200;
        });

        // 3. Consulta en ambos nodos del Diseño B y verificación de resultados idénticos
        HttpResponse<String> searchW1 = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker1Port + "/api/search?q=rabbit"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );
        HttpResponse<String> searchW2 = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker2Port + "/api/search?q=rabbit"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, searchW1.statusCode());
        assertEquals(searchW1.body(), searchW2.body());
        assertTrue(searchW1.body().contains("\"bookId\":11"));
        assertTrue(searchW1.body().contains("\"author\":\"Lewis Carroll\""));

        // 4. Verifica que el ruido fuera de los marcadores de Gutenberg NO se indexó
        HttpResponse<String> noiseSearch = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker2Port + "/api/search?q=headernoisetoken"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, noiseSearch.statusCode());
        assertTrue(noiseSearch.body().contains("\"total\":0"));
        assertFalse(noiseSearch.body().contains("\"bookId\":11"));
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
            if (check.evaluate()) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Timed out waiting for condition");
    }
}