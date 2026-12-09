package org.ulpgc.bigdata.node;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.ulpgc.bigdata.cluster.NodeConfig;
import org.ulpgc.bigdata.control.coordinator.CoordinatorServer;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class DesignBIntegrationTest {

    private HttpServer gutenbergServer;
    private CoordinatorServer coordinator;
    private WorkerNode worker1;
    private WorkerNode worker2;

    @AfterEach
    void tearDown() {
        if (worker2 != null) {
            try {
                worker2.close();
            } catch (Exception ignored) {
            }
        }
        if (worker1 != null) {
            try {
                worker1.close();
            } catch (Exception ignored) {
            }
        }
        if (coordinator != null) {
            try {
                coordinator.close();
            } catch (Exception ignored) {
            }
        }
        if (gutenbergServer != null) {
            gutenbergServer.stop(0);
        }
    }

    @Test
    void ingestsIndexesSeparatelyStripsGutenbergMarkersAndServesEquivalentResults(@TempDir Path tempDir) throws Exception {
        int gutenbergPort = freePort();
        int coordinatorPort = freePort();
        int worker1Port = freePort();
        int worker2Port = freePort();

        String bookPayload = """
                headernoisetoken Project Gutenberg header noise
                Title: Alice's Adventures in Wonderland
                Author: Lewis Carroll
                Release Date: June 25, 2008 [EBook #11]
                Language: English

                *** START OF THE PROJECT GUTENBERG EBOOK ALICE'S ADVENTURES IN WONDERLAND ***
                Alice was beginning to get very tired of sitting by her sister on the bank.
                Suddenly a White Rabbit with pink eyes ran close by her.
                *** END OF THE PROJECT GUTENBERG EBOOK ALICE'S ADVENTURES IN WONDERLAND ***
                footernoisetoken Project Gutenberg footer noise
                """;

        gutenbergServer = HttpServer.create(new InetSocketAddress("127.0.0.1", gutenbergPort), 0);
        gutenbergServer.createContext("/", exchange -> {
            byte[] bytes = bookPayload.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/plain; charset=utf-8");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        });
        gutenbergServer.start();

        NodeConfig coordConfig = NodeConfig.parse(new String[]{
                "--role=coordinator",
                "--port=" + coordinatorPort,
                "--data-dir=" + tempDir.resolve("coordinator")
        }, Map.of());
        coordinator = new CoordinatorServer(coordConfig);
        coordinator.start();

        NodeConfig w1Config = NodeConfig.parse(new String[]{
                "--design=B",
                "--role=ingest,index,search",
                "--port=" + worker1Port,
                "--coordinator=http://127.0.0.1:" + coordinatorPort,
                "--gutenberg-url=http://127.0.0.1:" + gutenbergPort,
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
                        .POST(HttpRequest.BodyPublishers.ofString("{\"book_ids\":[11]}"))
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
                        .POST(HttpRequest.BodyPublishers.ofString("{\"book_ids\":[11]}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(202, indexResp.statusCode());

        waitUntil(Duration.ofSeconds(15), () -> {
            HttpResponse<String> ready1 = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker1Port + "/internal/health/ready"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            HttpResponse<String> ready2 = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker2Port + "/internal/health/ready"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            return ready1.statusCode() == 200 && ready2.statusCode() == 200;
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

        // 4. Verifica que el pie tras el marcador de cierre de Gutenberg NO se indexó
        HttpResponse<String> noiseSearch = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker2Port + "/api/search?q=footernoisetoken"))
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
        Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline)) {
            try {
                if (check.evaluate()) {
                    return;
                }
            } catch (Exception ignored) {
            }
            Thread.sleep(150);
        }
        fail("Timed out waiting for condition");
    }
}