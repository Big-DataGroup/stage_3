package org.ulpgc.bigdata.discovery;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;

public class ConsulServiceRegistry {

    private final String consulUrl;
    private final String serviceName;
    private final String nodeId;
    private final String address;
    private final int port;
    private final String healthPath;
    private final List<String> tags;
    private final HttpClient httpClient;

    public ConsulServiceRegistry(String consulUrl,
                                 String serviceName,
                                 String nodeId,
                                 String address,
                                 int port,
                                 String healthPath,
                                 List<String> tags) {
        this.consulUrl = consulUrl;
        this.serviceName = serviceName;
        this.nodeId = nodeId;
        this.address = address;
        this.port = port;
        this.healthPath = healthPath;
        this.tags = tags;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();
    }

    public void register() throws IOException, InterruptedException {
        String tagsJson = tags.stream()
                .map(t -> "\"" + t + "\"")
                .collect(Collectors.joining(", "));

        String payload = """
                {
                  "ID": "%s",
                  "Name": "%s",
                  "Tags": [%s],
                  "Address": "%s",
                  "Port": %d,
                  "Check": {
                    "CheckID": "%s-readiness",
                    "Name": "%s Readiness Check",
                    "HTTP": "http://%s:%d%s",
                    "Interval": "2s",
                    "Timeout": "1s",
                    "DeregisterCriticalServiceAfter": "30s"
                  }
                }
                """.formatted(
                nodeId, serviceName, tagsJson, address, port,
                nodeId, nodeId, address, port, healthPath
        );

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(consulUrl + "/v1/agent/service/register"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(payload))
                .build();

        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("Error registrando en Consul (HTTP " + response.statusCode() + "): " + response.body());
        }

        Runtime.getRuntime().addShutdownHook(new Thread(this::deregisterQuietly));
        System.out.println("[" + nodeId + "] Registrado dinamicamente en Consul (" + address + ":" + port + ")");
    }

    public void deregisterQuietly() {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(consulUrl + "/v1/agent/service/deregister/" + nodeId))
                    .PUT(HttpRequest.BodyPublishers.noBody())
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            System.out.println("[" + nodeId + "] Dado de baja en Consul (HTTP " + response.statusCode() + ")");
        } catch (Exception ignored) {
        }
    }
}