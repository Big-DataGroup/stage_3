package org.ulpgc.bigdata.cluster;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/** HTTP client used by workers to talk to the coordinator. */
public class CoordinatorClient {

    public static final String LEASE_HEADER = "X-Lease-Token";
    public static final String CHECKSUM_HEADER = "X-Content-SHA256";

    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(3))
            .build();
    private final String baseUrl;

    public CoordinatorClient(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    private record HazelcastMembersResponse(java.util.List<String> members) { }

    public java.util.List<String> registerHazelcastMember(String memberAddress)
            throws IOException, InterruptedException {
        HttpResponse<byte[]> response = send(request("/internal/cluster/hazelcast-members")
                .POST(json(Map.of("member", memberAddress))));
        expect(response, 200);
        HazelcastMembersResponse body = Json.GSON.fromJson(text(response), HazelcastMembersResponse.class);
        return body == null || body.members() == null ? java.util.List.of() : body.members();
    }

    public Optional<Assignment> claim(TaskType type, String workerId, String hostname)
            throws IOException, InterruptedException {
        HttpResponse<byte[]> response = send(request("/internal/tasks/claim")
                .POST(json(Map.of("type", type.name(), "worker_id", workerId, "hostname", hostname))));
        if (response.statusCode() == 204) return Optional.empty();
        expect(response, 200);
        return Optional.of(Json.GSON.fromJson(text(response), Assignment.class));
    }

    public void heartbeat(Assignment task)
            throws IOException, InterruptedException, LeaseLostException {
        HttpResponse<byte[]> response = send(request("/internal/tasks/" + task.bookId() + "/heartbeat")
                .header(LEASE_HEADER, task.leaseToken())
                .POST(HttpRequest.BodyPublishers.noBody()));
        checkLease(response);
    }

    public void fail(Assignment task, String error, boolean retryable)
            throws IOException, InterruptedException, LeaseLostException {
        HttpResponse<byte[]> response = send(request("/internal/tasks/" + task.bookId() + "/fail")
                .header(LEASE_HEADER, task.leaseToken())
                .POST(json(Map.of("error", error, "retryable", retryable))));
        checkLease(response);
    }

    public void uploadDocument(Assignment task, byte[] content)
            throws IOException, InterruptedException, LeaseLostException {
        upload("/internal/documents/" + task.bookId(), task, content);
    }

    public void uploadSegment(Assignment task, byte[] segment)
            throws IOException, InterruptedException, LeaseLostException {
        upload("/internal/segments/" + task.bookId(), task, segment);
    }

    public byte[] document(int bookId) throws IOException, InterruptedException {
        HttpResponse<byte[]> response = send(request("/internal/documents/" + bookId).GET());
        expect(response, 200);
        return response.body();
    }

    /** @return empty when no version has been published yet */
    public Optional<IndexManifest> latestManifest() throws IOException, InterruptedException {
        HttpResponse<byte[]> response = send(request("/internal/index/latest").GET());
        if (response.statusCode() == 404) return Optional.empty();
        expect(response, 200);
        return Optional.of(Json.GSON.fromJson(text(response), IndexManifest.class));
    }

    public byte[] snapshot(long version) throws IOException, InterruptedException {
        HttpResponse<byte[]> response =
                send(request("/internal/index/versions/" + version + "/snapshot").GET());
        expect(response, 200);
        return response.body();
    }

    /** Forwards a submission received by a worker; returns status and body unchanged. */
    public HttpResponse<byte[]> forward(String path, byte[] body)
            throws IOException, InterruptedException {
        return send(request(path).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)));
    }

    private void upload(String path, Assignment task, byte[] content)
            throws IOException, InterruptedException, LeaseLostException {
        HttpResponse<byte[]> response = send(request(path)
                .header(LEASE_HEADER, task.leaseToken())
                .header(CHECKSUM_HEADER, Storage.sha256(content))
                .header("Content-Type", "application/octet-stream")
                .PUT(HttpRequest.BodyPublishers.ofByteArray(content)));
        checkLease(response);
    }

    private void checkLease(HttpResponse<byte[]> response) throws IOException, LeaseLostException {
        if (response.statusCode() == 409) throw new LeaseLostException(text(response));
        expect(response, 200);
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create(baseUrl + path)).timeout(Duration.ofSeconds(30));
    }

    private HttpResponse<byte[]> send(HttpRequest.Builder request)
            throws IOException, InterruptedException {
        return http.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static HttpRequest.BodyPublisher json(Object value) {
        return HttpRequest.BodyPublishers.ofString(Json.GSON.toJson(value));
    }

    private static String text(HttpResponse<byte[]> response) {
        return new String(response.body(), StandardCharsets.UTF_8);
    }

    private static void expect(HttpResponse<byte[]> response, int status) throws IOException {
        if (response.statusCode() != status) {
            throw new IOException("Coordinator returned HTTP " + response.statusCode()
                    + " for " + response.uri() + ": " + text(response));
        }
    }
}
