package org.ulpgc.bigdata.search.replica;

import org.ulpgc.bigdata.cluster.CoordinatorClient;
import org.ulpgc.bigdata.cluster.EventLog;
import org.ulpgc.bigdata.cluster.IndexManifest;
import org.ulpgc.bigdata.cluster.IndexSegment;
import org.ulpgc.bigdata.cluster.IndexSnapshot;
import org.ulpgc.bigdata.cluster.Json;
import org.ulpgc.bigdata.cluster.Storage;
import org.ulpgc.bigdata.indexing.BookDocument;
import org.ulpgc.bigdata.indexing.InvertedIndex;
import org.ulpgc.bigdata.indexing.QueryEngine;
import org.ulpgc.bigdata.indexing.SearchResult;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Design A: a complete, immutable, in-memory copy of one published index
 * version. A background thread pulls newer versions, verifies them and swaps
 * the reference atomically, so each query sees exactly one version.
 */
public class LocalIndexReplica implements SearchBackend {

    private final CoordinatorClient coordinator;
    private final Path directory;
    private final long syncMillis;
    private final EventLog events;

    private volatile Loaded current;
    /** False until this process has reconciled once with the coordinator (or found it down). */
    private volatile boolean synced;
    private volatile String reason = "No index version loaded yet";
    private volatile boolean running;
    private Thread syncThread;
    private String lastProblem;

    private record Loaded(IndexManifest manifest, InvertedIndex index,
                          Map<Integer, BookDocument> documents,
                          Map<Integer, String> checksums, long loadedAtMs) { }

    public LocalIndexReplica(CoordinatorClient coordinator, Path dataDir,
                             long syncMillis, EventLog events) {
        this.coordinator = coordinator;
        this.directory = dataDir.resolve("replica");
        this.syncMillis = syncMillis;
        this.events = events;
    }

    @Override
    public synchronized void start() {
        if (running) return;
        running = true;
        loadFromDisk();
        syncThread = new Thread(() -> {
            while (running) {
                syncOnce();
                try {
                    Thread.sleep(syncMillis);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }, "index-sync");
        syncThread.setDaemon(true);
        syncThread.start();
    }

    /** One synchronisation step; public for tests. */
    public void syncOnce() {
        Optional<IndexManifest> latest;
        try {
            latest = coordinator.latestManifest();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (IOException | RuntimeException e) {
            // Coordinator down: a verified local copy remains servable (possibly stale).
            if (current != null) synced = true;
            reason = current != null
                    ? "Serving local copy; coordinator unreachable"
                    : "No index and coordinator unreachable";
            problem("index_sync_unreachable", e.getMessage());
            return;
        }
        if (latest.isEmpty()) {
            reason = current != null
                    ? "Coordinator has no published version; keeping local copy"
                    : "No index version published yet";
            if (current != null) synced = true;
            return;
        }
        IndexManifest manifest = latest.get();
        long local = version();
        if (manifest.version() < local) {
            synced = true;
            reason = "Coordinator is behind this replica; keeping local copy";
            problem("index_version_regression",
                    "coordinator=" + manifest.version() + " local=" + local);
            return;
        }
        if (manifest.version() == local
                && manifest.snapshotSha256().equals(current.manifest().snapshotSha256())) {
            synced = true;
            reason = "Up to date";
            lastProblem = null;
            return;
        }
        if (manifest.version() == local) {
            synced = false;
            reason = "Same version number with different checksum";
            problem("index_divergence", "version=" + local);
            return;
        }
        try {
            long start = System.currentTimeMillis();
            byte[] bytes = coordinator.snapshot(manifest.version());
            long downloaded = System.currentTimeMillis();
            Loaded loaded = build(manifest, bytes);
            Storage.writeAtomically(snapshotFile(manifest.version()), bytes);
            Storage.writeAtomically(manifestFile(),
                    Json.GSON.toJson(manifest).getBytes(StandardCharsets.UTF_8));
            current = loaded;      // visibility point of the new version on this replica
            synced = true;
            reason = "Up to date";
            lastProblem = null;
            events.log("index_loaded", "version", manifest.version(),
                    "snapshot_sha256", manifest.snapshotSha256(),
                    "documents", loaded.documents().size(),
                    "changed_books", manifest.changedBooks(),
                    "bytes", bytes.length,
                    "download_ms", downloaded - start,
                    "build_ms", loaded.loadedAtMs() - downloaded,
                    "since_publish_ms", loaded.loadedAtMs() - manifest.createdAtMs());
            if (local > 0) Files.deleteIfExists(snapshotFile(local));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            reason = "Could not load version " + manifest.version();
            problem("index_load_failed", e.getMessage());
        }
    }

    private Loaded build(IndexManifest manifest, byte[] bytes) throws IOException {
        if (!Storage.sha256(bytes).equals(manifest.snapshotSha256())) {
            throw new IOException("Snapshot checksum mismatch for version " + manifest.version());
        }
        IndexSnapshot snapshot = IndexSnapshot.decode(bytes);
        InvertedIndex index = new InvertedIndex();
        Map<Integer, BookDocument> documents = new LinkedHashMap<>();
        Map<Integer, String> checksums = new TreeMap<>();
        for (IndexSegment segment : snapshot.segments()) {
            index.addDocument(segment.bookId(), new HashSet<>(segment.terms()));
            documents.put(segment.bookId(), new BookDocument(segment.bookId(), segment.title(),
                    segment.author(), segment.language(), segment.year()));
            checksums.put(segment.bookId(), segment.documentSha256());
        }
        if (snapshot.version() != manifest.version()
                || !documents.keySet().equals(manifest.documents().keySet())) {
            throw new IOException("Snapshot content does not match manifest " + manifest.version());
        }
        return new Loaded(manifest, index, documents, checksums, System.currentTimeMillis());
    }

    private void loadFromDisk() {
        if (current != null || !Files.exists(manifestFile())) return;
        try {
            IndexManifest manifest = Json.GSON.fromJson(
                    Files.readString(manifestFile()), IndexManifest.class);
            current = build(manifest, Files.readAllBytes(snapshotFile(manifest.version())));
            events.log("index_restored_from_disk", "version", manifest.version());
        } catch (IOException | RuntimeException e) {
            events.log("index_local_copy_rejected", "error", String.valueOf(e.getMessage()));
        }
    }

    /** Logs each distinct problem once instead of on every poll. */
    private void problem(String event, String detail) {
        String key = event + detail;
        if (!key.equals(lastProblem)) {
            lastProblem = key;
            events.log(event, "detail", String.valueOf(detail), "local_version", version());
        }
    }

    private Path manifestFile() {
        return directory.resolve("current.manifest.json");
    }

    private Path snapshotFile(long version) {
        return directory.resolve("v" + version + ".json.gz");
    }

    @Override
    public boolean isReady() {
        return running && synced && current != null;
    }

    @Override
    public String readinessReason() {
        return running ? reason : "Search role is not active";
    }

    @Override
    public long version() {
        Loaded loaded = current;
        return loaded == null ? 0 : loaded.manifest().version();
    }

    @Override
    public Answer search(String query, String author, String language, Integer year,
                         int offset, int limit) {
        Loaded loaded = current;
        if (loaded == null) throw new IllegalStateException("No index loaded");
        SearchResult result = QueryEngine.search(loaded.index().search(query), loaded.documents(),
                query, author, language, year, offset, limit);
        return new Answer(loaded.manifest().version(), result);
    }

    @Override
    public Map<String, Object> status() {
        Loaded loaded = current;
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("design", "A");
        status.put("ready", isReady());
        status.put("reason", readinessReason());
        status.put("version", loaded == null ? 0 : loaded.manifest().version());
        status.put("snapshot_sha256", loaded == null ? null : loaded.manifest().snapshotSha256());
        status.put("loaded_at_ms", loaded == null ? null : loaded.loadedAtMs());
        status.put("documents", loaded == null ? Map.of() : loaded.checksums());
        return status;
    }

    @Override
    public Map<String, Object> partitions() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("design", "A");
        body.put("placement", "full_local_copy");
        body.put("partitions", List.of());
        body.put("index_version", version());
        return body;
    }

    @Override
    public synchronized void close() {
        running = false;
        synced = false;
        if (syncThread != null) syncThread.interrupt();
    }
}
