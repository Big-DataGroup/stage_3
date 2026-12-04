package org.ulpgc.bigdata.control.coordinator;

import org.ulpgc.bigdata.cluster.Assignment;
import org.ulpgc.bigdata.cluster.EventLog;
import org.ulpgc.bigdata.cluster.IndexManifest;
import org.ulpgc.bigdata.cluster.IndexSegment;
import org.ulpgc.bigdata.cluster.IndexSnapshot;
import org.ulpgc.bigdata.cluster.Json;
import org.ulpgc.bigdata.cluster.LeaseLostException;
import org.ulpgc.bigdata.cluster.Storage;
import org.ulpgc.bigdata.cluster.TaskType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.LongSupplier;
import java.util.stream.Stream;

/**
 * Work queue, document store and index publisher.
 * <p>
 * Every state change is persisted before it is acknowledged. For documents and
 * segments the content is written first and the book record afterwards: the
 * record write is the commit point.
 */
public class CoordinatorService {

    public record Settings(long leaseMs, int maxAttempts, long retryBackoffMs,
                           int keepSnapshots) { }

    private final Path root;
    private final Settings settings;
    private final EventLog events;
    private final LongSupplier clock;
    private final Map<Integer, BookRecord> books = new TreeMap<>();

    private final Object publishLock = new Object();
    private final Map<String, IndexSegment> segmentCache = new HashMap<>();
    private volatile IndexManifest latest;

    public CoordinatorService(Path root, Settings settings, EventLog events, LongSupplier clock)
            throws IOException {
        this.root = root;
        this.settings = settings;
        this.events = events;
        this.clock = clock;
        load();
    }

    // ------------------------------------------------------------ submissions

    /** Queues books for ingestion. Known books are not downloaded again. */
    public synchronized Map<Integer, String> submitIngest(List<Integer> ids) throws IOException {
        validate(ids);
        Map<Integer, String> outcome = new LinkedHashMap<>();
        for (int id : ids) {
            BookRecord book = books.get(id);
            if (book == null) {
                book = new BookRecord();
                book.bookId = id;
                book.state = BookState.PENDING_INGEST;
                book.submittedAtMs = clock.getAsLong();
                record(book, "submitted", null, null, null, null);
                books.put(id, book);
                outcome.put(id, "accepted");
            } else if (book.state == BookState.FAILED) {
                boolean stored = book.documentSha256 != null;
                book.state = stored ? BookState.STORED : BookState.PENDING_INGEST;
                book.ingestAttempts = 0;
                book.indexAttempts = 0;
                book.notBeforeMs = 0;
                book.lastError = null;
                record(book, "resubmitted", null, null, null, null);
                outcome.put(id, "requeued");
            } else {
                outcome.put(id, "duplicate");
                events.log("duplicate_submission", "book_id", id, "state", book.state);
                continue;
            }
            persist(book);
            events.log("book_submitted", "book_id", id, "outcome", outcome.get(id));
        }
        return outcome;
    }

    /** Queues stored documents for indexing again (an update of the index). */
    public synchronized Map<Integer, String> submitIndex(List<Integer> ids) throws IOException {
        validate(ids);
        Map<Integer, String> outcome = new LinkedHashMap<>();
        for (int id : ids) {
            BookRecord book = books.get(id);
            if (book == null || book.documentSha256 == null) {
                outcome.put(id, "not_stored");
            } else if (book.state == BookState.STORED || book.state == BookState.INDEXING) {
                outcome.put(id, "already_pending");
            } else {
                book.state = BookState.STORED;
                book.indexAttempts = 0;
                book.indexRequests++;
                book.notBeforeMs = 0;
                book.lastError = null;
                record(book, "reindex_requested", null, null, null, null);
                persist(book);
                outcome.put(id, "accepted");
                events.log("reindex_requested", "book_id", id);
            }
        }
        return outcome;
    }

    private static void validate(List<Integer> ids) {
        if (ids == null || ids.isEmpty() || ids.stream().anyMatch(id -> id == null || id <= 0)) {
            throw new IllegalArgumentException("book_ids must be a non-empty list of positive numbers");
        }
    }

    // ------------------------------------------------------------ work claiming

    public synchronized Optional<Assignment> claim(TaskType type, String workerId, String hostname)
            throws IOException {
        if (type == null || workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("type and worker_id are required");
        }
        expireLeases();
        long now = clock.getAsLong();
        BookState pending = type == TaskType.INGEST ? BookState.PENDING_INGEST : BookState.STORED;
        BookRecord next = books.values().stream()
                .filter(book -> book.state == pending && book.notBeforeMs <= now)
                .min((a, b) -> a.submittedAtMs != b.submittedAtMs
                        ? Long.compare(a.submittedAtMs, b.submittedAtMs)
                        : Integer.compare(a.bookId, b.bookId))
                .orElse(null);
        if (next == null) return Optional.empty();

        int attempt;
        if (type == TaskType.INGEST) {
            attempt = ++next.ingestAttempts;
            next.ingestStarts++;
            next.state = BookState.INGESTING;
        } else {
            attempt = ++next.indexAttempts;
            next.indexStarts++;
            next.state = BookState.INDEXING;
        }
        int run = type == TaskType.INGEST ? next.ingestStarts : next.indexStarts;
        BookRecord.Lease lease = new BookRecord.Lease();
        lease.token = UUID.randomUUID().toString();
        lease.taskId = type.name().toLowerCase() + "-" + next.bookId + "-" + run;
        lease.type = type;
        lease.workerId = workerId;
        lease.hostname = hostname;
        lease.expiresAtMs = now + settings.leaseMs();
        next.lease = lease;
        record(next, "claimed", lease.taskId, workerId, hostname, null);
        persist(next);
        events.log("task_assigned", "task_id", lease.taskId, "book_id", next.bookId,
                "assigned_to", workerId, "assigned_host", hostname);
        return Optional.of(new Assignment(lease.taskId, type, next.bookId, lease.token,
                settings.leaseMs(), attempt,
                type == TaskType.INDEX ? next.documentSha256 : null));
    }

    public synchronized void heartbeat(int bookId, String token)
            throws IOException, LeaseLostException {
        expireLeases();
        BookRecord book = owned(bookId, token);
        book.lease.expiresAtMs = clock.getAsLong() + settings.leaseMs();
    }

    public synchronized void fail(int bookId, String token, String error, boolean retryable)
            throws IOException, LeaseLostException {
        expireLeases();
        BookRecord book = owned(bookId, token);
        release(book, "failed", error, retryable, settings.retryBackoffMs());
    }

    /** Requeues the tasks of workers that stopped sending heartbeats. */
    public synchronized void expireLeases() throws IOException {
        long now = clock.getAsLong();
        for (BookRecord book : books.values()) {
            if (book.lease != null && book.lease.expiresAtMs <= now) {
                release(book, "lease_expired", "Lease expired: no heartbeat", true, 0);
            }
        }
    }

    private void release(BookRecord book, String action, String error, boolean retryable,
                         long backoffMs) throws IOException {
        BookRecord.Lease lease = book.lease;
        boolean ingest = lease.type == TaskType.INGEST;
        int attempts = ingest ? book.ingestAttempts : book.indexAttempts;
        if (!retryable || attempts >= settings.maxAttempts()) {
            book.state = BookState.FAILED;
            book.failedType = lease.type;
        } else {
            book.state = ingest ? BookState.PENDING_INGEST : BookState.STORED;
            book.notBeforeMs = clock.getAsLong() + backoffMs * attempts;
        }
        book.lastError = error;
        book.lease = null;
        record(book, action, lease.taskId, lease.workerId, lease.hostname, error);
        persist(book);
        events.log("task_" + action, "task_id", lease.taskId, "book_id", book.bookId,
                "assigned_to", lease.workerId, "error", error, "new_state", book.state);
    }

    private BookRecord owned(int bookId, String token) throws LeaseLostException {
        BookRecord book = books.get(bookId);
        if (book == null || book.lease == null || !book.lease.token.equals(token)) {
            throw new LeaseLostException("Lease for book " + bookId + " is no longer valid");
        }
        return book;
    }

    // ------------------------------------------------------------ commits

    public synchronized void commitDocument(int bookId, String token, byte[] content,
                                            String declaredSha256)
            throws IOException, LeaseLostException {
        String checksum = verify(content, declaredSha256);
        BookRecord book = books.get(bookId);
        if (book != null && token != null && token.equals(book.committedIngestToken)
                && checksum.equals(book.documentSha256)) {
            return;                                  // repeated after a lost response
        }
        book = ownedForCommit(bookId, token, TaskType.INGEST);
        Storage.writeAtomically(documentPath(bookId, checksum), content);
        BookRecord.Lease lease = book.lease;
        book.documentSha256 = checksum;
        book.documentBytes = content.length;
        book.storedAtMs = clock.getAsLong();
        book.state = BookState.STORED;               // only now can an indexer claim it
        book.ingestCommits++;
        book.committedIngestToken = token;
        book.lastError = null;
        book.notBeforeMs = 0;
        book.lease = null;
        record(book, "document_stored", lease.taskId, lease.workerId, lease.hostname, checksum);
        persist(book);
        events.log("document_stored", "task_id", lease.taskId, "book_id", bookId,
                "from_worker", lease.workerId, "sha256", checksum, "bytes", content.length);
    }

    public synchronized void commitSegment(int bookId, String token, byte[] content,
                                           String declaredSha256)
            throws IOException, LeaseLostException {
        String checksum = verify(content, declaredSha256);
        BookRecord book = books.get(bookId);
        if (book != null && token != null && token.equals(book.committedIndexToken)
                && checksum.equals(book.segmentSha256)) {
            return;
        }
        book = ownedForCommit(bookId, token, TaskType.INDEX);
        IndexSegment segment = parseSegment(content);
        if (segment.bookId() != bookId || !book.documentSha256.equals(segment.documentSha256())) {
            throw new IllegalArgumentException("Segment does not correspond to the stored document");
        }
        Storage.writeAtomically(segmentPath(bookId, checksum), content);
        BookRecord.Lease lease = book.lease;
        book.segmentSha256 = checksum;
        book.indexedAtMs = clock.getAsLong();
        book.indexCommits++;
        book.committedIndexToken = token;
        book.lastError = null;
        book.notBeforeMs = 0;
        book.lease = null;
        // An identical segment is already visible: no new version is needed.
        book.state = checksum.equals(book.publishedSegmentSha256)
                ? BookState.PUBLISHED : BookState.INDEXED;
        if (book.state == BookState.INDEXED) book.visibleVersion = 0;
        record(book, "segment_committed", lease.taskId, lease.workerId, lease.hostname, checksum);
        persist(book);
        events.log("segment_committed", "task_id", lease.taskId, "book_id", bookId,
                "from_worker", lease.workerId, "sha256", checksum);
    }

    private BookRecord ownedForCommit(int bookId, String token, TaskType type)
            throws IOException, LeaseLostException {
        expireLeases();
        BookRecord book = books.get(bookId);
        if (book == null || book.lease == null || book.lease.type != type
                || !book.lease.token.equals(token)) {
            if (book != null) {
                book.staleRejected++;
                record(book, "stale_commit_rejected", null, null, null, type.name());
                persist(book);
            }
            events.log("stale_commit_rejected", "book_id", bookId, "type", type);
            throw new LeaseLostException("Lease for book " + bookId + " is no longer valid");
        }
        return book;
    }

    private static String verify(byte[] content, String declaredSha256) {
        if (content == null || content.length == 0) {
            throw new IllegalArgumentException("Empty content");
        }
        String checksum = Storage.sha256(content);
        if (!checksum.equals(declaredSha256)) {
            throw new IllegalArgumentException("Checksum mismatch: content was altered in transit");
        }
        return checksum;
    }

    private static IndexSegment parseSegment(byte[] content) {
        IndexSegment segment = Json.GSON.fromJson(
                new String(content, StandardCharsets.UTF_8), IndexSegment.class);
        if (segment == null || segment.terms() == null) {
            throw new IllegalArgumentException("Invalid segment");
        }
        return segment;
    }

    /** @return the stored document, verified against its recorded checksum */
    public byte[] document(int bookId) throws IOException {
        String checksum;
        synchronized (this) {
            BookRecord book = books.get(bookId);
            if (book == null || book.documentSha256 == null) return null;
            checksum = book.documentSha256;
        }
        byte[] content = Files.readAllBytes(documentPath(bookId, checksum));
        if (!Storage.sha256(content).equals(checksum)) {
            events.log("document_corrupt", "book_id", bookId);
            throw new IOException("Stored document " + bookId + " is corrupt");
        }
        return content;
    }

    // ------------------------------------------------------------ publication (design A)

    /**
     * Publishes a new version if any committed segment is not yet in the latest
     * one. A version always contains the complete index.
     */
    public Optional<IndexManifest> publishIfDirty() throws IOException {
        synchronized (publishLock) {
            Map<Integer, IndexManifest.Entry> content = new TreeMap<>();
            List<Integer> changed = new ArrayList<>();
            synchronized (this) {
                for (BookRecord book : books.values()) {
                    if (book.segmentSha256 == null) continue;
                    content.put(book.bookId,
                            new IndexManifest.Entry(book.documentSha256, book.segmentSha256));
                    if (!book.segmentSha256.equals(book.publishedSegmentSha256)) {
                        changed.add(book.bookId);
                    }
                }
            }
            if (changed.isEmpty()) return Optional.empty();

            long start = clock.getAsLong();
            long version = latest == null ? 1 : latest.version() + 1;
            List<IndexSegment> segments = new ArrayList<>();
            for (var entry : new ArrayList<>(content.entrySet())) {
                IndexSegment segment = segment(entry.getKey(), entry.getValue().segmentSha256());
                if (segment == null) {
                    content.remove(entry.getKey());
                    changed.remove(entry.getKey());
                    continue;
                }
                // The checksum recorded in the manifest is the one the segment was built from.
                content.put(entry.getKey(), new IndexManifest.Entry(
                        segment.documentSha256(), entry.getValue().segmentSha256()));
                segments.add(segment);
            }
            if (changed.isEmpty()) return Optional.empty();

            byte[] snapshot = new IndexSnapshot(version, segments).encode();
            IndexManifest manifest = new IndexManifest(version, clock.getAsLong(),
                    Storage.sha256(snapshot), snapshot.length, content, changed);
            Storage.writeAtomically(snapshotPath(version), snapshot);
            Storage.writeAtomically(manifestPath(version),
                    Json.GSON.toJson(manifest).getBytes(StandardCharsets.UTF_8));
            latest = manifest;

            synchronized (this) {
                for (int id : changed) {
                    BookRecord book = books.get(id);
                    String published = content.get(id).segmentSha256();
                    book.publishedSegmentSha256 = published;
                    // A newer segment may have arrived while this version was being built.
                    if (published.equals(book.segmentSha256)) {
                        book.visibleVersion = version;
                        book.publishedAtMs = manifest.createdAtMs();
                        if (book.state == BookState.INDEXED) book.state = BookState.PUBLISHED;
                        record(book, "published", null, null, null, "version " + version);
                    }
                    persist(book);
                }
            }
            Files.deleteIfExists(snapshotPath(version - settings.keepSnapshots()));
            events.log("index_published", "version", version, "documents", segments.size(),
                    "changed_books", changed, "bytes", snapshot.length,
                    "snapshot_sha256", manifest.snapshotSha256(),
                    "build_ms", clock.getAsLong() - start);
            return Optional.of(manifest);
        }
    }

    private IndexSegment segment(int bookId, String checksum) {
        IndexSegment cached = segmentCache.get(checksum);
        if (cached != null) return cached;
        try {
            byte[] content = Files.readAllBytes(segmentPath(bookId, checksum));
            if (!Storage.sha256(content).equals(checksum)) {
                throw new IOException("Checksum mismatch");
            }
            IndexSegment segment = parseSegment(content);
            segmentCache.put(checksum, segment);
            return segment;
        } catch (IOException | RuntimeException e) {
            events.log("segment_corrupt", "book_id", bookId, "error", String.valueOf(e.getMessage()));
            return null;
        }
    }

    public IndexManifest latestManifest() {
        return latest;
    }

    public byte[] manifestBytes(long version) throws IOException {
        Path path = manifestPath(version);
        return Files.exists(path) ? Files.readAllBytes(path) : null;
    }

    /** @return null if the version never existed or its data was already pruned */
    public byte[] snapshot(long version) throws IOException {
        Path path = snapshotPath(version);
        return Files.exists(path) ? Files.readAllBytes(path) : null;
    }

    // ------------------------------------------------------------ inspection

    /**
     * State of every book for reconciliation.
     *
     * @param verify also re-hash the stored files
     */
    public Map<String, Object> inventory(boolean verify) throws IOException {
        List<Map<String, Object>> list = new ArrayList<>();
        synchronized (this) {
            expireLeases();
            for (BookRecord book : books.values()) {
                @SuppressWarnings("unchecked")
                Map<String, Object> entry = Json.GSON.fromJson(
                        Json.GSON.toJson(book), LinkedHashMap.class);
                // lease tokens are credentials and must not leave the coordinator
                entry.remove("committed_ingest_token");
                entry.remove("committed_index_token");
                if (entry.get("lease") instanceof Map<?, ?> lease) lease.remove("token");
                list.add(entry);
            }
        }
        if (verify) {
            for (Map<String, Object> entry : list) {
                int id = ((Number) entry.get("book_id")).intValue();
                String document = (String) entry.get("document_sha256");
                if (document != null) {
                    entry.put("document_actual_sha256", hashOf(documentPath(id, document)));
                }
                String segment = (String) entry.get("segment_sha256");
                if (segment != null) {
                    entry.put("segment_actual_sha256", hashOf(segmentPath(id, segment)));
                }
            }
        }
        Map<String, Object> inventory = new LinkedHashMap<>();
        inventory.put("taken_at_ms", clock.getAsLong());
        inventory.put("verified", verify);
        inventory.put("latest_manifest", latest);
        inventory.put("books", list);
        return inventory;
    }

    /** @return the checksum of the file, or "missing" */
    private static String hashOf(Path path) throws IOException {
        return Files.exists(path) ? Storage.sha256(Files.readAllBytes(path)) : "missing";
    }

    // ------------------------------------------------------------ persistence

    private void load() throws IOException {
        Path records = root.resolve("records");
        Files.createDirectories(records);
        try (Stream<Path> files = Files.list(records)) {
            for (Path file : files.filter(f -> f.toString().endsWith(".json")).toList()) {
                BookRecord book = Json.GSON.fromJson(Files.readString(file), BookRecord.class);
                if (book == null || book.state == null) {
                    throw new IOException("Unreadable record, refusing to start: " + file);
                }
                // Give workers that survived the restart time to send a heartbeat.
                if (book.lease != null) {
                    book.lease.expiresAtMs = clock.getAsLong() + settings.leaseMs();
                }
                books.put(book.bookId, book);
            }
        }
        long newest = 0;
        Path index = root.resolve("index");
        Files.createDirectories(index);
        try (Stream<Path> files = Files.list(index)) {
            for (Path file : files.toList()) {
                String name = file.getFileName().toString();
                if (name.matches("v\\d+\\.manifest\\.json")) {
                    newest = Math.max(newest, Long.parseLong(name.substring(1, name.indexOf('.'))));
                }
            }
        }
        if (newest > 0) {
            latest = Json.GSON.fromJson(
                    Files.readString(manifestPath(newest)), IndexManifest.class);
        }
        events.log("coordinator_state_loaded", "books", books.size(), "index_version", newest);
    }

    private void record(BookRecord book, String action, String taskId, String workerId,
                        String hostname, String detail) {
        book.history.add(new BookRecord.HistoryEntry(
                clock.getAsLong(), action, taskId, workerId, hostname, detail));
    }

    private void persist(BookRecord book) throws IOException {
        Storage.writeAtomically(root.resolve("records").resolve(book.bookId + ".json"),
                Json.GSON.toJson(book).getBytes(StandardCharsets.UTF_8));
    }

    private Path documentPath(int bookId, String checksum) {
        return root.resolve("documents").resolve(String.valueOf(bookId)).resolve(checksum + ".txt");
    }

    private Path segmentPath(int bookId, String checksum) {
        return root.resolve("segments").resolve(String.valueOf(bookId)).resolve(checksum + ".json");
    }

    private Path snapshotPath(long version) {
        return root.resolve("index").resolve("v" + version + ".json.gz");
    }

    private Path manifestPath(long version) {
        return root.resolve("index").resolve("v" + version + ".manifest.json");
    }
}
