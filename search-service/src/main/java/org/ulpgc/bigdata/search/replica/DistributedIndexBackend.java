package org.ulpgc.bigdata.search.replica;

import com.hazelcast.map.IMap;
import org.ulpgc.bigdata.cluster.CoordinatorClient;
import org.ulpgc.bigdata.cluster.EventLog;
import org.ulpgc.bigdata.cluster.IndexManifest;
import org.ulpgc.bigdata.cluster.IndexSegment;
import org.ulpgc.bigdata.cluster.IndexSnapshot;
import org.ulpgc.bigdata.cluster.NodeConfig;
import org.ulpgc.bigdata.cluster.Storage;
import org.ulpgc.bigdata.discovery.ConsulServiceRegistry;
import org.ulpgc.bigdata.hazelcast.HazelcastClusterManager;
import org.ulpgc.bigdata.hazelcast.PartitionTopologyInspector;
import org.ulpgc.bigdata.indexing.BookDocument;
import org.ulpgc.bigdata.indexing.QueryEngine;
import org.ulpgc.bigdata.indexing.SearchResult;
import org.ulpgc.bigdata.model.DocumentMetadata;
import org.ulpgc.bigdata.model.Posting;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/** Design B: answers search queries directly from the partitioned Hazelcast index. */
public class DistributedIndexBackend implements SearchBackend {

    private final NodeConfig config;
    private final CoordinatorClient coordinator;
    private final HazelcastClusterManager clusterManager;
    private final PartitionTopologyInspector inspector;
    private final IMap<String, List<Posting>> invertedIndex;
    private final IMap<String, DocumentMetadata> docMetadata;
    private final EventLog events;

    private volatile boolean running;
    private volatile boolean recovered;
    private volatile String recoveryReason = "No index restored yet";
    private Thread recoveryThread;
    private String lastRecoveryProblem;
    private ConsulServiceRegistry consulRegistry;

    public DistributedIndexBackend(NodeConfig config,
                                   CoordinatorClient coordinator,
                                   HazelcastClusterManager clusterManager,
                                   EventLog events) {
        this.config = config;
        this.coordinator = coordinator;
        this.clusterManager = clusterManager;
        this.inspector = new PartitionTopologyInspector(clusterManager.getInstance());
        this.invertedIndex = clusterManager.getTypedInvertedIndexMap();
        this.docMetadata = clusterManager.getTypedDocMetadataMap();
        this.events = events;
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        recovered = !docMetadata.isEmpty();
        recoveryReason = recovered ? "Up to date" : "No index restored yet";
        if (!recovered) {
            recoveryThread = new Thread(this::restoreUntilAvailable, "distributed-index-restore");
            recoveryThread.setDaemon(true);
            recoveryThread.start();
        }
        registerInConsulIfConfigured();
        events.log("distributed_search_started",
                "cluster_members", inspector.getActiveMemberCount());
    }

    private void restoreUntilAvailable() {
        while (running && !recovered) {
            try {
                Optional<IndexManifest> latest = coordinator.latestManifest();
                if (latest.isPresent()) {
                    IndexManifest manifest = latest.get();
                    if (containsManifestDocuments(manifest)) {
                        recovered = true;
                        recoveryReason = "Up to date";
                        return;
                    }
                    restore(manifest, coordinator.snapshot(manifest.version()));
                    return;
                }
                recoveryReason = "No index version published yet";
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException | RuntimeException e) {
                recoveryReason = "Could not restore distributed index";
                logRecoveryProblem(e);
            }
            try {
                Thread.sleep(config.syncMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void restore(IndexManifest manifest, byte[] snapshotBytes) throws IOException {
        if (!Storage.sha256(snapshotBytes).equals(manifest.snapshotSha256())) {
            throw new IOException("Snapshot checksum mismatch for version " + manifest.version());
        }
        IndexSnapshot snapshot = IndexSnapshot.decode(snapshotBytes);
        if (snapshot.version() != manifest.version()) {
            throw new IOException("Snapshot version does not match manifest " + manifest.version());
        }

        Set<Integer> restoredBookIds = new LinkedHashSet<>();
        Map<String, DocumentMetadata> restoredMetadata = new LinkedHashMap<>();
        Map<String, List<Posting>> restoredIndex = new LinkedHashMap<>();
        for (IndexSegment segment : snapshot.segments()) {
            if (!restoredBookIds.add(segment.bookId())) {
                throw new IOException("Duplicate document in snapshot: " + segment.bookId());
            }
            String documentId = String.valueOf(segment.bookId());
            restoredMetadata.put(documentId, new DocumentMetadata(
                    documentId, segment.title(), segment.author(), segment.language(),
                    segment.year(), segment.terms().size()));
            for (String term : segment.terms()) {
                restoredIndex.computeIfAbsent(term, ignored -> new ArrayList<>())
                        .add(new Posting(documentId, 1, List.of()));
            }
        }
        if (!restoredBookIds.equals(manifest.documents().keySet())) {
            throw new IOException("Snapshot documents do not match manifest " + manifest.version());
        }

        invertedIndex.putAll(restoredIndex);
        docMetadata.putAll(restoredMetadata);
        if (!containsManifestDocuments(manifest)) {
            throw new IOException("Not all snapshot documents were restored");
        }
        recovered = true;
        recoveryReason = "Up to date";
        lastRecoveryProblem = null;
        events.log("distributed_index_restored",
                "version", manifest.version(),
                "documents", restoredMetadata.size(),
                "terms", restoredIndex.size(),
                "snapshot_sha256", manifest.snapshotSha256());
    }

    private boolean containsManifestDocuments(IndexManifest manifest) {
        for (Integer bookId : manifest.documents().keySet()) {
            if (!docMetadata.containsKey(String.valueOf(bookId))) {
                return false;
            }
        }
        return true;
    }

    private void logRecoveryProblem(Exception error) {
        String problem = error.getClass().getName() + ": " + error.getMessage();
        if (!problem.equals(lastRecoveryProblem)) {
            lastRecoveryProblem = problem;
            events.log("distributed_index_restore_failed", "detail", problem);
        }
    }

    private static String resolveAdvertiseIp() {
        String configuredIp = System.getenv("SE_ADVERTISE_IP");
        if (configuredIp != null && !configuredIp.isBlank()) {
            return configuredIp.trim();
        }
        try {
            return java.net.InetAddress.getLocalHost().getHostAddress();
        } catch (Exception e) {
            return "127.0.0.1";
        }
    }

    private void registerInConsulIfConfigured() {
        String consulHost = config.consulHost();
        if (consulHost == null || consulHost.isBlank()) {
            return;
        }
        String consulUrl = consulHost.startsWith("http://") || consulHost.startsWith("https://")
                ? consulHost
                : "http://" + consulHost + ":8500";
        try {
            consulRegistry = new ConsulServiceRegistry(
                    consulUrl,
                    "search-service",
                    config.workerId(),
                    "resolveAdvertiseIp()",
                    config.port(),
                    "/internal/health/ready",
                    List.of("design-b", "worker", "hazelcast")
            );
            consulRegistry.register();
        } catch (Exception e) {
            events.log("consul_registration_failed", "detail", String.valueOf(e.getMessage()));
        }
    }

    @Override
    public boolean isReady() {
        return running
                && clusterManager.getInstance().getLifecycleService().isRunning()
                && recovered
                && !docMetadata.isEmpty();
    }

    @Override
    public String readinessReason() {
        if (!running) {
            return "Search role is not active";
        }
        if (!clusterManager.getInstance().getLifecycleService().isRunning()) {
            return "Hazelcast member is not running";
        }
        if (!recovered) {
            return recoveryReason;
        }
        if (docMetadata.isEmpty()) {
            return "No documents indexed in distributed cluster yet";
        }
        return "Up to date";
    }

    @Override
    public long version() {
        return docMetadata.size();
    }

    @Override
    public Answer search(String query, String author, String language, Integer year, int offset, int limit) {
        if (!isReady()) {
            throw new IllegalStateException(readinessReason());
        }
        String normalizedTerm = query.trim().toLowerCase(Locale.ROOT);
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
                matchingBookIds, documents, query, author, language, year, offset, limit);
        return new Answer(version(), result);
    }

    @Override
    public Map<String, Object> status() {
        Map<Integer, String> docs = new TreeMap<>();
        for (String key : docMetadata.keySet()) {
            try {
                docs.put(Integer.parseInt(key), "indexed");
            } catch (NumberFormatException ignored) {
            }
        }
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("design", "B");
        status.put("ready", isReady());
        status.put("reason", readinessReason());
        status.put("version", version());
        status.put("cluster_members", inspector.getActiveMemberCount());
        status.put("indexed_terms", invertedIndex.size());
        status.put("documents", docs);
        return status;
    }

    @Override
    public Map<String, Object> partitions() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("design", "B");
        body.put("placement", "hazelcast_partitioned_imap");
        body.put("cluster_members", inspector.getActiveMemberCount());
        body.put("sample_placement", inspector.inspectTermPlacement("alice"));
        body.put("index_version", version());
        return body;
    }

    @Override
    public synchronized void close() {
        running = false;
        if (consulRegistry != null) {
            consulRegistry.deregisterQuietly();
            consulRegistry = null;
        }
        if (recoveryThread != null) {
            recoveryThread.interrupt();
            recoveryThread = null;
        }
        clusterManager.shutdown();
    }
}