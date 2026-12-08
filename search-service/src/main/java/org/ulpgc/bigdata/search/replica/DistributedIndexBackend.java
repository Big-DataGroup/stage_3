package org.ulpgc.bigdata.search.replica;

import com.hazelcast.map.IMap;
import org.ulpgc.bigdata.cluster.EventLog;
import org.ulpgc.bigdata.cluster.NodeConfig;
import org.ulpgc.bigdata.discovery.ConsulServiceRegistry;
import org.ulpgc.bigdata.hazelcast.HazelcastClusterManager;
import org.ulpgc.bigdata.hazelcast.PartitionTopologyInspector;
import org.ulpgc.bigdata.indexing.BookDocument;
import org.ulpgc.bigdata.indexing.QueryEngine;
import org.ulpgc.bigdata.indexing.SearchResult;
import org.ulpgc.bigdata.model.DocumentMetadata;
import org.ulpgc.bigdata.model.Posting;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Design B: answers search queries directly from the partitioned Hazelcast index. */
public class DistributedIndexBackend implements SearchBackend {

    private final NodeConfig config;
    private final HazelcastClusterManager clusterManager;
    private final PartitionTopologyInspector inspector;
    private final IMap<String, List<Posting>> invertedIndex;
    private final IMap<String, DocumentMetadata> docMetadata;
    private final EventLog events;

    private volatile boolean running;
    private ConsulServiceRegistry consulRegistry;

    public DistributedIndexBackend(NodeConfig config,
                                   HazelcastClusterManager clusterManager,
                                   EventLog events) {
        this.config = config;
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
        registerInConsulIfConfigured();
        events.log("distributed_search_started",
                "cluster_members", inspector.getActiveMemberCount());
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
                    "127.0.0.1",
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
        clusterManager.shutdown();
    }
}