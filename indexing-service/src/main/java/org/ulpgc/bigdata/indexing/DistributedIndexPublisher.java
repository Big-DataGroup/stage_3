package org.ulpgc.bigdata.indexing;

import com.hazelcast.map.IMap;
import org.ulpgc.bigdata.cluster.Assignment;
import org.ulpgc.bigdata.cluster.CoordinatorClient;
import org.ulpgc.bigdata.cluster.IndexSegment;
import org.ulpgc.bigdata.cluster.Json;
import org.ulpgc.bigdata.hazelcast.HazelcastClusterManager;
import org.ulpgc.bigdata.model.DocumentMetadata;
import org.ulpgc.bigdata.model.Posting;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Design B: writes indexed segments into Hazelcast distributed maps and acknowledges the task. */
public class DistributedIndexPublisher implements IndexPublisher {

    private final CoordinatorClient coordinator;
    private final IMap<String, List<Posting>> invertedIndex;
    private final IMap<String, DocumentMetadata> docMetadata;

    public DistributedIndexPublisher(CoordinatorClient coordinator, HazelcastClusterManager clusterManager) {
        this.coordinator = coordinator;
        this.invertedIndex = clusterManager.getTypedInvertedIndexMap();
        this.docMetadata = clusterManager.getTypedDocMetadataMap();
    }

    @Override
    public void publish(Assignment task, IndexSegment segment) throws Exception {
        String docKey = String.valueOf(segment.bookId());

        DocumentMetadata previousMeta = docMetadata.get(docKey);
        if (previousMeta != null) {
            removeOldPostings(docKey);
        }

        DocumentMetadata metadata = new DocumentMetadata(
                docKey,
                segment.title(),
                segment.author(),
                segment.language(),
                segment.year(),
                segment.terms().size()
        );
        docMetadata.put(docKey, metadata);

        for (String term : segment.terms()) {
            invertedIndex.compute(term, (k, existing) -> {
                List<Posting> updated = existing == null ? new ArrayList<>() : new ArrayList<>(existing);
                updated.removeIf(p -> docKey.equals(p.getDocumentId()));
                updated.add(new Posting(docKey, 1, List.of()));
                return updated;
            });
        }

        coordinator.uploadSegment(task, Json.GSON.toJson(segment).getBytes(StandardCharsets.UTF_8));
    }

    private void removeOldPostings(String docKey) {
        for (String term : invertedIndex.keySet()) {
            invertedIndex.computeIfPresent(term, (k, existing) -> {
                List<Posting> updated = new ArrayList<>(existing);
                updated.removeIf(p -> docKey.equals(p.getDocumentId()));
                return updated.isEmpty() ? null : updated;
            });
        }
    }
}