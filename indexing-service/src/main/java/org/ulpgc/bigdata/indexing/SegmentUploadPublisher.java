package org.ulpgc.bigdata.indexing;

import org.ulpgc.bigdata.cluster.Assignment;
import org.ulpgc.bigdata.cluster.CoordinatorClient;
import org.ulpgc.bigdata.cluster.IndexSegment;
import org.ulpgc.bigdata.cluster.Json;

import java.nio.charset.StandardCharsets;

/** Design A. */
public class SegmentUploadPublisher implements IndexPublisher {

    private final CoordinatorClient coordinator;

    public SegmentUploadPublisher(CoordinatorClient coordinator) {
        this.coordinator = coordinator;
    }

    @Override
    public void publish(Assignment task, IndexSegment segment) throws Exception {
        coordinator.uploadSegment(task,
                Json.GSON.toJson(segment).getBytes(StandardCharsets.UTF_8));
    }
}
