package org.ulpgc.bigdata.cluster;

import java.util.List;
import java.util.Map;

public record IndexManifest(
        long version,
        long createdAtMs,
        String snapshotSha256,
        long snapshotBytes,
        Map<Integer, Entry> documents,
        List<Integer> changedBooks
) {
    public record Entry(String documentSha256, String segmentSha256) { }
}
