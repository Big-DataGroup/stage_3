package org.ulpgc.bigdata.cluster;

import java.util.List;
import java.util.Map;

/**
 * Description of one published index version (design A).
 *
 * @param documents     every document contained in this version
 * @param changedBooks  documents that are new or updated with respect to the previous version
 */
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
