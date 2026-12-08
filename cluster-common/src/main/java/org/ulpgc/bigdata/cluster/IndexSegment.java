package org.ulpgc.bigdata.cluster;

import java.util.List;

/** Indexing result of one document; the unit a snapshot is assembled from. */
public record IndexSegment(
        int bookId,
        String documentSha256,
        String title,
        String author,
        String language,
        Integer year,
        List<String> terms
) { }
