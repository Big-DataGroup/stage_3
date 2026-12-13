package org.ulpgc.bigdata.cluster;

import java.util.List;

public record IndexSegment(
        int bookId,
        String documentSha256,
        String title,
        String author,
        String language,
        Integer year,
        List<String> terms
) { }
