package org.ulpgc.bigdata.cluster;

public record Assignment(
        String taskId,
        TaskType type,
        int bookId,
        String leaseToken,
        long leaseMs,
        int attempt,
        String documentSha256
) { }
