package org.ulpgc.bigdata.cluster;

/**
 * A claimed unit of work. The lease token fences the owner: once the lease
 * expires and the task is reassigned, results carrying the old token are rejected.
 *
 * @param documentSha256 checksum the indexer must find in the document; null for ingestion
 */
public record Assignment(
        String taskId,
        TaskType type,
        int bookId,
        String leaseToken,
        long leaseMs,
        int attempt,
        String documentSha256
) { }
