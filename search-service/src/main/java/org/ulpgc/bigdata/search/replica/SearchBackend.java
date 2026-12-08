package org.ulpgc.bigdata.search.replica;

import org.ulpgc.bigdata.indexing.SearchResult;

import java.util.Map;

/**
 * The index a search worker answers from. Design A: {@link LocalIndexReplica}.
 * Design B implements this interface over the distributed index.
 */
public interface SearchBackend extends AutoCloseable {

    void start();

    /** True only if this node can answer from the required index state. */
    boolean isReady();

    /** Human-readable explanation of the readiness state. */
    String readinessReason();

    /** Index version currently served, 0 if none. */
    long version();

    /** @throws IllegalStateException if no index is available */
    Answer search(String query, String author, String language, Integer year, int offset, int limit);

    /** Body of /internal/index/status, used by the reconciliation script. */
    Map<String, Object> status();

    /** Body of /internal/cluster/partitions. */
    Map<String, Object> partitions();

    @Override
    void close();

    /** A result together with the single index version that produced it. */
    record Answer(long version, SearchResult result) { }
}
