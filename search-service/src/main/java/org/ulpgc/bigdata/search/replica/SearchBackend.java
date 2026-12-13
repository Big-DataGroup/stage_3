package org.ulpgc.bigdata.search.replica;

import org.ulpgc.bigdata.indexing.SearchResult;

import java.util.Map;

public interface SearchBackend extends AutoCloseable {

    void start();

    boolean isReady();

    String readinessReason();

    long version();

    Answer search(String query, String author, String language, Integer year, int offset, int limit);

    Map<String, Object> status();

    Map<String, Object> partitions();

    @Override
    void close();

    record Answer(long version, SearchResult result) { }
}
