package org.ulpgc.bigdata.control.coordinator;

import org.ulpgc.bigdata.cluster.TaskType;

import java.util.ArrayList;
import java.util.List;

public class BookRecord {

    public int bookId;
    public BookState state;
    public long submittedAtMs;

    public int ingestAttempts;
    public int indexAttempts;

    public int ingestStarts;
    public int indexStarts;
    public int ingestCommits;
    public int indexCommits;
    public int indexRequests = 1;
    public int staleRejected;

    public Lease lease;
    public long notBeforeMs;
    public String lastError;
    public TaskType failedType;

    public String documentSha256;
    public long documentBytes;
    public long storedAtMs;

    public String segmentSha256;
    public String publishedSegmentSha256;
    public long indexedAtMs;
    public long visibleVersion;
    public long publishedAtMs;

    public String committedIngestToken;
    public String committedIndexToken;

    public List<HistoryEntry> history = new ArrayList<>();

    public static class Lease {
        public String token;
        public String taskId;
        public TaskType type;
        public String workerId;
        public String hostname;
        public long expiresAtMs;
    }

    public record HistoryEntry(long atMs, String action, String taskId,
                               String workerId, String hostname, String detail) { }
}
