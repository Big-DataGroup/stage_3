package org.ulpgc.bigdata.control.coordinator;

import org.ulpgc.bigdata.cluster.TaskType;

import java.util.ArrayList;
import java.util.List;

/** Durable state of one book: the single source of truth about its tasks. */
public class BookRecord {

    public int bookId;
    public BookState state;
    public long submittedAtMs;

    /** Attempts of the current request; reset when the work is requested again. */
    public int ingestAttempts;
    public int indexAttempts;

    /** Lifetime counters used to detect repeated or duplicated work. */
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

    /** Latest committed segment and the one included in the latest published version. */
    public String segmentSha256;
    public String publishedSegmentSha256;
    public long indexedAtMs;
    /** First version containing the current segment; 0 while not published. */
    public long visibleVersion;
    public long publishedAtMs;

    /** Tokens of the last successful commits, so that repeating a commit is harmless. */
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
