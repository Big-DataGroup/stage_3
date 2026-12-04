package org.ulpgc.bigdata.control.coordinator;

/**
 * PENDING_INGEST -> INGESTING -> STORED -> INDEXING -> INDEXED -> PUBLISHED.
 * FAILED is reached after a permanent error or too many attempts.
 */
public enum BookState {
    PENDING_INGEST, INGESTING, STORED, INDEXING, INDEXED, PUBLISHED, FAILED
}
