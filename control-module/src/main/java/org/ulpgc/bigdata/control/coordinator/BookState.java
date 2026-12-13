package org.ulpgc.bigdata.control.coordinator;

public enum BookState {
    PENDING_INGEST, INGESTING, STORED, INDEXING, INDEXED, PUBLISHED, FAILED
}
