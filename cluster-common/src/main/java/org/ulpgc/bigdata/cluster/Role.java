package org.ulpgc.bigdata.cluster;

public enum Role {
    INGEST, INDEX, SEARCH,
    /** Supporting infrastructure, not an application worker. */
    COORDINATOR
}
