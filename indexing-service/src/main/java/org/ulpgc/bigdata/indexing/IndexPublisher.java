package org.ulpgc.bigdata.indexing;

import org.ulpgc.bigdata.cluster.Assignment;
import org.ulpgc.bigdata.cluster.IndexSegment;

/**
 * Where an indexed document goes: the point where the designs differ.
 * Design A uploads a segment to be published in a versioned full snapshot;
 * design B writes to the distributed index and then reports completion.
 */
public interface IndexPublisher {

    /** Must be idempotent: it is repeated if the outcome of a call is unknown. */
    void publish(Assignment task, IndexSegment segment) throws Exception;
}
