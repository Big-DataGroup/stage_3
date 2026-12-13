package org.ulpgc.bigdata.indexing;

import org.ulpgc.bigdata.cluster.Assignment;
import org.ulpgc.bigdata.cluster.IndexSegment;

public interface IndexPublisher {

    void publish(Assignment task, IndexSegment segment) throws Exception;
}
