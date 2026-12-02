package org.ulpgc.bigdata.hazelcast;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.partition.Partition;
import com.hazelcast.partition.PartitionService;

import java.util.LinkedHashMap;
import java.util.Map;

public class PartitionTopologyInspector {

    private final HazelcastInstance hz;

    public PartitionTopologyInspector(HazelcastInstance hz) {
        this.hz = hz;
    }

    public Map<String, Object> inspectTermPlacement(String term) {
        PartitionService partitionService = hz.getPartitionService();
        Partition partition = partitionService.getPartition(term);
        Member owner = partition.getOwner();

        Map<String, Object> info = new LinkedHashMap<>();
        info.put("term", term);
        info.put("partitionId", partition.getPartitionId());
        info.put("ownerAddress", owner != null ? owner.getAddress().toString() : "UNASSIGNED");
        info.put("ownerUuid", owner != null ? owner.getUuid().toString() : "N/A");
        info.put("isLocalOwner", owner != null && owner.localMember());
        info.put("clusterSize", hz.getCluster().getMembers().size());
        return info;
    }

    public int getActiveMemberCount() {
        return hz.getCluster().getMembers().size();
    }
}