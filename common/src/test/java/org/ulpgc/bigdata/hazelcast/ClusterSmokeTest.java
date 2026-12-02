package org.ulpgc.bigdata.hazelcast;

import com.hazelcast.map.IMap;

import java.util.List;
import java.util.Scanner;

public class ClusterSmokeTest {
    public static void main(String[] args) throws Exception {
        String nodeName = args.length > 0 ? args[0] : "node";
        HazelcastClusterManager manager = new HazelcastClusterManager("deploy/design_b/hazelcast.xml");
        PartitionTopologyInspector inspector = new PartitionTopologyInspector(manager.getInstance());

        IMap<String, List<String>> indexMap = manager.getInvertedIndexMap();
        indexMap.putIfAbsent("bigdata", List.of("doc_1", "doc_2"));
        indexMap.putIfAbsent("hazelcast", List.of("doc_2", "doc_3"));

        System.out.println("=== [" + nodeName + "] Miembros activos: " + inspector.getActiveMemberCount() + " ===");
        System.out.println("Ubicacion 'bigdata':   " + inspector.inspectTermPlacement("bigdata"));
        System.out.println("Ubicacion 'hazelcast': " + inspector.inspectTermPlacement("hazelcast"));
        System.out.println("Pulsa ENTER para cerrar este nodo...");

        new Scanner(System.in).nextLine();
        manager.shutdown();
    }
}