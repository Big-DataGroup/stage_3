package org.ulpgc.bigdata.node;

import org.ulpgc.bigdata.cluster.NodeConfig;
import org.ulpgc.bigdata.control.coordinator.CoordinatorServer;

/**
 * Single entry point of the cluster. The configuration decides whether the
 * process is the coordinator or an application worker, and with which roles.
 */
public final class Main {

    public static void main(String[] args) {
        try {
            NodeConfig config = NodeConfig.parse(args, System.getenv());
            if (config.isCoordinator()) {
                new CoordinatorServer(config).start();
            } else {
                new WorkerNode(config).start();
            }
        } catch (Exception e) {
            System.err.println("Could not start node: " + e.getMessage());
            System.exit(1);
        }
    }
}
