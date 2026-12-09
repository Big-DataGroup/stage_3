package org.ulpgc.bigdata.node;

import org.ulpgc.bigdata.cluster.CoordinatorClient;
import org.ulpgc.bigdata.cluster.EventLog;
import org.ulpgc.bigdata.cluster.NodeConfig;
import org.ulpgc.bigdata.cluster.Role;
import org.ulpgc.bigdata.cluster.TaskHandler;
import org.ulpgc.bigdata.cluster.TaskLoop;
import org.ulpgc.bigdata.discovery.ConsulServiceRegistry;
import org.ulpgc.bigdata.hazelcast.HazelcastClusterManager;
import org.ulpgc.bigdata.indexing.DistributedIndexPublisher;
import org.ulpgc.bigdata.indexing.IndexPublisher;
import org.ulpgc.bigdata.indexing.IndexingTaskHandler;
import org.ulpgc.bigdata.indexing.SegmentUploadPublisher;
import org.ulpgc.bigdata.ingestion.GutenbergClient;
import org.ulpgc.bigdata.ingestion.IngestionTaskHandler;
import org.ulpgc.bigdata.search.replica.DistributedIndexBackend;
import org.ulpgc.bigdata.search.replica.LocalIndexReplica;
import org.ulpgc.bigdata.search.replica.SearchBackend;

import java.io.FileNotFoundException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Starts and stops the roles of a worker, at startup or while it runs. */
class RoleManager {

    private final NodeConfig config;
    private final EventLog events;
    private final CoordinatorClient coordinator;
    private final String advertisedIp;
    private final HazelcastClusterManager hazelcastCluster;
    private final SearchBackend search;
    private final Map<Role, List<TaskLoop>> loops = new EnumMap<>(Role.class);
    private final Set<Role> active = EnumSet.noneOf(Role.class);
    private ConsulServiceRegistry consulRegistry;

    RoleManager(NodeConfig config, EventLog events, CoordinatorClient coordinator) throws FileNotFoundException {
        this.config = config;
        this.events = events;
        this.coordinator = coordinator;
        this.advertisedIp = HazelcastClusterManager.detectOutboundAddress(config.coordinatorUrl());

        if ("B".equals(config.design())) {
            String hzConfigPath = System.getenv().getOrDefault("HAZELCAST_CONFIG", "deploy/design_b/hazelcast.xml");
            List<String> members = List.of(advertisedIp);
            try {
                members = coordinator.registerHazelcastMember(advertisedIp);
            } catch (Exception e) {
                events.log("hazelcast_discovery_fallback", "ip", advertisedIp, "error", String.valueOf(e));
            }
            this.hazelcastCluster = new HazelcastClusterManager(hzConfigPath, advertisedIp, members);
            this.search = new DistributedIndexBackend(config, coordinator, hazelcastCluster, events);
        } else {
            this.hazelcastCluster = null;
            this.search = new LocalIndexReplica(
                    coordinator, config.dataDir(), config.syncMillis(), events);
        }
    }

    SearchBackend search() {
        return search;
    }

    synchronized Set<Role> active() {
        return Set.copyOf(active);
    }

    synchronized boolean isActive(Role role) {
        return active.contains(role);
    }

    synchronized void apply(Set<Role> wanted) {
        if (wanted.contains(Role.COORDINATOR)) {
            throw new IllegalArgumentException("A worker cannot become the coordinator");
        }
        for (Role role : List.of(Role.INGEST, Role.INDEX, Role.SEARCH)) {
            if (wanted.contains(role) && !active.contains(role)) start(role);
            if (!wanted.contains(role) && active.contains(role)) stop(role);
        }
        events.log("roles_applied", "roles", List.copyOf(active));
    }

    private void start(Role role) {
        switch (role) {
            case INGEST -> startLoops(role, config.ingestThreads(), new IngestionTaskHandler(
                    new GutenbergClient(config.gutenbergUrl()), coordinator));
            case INDEX -> {
                IndexPublisher publisher = "B".equals(config.design())
                        ? new DistributedIndexPublisher(coordinator, hazelcastCluster)
                        : new SegmentUploadPublisher(coordinator);
                startLoops(role, config.indexThreads(), new IndexingTaskHandler(coordinator, publisher));
            }
            case SEARCH -> {
                search.start();
                registerInConsul();
            }
            default -> throw new IllegalArgumentException("Unsupported role " + role);
        }
        active.add(role);
    }

    private void startLoops(Role role, int threads, TaskHandler handler) {
        List<TaskLoop> started = new ArrayList<>();
        for (int i = 1; i <= threads; i++) {
            TaskLoop loop = new TaskLoop(coordinator, handler, config, events);
            new Thread(loop, role.name().toLowerCase() + "-" + i).start();
            started.add(loop);
        }
        loops.put(role, started);
    }

    private void stop(Role role) {
        if (role == Role.SEARCH) {
            deregisterFromConsul();
            search.close();
        } else {
            loops.remove(role).forEach(TaskLoop::close);
        }
        active.remove(role);
    }

    private void registerInConsul() {
        if (config.consulHost().isBlank()) return;
        String base = config.consulHost().startsWith("http://") || config.consulHost().startsWith("https://")
                ? config.consulHost()
                : "http://" + config.consulHost();
        if (!base.matches("^https?://[^/:]+:\\d+.*")) {
            base = base + ":8500";
        }
        try {
            consulRegistry = new ConsulServiceRegistry(
                    base,
                    "search-service",
                    config.workerId(),
                    advertisedIp,
                    config.port(),
                    "/internal/health/ready",
                    List.of("design-" + config.design().toLowerCase(Locale.ROOT)));
            consulRegistry.register();
            events.log("consul_registered", "consul", base, "address", advertisedIp, "port", config.port());
        } catch (Exception e) {
            events.log("consul_register_failed", "consul", base, "error", String.valueOf(e));
        }
    }

    private void deregisterFromConsul() {
        if (consulRegistry != null) {
            consulRegistry.deregisterQuietly();
            consulRegistry = null;
        }
    }
}