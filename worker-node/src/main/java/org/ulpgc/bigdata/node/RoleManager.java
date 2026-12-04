package org.ulpgc.bigdata.node;

import org.ulpgc.bigdata.cluster.CoordinatorClient;
import org.ulpgc.bigdata.cluster.EventLog;
import org.ulpgc.bigdata.cluster.NodeConfig;
import org.ulpgc.bigdata.cluster.Role;
import org.ulpgc.bigdata.cluster.TaskHandler;
import org.ulpgc.bigdata.cluster.TaskLoop;
import org.ulpgc.bigdata.indexing.IndexingTaskHandler;
import org.ulpgc.bigdata.indexing.SegmentUploadPublisher;
import org.ulpgc.bigdata.ingestion.GutenbergClient;
import org.ulpgc.bigdata.ingestion.IngestionTaskHandler;
import org.ulpgc.bigdata.search.replica.LocalIndexReplica;
import org.ulpgc.bigdata.search.replica.SearchBackend;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Starts and stops the roles of a worker, at startup or while it runs. */
class RoleManager {

    private final NodeConfig config;
    private final EventLog events;
    private final CoordinatorClient coordinator;
    private final SearchBackend search;
    private final Map<Role, List<TaskLoop>> loops = new EnumMap<>(Role.class);
    private final Set<Role> active = EnumSet.noneOf(Role.class);

    RoleManager(NodeConfig config, EventLog events, CoordinatorClient coordinator) {
        this.config = config;
        this.events = events;
        this.coordinator = coordinator;
        // Design B plugs its SearchBackend in here (and its IndexPublisher below).
        this.search = new LocalIndexReplica(
                coordinator, config.dataDir(), config.syncMillis(), events);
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
            case INDEX -> startLoops(role, config.indexThreads(), new IndexingTaskHandler(
                    coordinator, new SegmentUploadPublisher(coordinator)));
            case SEARCH -> search.start();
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
            search.close();
        } else {
            loops.remove(role).forEach(TaskLoop::close);
        }
        active.remove(role);
    }
}
