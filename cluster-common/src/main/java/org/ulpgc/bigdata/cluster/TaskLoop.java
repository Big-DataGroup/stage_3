package org.ulpgc.bigdata.cluster;

import java.io.IOException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Claim -> execute -> commit loop run by each ingestion or indexing thread.
 * The lease is renewed by heartbeats; if the process dies they stop and the
 * coordinator hands the task to another worker.
 */
public class TaskLoop implements Runnable, AutoCloseable {

    private final CoordinatorClient coordinator;
    private final TaskHandler handler;
    private final NodeConfig config;
    private final EventLog events;
    private final ScheduledExecutorService heartbeats = Executors.newSingleThreadScheduledExecutor(
            runnable -> {
                Thread thread = new Thread(runnable, "heartbeat");
                thread.setDaemon(true);
                return thread;
            });
    private volatile boolean running = true;
    private boolean coordinatorDown;

    public TaskLoop(CoordinatorClient coordinator, TaskHandler handler,
                    NodeConfig config, EventLog events) {
        this.coordinator = coordinator;
        this.handler = handler;
        this.config = config;
        this.events = events;
    }

    /** Stops claiming; the task in progress, if any, is finished first. */
    @Override
    public void close() {
        running = false;
    }

    @Override
    public void run() {
        try {
            while (running) {
                try {
                    var task = coordinator.claim(handler.type(), config.workerId(), config.hostname());
                    if (coordinatorDown) {
                        coordinatorDown = false;
                        events.log("coordinator_reachable", "type", handler.type());
                    }
                    if (task.isPresent()) {
                        process(task.get());
                    } else {
                        Thread.sleep(config.pollMillis());
                    }
                } catch (IOException e) {
                    if (!coordinatorDown) {
                        coordinatorDown = true;
                        events.log("coordinator_unreachable", "type", handler.type(),
                                "error", String.valueOf(e.getMessage()));
                    }
                    Thread.sleep(config.pollMillis());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            heartbeats.shutdownNow();
        }
    }

    private void process(Assignment task) throws InterruptedException {
        long start = System.currentTimeMillis();
        log("task_claimed", task);
        AtomicBoolean leaseLost = new AtomicBoolean();
        long period = Math.max(100, task.leaseMs() / 3);
        ScheduledFuture<?> heartbeat = heartbeats.scheduleAtFixedRate(() -> {
            try {
                coordinator.heartbeat(task);
            } catch (LeaseLostException e) {
                leaseLost.set(true);
            } catch (IOException e) {
                // transient: the next heartbeat tries again
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, period, period, TimeUnit.MILLISECONDS);
        try {
            TaskHandler.Commit commit = handler.execute(task);
            commit(commit, leaseLost);
            log("task_completed", task, "duration_ms", System.currentTimeMillis() - start);
        } catch (LeaseLostException e) {
            log("task_abandoned", task, "reason", e.getMessage());
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            boolean retryable = !(e instanceof TaskHandler.PermanentTaskException);
            String error = e.getClass().getSimpleName() + ": " + e.getMessage();
            log("task_failed", task, "error", error, "retryable", retryable);
            try {
                coordinator.fail(task, error, retryable);
            } catch (IOException | LeaseLostException report) {
                // the lease will expire and the coordinator will requeue the task
                log("task_failure_not_reported", task, "error", String.valueOf(report.getMessage()));
            }
        } finally {
            heartbeat.cancel(false);
        }
    }

    private void commit(TaskHandler.Commit commit, AtomicBoolean leaseLost) throws Exception {
        long deadline = System.currentTimeMillis() + config.commitRetryMillis();
        for (int attempt = 1; ; attempt++) {
            if (leaseLost.get()) throw new LeaseLostException("Heartbeat rejected");
            try {
                commit.run();
                return;
            } catch (IOException e) {
                if (System.currentTimeMillis() >= deadline) throw e;
                events.log("commit_retry", "type", handler.type(), "attempt", attempt,
                        "error", String.valueOf(e.getMessage()));
                Thread.sleep(Math.min(5_000, 250L * attempt));
            }
        }
    }

    private void log(String event, Assignment task, Object... extra) {
        Object[] base = {"task_id", task.taskId(), "type", task.type(),
                "book_id", task.bookId(), "attempt", task.attempt()};
        Object[] all = java.util.Arrays.copyOf(base, base.length + extra.length);
        System.arraycopy(extra, 0, all, base.length, extra.length);
        events.log(event, all);
    }
}
