package org.ulpgc.bigdata.cluster;

/** Task-specific logic executed by a worker thread while it holds the lease. */
public interface TaskHandler {

    TaskType type();

    /** Does the expensive part (download, tokenisation) and returns the commit step. */
    Commit execute(Assignment task) throws Exception;

    /** Publishes the result; it may be repeated if the coordinator is unreachable. */
    @FunctionalInterface
    interface Commit {
        void run() throws Exception;
    }

    /** A failure that retrying cannot fix. */
    class PermanentTaskException extends Exception {
        public PermanentTaskException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
