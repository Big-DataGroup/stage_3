package org.ulpgc.bigdata.cluster;

public interface TaskHandler {

    TaskType type();

    Commit execute(Assignment task) throws Exception;

    @FunctionalInterface
    interface Commit {
        void run() throws Exception;
    }

    class PermanentTaskException extends Exception {
        public PermanentTaskException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
