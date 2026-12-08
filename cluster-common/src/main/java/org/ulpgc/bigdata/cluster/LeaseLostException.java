package org.ulpgc.bigdata.cluster;

/** The coordinator no longer recognises this worker as the owner of the task. */
public class LeaseLostException extends Exception {
    public LeaseLostException(String message) {
        super(message);
    }
}
