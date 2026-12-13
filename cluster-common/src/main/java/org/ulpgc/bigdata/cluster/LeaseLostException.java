package org.ulpgc.bigdata.cluster;

public class LeaseLostException extends Exception {
    public LeaseLostException(String message) {
        super(message);
    }
}
