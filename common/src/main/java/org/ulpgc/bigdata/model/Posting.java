package org.ulpgc.bigdata.model;

import java.io.Serial;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

public class Posting implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private String documentId;
    private int termFrequency;
    private List<Integer> positions;

    public Posting() {
        this.positions = new ArrayList<>();
    }

    public Posting(String documentId, int termFrequency, List<Integer> positions) {
        this.documentId = documentId;
        this.termFrequency = termFrequency;
        this.positions = positions != null ? new ArrayList<>(positions) : new ArrayList<>();
    }

    public String getDocumentId() {
        return documentId;
    }

    public void setDocumentId(String documentId) {
        this.documentId = documentId;
    }

    public int getTermFrequency() {
        return termFrequency;
    }

    public void setTermFrequency(int termFrequency) {
        this.termFrequency = termFrequency;
    }

    public List<Integer> getPositions() {
        return positions;
    }

    public void setPositions(List<Integer> positions) {
        this.positions = positions != null ? new ArrayList<>(positions) : new ArrayList<>();
    }
}