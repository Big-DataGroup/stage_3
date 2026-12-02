package org.ulpgc.bigdata.model;

import java.io.Serial;
import java.io.Serializable;

public class DocumentMetadata implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private String documentId;
    private String title;
    private String author;
    private String language;
    private Integer year;
    private int wordCount;

    public DocumentMetadata() {
    }

    public DocumentMetadata(String documentId, String title, String author, String language, Integer year, int wordCount) {
        this.documentId = documentId;
        this.title = title;
        this.author = author;
        this.language = language;
        this.year = year;
        this.wordCount = wordCount;
    }

    public String getDocumentId() {
        return documentId;
    }

    public void setDocumentId(String documentId) {
        this.documentId = documentId;
    }

    public String getTitle() {
        return title;
    }

    public void setTitle(String title) {
        this.title = title;
    }

    public String getAuthor() {
        return author;
    }

    public void setAuthor(String author) {
        this.author = author;
    }

    public String getLanguage() {
        return language;
    }

    public void setLanguage(String language) {
        this.language = language;
    }

    public Integer getYear() {
        return year;
    }

    public void setYear(Integer year) {
        this.year = year;
    }

    public int getWordCount() {
        return wordCount;
    }

    public void setWordCount(int wordCount) {
        this.wordCount = wordCount;
    }
}