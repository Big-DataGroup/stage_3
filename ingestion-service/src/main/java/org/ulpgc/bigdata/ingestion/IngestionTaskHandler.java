package org.ulpgc.bigdata.ingestion;

import org.ulpgc.bigdata.cluster.Assignment;
import org.ulpgc.bigdata.cluster.CoordinatorClient;
import org.ulpgc.bigdata.cluster.TaskHandler;
import org.ulpgc.bigdata.cluster.TaskType;

import java.nio.charset.StandardCharsets;

/**
 * Downloads a claimed book and hands it to the coordinator's document store.
 * The task is complete only when the coordinator has verified and persisted it.
 */
public class IngestionTaskHandler implements TaskHandler {

    private final GutenbergClient gutenberg;
    private final CoordinatorClient coordinator;

    public IngestionTaskHandler(GutenbergClient gutenberg, CoordinatorClient coordinator) {
        this.gutenberg = gutenberg;
        this.coordinator = coordinator;
    }

    @Override
    public TaskType type() {
        return TaskType.INGEST;
    }

    @Override
    public Commit execute(Assignment task) throws Exception {
        GutenbergClient.BookText book;
        try {
            book = gutenberg.download(task.bookId());
        } catch (BookNotFoundException e) {
            throw new PermanentTaskException(e.getMessage(), e);
        }
        // Same content layout that Stage 2 sent to the indexer.
        byte[] content = (book.header() + "\n" + book.body()).getBytes(StandardCharsets.UTF_8);
        return () -> coordinator.uploadDocument(task, content);
    }
}
