package org.ulpgc.bigdata.indexing;

import org.ulpgc.bigdata.cluster.Assignment;
import org.ulpgc.bigdata.cluster.CoordinatorClient;
import org.ulpgc.bigdata.cluster.IndexSegment;
import org.ulpgc.bigdata.cluster.Storage;
import org.ulpgc.bigdata.cluster.TaskHandler;
import org.ulpgc.bigdata.cluster.TaskType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** Fetches a stored document over the network, verifies it and tokenises it. */
public class IndexingTaskHandler implements TaskHandler {

    private final CoordinatorClient coordinator;
    private final IndexPublisher publisher;
    private final Tokenizer tokenizer = new Tokenizer();

    public IndexingTaskHandler(CoordinatorClient coordinator, IndexPublisher publisher) {
        this.coordinator = coordinator;
        this.publisher = publisher;
    }

    @Override
    public TaskType type() {
        return TaskType.INDEX;
    }

    @Override
    public Commit execute(Assignment task) throws Exception {
        byte[] content = coordinator.document(task.bookId());
        String checksum = Storage.sha256(content);
        if (!checksum.equals(task.documentSha256())) {
            throw new IOException("Checksum mismatch for book " + task.bookId()
                    + ": expected " + task.documentSha256() + " but received " + checksum);
        }
        String text = new String(content, StandardCharsets.UTF_8);
        BookDocument metadata = MetadataParser.parse(task.bookId(), text);
        IndexSegment segment = new IndexSegment(task.bookId(), checksum, metadata.title(),
                metadata.author(), metadata.language(), metadata.year(),
                tokenizer.tokenize(text).stream().sorted().toList());
        return () -> publisher.publish(task, segment);
    }
}
