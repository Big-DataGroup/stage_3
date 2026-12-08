package org.ulpgc.bigdata.cluster;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Evidence log: one JSON object per line, always stamped with the physical
 * host, worker identity, process id and thread.
 */
public final class EventLog implements AutoCloseable {

    private final Path file;
    private final BufferedWriter writer;
    private final String hostname;
    private final String workerId;

    public EventLog(Path dataDir, String hostname, String workerId) throws IOException {
        this.hostname = hostname;
        this.workerId = workerId;
        this.file = dataDir.resolve("logs").resolve("events.jsonl");
        Files.createDirectories(file.getParent());
        boolean truncatedLine = endsWithoutNewline(file);
        this.writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        if (truncatedLine) writer.newLine();   // the previous process was killed mid-write
    }

    private static boolean endsWithoutNewline(Path file) throws IOException {
        if (!Files.exists(file) || Files.size(file) == 0) return false;
        try (var channel = Files.newByteChannel(file)) {
            channel.position(channel.size() - 1);
            var last = java.nio.ByteBuffer.allocate(1);
            channel.read(last);
            return last.get(0) != '\n';
        }
    }

    /** @param keysAndValues alternating field names and values */
    public void log(String event, Object... keysAndValues) {
        Map<String, Object> entry = new LinkedHashMap<>();
        long now = System.currentTimeMillis();
        entry.put("ts", Instant.ofEpochMilli(now).toString());
        entry.put("ts_ms", now);
        entry.put("event", event);
        entry.put("hostname", hostname);
        entry.put("worker_id", workerId);
        entry.put("pid", ProcessHandle.current().pid());
        entry.put("thread", Thread.currentThread().getName());
        for (int i = 0; i + 1 < keysAndValues.length; i += 2) {
            entry.put(String.valueOf(keysAndValues[i]), keysAndValues[i + 1]);
        }
        String line = Json.GSON.toJson(entry);
        synchronized (this) {
            try {
                writer.write(line);
                writer.newLine();
                writer.flush();
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot write evidence log " + file, e);
            }
        }
        if (!event.equals("search_request")) System.out.println(line);
    }

    public synchronized byte[] readAll() throws IOException {
        return Files.readAllBytes(file);
    }

    @Override
    public synchronized void close() throws IOException {
        writer.close();
    }
}
