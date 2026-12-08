package org.ulpgc.bigdata.cluster;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** Complete copy of the index as shipped to search replicas (gzip-compressed JSON). */
public record IndexSnapshot(long version, List<IndexSegment> segments) {

    public byte[] encode() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (Writer writer = new OutputStreamWriter(
                new GZIPOutputStream(bytes), StandardCharsets.UTF_8)) {
            Json.GSON.toJson(this, writer);
        }
        return bytes.toByteArray();
    }

    public static IndexSnapshot decode(byte[] bytes) throws IOException {
        try (Reader reader = new InputStreamReader(
                new GZIPInputStream(new ByteArrayInputStream(bytes)), StandardCharsets.UTF_8)) {
            return Json.GSON.fromJson(reader, IndexSnapshot.class);
        }
    }
}
