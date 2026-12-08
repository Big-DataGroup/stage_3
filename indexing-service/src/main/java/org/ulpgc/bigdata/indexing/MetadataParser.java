package org.ulpgc.bigdata.indexing;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Extracts the Project Gutenberg header fields of a book. */
public final class MetadataParser {

    private static final Pattern YEAR = Pattern.compile("(1[5-9]\\d{2}|20\\d{2})");

    private MetadataParser() { }

    public static BookDocument parse(int bookId, String content) {
        String title = headerValue(content, "Title");
        String author = headerValue(content, "Author");
        String language = headerValue(content, "Language");
        Integer year = null;
        String date = headerValue(content, "Release Date");
        if (date != null) {
            Matcher matcher = YEAR.matcher(date);
            if (matcher.find()) {
                year = Integer.valueOf(matcher.group(1));
            }
        }
        return new BookDocument(bookId,
                title == null ? "Book " + bookId : title,
                author == null ? "" : author,
                language == null ? "" : language,
                year);
    }

    private static String headerValue(String content, String name) {
        for (String line : content.split("\\R")) {
            if (line.toLowerCase(Locale.ROOT).startsWith(name.toLowerCase(Locale.ROOT) + ":")) {
                return line.substring(name.length() + 1).trim();
            }
        }
        return null;
    }
}
