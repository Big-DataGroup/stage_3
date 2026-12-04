package org.ulpgc.bigdata.indexing;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Query semantics (matching, filters, order, pagination). Every design must use
 * it so that results are equivalent for the same logical index state.
 */
public final class QueryEngine {

    private QueryEngine() { }

    /** @param postings ids of the books containing the queried term */
    public static SearchResult search(Collection<Integer> postings, Map<Integer, BookDocument> documents,
                                      String query, String author, String language, Integer year,
                                      int offset, int limit) {
        int safeOffset = Math.max(offset, 0);
        int safeLimit = Math.min(Math.max(limit, 1), 100);
        List<BookDocument> matches = new ArrayList<>();
        for (Integer bookId : postings) {
            BookDocument document = documents.get(bookId);
            if (document != null && document.matches(author, language, year)) {
                matches.add(document);
            }
        }
        matches.sort(Comparator.comparingInt(BookDocument::bookId));
        int from = Math.min(safeOffset, matches.size());
        int to = Math.min(from + safeLimit, matches.size());
        return new SearchResult(query, new SearchResult.Filters(author, language, year),
                matches.size(), safeOffset, safeLimit, List.copyOf(matches.subList(from, to)));
    }
}
