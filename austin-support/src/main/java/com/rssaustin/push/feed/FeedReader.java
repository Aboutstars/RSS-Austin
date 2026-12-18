package com.rssaustin.push.feed;

import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.List;

/** A single fetch of a trusted, operator-configured RSS/Atom source. */
public interface FeedReader {
    Result read(URI uri, String etag, String lastModified) throws IOException, InterruptedException;

    /** identifier is source-scoped. Display strings are plain text, not trusted HTML. */
    record Item(String identifier, String title, String link, String summary, Instant publishedAt) {}
    /** A 304 carries the retained validators and no items; commit new validators only after successful persistence. */
    record Result(boolean notModified, String etag, String lastModified, List<Item> items) {
        public Result { items = List.copyOf(items); }
    }
}
