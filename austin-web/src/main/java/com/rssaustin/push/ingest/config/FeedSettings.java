package com.rssaustin.push.ingest.config;

import java.net.URI;
import java.util.HashSet;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Immutable operator-provided sources; there is no runtime URL registration endpoint. */
@ConfigurationProperties("rss.ingest")
public record FeedSettings(boolean enabled, List<Source> sources) {
    public record Source(String id, URI url) {
        public Source {
            if (id == null || !id.matches("[a-z][a-z0-9_-]{0,47}"))
                throw new IllegalArgumentException("Invalid RSS source ID");
            if (url == null || !"https".equalsIgnoreCase(url.getScheme()) || url.getHost() == null
                    || url.getUserInfo() != null || url.getFragment() != null || url.toString().length() > 2048)
                throw new IllegalArgumentException("RSS sources require configured absolute HTTPS URLs");
        }
    }
    public FeedSettings {
        sources = sources == null ? List.of() : List.copyOf(sources);
        var ids = new HashSet<String>();
        if (sources.size() > 100 || sources.stream().anyMatch(s -> !ids.add(s.id())))
            throw new IllegalArgumentException("Expected at most 100 uniquely named RSS sources");
        if (enabled && sources.isEmpty()) throw new IllegalArgumentException("RSS ingest enabled without sources");
    }
}
