package com.rssaustin.push.feed;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpHeaders;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Flow;

class HttpFeedReaderTest {
    private static final URI SOURCE = URI.create("https://fixture.example/news/feed.xml");
    private static HttpFeedReader.Reply response(int status, String xml, Map<String,List<String>> headers) {
        return new HttpFeedReader.Reply(status,HttpHeaders.of(headers,(k,v)->true),xml.getBytes(StandardCharsets.UTF_8));
    }
    private static FeedReader.Result parse(String xml) throws Exception {
        return new HttpFeedReader(r -> response(200,xml,Map.of())).read(SOURCE,null,null);
    }
    @Test void rssKeepsSourceScopedIdAcrossEditsAndUsesCanonicalLinkFallback() throws Exception {
        String feed = """
            <rss version="2.0"><channel>
            <item><guid>ABC123</guid><title> title  one </title><link>https://EXAMPLE.org:443/a/b/../c#prev</link>
              <description><![CDATA[<p>first &amp; second</p><p>next</p>]]></description>
              <pubDate>Mon, 02 Dec 2024 11:30:00 GMT</pubDate></item>
            <item><link>/other</link><title>Link only</title></item>
            <item><title>Do not generate an id from me</title></item></channel></rss>
            """;
        var result = parse(feed);
        assertFalse(result.notModified());
        assertEquals(2, result.items().size());
        var first = result.items().get(0);
        assertEquals("id:ABC123", first.identifier());
        assertEquals("https://example.org/a/c", first.link());
        assertEquals("title one", first.title());
        assertEquals("first & second next", first.summary());
        assertEquals(Instant.parse("2024-12-02T11:30:00Z"), first.publishedAt());
        assertEquals("url:https://fixture.example/other",result.items().get(1).identifier());
        assertEquals(first.identifier(), parse(feed.replace("title  one","edited").replace("/a/b/../c","/new")).items().get(0).identifier());
    }
    @Test void atomHonorsAlternateLinksBaseUpdatedAndPlainDisplay() throws Exception {
        var item = parse("""
            <feed xmlns="http://www.w3.org/2005/Atom" xml:base="https://example.org/articles/">
            <entry><id>tag:example.org,2024:1</id><title>预算 &lt; 3</title>
              <link rel="self" href="https://example.org/api/1"/><link rel="alternate" href="entry"/>
              <summary type="html">&lt;b&gt;A&lt;/b&gt; &amp;amp; B</summary>
              <updated>2024-12-02T19:30:00+08:00</updated></entry></feed>
            """).items().get(0);
        assertEquals("id:tag:example.org,2024:1",item.identifier());
        assertEquals("预算 < 3",item.title());
        assertEquals("https://example.org/articles/entry",item.link());
        assertEquals("A & B",item.summary());
        assertEquals(Instant.parse("2024-12-02T11:30:00Z"),item.publishedAt());
    }
    @Test void revalidationSendsValidatorsAndRetainsMissing304Values() throws Exception {
        String oldDate = "Mon, 02 Dec 2024 11:30:00 GMT";
        var reader = new HttpFeedReader(request -> {
            assertEquals("\"v1\"",request.headers().firstValue("If-None-Match").orElseThrow());
            assertEquals(oldDate,request.headers().firstValue("If-Modified-Since").orElseThrow());
            return response(304,"",Map.of("ETag",List.of("\"v2\"")));
        });
        var result = reader.read(SOURCE,"\"v1\"",oldDate);
        assertEquals(new FeedReader.Result(true,"\"v2\"",oldDate,List.of()),result);
    }
    @Test void okWithoutFreshValidatorsClearsOldValues() throws Exception {
        var reader = new HttpFeedReader(r -> response(200,"<rss><channel/></rss>",Map.of()));
        var result = reader.read(SOURCE,"\"v1\"",null);
        assertFalse(result.notModified()); assertNull(result.etag()); assertTrue(result.items().isEmpty());
    }
    @Test void malformedAndUnsupportedFormatsAreFailuresNotEmptySnapshots() {
        assertThrows(IOException.class,()->parse("<rss><channel>"));
        assertThrows(IOException.class,()->parse("<html><body>Maintenance</body></html>"));
        assertThrows(IOException.class,()->new HttpFeedReader(r->response(304,"",Map.of())).read(SOURCE,null,null));
        assertThrows(IOException.class,()->new HttpFeedReader(r->response(302,"",Map.of())).read(SOURCE,null,null));
    }
    @Test void entryAndBodyLimitsRejectEntireSnapshot() {
        assertThrows(IOException.class,()->parse("<rss><channel>"+"<item/>".repeat(501)+"</channel></rss>"));
        assertThrows(IOException.class,()->parse("a".repeat(HttpFeedReader.MAX_BYTES+1)));
        var subscriber = new HttpFeedReader.LimitedBody();
        boolean[] cancelled = {false};
        subscriber.onSubscribe(new Flow.Subscription() {
            public void request(long count) { }
            public void cancel() { cancelled[0]=true; }
        });
        subscriber.onNext(List.of(ByteBuffer.allocate(HttpFeedReader.MAX_BYTES)));
        subscriber.onNext(List.of(ByteBuffer.allocate(1)));
        assertTrue(cancelled[0]);
        assertInstanceOf(IOException.class,assertThrows(CompletionException.class,
                ()->subscriber.getBody().toCompletableFuture().join()).getCause());
    }
    @Test void limitDisplayFieldsButPreserveIdentifier() throws Exception {
        String headline = "😀".repeat(600);
        var item = parse("<rss><channel><item><title>"+headline+"</title><guid>"+headline+"</guid></item></channel></rss>").items().get(0);
        assertEquals("id:"+headline,item.identifier());
        assertEquals(512,item.title().codePointCount(0,item.title().length()));
    }
    @Test void onlyTrustedConfigHttpsTransportAndWebItemLinks() throws Exception {
        var reader = new HttpFeedReader(request -> { throw new AssertionError("unexpected exchange"); });
        for (String url : List.of("http://example.org/feed","file:///feed.xml","https://name@example.org/feed","https://example.org/#fragment"))
            assertThrows(IOException.class,()->reader.read(URI.create(url),null,null));
        var item = parse("<rss><channel><item><guid>one</guid><link>mailto:reader@example.org</link></item></channel></rss>").items().get(0);
        assertNull(item.link()); assertNull(item.publishedAt());
    }
}
