package com.rssaustin.push.feed;

import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.SAXException;
import org.xml.sax.SAXParseException;
import org.xml.sax.helpers.DefaultHandler;

import javax.swing.text.html.HTML;
import javax.swing.text.html.HTMLEditorKit;
import javax.swing.text.html.parser.ParserDelegator;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringReader;
import java.net.URI;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

final class FeedXml {
    static final int MAX_ENTRIES = 500;
    private static final String ATOM = "http://www.w3.org/2005/Atom";
    private static final String DC = "http://purl.org/dc/elements/1.1/";
    private static final String CONTENT = "http://purl.org/rss/1.0/modules/content/";
    private FeedXml() {}

    static List<FeedReader.Item> parse(byte[] bytes, URI source) throws IOException {
        if (bytes.length > HttpFeedReader.MAX_BYTES) throw new IOException("Feed exceeds 1 MiB");
        try {
            var factory = DocumentBuilderFactory.newDefaultInstance();
            factory.setNamespaceAware(true);
            factory.setXIncludeAware(false);
            factory.setExpandEntityReferences(false);
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
            factory.setAttribute("http://www.oracle.com/xml/jaxp/properties/maxElementDepth", "64");
            var parser = factory.newDocumentBuilder();
            parser.setErrorHandler(new DefaultHandler() {
                @Override public void error(SAXParseException e) throws SAXException { throw e; }
                @Override public void fatalError(SAXParseException e) throws SAXException { throw e; }
            });
            var root = parser.parse(new ByteArrayInputStream(bytes), source.toASCIIString()).getDocumentElement();
            boolean atom = is(root, ATOM, "feed");
            var parent = atom ? root : is(root, null, "rss") ? child(root, null, "channel") : null;
            if (parent == null) throw new IOException("Expected an RSS channel or Atom feed");
            var items = new ArrayList<FeedReader.Item>();
            int count = 0;
            for (Node n = parent.getFirstChild(); n != null; n = n.getNextSibling()) {
                if (!(n instanceof Element e) || !is(e, atom ? ATOM : null, atom ? "entry" : "item")) continue;
                if (++count > MAX_ENTRIES) throw new IOException("Feed exceeds " + MAX_ENTRIES + " entries");
                var item = entry(e, atom, source);
                if (item != null) items.add(item);
            }
            return items;
        } catch (SAXException | ParserConfigurationException e) {
            throw new IOException("Cannot parse feed XML", e);
        }
    }

    private static FeedReader.Item entry(Element entry, boolean atom, URI source) throws IOException {
        String ns = atom ? ATOM : null;
        var id = text(child(entry, ns, atom ? "id" : "guid"));
        var linkElement = atom ? alternate(entry) : child(entry, null, "link");
        String link = link(linkElement, source, atom);
        if (id.isEmpty() && link == null) return null;
        var title = child(entry, ns, "title");
        var summary = child(entry, ns, atom ? "summary" : "description");
        if (summary == null) summary = child(entry, atom ? ATOM : CONTENT, atom ? "content" : "encoded");
        var date = child(entry, ns, atom ? "published" : "pubDate");
        Instant instant = date(text(date));
        if (instant == null) instant = date(text(child(entry, atom ? ATOM : DC, atom ? "updated" : "date")));
        return new FeedReader.Item(id.isEmpty() ? "url:" + link : "id:" + id,
                display(title, atom, 512), link, display(summary, atom, 4000), instant);
    }

    private static boolean is(Element e, String ns, String name) {
        return name.equals(e.getLocalName()) && Objects.equals(ns, e.getNamespaceURI());
    }
    private static Element child(Element parent, String ns, String name) {
        for (Node n = parent.getFirstChild(); n != null; n = n.getNextSibling())
            if (n instanceof Element e && is(e, ns, name)) return e;
        return null;
    }
    private static String text(Element e) { return e == null ? "" : e.getTextContent().strip(); }
    private static Element alternate(Element entry) {
        for (Node n = entry.getFirstChild(); n != null; n = n.getNextSibling()) {
            if (n instanceof Element e && is(e, ATOM, "link") && !e.getAttribute("href").isBlank()) {
                var rel = e.getAttribute("rel");
                if (rel.isEmpty() || rel.equals("alternate")) return e;
            }
        }
        return null;
    }
    private static String link(Element element, URI source, boolean atom) {
        if (element == null) return null;
        String raw = atom ? element.getAttribute("href").strip() : text(element);
        if (raw.isEmpty() || raw.length() > 2048) return null;
        try {
            String base = element.getBaseURI();
            URI uri = (base == null ? source : URI.create(base)).resolve(raw).normalize();
            if (uri.getHost() == null || uri.getRawUserInfo() != null) return null;
            String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
            if (!scheme.equals("http") && !scheme.equals("https")) return null;
            String port = uri.getPort() < 0 || uri.getPort() == (scheme.equals("https") ? 443 : 80)
                    ? "" : ":" + uri.getPort();
            String path = uri.getRawPath().isEmpty() ? "/" : uri.getRawPath();
            String canonical = scheme + "://" + uri.getHost().toLowerCase(Locale.ROOT) + port + path
                    + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
            return canonical.length() <= 2048 ? canonical : null;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static Instant date(String value) {
        if (!value.isEmpty()) {
            try { return OffsetDateTime.parse(value, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant(); }
            catch (DateTimeParseException ignored) { /* Try standard RFC 822/RFC 1123 feed dates. */ }
            try { return ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant(); }
            catch (DateTimeParseException ignored) { /* Missing metadata must not affect item identity. */ }
        }
        return null;
    }

    /** Convert markup to text; it is still the caller's job to HTML-escape text when displaying it. */
    private static String display(Element element, boolean atom, int max) throws IOException {
        if (element == null) return "";
        String raw = text(element);
        // RSS often contains escaped HTML; Atom text constructs explicitly declare their type.
        boolean html = (atom && "html".equalsIgnoreCase(element.getAttribute("type")))
                || (!atom && (raw.indexOf('<') >= 0 || raw.indexOf('&') >= 0));
        if (html) {
            var out = new StringBuilder();
            new ParserDelegator().parse(new StringReader(raw), new HTMLEditorKit.ParserCallback() {
                @Override public void handleText(char[] data, int pos) { out.append(data); }
                @Override public void handleSimpleTag(HTML.Tag t, javax.swing.text.MutableAttributeSet a, int pos) {
                    if (t == HTML.Tag.BR) out.append(' ');
                }
                @Override public void handleEndTag(HTML.Tag t, int pos) { if (t.isBlock()) out.append(' '); }
            }, true);
            raw = out.toString();
        }
        var clean = new StringBuilder();
        boolean space = false;
        int count = 0;
        for (int i = 0; i < raw.length() && count < max;) {
            int cp = raw.codePointAt(i); i += Character.charCount(cp);
            if (Character.isWhitespace(cp) || Character.isSpaceChar(cp)) { space = clean.length() > 0; continue; }
            if (Character.isISOControl(cp)) continue;
            if (space) {
                if (count + 1 == max) break;
                clean.append(' '); count++; space = false;
            }
            clean.appendCodePoint(cp); count++;
        }
        return clean.toString();
    }
}
