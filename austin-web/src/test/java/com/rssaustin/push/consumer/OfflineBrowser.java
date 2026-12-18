package com.rssaustin.push.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Serves the built UI on the same loopback origin as an isolated integration app. */
final class OfflineBrowser {
    private static final Path FRONTEND = Path.of("..", "frontend").toAbsolutePath().normalize();

    private OfflineBrowser() {}

    static Path stage(Path directory) throws Exception {
        var dist = FRONTEND.resolve("dist");
        Files.copy(dist.resolve("index.html"), directory.resolve("index.html"));
        var assets = Files.createDirectory(directory.resolve("assets"));
        try (var files = Files.list(dist.resolve("assets"))) {
            for (var file : files.filter(Files::isRegularFile).toList()) {
                Files.copy(file, assets.resolve(file.getFileName()));
            }
        }
        return directory;
    }

    static void check(ServletWebServerApplicationContext app, Path directory, String channel,
                      String recipient, List<String> aliases) throws Exception {
        String origin = "http://127.0.0.1:" + app.getWebServer().getPort();
        new ObjectMapper().writeValue(directory.resolve("deployments.json").toFile(), Map.of("deployments",
                List.of(Map.of("id", "offline-" + channel.toLowerCase(java.util.Locale.ROOT),
                        "label", "本机协议联调（无外发）", "mode", "local-backend", "origin", origin,
                        "channel", channel, "targetAliases", aliases))));
        var browser = new ProcessBuilder("node", "scripts/check-backend.mjs", origin, channel, recipient)
                .directory(FRONTEND.toFile()).inheritIO().start();
        try {
            assertTrue(browser.waitFor(90, TimeUnit.SECONDS), "Offline browser timed out");
            assertEquals(0, browser.exitValue(), "Offline browser contract failed");
        } finally {
            if (browser.isAlive()) {
                browser.destroyForcibly();
                browser.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }
}
