package com.rssaustin.push.cron.service.impl;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rssaustin.push.cron.config.XxlJobProperties;
import com.rssaustin.push.cron.service.JobAdminException;
import java.io.IOException;
import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/**
 * Adapter for the version-pinned 2.4.1 Admin console (not its executor registry RPC).
 * No browser cookies/credentials are forwarded. Never follow redirects or replay mutating requests.
 */
@Component
public final class AdminConsoleClient {
    private final XxlJobProperties props;
    private final CookieManager cookies = new CookieManager(null, CookiePolicy.ACCEPT_ORIGINAL_SERVER);
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
            .cookieHandler(cookies).followRedirects(HttpClient.Redirect.NEVER).build();
    private final ObjectMapper json = new ObjectMapper();

    public AdminConsoleClient(XxlJobProperties props) { this.props = props; }

    private XxlJobProperties.Admin admin() {
        var a = props.admin();
        if (!props.enabled() || a == null || !StringUtils.hasText(a.addresses()) || a.groupId() < 1
                || !StringUtils.hasText(a.username()) || !StringUtils.hasText(a.password())) {
            throw new JobAdminException("XXL-JOB Admin 未配置或未启用，请检查 Admin 地址、账号和执行器组 ID");
        }
        return a;
    }

    int groupId() { return admin().groupId(); }

    synchronized JsonNode post(String action, Map<String,String> fields) {
        var a = admin();
        if (cookies.getCookieStore().getCookies().stream().noneMatch(c -> c.getName().equals("XXL_JOB_LOGIN_IDENTITY") && !c.hasExpired())) {
            JsonNode result = request("login", Map.of("userName", a.username(), "password", a.password()));
            if (result.path("code").asInt() != 200 || cookies.getCookieStore().getCookies().isEmpty())
                throw new JobAdminException("XXL-JOB Admin 登录失败，请检查服务端控制台账号");
        }
        return request(action, fields);
    }

    private JsonNode request(String action, Map<String,String> fields) {
        String base = admin().addresses().split(",")[0].strip().replaceAll("/+$", "");
        URI uri;
        try { uri = URI.create(base + "/" + action); }
        catch (IllegalArgumentException e) { throw new JobAdminException("XXL-JOB Admin 地址无效"); }
        if (!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme())) || uri.getHost() == null
                || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null)
            throw new JobAdminException("XXL-JOB Admin 地址必须是服务端配置的 HTTP(S) 基础地址");
        String form = fields.entrySet().stream().map(e -> encode(e.getKey()) + "=" + encode(e.getValue()))
                .collect(Collectors.joining("&"));
        HttpRequest request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(7))
                .header("Content-Type","application/x-www-form-urlencoded;charset=UTF-8")
                .POST(HttpRequest.BodyPublishers.ofString(form)).build();
        try {
            var response = http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() / 100 == 3 || response.statusCode() == 401) {
                cookies.getCookieStore().removeAll();
                throw new JobAdminException("XXL-JOB Admin 登录过期；请先刷新任务状态");
            }
            if (response.statusCode() != 200) throw new JobAdminException("XXL-JOB Admin HTTP " + response.statusCode());
            var parsed = json.readTree(response.body());
            if (parsed == null || !parsed.isObject()) throw new JobAdminException("XXL-JOB Admin 返回格式异常");
            return parsed;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new JobAdminException("XXL-JOB Admin 请求被中断；请先核对调度中心记录");
        } catch (IOException e) {
            throw new JobAdminException("XXL-JOB Admin 不可达或响应无效；写入结果未知，请先核对调度中心记录");
        }
    }

    private static String encode(String value) { return URLEncoder.encode(value, StandardCharsets.UTF_8); }
}
