package com.rssaustin.push.feishu;

import com.rssaustin.send.web.SendController;
import com.rssaustin.send.web.SendResponse;
import java.time.Clock;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
@RestController
@Profile("feishu-webhook & !qq-smtp & !local-demo")
public final class FeishuSendController {
    private final FeishuSendService service;
    private final Clock clock = Clock.systemUTC();

    public FeishuSendController(FeishuSendService service) {
        this.service = service;
    }

    @PostMapping(value = "/send/feishu", consumes = "application/json")
    public ResponseEntity<SendResponse> send(@RequestBody(required = false) byte[] raw) {
        FeishuMessage message;
        try {
            message = FeishuMessage.request(raw, clock.millis());
        } catch (IllegalArgumentException invalid) {
            return invalid(invalid.getMessage(), "请求格式或字段值无效");
        }
        if (!FeishuWebhook.fits(message.text())) return invalid("text", "飞书文本请求体不能超过 20 KB");
        try {
            return SendController.response(service.send(message));
        } catch (FeishuSendService.DisallowedAliasException disallowed) {
            return invalid("targetAlias", "群机器人不在允许名单");
        }
    }

    private static ResponseEntity<SendResponse> invalid(String field, String message) {
        return ResponseEntity.badRequest().body(new SendResponse("INVALID_REQUEST", null, field, message));
    }
}
