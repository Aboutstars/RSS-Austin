package com.rssaustin.send.web;

import com.rssaustin.send.application.SendApplicationService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
public class SendController {
    private final SendApplicationService service;

    public SendController(SendApplicationService service) {
        this.service = service;
    }

    @PostMapping(value="/send", consumes="application/json")
    public ResponseEntity<SendResponse> send(@RequestBody(required=false) byte[] raw) {
        return response(service.send(raw == null ? new byte[0] : raw));
    }

    public static ResponseEntity<SendResponse> response(com.rssaustin.send.application.SendOutcome outcome) {
        int status = switch (outcome.state()) {
            case ACCEPTED -> 202;
            case REJECTED -> 503;
            case TIMEOUT -> 504;
            case UNKNOWN -> 502;
        };
        String label = status == 504 ? "UNKNOWN" : outcome.state().name();
        return ResponseEntity.status(status).body(new SendResponse(label, outcome.messageId(), null, null));
    }

    @ExceptionHandler(InvalidSendRequestException.class)
    ResponseEntity<SendResponse> invalid(InvalidSendRequestException error) {
        return ResponseEntity.badRequest().body(new SendResponse("INVALID_REQUEST", null, error.field, error.getMessage()));
    }
}
