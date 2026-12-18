package com.rssaustin.send.web;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record SendResponse(String status, String messageId, String field, String message) {}
