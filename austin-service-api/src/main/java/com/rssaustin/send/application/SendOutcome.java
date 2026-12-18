package com.rssaustin.send.application;

public record SendOutcome(String messageId, State state) {
    public enum State { ACCEPTED, REJECTED, TIMEOUT, UNKNOWN }
}
