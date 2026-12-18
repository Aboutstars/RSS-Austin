package com.rssaustin.push.mail;

import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.MessageDispatcher;
import java.util.*;

public final class ChannelRouter implements MessageDispatcher {
    private final Map<ChannelType, ChannelStrategy> routes;

    public ChannelRouter(List<ChannelStrategy> strategies) {
        var registry = new EnumMap<ChannelType, ChannelStrategy>(ChannelType.class);
        for (var strategy : strategies) {
            if (registry.putIfAbsent(strategy.channel(), strategy) != null) {
                throw new IllegalArgumentException("Duplicate channel");
            }
        }
        if (!registry.containsKey(ChannelType.EMAIL)) throw new IllegalArgumentException("Missing EMAIL");
        routes = Map.copyOf(registry);
    }

    @Override
    public void dispatch(PushMessage message) {
        route(message).send(message);
    }

    public Optional<MailTransport.Result> dispatchObserved(PushMessage message) {
        return route(message).sendObserved(message);
    }

    private ChannelStrategy route(PushMessage message) {
        var strategy = routes.get(message.channel());
        if (strategy == null) throw new IllegalArgumentException("Unsupported channel");
        return strategy;
    }
}
