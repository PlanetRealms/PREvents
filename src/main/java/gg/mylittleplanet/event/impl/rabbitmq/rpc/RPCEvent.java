package gg.mylittleplanet.event.impl.rabbitmq.rpc;

import gg.mylittleplanet.event.impl.rabbitmq.RabbitEvent;
import org.jetbrains.annotations.NotNull;

public interface RPCEvent<R> extends RabbitEvent {
    @NotNull Class<R> getResponseType();
}
