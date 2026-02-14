package gg.mylittleplanet.event.impl.rabbitmq.rpc;

import gg.mylittleplanet.event.impl.rabbitmq.RabbitEvent;
import org.jetbrains.annotations.NotNull;

import java.lang.reflect.Type;

public interface RPCEvent<R> extends RabbitEvent {
    @NotNull Type getResponseType();
}
