package com.planetrealms.event.impl.rabbitmq.rpc;

import com.planetrealms.event.impl.rabbitmq.RabbitMessage;
import org.jetbrains.annotations.NotNull;

import java.lang.reflect.Type;

/**
 * A request addressed to one instance, expecting a typed response.
 */
public interface RPCRequest<R> extends RabbitMessage {

    @NotNull Type getResponseType();
}
