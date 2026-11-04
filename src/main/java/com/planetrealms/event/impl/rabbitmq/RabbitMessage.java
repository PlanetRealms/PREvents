package com.planetrealms.event.impl.rabbitmq;

import org.jetbrains.annotations.NotNull;

/**
 * A message transported through RabbitMQ.
 *
 * Application-specific direction and origin validation belongs to the consuming protocol.
 */
public interface RabbitMessage {

    @NotNull String getOriginInstanceId();

    default @NotNull String getMessageType() {
        return this.getClass().getName();
    }
}
