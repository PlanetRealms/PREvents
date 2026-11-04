package com.planetrealms.event.impl.rabbitmq;

import org.jetbrains.annotations.NotNullByDefault;

/**
 * A message transported through RabbitMQ.
 *
 * Application-specific direction and origin validation belongs to the consuming protocol.
 */
@NotNullByDefault
public interface RabbitMessage {

    String getOriginInstanceId();

    default String getMessageType() {
        return this.getClass().getName();
    }
}
