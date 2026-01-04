package gg.mylittleplanet.event.impl.rabbitmq;

import org.jetbrains.annotations.NotNull;

/**
 * Represents a RabbitMQ event that can be published to or consumed from a RabbitMQ event bus.
 * <p>
 * This interface is used to mark events that are intended for use with the RabbitMQ event bus
 * system, allowing them to be serialized and deserialized correctly when sent over RabbitMQ.
 * It also provides a method to retrieve the unique instance ID of the RabbitMQ event bus,
 * which is crucial for preventing feedback loops in distributed event processing.
 */
public interface RabbitEvent {

    /**
     * Returns the unique identifier for this RabbitMQ event bus instance.
     * <p>
     * This ID is used to prevent processing events that originated from this same instance,
     * thus avoiding feedback loops in distributed event processing.
     *
     * @return The unique ID for this RabbitMQ event bus instance.
     */
    @NotNull String getOriginServerId();

    default @NotNull String getEventId() {
        return this.getClass().getName();
    }
}
