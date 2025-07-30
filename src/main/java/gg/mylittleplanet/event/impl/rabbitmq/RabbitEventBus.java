package gg.mylittleplanet.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import gg.mylittleplanet.event.bus.EventBus;
import gg.mylittleplanet.event.impl.rabbitmq.annotation.RoutingKey;
import lombok.Getter;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalInt;

/**
 * An implementation of {@link EventBus} that uses RabbitMQ for event distribution.
 * <p>
 * Similar to a normal {@link EventBus} however, when an event is sent with {@link RabbitEventBus},
 * rather than looping through the subscribers, the event data is converted to JSON using GSON and then published
 * as a message to RabbitMQ. From there the event can be received on multiple servers (event buses).
 * <p>
 * Events are published to a specified RabbitMQ exchange which fans it out to all bound queues which then handle the events using routing keys.
 * <ul>
 *   <li>Explicitly defined using the {@link RoutingKey} annotation on the event class</li>
 *   <li>Automatically generated from the event class name (e.g., "TestEvent" becomes "test.event")</li>
 * </ul>
 * <p>
 * The routing key is determined by examining the event class hierarchy:
 * <ol>
 *   <li>The system identifies the most specific (lowest) class in the hierarchy that extends the base event type</li>
 *   <li>It checks for a {@link RoutingKey} annotation on this class</li>
 *   <li>If no annotation is found, it generates a routing key by converting the class name (camelCase to dot.notation)</li>
 * </ol>
 * <p>
 * To prevent event loops and duplicate processing, each event bus instance has a unique identifier.
 * When publishing events, this identifier is included in the message headers as "x-source-instance".
 * Consumers can then check this header and skip processing events that originated from their own instance.
 *
 * @param <E> The type of event that this bus handles and all of its subtypes
 */
public class RabbitEventBus<E extends RabbitEvent> implements EventBus<E> {
    private final String exchangeName;
    private final Gson gson;
    private final Channel channel;

    /**
     * Unique identifier for this event bus instance.
     * This is included in message headers to track the source of events.
     */
    @Getter
    private final @NotNull String instanceId;

    /**
     * The base event class type that this bus handles.
     */
    private final Class<E> baseEventClass;

    /**
     * Creates a new RabbitMQ-backed event bus.
     *
     * @param exchangeName The name of the RabbitMQ exchange to publish events to
     * @param gson The Gson instance for serializing events to JSON
     * @param channel The RabbitMQ channel to use for publishing messages
     * @param instanceId A unique identifier for this event bus instance
     * @param baseEventClass The class object representing the base event type this bus handles
     */
    public RabbitEventBus(final @NotNull String exchangeName,
                          final @NotNull Gson gson,
                          final @NotNull Channel channel,
                          final @NotNull String instanceId,
                          final @NotNull Class<E> baseEventClass) {
        this.exchangeName = exchangeName;
        this.gson = gson;
        this.channel = channel;
        this.instanceId = instanceId;
        this.baseEventClass = baseEventClass;
    }

    /**
     * Posts an event to a specific target server.
     *
     * @param event The event to publish
     * @param targetInstance The instance ID of the target server to which the event should be sent
     * @param order Optional ordering parameter. This is not used in RabbitMQ implementation but required by the interface.
     * @throws RuntimeException If there's an error publishing to RabbitMQ
     * @see #post(RabbitEvent, OptionalInt)
     */
    public void postToServer(final @NotNull E event, final @NotNull String targetInstance, final @NotNull OptionalInt order) {
        this.postToServer(event, targetInstance);
    }

    /**
     * Posts an event to a specific target server.
     *
     * @param event The event to publish
     * @param targetInstance The instance ID of the target server to which the event should be sent
     * @throws RuntimeException If there's an error publishing to RabbitMQ
     * @see #post(RabbitEvent, OptionalInt)
     */
    public void postToServer(final @NotNull E event, final @NotNull String targetInstance) {
        final Map<String, Object> headers = new HashMap<>();
        headers.put("x-event-type", event.getClass().getName());
        headers.put("x-source-instance", this.instanceId);
        headers.put("x-target-instance", targetInstance);

        publishEvent(event, headers);
    }

    /**
     * Posts an event to the RabbitMQ exchange.
     * <p>
     * The event is serialized to JSON and published with appropriate headers including:
     * <ul>
     *   <li>x-event-type: The fully qualified class name of the event</li>
     *   <li>x-source-instance: The unique identifier of this event bus instance</li>
     * </ul>
     *
     * @param event The event to publish
     * @param order Optional ordering parameter (not used in RabbitMQ implementation but required by interface)
     * @throws RuntimeException If there's an error publishing to RabbitMQ
     */
    @Override
    public void post(final @NotNull E event, final @NotNull OptionalInt order) {
        this.post(event);
    }

    /**
     * Posts an event to the RabbitMQ exchange.
     * <p>
     * The event is serialized to JSON and published with appropriate headers including:
     * <ul>
     *   <li>x-event-type: The fully qualified class name of the event</li>
     *   <li>x-source-instance: The unique identifier of this event bus instance</li>
     * </ul>
     *
     * @param event The event to publish
     * @throws RuntimeException If there's an error publishing to RabbitMQ
     */
    @Override
    public void post(final @NotNull E event) {
        final Map<String, Object> headers = new HashMap<>();
        headers.put("x-event-type", event.getClass().getName());
        headers.put("x-source-instance", this.instanceId);

        publishEvent(event, headers);
    }

    /**
     * Common logic for publishing an event to the RabbitMQ exchange.
     *
     * @param event The event to publish
     * @param headers The headers to include with the message
     * @throws RuntimeException If there's an error publishing to RabbitMQ
     */
    private void publishEvent(final @NotNull E event, final @NotNull Map<String, Object> headers) {
        final Class<?> eventClass = event.getClass();
        final String routingKey = this.resolveRoutingKey(eventClass);
        final String json = this.gson.toJson(event, eventClass);

        try {
            this.channel.basicPublish(
                    exchangeName,
                    routingKey,
                    new AMQP.BasicProperties()
                            .builder()
                            .contentType("application/json")
                            .headers(headers)
                            .build(),
                    json.getBytes(StandardCharsets.UTF_8)
            );
        } catch (final IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Determines the appropriate routing key for the given event class.
     * <p>
     * The routing key is determined by:
     * <ol>
     *   <li>Looking for a {@link RoutingKey} annotation on the most specific class in the hierarchy</li>
     *   <li>If not found, generating a routing key from the class name (e.g., "TestEvent" becomes "test.event")</li>
     * </ol>
     *
     * @param eventClass The event class to determine a routing key for
     * @return The resolved routing key string
     */
    private String resolveRoutingKey(final @NotNull Class<?> eventClass) {
        // Find the base class in the hierarchy that extends the base event class
        Class<?> baseClass = eventClass;
        Class<?> currentClass = eventClass;

        // First, find the lowest class in the hierarchy (closest to the base event class)
        while (currentClass != baseEventClass && currentClass != null && currentClass != Object.class) {
            baseClass = currentClass;
            currentClass = currentClass.getSuperclass();
        }

        // Now check if the base class has the routing key annotation
        if (baseClass.isAnnotationPresent(RoutingKey.class)) {
            return baseClass.getAnnotation(RoutingKey.class).value();
        }

        // If no annotation found, generate from the base class name
        // This converts "TestEvent" to "test.event"
        return baseClass.getSimpleName()
                .replaceAll("(?<=[a-z])(?=[A-Z])", ".")
                .toLowerCase();
    }
}