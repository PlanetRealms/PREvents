package gg.mylittleplanet.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import gg.mylittleplanet.event.bus.EventBus;
import lombok.Getter;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;

/**
 * An implementation of {@link EventBus} that uses RabbitMQ for event distribution.
 * <p>
 * Similar to a normal {@link EventBus} however, when an event is sent with {@link RabbitEventBus},
 * rather than looping through the subscribers, the event data is converted to JSON using GSON and then published
 * as a message to RabbitMQ. From there the event can be received on multiple servers (event buses).
 * <p>
 * Events are published to a specified RabbitMQ topic exchange and routed using routing keys:
 * <ul>
 *   <li>{@code broadcast} — delivered to all instances bound to {@code broadcast.#}</li>
 *   <li>{@code <instanceId>} — delivered only to a specific instance (e.g., {@code lobby1})</li>
 *   <li>{@code <groupName>} — delivered to all instances in a group (e.g., {@code lobby})</li>
 * </ul>
 * <p>
 * To prevent duplicate processing, each event bus instance has a unique identifier.
 * When publishing events, this identifier is included in the message headers as "x-source-instance".
 * Consumers should check this header and skip processing events that originated from their own instance.
 *
 * @param <E> The type of event that this bus handles and all of its subtypes
 */
public class RabbitEventBus<E extends RabbitEvent> implements EventBus<E> {
    public static final String BROADCAST_KEY = "broadcast";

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
     * Creates a new RabbitMQ-backed event bus.
     *
     * @param exchangeName The name of the RabbitMQ exchange to publish events to
     * @param gson         The Gson instance for serializing events to JSON
     * @param channel      The RabbitMQ channel to use for publishing messages
     * @param instanceId   A unique identifier for this event bus instance
     */
    public RabbitEventBus(final @NotNull String exchangeName,
                          final @NotNull Gson gson,
                          final @NotNull Channel channel,
                          final @NotNull String instanceId) {
        this.exchangeName = exchangeName;
        this.gson = gson;
        this.channel = channel;
        this.instanceId = instanceId;
    }

    /**
     * Posts an event to a specific target server.
     * <p>
     * The routing key is the target instance ID, so only that instance receives the message.
     *
     * @param event          The event to publish
     * @param targetInstance The instance ID of the target server (e.g., "lobby1", "proxy")
     * @throws RuntimeException If there's an error publishing to RabbitMQ
     */
    public void postToServer(final @NotNull E event, final @NotNull String targetInstance) {
        final Map<String, Object> headers = this.buildBaseHeaders(event);
        headers.put("x-target-instance", targetInstance);
        this.publishEvent(event, targetInstance, headers);
    }

    /**
     * Posts an event to a server group (e.g., all lobbies, all proxies).
     * <p>
     * The routing key is the group name, so all instances bound to that group receive the message.
     *
     * @param event     The event to publish
     * @param groupName The name of the server group (e.g., "lobby", "proxy")
     * @throws RuntimeException If there's an error publishing to RabbitMQ
     */
    public void postToGroup(final @NotNull E event, final @NotNull String groupName) {
        this.publishEvent(event, groupName, this.buildBaseHeaders(event));
    }

    /**
     * Posts an event to the RabbitMQ exchange.
     *
     * @param event The event to publish
     * @param order Optional ordering parameter (not used in RabbitMQ implementation but required by interface)
     * @return A CompletableFuture that completes when the event has been
     * fully processed by all listeners. For RPC requests, this will complete
     * when the response is received, or it times out.
     * @throws RuntimeException If there's an error publishing to RabbitMQ
     */
    @Override
    public CompletableFuture<Void> post(final @NotNull E event, final @NotNull OptionalInt order) {
        this.post(event);
        return null;
    }

    /**
     * Posts an event to ALL servers (broadcast).
     * <p>
     * The routing key is {@link #BROADCAST_KEY} so all instances bound to {@link #BROADCAST_KEY BROADCAST_KEY.#} receive the message.
     *
     * @param event The event to publish
     * @throws RuntimeException If there's an error publishing to RabbitMQ
     */
    @Override
    public void post(final @NotNull E event) {
        this.publishEvent(event, BROADCAST_KEY, this.buildBaseHeaders(event));
    }

    /**
     * Builds the base headers that are included with every published message.
     *
     * @param event The event being published
     * @return A mutable map containing the base headers
     */
    private Map<String, Object> buildBaseHeaders(final @NotNull E event) {
        final Map<String, Object> headers = new HashMap<>();
        headers.put("x-event-type", event.getEventId());
        headers.put("x-source-instance", this.instanceId);
        return headers;
    }

    /**
     * Common logic for publishing an event to the RabbitMQ exchange.
     *
     * @param event      The event to publish
     * @param routingKey The routing key for message routing
     * @param headers    The headers to include with the message
     * @throws RuntimeException If there's an error publishing to RabbitMQ
     */
    private void publishEvent(final @NotNull E event,
                              final @NotNull String routingKey,
                              final @NotNull Map<String, Object> headers) {
        final Class<?> eventClass = event.getClass();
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
}