package gg.mylittleplanet.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DeliverCallback;
import gg.mylittleplanet.event.bus.EventBus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalInt;
import java.util.function.Function;

/**
 * Listens to a specified RabbitMQ queue, deserializes messages back into event objects,
 * and posts them to a local {@link EventBus}.
 * <p>
 * This class complements the {@link RabbitEventBus} by providing the receiving end of the
 * distributed event system. While the event bus publishes events to RabbitMQ, this listener
 * consumes those messages, reconstructs the events, and dispatches them to a local event bus.
 * <p>
 * The listener implements a safeguard against event loops by checking the "x-source-instance"
 * header. Broadcast messages that originated from this same instance are acknowledged but
 * not processed, preventing infinite feedback loops.
 *
 * @param <E> The type of event that this listener handles and all of its subtypes
 */
public class RabbitListener<E extends RabbitEvent> {

    private final Channel channel;
    private final Gson gson;
    private final EventBus<E> localEventBus;

    /**
     * Unique identifier for this RabbitMQ event bus instance.
     * <p>
     * Used to detect and skip broadcast messages that were originally published by this
     * same instance, preventing feedback loops in distributed event processing.
     */
    private final String instanceId;

    private final @NotNull Map<@NotNull String, @NotNull Function<@NotNull String, @Nullable E>> eventConstructors = new HashMap<>();

    /**
     * Registers a custom constructor for deserializing a specific event type.
     *
     * @param eventId     The event ID (from x-event-type header)
     * @param constructor A function that takes JSON string and returns the event
     */
    public void registerEventConstructor(final @NotNull String eventId, final @NotNull Function<@NotNull String, @Nullable E> constructor) {
        this.eventConstructors.put(eventId, constructor);
    }

    /**
     * Constructs a new RabbitListener.
     *
     * @param channel       The RabbitMQ channel to consume from
     * @param gson          The Gson instance for deserializing JSON messages
     * @param localEventBus The local event bus to which reconstructed events will be posted
     * @param instanceId    The unique identifier for this instance, used to skip self-originated broadcasts
     */
    public RabbitListener(
            final @NotNull Channel channel,
            final @NotNull Gson gson,
            final @NotNull EventBus<E> localEventBus,
            final @NotNull String instanceId
    ) {
        this.channel = channel;
        this.gson = gson;
        this.localEventBus = localEventBus;
        this.instanceId = instanceId;
    }

    /**
     * Starts consuming messages from the specified queue and processing them.
     * <p>
     * This method sets up a consumer that:
     * <ol>
     *   <li>Skips broadcast messages that originated from this instance (via "x-source-instance" header)</li>
     *   <li>Extracts the event type from the "x-event-type" header</li>
     *   <li>Deserializes the JSON message body into an event object</li>
     *   <li>Posts the reconstructed event to the local event bus</li>
     * </ol>
     *
     * @param queueName The name of the queue to listen to
     * @throws IOException if an error is encountered starting the consumer
     */
    public void startListening(final @NotNull String queueName) throws IOException {
        final DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            final long deliveryTag = delivery.getEnvelope().getDeliveryTag();

            try {
                final var headers = delivery.getProperties().getHeaders();

                // Skip broadcast messages from self (fast path - no deserialization)
                if (headers.containsKey("x-source-instance")) {
                    final String sourceInstanceId = headers.get("x-source-instance").toString();
                    if (this.instanceId.equals(sourceInstanceId)) {
                        if (channel.isOpen())
                            this.channel.basicAck(deliveryTag, false);
                        return;
                    }
                }

                // Get the event type header
                final Object eventTypeObj = headers.get("x-event-type");
                if (eventTypeObj == null) {
                    if (channel.isOpen())
                        this.channel.basicNack(deliveryTag, false, false);
                    return;
                }

                final String eventType = eventTypeObj.toString();
                if (eventType.isEmpty()) {
                    if (channel.isOpen())
                        this.channel.basicNack(deliveryTag, false, false);
                    return;
                }

                // Deserialize the event
                final String messageBody = new String(delivery.getBody(), StandardCharsets.UTF_8);
                final E event;

                if (this.eventConstructors.containsKey(eventType)) {
                    event = this.eventConstructors.get(eventType).apply(messageBody);
                    if (event == null) {
                        if (channel.isOpen())
                            this.channel.basicNack(deliveryTag, false, false);
                        return;
                    }
                } else {
                    final Class<?> eventClass = Class.forName(eventType);
                    //noinspection unchecked
                    event = (E) this.gson.fromJson(messageBody, eventClass);
                }

                // Post to local event bus
                this.localEventBus.post(event, OptionalInt.empty());

                if (channel.isOpen())
                    this.channel.basicAck(deliveryTag, false);

            } catch (final Exception e) {
                System.err.println("Failed to process message. It will be rejected.");
                e.printStackTrace();
                if (channel.isOpen())
                    this.channel.basicNack(deliveryTag, false, false);
            }
        };

        this.channel.basicConsume(queueName, false, deliverCallback, consumerTag -> {});
    }
}