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
 * The listener implements an important safeguard against event loops by tracking the source
 * instance ID. Messages that originated from this same instance (identified by matching
 * the "x-source-instance" header) are acknowledged but not processed, preventing infinite
 * feedback loops in distributed systems.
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
     * Used to detect and skip messages that were originally published by this same instance,
     * preventing feedback loops in distributed event processing. This should match the
     * instance ID used by the corresponding {@link RabbitEventBus}.
     */
    private final String instanceId;

    private final @NotNull Map<@NotNull String, @NotNull Function<@NotNull String, @Nullable E>> eventConstructors = new HashMap<>();

    public void registerEventConstructor(final @NotNull String eventId, final@NotNull Function<@NotNull String, @Nullable E> constructor) {
        this.eventConstructors.put(eventId, constructor);
    }

    /**
     * Constructs a new RabbitListener.
     *
     * @param channel       The RabbitMQ channel to consume from.
     * @param gson          The Gson instance for deserializing JSON messages back into event objects.
     * @param localEventBus The local event bus to which reconstructed events will be posted.
     * @param instanceId    The unique identifier for this RabbitMQ event bus instance, used to
     *                      prevent processing events that originated from this same instance.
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
     *   <li>Checks if the message originated from this instance (via "x-source-instance" header)
     *       and skips processing if it did to prevent event loops</li>
     *   <li>Extracts the event type from the "x-event-type" header</li>
     *   <li>Uses reflection to load the correct event class</li>
     *   <li>Deserializes the JSON message body into an event object</li>
     *   <li>Posts the reconstructed event to the local event bus</li>
     * </ol>
     * <p>
     * Manual acknowledgment is used for reliable message processing. Messages are positively
     * acknowledged when successfully processed, or negatively acknowledged (without re-queuing)
     * when processing fails.
     *
     * @param queueName The name of the queue to listen to.
     * @throws IOException if an error is encountered starting the consumer.
     */
    public void startListening(final @NotNull String queueName) throws IOException {
        final DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            final long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            try {
                // Check if the message was sent by this instance
                if (delivery.getProperties().getHeaders().containsKey("x-source-instance")) {
                    String sourceInstanceId = delivery.getProperties().getHeaders().get("x-source-instance").toString();
                    if (this.instanceId.equals(sourceInstanceId)) {
                        if (channel.isOpen())
                            // Message was sent by this instance, acknowledge but don't process
                            this.channel.basicAck(deliveryTag, false);
                        return;
                    }
                }

                // Check if this message is targeted at a specific server
                if (delivery.getProperties().getHeaders().containsKey("x-target-instance")) {
                    String targetInstance = delivery.getProperties().getHeaders().get("x-target-instance").toString();
                    if (!this.instanceId.equals(targetInstance)) {
                        if (channel.isOpen())
                            // Message is targeted at a different server, acknowledge but don't process
                            this.channel.basicAck(deliveryTag, false);
                        return;
                    }
                }

                // Get the 'x-event-type' header to determine the event class.
                final String eventTypeHeader = delivery.getProperties().getHeaders().get("x-event-type").toString();
                if (eventTypeHeader == null || eventTypeHeader.isEmpty()) {
                    if (channel.isOpen())
                        // Negatively acknowledge the message and don't requeue it.
                        this.channel.basicNack(deliveryTag, false, false);
                    return;
                }

                E event;

                if (this.eventConstructors.containsKey(eventTypeHeader)) {
                    final String messageBody = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    event = this.eventConstructors.get(eventTypeHeader).apply(messageBody);
                    if (event == null) {
                        if (channel.isOpen())
                            // Negatively acknowledge the message and don't requeue it.
                            this.channel.basicNack(deliveryTag, false, false);
                        return;
                    }
                } else {
                    // Use reflection to get the class object for the event.
                    final Class<?> eventClass = Class.forName(eventTypeHeader);

                    // Get the message body and deserialize it from JSON to an event object.
                    final String messageBody = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    //noinspection unchecked
                    event = (E) this.gson.fromJson(messageBody, eventClass);
                }

                // Post the fully reconstructed event to the local event bus.
                this.localEventBus.post(event, OptionalInt.empty());

                if (channel.isOpen())
                    // Acknowledge the message, confirming it has been processed successfully.
                    this.channel.basicAck(deliveryTag, false);
            } catch (final Exception e) {
                // If any exception occurs, print the error and negatively acknowledge the message.
                System.err.println("Failed to process message. It will be rejected.");
                e.printStackTrace();
                if (channel.isOpen())
                    this.channel.basicNack(deliveryTag, false, false);
            }
        };

        // Start the consumer with auto-acknowledgement set to false.
        this.channel.basicConsume(queueName, false, deliverCallback, consumerTag -> {
        });
    }
}