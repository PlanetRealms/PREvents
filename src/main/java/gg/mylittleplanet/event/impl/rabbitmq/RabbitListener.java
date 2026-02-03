package gg.mylittleplanet.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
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
                // 1. Validation Logic (Keep this fast and synchronous)
                E event = this.extractEvent(delivery);
                if (event == null) {
                    this.safeAck(deliveryTag, false); // Nack handled inside helper
                    return;
                }

                // 2. Async Execution
                this.localEventBus.post(event, OptionalInt.empty())
                        .thenAccept(v -> handleSuccessfulExecution(delivery, deliveryTag, event))
                        .exceptionally(ex -> {
                            handleFailedExecution(deliveryTag, ex);
                            return null;
                        });

            } catch (Exception e) {
                handleFailedExecution(deliveryTag, e);
            }
        };

        this.channel.basicConsume(queueName, false, deliverCallback, consumerTag -> {});
    }

    private void safeAck(long deliveryTag, boolean success) {
        try {
            if (!channel.isOpen()) return;

            if (success) {
                this.channel.basicAck(deliveryTag, false);
            } else {
                this.channel.basicNack(deliveryTag, false, false);
            }
        } catch (IOException e) {
            System.err.println("Critical: Failed to send Ack/Nack for tag " + deliveryTag);
            e.printStackTrace();
        }
    }

    private void handleFailedExecution(long deliveryTag, Throwable throwable) {
        System.err.println("Failed to process message " + deliveryTag + ". Rejecting.");
        throwable.printStackTrace();

        // We Nack without requeueing to prevent the same bad message
        // from crashing the server repeatedly.
        this.safeAck(deliveryTag, false);
    }

    /**
     * Finalizes the message lifecycle.
     * If the event was a Request, it dispatches the response to the 'replyTo'
     * address via the default exchange and it ACKs the message to
     * remove it from the instance's RPC queue.
     */
    private void handleSuccessfulExecution(Delivery delivery, long tag, E event) {
        try {
            if (!channel.isOpen()) return;

            // RPC Reply Logic
            String replyTo = delivery.getProperties().getReplyTo();
            String correlationId = delivery.getProperties().getCorrelationId();

            if (event instanceof RabbitRequest<?> request && replyTo != null && correlationId != null) {
                Object response = request.getResponse();
                if (response != null) {
                    this.channel.basicPublish("", replyTo,
                            new AMQP.BasicProperties.Builder().correlationId(correlationId).build(),
                            this.gson.toJson(response).getBytes(StandardCharsets.UTF_8));
                }
            }
            this.channel.basicAck(tag, false);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    /**
     * Performs several checks to make sure it's valid data, and
     * deserializes it into an object.
     */
    private @Nullable E extractEvent(@NotNull Delivery delivery) {
        final var headers = delivery.getProperties().getHeaders();
        if (headers == null) return null;

        // Skip broadcast messages from self (fast path - no deserialization)
        if (headers.containsKey("x-source-instance")) {
            final String sourceInstanceId = headers.get("x-source-instance").toString();
            if (this.instanceId.equals(sourceInstanceId)) {
                return null;
            }
        }

        // Get the event type header
        final Object eventTypeObj = headers.get("x-event-type");
        if (eventTypeObj == null) return null;

        final String eventType = eventTypeObj.toString();
        if (eventType.isEmpty()) return null;

        // Deserialize the event
        final String messageBody = new String(delivery.getBody(), StandardCharsets.UTF_8);

        try {
            // Use custom constructor if registered, otherwise fallback to reflection
            if (this.eventConstructors.containsKey(eventType)) {
                return this.eventConstructors.get(eventType).apply(messageBody);
            } else {
                final Class<?> eventClass = Class.forName(eventType);
                //noinspection unchecked
                return (E) this.gson.fromJson(messageBody, eventClass);
            }
        } catch (Exception e) {
            System.err.println("Failed to deserialize event type: " + eventType);
            e.printStackTrace();
            return null;
        }
    }
}