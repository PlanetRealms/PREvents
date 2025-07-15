package gg.mylittleplanet.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DeliverCallback;
import gg.mylittleplanet.event.Event;
import gg.mylittleplanet.event.bus.EventBus;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.OptionalInt;

/**
 * Listens to a specified RabbitMQ queue, deserializes messages back into event objects,
 * and posts them to a local {@link EventBus}.
 */
public class RabbitListener<E extends Event> {
    private final Channel channel;
    private final Gson gson;
    private final EventBus<E> localEventBus;
    private final String instanceId; // Unique identifier for the rabbitmq event bus instance in this local server

    /**
     * Constructs a new RabbitMQListener.
     *
     * @param channel       The RabbitMQ channel to consume from.
     * @param gson          The Gson instance for deserialization.
     * @param localEventBus The local event bus to post consumed events to.
     * @param instanceId   The unique identifier for this RabbitMQ event bus instance.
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
                        // Message was sent by this instance, acknowledge but don't process
                        this.channel.basicAck(deliveryTag, false);
                        return;
                    }
                }
                // Get the 'x-event-type' header to determine the event class.
                final String eventTypeHeader = delivery.getProperties().getHeaders().get("x-event-type").toString();
                if (eventTypeHeader == null || eventTypeHeader.isEmpty()) {
                    // Negatively acknowledge the message and don't requeue it.
                    this.channel.basicNack(deliveryTag, false, false);
                    return;
                }

                // Use reflection to get the class object for the event.
                final Class<?> eventClass = Class.forName(eventTypeHeader);

                // Get the message body and deserialize it from JSON to an event object.
                final String messageBody = new String(delivery.getBody(), StandardCharsets.UTF_8);
                //noinspection unchecked
                final E event = (E) this.gson.fromJson(messageBody, eventClass);

                // Post the fully reconstructed event to the local event bus.
                this.localEventBus.post(event, OptionalInt.empty());

                // Acknowledge the message, confirming it has been processed successfully.
                this.channel.basicAck(deliveryTag, false);
            } catch (final Exception e) {
                // If any exception occurs, print the error and negatively acknowledge the message.
                System.err.println("Failed to process message. It will be rejected.");
                e.printStackTrace();
                this.channel.basicNack(deliveryTag, false, false);
            }
        };

        // Start the consumer with auto-acknowledgement set to false.
        this.channel.basicConsume(queueName, false, deliverCallback, consumerTag -> {
        });
    }
}

