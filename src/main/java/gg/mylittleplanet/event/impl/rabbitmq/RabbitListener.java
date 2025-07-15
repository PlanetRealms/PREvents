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

    /**
     * Constructs a new RabbitMQListener.
     *
     * @param channel       The RabbitMQ channel to consume from.
     * @param gson          The Gson instance for deserialization.
     * @param localEventBus The local event bus to post consumed events to.
     */
    public RabbitListener(
            final @NotNull Channel channel,
            final @NotNull Gson gson,
            final @NotNull EventBus<E> localEventBus
    ) {
        this.channel = channel;
        this.gson = gson;
        this.localEventBus = localEventBus;
    }

    /**
     * Starts consuming messages from the specified queue and processing them.
     *
     * @param queueName The name of the queue to listen to.
     * @throws IOException if an error is encountered starting the consumer.
     */
    public void startListening(final @NotNull String queueName) throws IOException {
        System.out.println("Listener starting on queue: '" + queueName + "'");

        // The callback that will be executed when a message is delivered.
        final DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            final long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            try {
                // 1. Get the 'x-event-type' header to determine the event class.
                final String eventTypeHeader = delivery.getProperties().getHeaders().get("x-event-type").toString();
                if (eventTypeHeader == null || eventTypeHeader.isEmpty()) {
                    System.err.println("Message rejected: Missing 'x-event-type' header. Cannot deserialize.");
                    // Negatively acknowledge the message and don't requeue it.
                    this.channel.basicNack(deliveryTag, false, false);
                    return;
                }

                // 2. Use reflection to get the class object for the event.
                final Class<?> eventClass = Class.forName(eventTypeHeader);

                // 3. Get the message body and deserialize it from JSON to an event object.
                final String messageBody = new String(delivery.getBody(), StandardCharsets.UTF_8);
                final E event = (E) this.gson.fromJson(messageBody, eventClass);

                // 4. Post the fully reconstructed event to the local event bus.
                this.localEventBus.post(event, OptionalInt.empty());
                System.out.println("Processed and posted event: " + eventTypeHeader);

                // 5. Acknowledge the message, confirming it has been processed successfully.
                this.channel.basicAck(deliveryTag, false);

            } catch (final Exception e) {
                // 6. If any exception occurs, print the error and negatively acknowledge the message.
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

