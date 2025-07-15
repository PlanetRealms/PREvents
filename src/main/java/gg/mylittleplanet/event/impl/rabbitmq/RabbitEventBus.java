package gg.mylittleplanet.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import gg.mylittleplanet.event.EventConfig;
import gg.mylittleplanet.event.bus.EventBus;
import gg.mylittleplanet.event.impl.rabbitmq.annotation.RoutingKey;
import lombok.Getter;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Similar to a normal {@link EventBus} however, when an event is sent with {@link RabbitEventBus},
 * rather than looping through the subscribers, the event data is converted to JSON using GSON and then published
 * as a message to RabbitMQ. From there the event can be received on multiple servers
 * (event buses)
 *
 * @param <E> The type of event that this bus handles and all of it's subtypes
 */
public class RabbitEventBus<E extends RabbitEvent> implements EventBus<E> {
    private final String exchangeName;
    private final Gson gson;
    private final Channel channel;
    @Getter
    private final @NotNull String instanceId; // Unique identifier for this event bus instance

    public RabbitEventBus(final @NotNull String exchangeName,
                          final @NotNull Gson gson,
                          final @NotNull Channel channel,
                          final @NotNull String instanceId) {
        this.exchangeName = exchangeName;
        this.gson = gson;
        this.channel = channel;
        this.instanceId = instanceId;
    }

    @Override
    public void post(final @NotNull E event, final @NotNull OptionalInt order) {
        final Class<?> eventClass = event.getClass();

        final String routingKey = this.resolveRoutingKey(eventClass);
        final String json = this.gson.toJson(event);

        Map<String, Object> headers = new HashMap<>();
        headers.put("x-event-type", eventClass.getName());
        headers.put("x-source-instance", this.instanceId);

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

    private String resolveRoutingKey(final @NotNull Class<?> eventClass) {
        // 1. Check for the @RoutingKey annotation first
        if (eventClass.isAnnotationPresent(RoutingKey.class)) {
            return eventClass.getAnnotation(RoutingKey.class).value();
        }

        // 2. If no annotation, generate from the class name as a fallback
        // This converts "PlayerJoinEvent" to "player.join.event"
        return eventClass.getSimpleName()
                .replaceAll("(?<=[a-z])(?=[A-Z])", ".")
                .toLowerCase();
    }
}