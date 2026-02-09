package gg.mylittleplanet.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Delivery;
import gg.mylittleplanet.event.EventSubscription;
import gg.mylittleplanet.event.bus.EventBus;
import gg.mylittleplanet.event.registry.EventRegistry;
import lombok.Getter;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * A unified RabbitMQ event bus that handles both fire-and-forget events and RPC requests.
 *
 * This implementation combines event publishing, RPC handling, and message consumption
 * into a cohesive system that works with the existing EventRegistry infrastructure.
 */
public class RabbitEventBus<E extends RabbitEvent> implements EventBus<E> {
    public static final String BROADCAST_KEY = "broadcast";
    private static final String REPLY_TO = "amq.rabbitmq.reply-to";

    private final String exchangeName;
    private final Gson gson;
    private final Channel channel;
    private final EventRegistry<? super E> registry;
    private final EventExceptionHandler exceptionHandler;

    @Getter
    private final @NotNull String instanceId;

    /**
     * Tracks pending RPC requests by correlation ID
     */
    private final Map<String, PendingRPC<?>> pendingRequests = new ConcurrentHashMap<>();

    /**
     * Custom deserializers for event types that need special handling
     */
    private final Map<String, EventDeserializer<? extends E>> eventDeserializers = new HashMap<>();

    public RabbitEventBus(
            final @NotNull String exchangeName,
            final @NotNull Gson gson,
            final @NotNull Channel channel,
            final @NotNull String instanceId,
            final @NotNull EventRegistry<? super E> registry,
            final @NotNull EventExceptionHandler exceptionHandler) {
        this.exchangeName = exchangeName;
        this.gson = gson;
        this.channel = channel;
        this.instanceId = instanceId;
        this.registry = registry;
        this.exceptionHandler = exceptionHandler;
    }

    /**
     * Registers a custom constructor for deserializing a specific event type.
     *
     * @param eventId      The event ID (from x-event-type header)
     * @param deserializer An interface for deserializing the event
     */
    public <T extends E> void registerDeserializer(
            final @NotNull String eventId,
            final @NotNull EventDeserializer<T> deserializer) {
        this.eventDeserializers.put(eventId, deserializer);
    }

    /**
     * Start listening for incoming events on this instance's queue.
     */
    public void startListening(final @NotNull String queueName) throws IOException {
        // Set up RPC response consumer
        this.channel.basicConsume(REPLY_TO, true, (tag, delivery) -> {
            final String correlationId = delivery.getProperties().getCorrelationId();
            final PendingRPC<?> pending = this.pendingRequests.remove(correlationId);

            if (pending != null) {
                try {
                    final String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    final Object response = this.gson.fromJson(json, pending.responseClass);
                    pending.complete(response);
                } catch (Exception e) {
                    pending.completeExceptionally(e);
                }
            }
        }, tag -> {});

        // Set up main event consumer
        this.channel.basicConsume(queueName, false, (tag, delivery) -> {
            final long deliveryTag = delivery.getEnvelope().getDeliveryTag();

            try {
                this.handleIncomingMessage(delivery, deliveryTag);
            } catch (Exception e) {
                System.err.println("Failed to process message " + deliveryTag);
                e.printStackTrace();
                this.safeNack(deliveryTag);
            }
        }, tag -> {});
    }

    /**
     * Process an incoming RabbitMQ message and route it to local subscribers.
     */
    private void handleIncomingMessage(
            final @NotNull Delivery delivery,
            final long deliveryTag) {

        // Extract and validate the event
        final E event = this.extractEvent(delivery);
        if (event == null) {
            this.safeNack(deliveryTag);
            return;
        }

        final String replyTo = delivery.getProperties().getReplyTo();
        final String correlationId = delivery.getProperties().getCorrelationId();
        final boolean isRpcRequest = replyTo != null && correlationId != null;

        // Get local subscribers for this event type
        @SuppressWarnings("unchecked")
        final Class<? extends E> eventType = (Class<? extends E>) event.getClass();
        final List<EventSubscription<? super E, ?>> subscriptions = (List<EventSubscription<? super E, ?>>)
                ((EventRegistry) this.registry).subscriptions(eventType);

        if (subscriptions.isEmpty()) {
            System.err.println("No local subscribers for event type: " + eventType.getName());
            this.safeNack(deliveryTag);
            return;
        }

        if (isRpcRequest) {
            // RPC Request: Execute first subscriber and send response back
            this.handleRpcRequest(event, subscriptions.get(0), deliveryTag, replyTo, correlationId);
        } else {
            // Fire-and-forget: Execute all subscribers
            this.handleFireAndForget(event, subscriptions, deliveryTag);
        }
    }

    /**
     * Handle an RPC request by executing the first matching subscriber and returning the result.
     */
    private void handleRpcRequest(
            final @NotNull E event,
            final @NotNull EventSubscription<? super E, ?> subscription,
            final long deliveryTag,
            final @NotNull String replyTo,
            final @NotNull String correlationId) {

        try {
            subscription.subscriber().onEvent(event)
                    .thenAccept(result -> {
                        this.sendRpcResponse(result, replyTo, correlationId);
                        this.safeAck(deliveryTag);
                    })
                    .exceptionally(ex -> {
                        this.exceptionHandler.eventExceptionCaught(this, subscription, event, ex);
                        this.safeNack(deliveryTag);
                        return null;
                    });
        } catch (Exception e) {
            this.exceptionHandler.eventExceptionCaught(this, subscription, event, e);
            this.safeNack(deliveryTag);
        }
    }

    /**
     * Handle a fire-and-forget event by executing all matching subscribers.
     */
    private void handleFireAndForget(
            final @NotNull E event,
            final @NotNull List<EventSubscription<? super E, ?>> subscriptions,
            final long deliveryTag) {

        final List<CompletableFuture<?>> futures = new ArrayList<>();

        for (final EventSubscription<? super E, ?> subscription : subscriptions) {
            try {
                futures.add(subscription.subscriber().onEvent(event));
            } catch (Exception e) {
                this.exceptionHandler.eventExceptionCaught(this, subscription, event, e);
            }
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenAccept(v -> this.safeAck(deliveryTag))
                .exceptionally(ex -> {
                    System.err.println("At least one subscriber failed");
                    ex.printStackTrace();
                    this.safeNack(deliveryTag);
                    return null;
                });
    }

    /**
     * Send an RPC response back to the requester.
     */
    private void sendRpcResponse(
            final @Nullable Object result,
            final @NotNull String replyTo,
            final @NotNull String correlationId) {

        if (result == null) return;

        try {
            final String json = this.gson.toJson(result);
            this.channel.basicPublish(
                    "",
                    replyTo,
                    new AMQP.BasicProperties.Builder()
                            .correlationId(correlationId)
                            .build(),
                    json.getBytes(StandardCharsets.UTF_8)
            );
        } catch (IOException e) {
            System.err.println("Failed to send RPC response");
            e.printStackTrace();
        }
    }

    /**
     * Extract and deserialize an event from a RabbitMQ delivery.
     * Returns null if the event should be skipped (e.g., self-originated broadcast).
     */
    private @Nullable E extractEvent(final @NotNull com.rabbitmq.client.Delivery delivery) {
        final Map<String, Object> headers = delivery.getProperties().getHeaders();
        if (headers == null) return null;

        // Skip self-originated broadcasts
        final Object sourceInstance = headers.get("x-source-instance");
        if (sourceInstance != null && this.instanceId.equals(sourceInstance.toString())) {
            return null;
        }

        // Get event type
        final Object eventTypeObj = headers.get("x-event-type");
        if (eventTypeObj == null) return null;

        final String eventType = eventTypeObj.toString();
        final String messageBody = new String(delivery.getBody(), StandardCharsets.UTF_8);

        try {
            // Use custom deserializer if registered
            if (this.eventDeserializers.containsKey(eventType)) {
                return this.eventDeserializers.get(eventType).deserialize(messageBody);
            }

            // Otherwise use reflection + GSON
            final Class<?> eventClass = Class.forName(eventType);
            @SuppressWarnings("unchecked")
            final E event = (E) this.gson.fromJson(messageBody, eventClass);
            return event;
        } catch (Exception e) {
            System.err.println("Failed to deserialize event: " + eventType);
            e.printStackTrace();
            return null;
        }
    }

    @Override
    public CompletableFuture<Void> post(final @NotNull E event, final @NotNull OptionalInt order) {
        this.publishEvent(event, BROADCAST_KEY, this.buildHeaders(event));
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public void post(final @NotNull E event) {
        this.publishEvent(event, BROADCAST_KEY, this.buildHeaders(event));
    }

    /**
     * Post an event to a specific server instance.
     */
    public void postToServer(final @NotNull E event, final @NotNull String targetInstance) {
        final Map<String, Object> headers = this.buildHeaders(event);
        headers.put("x-target-instance", targetInstance);
        this.publishEvent(event, targetInstance, headers);
    }

    /**
     * Post an event to a server group.
     */
    public void postToGroup(final @NotNull E event, final @NotNull String groupName) {
        this.publishEvent(event, groupName, this.buildHeaders(event));
    }

    /**
     * Send an RPC request to a specific server and wait for a response.
     */
    public <R extends E> CompletableFuture<R> request(
            final @NotNull E event,
            final @NotNull String targetInstance,
            final @NotNull Class<R> responseType) {

        final String correlationId = UUID.randomUUID().toString();
        final CompletableFuture<R> future = new CompletableFuture<>();

        this.pendingRequests.put(correlationId, new PendingRPC<>(future, responseType));

        final Map<String, Object> headers = this.buildHeaders(event);
        headers.put("x-target-instance", targetInstance);

        try {
            this.channel.basicPublish(
                    this.exchangeName,
                    targetInstance,
                    new AMQP.BasicProperties.Builder()
                            .contentType("application/json")
                            .headers(headers)
                            .replyTo(REPLY_TO)
                            .correlationId(correlationId)
                            .build(),
                    this.gson.toJson(event).getBytes(StandardCharsets.UTF_8)
            );
        } catch (IOException e) {
            this.pendingRequests.remove(correlationId);
            future.completeExceptionally(e);
        }

        return future.orTimeout(15, TimeUnit.SECONDS);
    }

    private void publishEvent(
            final @NotNull E event,
            final @NotNull String routingKey,
            final @NotNull Map<String, Object> headers) {

        try {
            final String json = this.gson.toJson(event, event.getClass());
            this.channel.basicPublish(
                    this.exchangeName,
                    routingKey,
                    new AMQP.BasicProperties.Builder()
                            .contentType("application/json")
                            .headers(headers)
                            .build(),
                    json.getBytes(StandardCharsets.UTF_8)
            );
        } catch (IOException e) {
            throw new RuntimeException("Failed to publish event", e);
        }
    }

    private Map<String, Object> buildHeaders(final @NotNull E event) {
        final Map<String, Object> headers = new HashMap<>();
        headers.put("x-event-type", event.getEventId());
        headers.put("x-source-instance", this.instanceId);
        return headers;
    }

    private void safeAck(final long deliveryTag) {
        try {
            if (this.channel.isOpen()) {
                this.channel.basicAck(deliveryTag, false);
            }
        } catch (IOException e) {
            System.err.println("Failed to ACK message " + deliveryTag);
            e.printStackTrace();
        }
    }

    private void safeNack(final long deliveryTag) {
        try {
            if (this.channel.isOpen()) {
                this.channel.basicNack(deliveryTag, false, false);
            }
        } catch (IOException e) {
            System.err.println("Failed to NACK message " + deliveryTag);
            e.printStackTrace();
        }
    }

    @FunctionalInterface
    public interface EventDeserializer<T> {
        @Nullable T deserialize(@NotNull String json) throws Exception;
    }

    private static class PendingRPC<T> {
        private final CompletableFuture<T> future;
        private final Class<T> responseClass;

        PendingRPC(CompletableFuture<T> future, Class<T> responseClass) {
            this.future = future;
            this.responseClass = responseClass;
        }

        @SuppressWarnings("unchecked")
        void complete(Object result) {
            future.complete((T) result);
        }

        void completeExceptionally(Throwable ex) {
            future.completeExceptionally(ex);
        }
    }
}