package com.planetrealms.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Delivery;
import com.planetrealms.event.EventSubscription;
import com.planetrealms.event.bus.EventBus;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCEvent;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCEventSubscriber;
import com.planetrealms.event.impl.rabbitmq.rpc.RemoteRPCException;
import com.planetrealms.event.registry.EventRegistry;
import lombok.Getter;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;

/**
 * Unified RabbitMQ event bus supporting fire-and-forget publishing,
 * targeted/group/broadcast routing, message consumption, and
 * optional request/response (RPC) semantics.
 *
 * @param <E> The base event type
 */
public class RabbitEventBus<E extends RabbitEvent> implements EventBus<E> {

    public static final String BROADCAST_KEY = "broadcast";
    private static final String REPLY_TO = "amq.rabbitmq.reply-to";
    private static final String RPC_ERROR_HEADER = "x-rpc-error";

    private final String exchangeName;
    private final Gson gson;
    private final Channel channel;

    @Getter
    private final @NotNull String instanceId;

    /** Local event bus to dispatch received messages to */
    private final @Nullable EventBus<? super E> localEventBus;

    /** Event registry to get the RPC event registrations from */
    private final @Nullable EventRegistry<? super E> eventRegistry;

    /** Custom deserializers for specific event types */
    private final Map<String, Function<String, @Nullable E>> eventDeserializers = new HashMap<>();

    /** Pending RPC requests keyed by correlation ID */
    private final Map<String, PendingRPC<?>> pendingRequests = new ConcurrentHashMap<>();

    /**
     * Full constructor — supports both publishing and consuming.
     *
     * @param exchangeName  RabbitMQ exchange name
     * @param gson          Gson instance for (de)serialization
     * @param channel       RabbitMQ channel
     * @param instanceId    Unique instance identifier
     * @param localEventBus Local event bus to use for dispatching events (can be null if publish only)
     * @param eventRegistry Event registry to use and dispatch events (can be null if publish only)
     */
    public RabbitEventBus(
            final @NotNull String exchangeName,
            final @NotNull Gson gson,
            final @NotNull Channel channel,
            final @NotNull String instanceId,
            final @Nullable EventBus<? super E> localEventBus,
            final @Nullable EventRegistry<? super E> eventRegistry
            ) {
        this.exchangeName = exchangeName;
        this.gson = gson;
        this.channel = channel;
        this.instanceId = instanceId;
        this.localEventBus = localEventBus;
        this.eventRegistry = eventRegistry;
    }

    /**
     * Publish-only constructor (no local consumption).
     */
    public RabbitEventBus(
            final @NotNull String exchangeName,
            final @NotNull Gson gson,
            final @NotNull Channel channel,
            final @NotNull String instanceId
    ) {
        this(exchangeName, gson, channel, instanceId, null, null);
    }

    /**
     * Registers a custom deserializer for a specific event type.
     */
    public void registerEventDeserializer(
            final @NotNull String eventId,
            final @NotNull Function<@NotNull String, @Nullable E> deserializer
    ) {
        this.eventDeserializers.put(eventId, deserializer);
    }

    @Override
    public void post(final @NotNull E event, final @NotNull OptionalInt order) {
        this.post(event);
    }

    @Override
    public void post(final @NotNull E event) {
        requireNotification(event);
        this.publishEvent(event, BROADCAST_KEY, this.buildHeaders(event));
    }

    public void postToServer(final @NotNull E event, final @NotNull String targetInstance) {
        requireNotification(event);
        final Map<String, Object> headers = this.buildHeaders(event);
        headers.put("x-target-instance", targetInstance);
        this.publishEvent(event, targetInstance, headers);
    }

    public void postToGroup(final @NotNull E event, final @NotNull String groupName) {
        requireNotification(event);
        this.publishEvent(event, groupName, this.buildHeaders(event));
    }

    private static void requireNotification(final @NotNull RabbitEvent event) {
        if (event instanceof RPCEvent<?>) {
            throw new IllegalArgumentException("RPC events must be sent with postToServerAndWaitForResponse");
        }
    }


    /**
     * Posts an event to a specific server and waits for a typed response.
     * Uses a default timeout of 10 seconds.
     * Requires {@link #startListening(String)} to have been called so the
     * reply consumer is active.
     *
     * @param <R>            The response type
     * @param <G>            The event type (must implement RPCEvent)
     * @param event          The request event
     * @param targetInstance The instance to send the request to
     * @return A CompletableFuture that completes with the response or an exception if the request fails or times out
     * @see #postToServerAndWaitForResponse(RabbitEvent, String, int)
     */
    public <R, G extends RabbitEvent & RPCEvent<R>> CompletableFuture<R> postToServerAndWaitForResponse(
            final @NotNull G event,
            final @NotNull String targetInstance
    ) {
        return this.postToServerAndWaitForResponse(event, targetInstance, 10_000);
    }

    /**
     * Posts an event to a specific server and waits for a typed response.
     * Requires {@link #startListening(String)} to have been called so the
     * reply consumer is active.
     *
     * @param <R>            The response type
     * @param <G>            The event type (must implement RPCEvent)
     * @param event          The request event
     * @param targetInstance The instance to send the request to
     * @param timeoutMillis Timeout in milliseconds for the response

     * @return A CompletableFuture that completes with the response or an exception if the request fails or times out
     */
    public <R, G extends RabbitEvent & RPCEvent<R>> CompletableFuture<R> postToServerAndWaitForResponse(
            final @NotNull G event,
            final @NotNull String targetInstance,
            final int timeoutMillis
    ) {
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be positive");
        }

        final String correlationId = UUID.randomUUID().toString();
        final CompletableFuture<R> future = new CompletableFuture<>();
        final PendingRPC<R> pending = new PendingRPC<>(future, Objects.requireNonNull(event.getResponseType()));

        final Map<String, Object> headers = this.buildHeaders(event);
        headers.put("x-target-instance", targetInstance);

        this.pendingRequests.put(correlationId, pending);
        // Clean up on response, timeout, cancellation or publish failure.
        future.whenComplete((response, error) -> this.pendingRequests.remove(correlationId, pending));

        try {
            synchronized (this.channel) {
                this.channel.basicPublish(
                        this.exchangeName,
                        targetInstance,
                        new AMQP.BasicProperties.Builder()
                                .contentType("application/json")
                                .headers(headers)
                                .replyTo(REPLY_TO)
                                .correlationId(correlationId)
                                .build(),
                        this.gson.toJson(event, event.getClass()).getBytes(StandardCharsets.UTF_8)
                );
            }
        } catch (Exception e) {
            future.completeExceptionally(e);
        }

        return future.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    /**
     * Starts consuming messages from the specified queue AND sets up the
     * RPC reply consumer on the direct-reply-to pseudo-queue.
     */
    public void startListening(final @NotNull String queueName) throws IOException {
        // RPC reply consumer (auto-ack)
        this.channel.basicConsume(REPLY_TO, true, (tag, delivery) -> {
            final String correlationId = delivery.getProperties().getCorrelationId();
            final PendingRPC<?> pending = this.pendingRequests.remove(correlationId);
            if (pending != null) {
                try {
                    final String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    final Map<String, Object> replyHeaders = delivery.getProperties().getHeaders();
                    if (replyHeaders != null && Boolean.TRUE.equals(replyHeaders.get(RPC_ERROR_HEADER))) {
                        pending.completeExceptionally(new RemoteRPCException(this.gson.fromJson(json, String.class)));
                    } else {
                        final Object response = this.gson.fromJson(json, pending.responseClass);
                        pending.complete(response);
                    }
                } catch (Exception e) {
                    pending.completeExceptionally(e);
                }
            }
        }, tag -> {});

        // Main event consumer (manual ack)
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

    private void handleIncomingMessage(
            final @NotNull Delivery delivery,
            final long deliveryTag
    ) {
        final Map<String, Object> headers = delivery.getProperties().getHeaders();
        if (headers == null) {
            this.safeNack(deliveryTag);
            return;
        }

        // Skip self-originated broadcasts
        final Object sourceInstance = headers.get("x-source-instance");
        if (sourceInstance != null && this.instanceId.equals(sourceInstance.toString())) {
            this.safeAck(deliveryTag);
            return;
        }

        // Extract event type
        final Object eventTypeObj = headers.get("x-event-type");
        if (eventTypeObj == null || eventTypeObj.toString().isEmpty()) {
            this.safeNack(deliveryTag);
            return;
        }

        final String eventType = eventTypeObj.toString();
        final String messageBody = new String(delivery.getBody(), StandardCharsets.UTF_8);

        // Deserialize
        final E event;
        try {
            if (this.eventDeserializers.containsKey(eventType)) {
                event = this.eventDeserializers.get(eventType).apply(messageBody);
                if (event == null) {
                    this.safeNack(deliveryTag);
                    return;
                }
            } else {
                final Class<?> eventClass = Class.forName(eventType);
                @SuppressWarnings("unchecked")
                final E cast = (E) this.gson.fromJson(messageBody, eventClass);
                event = cast;
            }
        } catch (Exception e) {
            System.err.println("Failed to deserialize event: " + eventType);
            e.printStackTrace();
            this.safeNack(deliveryTag);
            return;
        }

        // Request/notification behavior must match the wire metadata.
        final String replyTo = delivery.getProperties().getReplyTo();
        final String correlationId = delivery.getProperties().getCorrelationId();
        final boolean isRpcEvent = event instanceof RPCEvent<?>;
        final boolean hasReplyTo = replyTo != null && !replyTo.isBlank();
        final boolean hasCorrelationId = correlationId != null && !correlationId.isBlank();

        if (isRpcEvent && hasReplyTo && hasCorrelationId) {
            this.handleRpcRequest(event, replyTo, correlationId, deliveryTag);
        } else if (isRpcEvent || hasReplyTo || hasCorrelationId) {
            System.err.println("RPC metadata does not match event type: " + eventType);
            this.safeNack(deliveryTag);
        } else {
            if (this.localEventBus != null) {
                this.localEventBus.post(event);
            }
            this.safeAck(deliveryTag);
        }
    }

    @SuppressWarnings("unchecked")
    protected void handleRpcRequest(
            final @NotNull E event,
            final @NotNull String replyTo,
            final @NotNull String correlationId,
            final long deliveryTag
    ) {
        if (this.eventRegistry == null) {
            this.replyWithFailure(new IllegalStateException("No event registry available"), replyTo, correlationId, deliveryTag);
            return;
        }

        final Class<? extends E> eventType = (Class<? extends E>) event.getClass();
        final List<EventSubscription<? super E, ?>> subscriptions = (List<EventSubscription<? super E, ?>>)
                ((EventRegistry) this.eventRegistry).subscriptions(eventType);

        if (subscriptions.size() != 1 || !(subscriptions.getFirst().subscriber() instanceof RPCEventSubscriber<?>)) {
            this.replyWithFailure(
                    new IllegalStateException("Expected exactly one RPC subscriber for " + eventType.getName()
                            + ", found " + subscriptions.size()),
                    replyTo, correlationId, deliveryTag
            );
            return;
        }

        try {
            final RPCEventSubscriber<RPCEvent<?>> subscriber =
                    (RPCEventSubscriber<RPCEvent<?>>) subscriptions.getFirst().subscriber();
            final CompletableFuture<RPCResponse<?>> responseFuture = subscriber.onEvent((RPCEvent<?>) event);
            if (responseFuture == null) {
                throw new IllegalStateException("RPC subscriber returned a null future for " + eventType.getName());
            }

            responseFuture.whenComplete((response, error) -> {
                if (error != null) {
                    this.replyWithFailure(error, replyTo, correlationId, deliveryTag);
                    return;
                }
                if (response == null || !eventType.equals(response.getEventType())) {
                    this.replyWithFailure(
                            new IllegalStateException("Invalid RPC response for " + eventType.getName()),
                            replyTo, correlationId, deliveryTag
                    );
                    return;
                }

                try {
                    this.sendRpcResponse(response.getResponse(), replyTo, correlationId);
                    this.safeAck(deliveryTag);
                } catch (Throwable e) {
                    System.err.println("Failed to send RPC response for " + eventType.getName());
                    e.printStackTrace();
                    this.safeNack(deliveryTag);
                }
            });
        } catch (Throwable e) {
            this.replyWithFailure(e, replyTo, correlationId, deliveryTag);
        }
    }

    private void replyWithFailure(
            final @NotNull Throwable cause,
            final @NotNull String replyTo,
            final @NotNull String correlationId,
            final long deliveryTag
    ) {
        final Throwable error = cause instanceof CompletionException && cause.getCause() != null
                ? cause.getCause() : cause;
        System.err.println("RPC request failed: " + correlationId);
        error.printStackTrace();
        try {
            final String message = error.getClass().getSimpleName()
                    + (error.getMessage() == null ? "" : ": " + error.getMessage());
            this.publishRpcReply(this.gson.toJson(message), replyTo, correlationId,
                    Map.of(RPC_ERROR_HEADER, true));
            this.safeAck(deliveryTag);
        } catch (Throwable e) {
            System.err.println("Failed to send RPC error response: " + correlationId);
            e.printStackTrace();
            this.safeNack(deliveryTag);
        }
    }

    protected void sendRpcResponse(
            final @Nullable Object result,
            final @NotNull String replyTo,
            final @NotNull String correlationId
    ) {
        this.publishRpcReply(this.gson.toJson(result), replyTo, correlationId, Map.of());
    }

    private void publishRpcReply(
            final @NotNull String json,
            final @NotNull String replyTo,
            final @NotNull String correlationId,
            final @NotNull Map<String, Object> headers
    ) {
        final AMQP.BasicProperties.Builder properties = new AMQP.BasicProperties.Builder()
                .correlationId(correlationId)
                .contentType("application/json");
        if (!headers.isEmpty()) {
            properties.headers(headers);
        }
        try {
            synchronized (this.channel) {
                this.channel.basicPublish(
                        "",
                        replyTo,
                        properties.build(),
                        json.getBytes(StandardCharsets.UTF_8)
                );
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to publish RPC reply", e);
        }
    }

    private void publishEvent(
            final @NotNull E event,
            final @NotNull String routingKey,
            final @NotNull Map<String, Object> headers
    ) {
        try {
            final String json = this.gson.toJson(event, event.getClass());
            synchronized (this.channel) {
                this.channel.basicPublish(
                        this.exchangeName,
                        routingKey,
                        new AMQP.BasicProperties.Builder()
                                .contentType("application/json")
                                .headers(headers)
                                .build(),
                        json.getBytes(StandardCharsets.UTF_8)
                );
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to publish event", e);
        }
    }

    private Map<String, Object> buildHeaders(final @NotNull RabbitEvent event) {
        final Map<String, Object> headers = new HashMap<>();
        headers.put("x-event-type", event.getEventId());
        headers.put("x-source-instance", this.instanceId);
        return headers;
    }

    private void safeAck(final long deliveryTag) {
        try {
            synchronized (this.channel) {
                if (this.channel.isOpen()) this.channel.basicAck(deliveryTag, false);
            }
        } catch (IOException e) {
            System.err.println("Failed to ACK message " + deliveryTag);
            e.printStackTrace();
        }
    }

    private void safeNack(final long deliveryTag) {
        try {
            synchronized (this.channel) {
                if (this.channel.isOpen()) this.channel.basicNack(deliveryTag, false, false);
            }
        } catch (IOException e) {
            System.err.println("Failed to NACK message " + deliveryTag);
            e.printStackTrace();
        }
    }

    private record PendingRPC<T>(CompletableFuture<T> future, Type responseClass) {

        @SuppressWarnings("unchecked")
            void complete(Object result) {
                future.complete((T) result);
            }

            void completeExceptionally(Throwable ex) {
                future.completeExceptionally(ex);
            }
        }
}