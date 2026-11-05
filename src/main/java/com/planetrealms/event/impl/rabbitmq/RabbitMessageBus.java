package com.planetrealms.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.planetrealms.event.bus.EventBus;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCRequest;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCRequestHandler;
import com.planetrealms.event.impl.rabbitmq.rpc.RemoteRequestException;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.LongString;
import lombok.Getter;
import org.jetbrains.annotations.NotNullByDefault;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Generic RabbitMQ transport for notifications and single-recipient requests.
 * It is not an in-process EventBus: use EventBus for local dispatch, and this class
 * for transport. Application routing rules should be enforced by a typed facade.
 */
@NotNullByDefault
public final class RabbitMessageBus<E extends RabbitMessage> {

    public static final String BROADCAST_KEY = "broadcast";
    private static final String REPLY_TO = "amq.rabbitmq.reply-to";
    private static final String ERROR_HEADER = "x-rpc-error";
    private static final int DEFAULT_TIMEOUT_MILLIS = 10_000;

    private final Class<E> messageType;
    private final String exchangeName;
    private final Gson gson;
    private final Channel channel;
    @Getter
    private final String instanceId;
    private final @Nullable EventBus<? super E> notificationBus;
    private final Map<String, Function<String, ? extends E>> deserializers = new ConcurrentHashMap<>();
    private final Map<Class<?>, RequestInvoker> requestHandlers = new ConcurrentHashMap<>();
    private final Map<String, PendingRequest<?>> pendingRequests = new ConcurrentHashMap<>();

    public RabbitMessageBus(
            final Class<E> messageType,
            final String exchangeName,
            final Gson gson,
            final Channel channel,
            final String instanceId,
            final @Nullable EventBus<? super E> notificationBus
    ) {
        this.messageType = Objects.requireNonNull(messageType);
        this.exchangeName = Objects.requireNonNull(exchangeName);
        this.gson = Objects.requireNonNull(gson);
        this.channel = Objects.requireNonNull(channel);
        this.instanceId = Objects.requireNonNull(instanceId);
        this.notificationBus = notificationBus;
    }

    public RabbitMessageBus(
            final Class<E> messageType,
            final String exchangeName,
            final Gson gson,
            final Channel channel,
            final String instanceId
    ) {
        this(messageType, exchangeName, gson, channel, instanceId, null);
    }

    /** Registers a custom decoder for the stable wire message type. */
    public void registerDeserializer(
            final String messageId,
            final Function<String, ? extends E> deserializer
    ) {
        if (this.deserializers.putIfAbsent(messageId, deserializer) != null) {
            throw new IllegalStateException("Deserializer already registered: " + messageId);
        }
    }

    /**
     * Registers exactly one handler for a concrete request type.
     * Matching is exact, to avoid accidentally handling a request with the wrong contract.
     */
    public <R, Q extends RPCRequest<R>> void registerRequestHandler(
            final Class<Q> requestType,
            final RPCRequestHandler<Q, R> handler
    ) {
        if (!this.messageType.isAssignableFrom(requestType)) {
            throw new IllegalArgumentException("Request is not a " + this.messageType.getName());
        }
        if (this.requestHandlers.putIfAbsent(requestType, request -> handler.handle(requestType.cast(request))) != null) {
            throw new IllegalStateException("Request handler already registered: " + requestType.getName());
        }
    }

    /** Broadcast a notification to all instances bound to this exchange. */
    public void broadcast(final E notification) {
        this.requireNotification(notification);
        this.publish(notification, BROADCAST_KEY, null);
    }

    /** Send one notification to a specific instance. */
    public void send(final E notification, final String targetInstance) {
        this.requireNotification(notification);
        this.publish(notification, targetInstance, targetInstance);
    }

    /** Send a notification to a routing group. Requests cannot target groups. */
    public void sendToGroup(final E notification, final String groupName) {
        this.requireNotification(notification);
        this.publish(notification, groupName, null);
    }

    /**
     * Send a request to exactly one instance and await its typed response.
     * Timeout and cancellation remove the pending request from memory.
     */
    public <R> CompletableFuture<R> request(
            final RPCRequest<R> request,
            final String targetInstance
    ) {
        return this.request(request, targetInstance, DEFAULT_TIMEOUT_MILLIS);
    }

    public <R> CompletableFuture<R> request(
            final RPCRequest<R> request,
            final String targetInstance,
            final int timeoutMillis
    ) {
        if (!this.messageType.isInstance(request)) {
            throw new IllegalArgumentException("Request is not a " + this.messageType.getName());
        }
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be positive");
        }
        final Type responseType = Objects.requireNonNull(request.getResponseType(), "responseType");
        final String correlationId = UUID.randomUUID().toString();
        final CompletableFuture<R> result = new CompletableFuture<>();
        final PendingRequest<R> pending = new PendingRequest<>(result, responseType);
        final Map<String, Object> headers = this.headers(request, targetInstance);

        this.pendingRequests.put(correlationId, pending);
        result.whenComplete((_, _) -> this.pendingRequests.remove(correlationId, pending));

        try {
            final byte[] json = this.gson.toJson(request, request.getClass()).getBytes(StandardCharsets.UTF_8);
            synchronized (this.channel) {
                this.channel.basicPublish(
                        this.exchangeName, targetInstance,
                        new AMQP.BasicProperties.Builder()
                                .contentType("application/json")
                                .headers(headers)
                                .replyTo(REPLY_TO)
                                .correlationId(correlationId)
                                .build(),
                        json
                );
            }
        } catch (Exception e) {
            result.completeExceptionally(e);
        }
        return result.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    /** Start the message and direct-reply-to consumers on this channel. */
    public void startListening(final String queueName) throws IOException {
        synchronized (this.channel) {
            this.channel.basicConsume(REPLY_TO, true, (_, delivery) -> this.acceptReply(delivery), _ -> { });
            this.channel.basicConsume(queueName, false, (_, delivery) -> {
                final long deliveryTag = delivery.getEnvelope().getDeliveryTag();
                try {
                    this.acceptMessage(delivery, deliveryTag);
                } catch (Throwable error) {
                    System.err.println("Failed to process RabbitMQ delivery " + deliveryTag);
                    error.printStackTrace();
                    this.nack(deliveryTag);
                }
            }, _ -> { });
        }
    }

    private void acceptReply(final Delivery delivery) {
        final String correlationId = delivery.getProperties().getCorrelationId();
        if (correlationId == null) {
            return;
        }
        final PendingRequest<?> pending = this.pendingRequests.remove(correlationId);
        if (pending == null) {
            return; // Already timed out or cancelled.
        }

        try {
            final String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
            final Map<String, Object> headers = delivery.getProperties().getHeaders();
            if (headers != null && Boolean.TRUE.equals(headers.get(ERROR_HEADER))) {
                pending.fail(new RemoteRequestException(this.gson.fromJson(json, String.class)));
            } else {
                pending.complete(this.gson.fromJson(json, pending.responseType()));
            }
        } catch (Throwable error) {
            pending.fail(error);
        }
    }

    private void acceptMessage(final Delivery delivery, final long deliveryTag) {
        final Map<String, Object> headers = delivery.getProperties().getHeaders();
        if (headers == null) {
            this.nack(deliveryTag);
            return;
        }
        if (this.instanceId.equals(readStringHeader(headers.get("x-source-instance")))) {
            this.ack(deliveryTag);
            return;
        }

        final String id = readStringHeader(headers.get("x-message-type"));
        if (id == null || id.isBlank()) {
            System.err.println("Missing or invalid RabbitMQ x-message-type header");
            this.nack(deliveryTag);
            return;
        }

        final E message;
        try {
            final String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
            final Function<String, ? extends E> decoder = this.deserializers.get(id);
            if (decoder != null) {
                message = decoder.apply(json);
            } else {
                final Class<?> clazz = Class.forName(id);
                if (!this.messageType.isAssignableFrom(clazz)) {
                    throw new IllegalArgumentException("Unexpected message class: " + id);
                }
                message = this.messageType.cast(this.gson.fromJson(json, clazz));
            }
            if (!this.messageType.isInstance(message)) {
                throw new IllegalArgumentException("Deserializer returned unexpected message type: " + id);
            }
        } catch (Throwable error) {
            System.err.println("Failed to deserialize RabbitMQ message " + id);
            error.printStackTrace();
            this.nack(deliveryTag);
            return;
        }

        final String replyTo = delivery.getProperties().getReplyTo();
        final String correlationId = delivery.getProperties().getCorrelationId();
        final boolean hasReplyTo = replyTo != null && !replyTo.isBlank();
        final boolean hasCorrelationId = correlationId != null && !correlationId.isBlank();

        if (message instanceof RPCRequest<?> request && hasReplyTo && hasCorrelationId) {
            this.handleRequest(request, replyTo, correlationId, deliveryTag);
        } else if (message instanceof RPCRequest<?> || hasReplyTo || hasCorrelationId) {
            System.err.println("Request metadata does not match message type: " + id);
            this.nack(deliveryTag);
        } else if (this.notificationBus == null) {
            System.err.println("No notification bus configured for message: " + id);
            this.nack(deliveryTag);
        } else {
            this.notificationBus.post(message);
            this.ack(deliveryTag);
        }
    }

    private void handleRequest(
            final RPCRequest<?> request,
            final String replyTo,
            final String correlationId,
            final long deliveryTag
    ) {
        final RequestInvoker handler = this.requestHandlers.get(request.getClass());
        if (handler == null) {
            this.replyWithError(
                    new IllegalStateException("No request handler registered for " + request.getClass().getName()),
                    replyTo, correlationId, deliveryTag
            );
            return;
        }

        try {
            final CompletionStage<?> response = Objects.requireNonNull(handler.invoke(request),
                    "Request handler returned a null future");
            response.whenComplete((value, failure) -> {
                if (failure != null) {
                    this.replyWithError(failure, replyTo, correlationId, deliveryTag);
                    return;
                }
                try {
                    this.publishReply(this.gson.toJson(value), replyTo, correlationId, false);
                    this.ack(deliveryTag);
                } catch (Throwable error) {
                    System.err.println("Failed to send RPC response for " + correlationId);
                    error.printStackTrace();
                    this.nack(deliveryTag);
                }
            });
        } catch (Throwable error) {
            this.replyWithError(error, replyTo, correlationId, deliveryTag);
        }
    }

    private void replyWithError(
            final Throwable failure,
            final String replyTo,
            final String correlationId,
            final long deliveryTag
    ) {
        final Throwable cause = failure instanceof CompletionException && failure.getCause() != null
                ? failure.getCause() : failure;
        System.err.println("Request failed for " + correlationId);
        cause.printStackTrace();
        try {
            final String detail = cause.getClass().getSimpleName()
                    + (cause.getMessage() == null ? "" : ": " + cause.getMessage());
            this.publishReply(this.gson.toJson(detail), replyTo, correlationId, true);
            this.ack(deliveryTag);
        } catch (Throwable error) {
            System.err.println("Failed to send error reply for " + correlationId);
            error.printStackTrace();
            this.nack(deliveryTag);
        }
    }

    private void publishReply(
            final String json,
            final String replyTo,
            final String correlationId,
            final boolean failed
    ) {
        final AMQP.BasicProperties.Builder properties = new AMQP.BasicProperties.Builder()
                .contentType("application/json")
                .correlationId(correlationId);
        if (failed) {
            properties.headers(Map.of(ERROR_HEADER, true));
        }

        try {
            synchronized (this.channel) {
                this.channel.basicPublish(
                        "", replyTo, properties.build(), json.getBytes(StandardCharsets.UTF_8)
                );
            }
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to send request reply", error);
        }
    }

    private void publish(final E notification, final String routingKey, final @Nullable String targetInstance) {
        final Map<String, Object> headers = this.headers(notification, targetInstance);
        try {
            final byte[] json = this.gson.toJson(notification, notification.getClass()).getBytes(StandardCharsets.UTF_8);
            synchronized (this.channel) {
                this.channel.basicPublish(
                        this.exchangeName, routingKey,
                        new AMQP.BasicProperties.Builder()
                                .contentType("application/json")
                                .headers(headers)
                                .build(), json
                );
            }
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to send RabbitMQ notification", error);
        }
    }

    private void requireNotification(final E message) {
        if (message instanceof RPCRequest<?>) {
            throw new IllegalArgumentException("Requests must use request(), not notification methods");
        }
    }

    /**
     * AMQP string table values are delivered by RabbitMQ's Java client as LongString,
     * even when the publisher originally supplied a Java String. Both representations
     * are supported so the wire format survives a broker round trip.
     */
    private static @Nullable String readStringHeader(final @Nullable Object value) {
        if (value instanceof String text) {
            return text;
        }
        if (value instanceof LongString text) {
            return new String(text.getBytes(), StandardCharsets.UTF_8);
        }
        return null;
    }

    private Map<String, Object> headers(final RabbitMessage message, final @Nullable String targetInstance) {
        final Map<String, Object> headers = new HashMap<>();
        headers.put("x-message-type", Objects.requireNonNull(message.getMessageType()));
        headers.put("x-source-instance", this.instanceId);
        if (targetInstance != null) {
            headers.put("x-target-instance", targetInstance);
        }
        return headers;
    }

    private void ack(final long deliveryTag) {
        try {
            synchronized (this.channel) {
                if (this.channel.isOpen()) {
                    this.channel.basicAck(deliveryTag, false);
                }
            }
        } catch (IOException error) {
            System.err.println("Failed to acknowledge message " + deliveryTag);
            error.printStackTrace();
        }
    }

    private void nack(final long deliveryTag) {
        try {
            synchronized (this.channel) {
                if (this.channel.isOpen()) {
                    this.channel.basicNack(deliveryTag, false, false);
                }
            }
        } catch (IOException error) {
            System.err.println("Failed to reject message " + deliveryTag);
            error.printStackTrace();
        }
    }

    @FunctionalInterface
    private interface RequestInvoker {
        CompletionStage<?> invoke(RPCRequest<?> request) throws Throwable;
    }

    private record PendingRequest<R>(CompletableFuture<R> future, Type responseType) {
        @SuppressWarnings("unchecked")
        void complete(final Object response) {
            this.future.complete((R) response);
        }

        void fail(final Throwable error) {
            this.future.completeExceptionally(error);
        }
    }
}
