package gg.mylittleplanet.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Delivery;
import gg.mylittleplanet.event.EventSubscription;
import gg.mylittleplanet.event.bus.EventBus;
import gg.mylittleplanet.event.impl.rabbitmq.rpc.RPCEvent;
import gg.mylittleplanet.event.impl.rabbitmq.rpc.RPCEventSubscriber;
import gg.mylittleplanet.event.registry.EventRegistry;
import lombok.Getter;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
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
        this.publishEvent(event, BROADCAST_KEY, this.buildHeaders(event));
    }

    public void postToServer(final @NotNull E event, final @NotNull String targetInstance) {
        final Map<String, Object> headers = this.buildHeaders(event);
        headers.put("x-target-instance", targetInstance);
        this.publishEvent(event, targetInstance, headers);
    }

    public void postToGroup(final @NotNull E event, final @NotNull String groupName) {
        this.publishEvent(event, groupName, this.buildHeaders(event));
    }


    /**
     * Posts an event to a specific server and waits for a typed response.
     * Uses a default timeout of 15 seconds.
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
        final String correlationId = UUID.randomUUID().toString();
        final CompletableFuture<R> future = new CompletableFuture<>();

        this.pendingRequests.put(correlationId, new PendingRPC<>(future, event.getResponseType()));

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
                    this.gson.toJson(event, event.getClass()).getBytes(StandardCharsets.UTF_8)
            );
        } catch (IOException e) {
            this.pendingRequests.remove(correlationId);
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
                    final Object response = this.gson.fromJson(json, pending.responseClass);
                    pending.complete(response);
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

        // Check if this is an RPC request that needs a response
        final String replyTo = delivery.getProperties().getReplyTo();
        final String correlationId = delivery.getProperties().getCorrelationId();
        final boolean isRpcRequest = replyTo != null && correlationId != null;

        if (isRpcRequest) {
            // For RPC: post to local bus, get result, send response back
            // You can implement this via a dedicated RPC handler interface:
            this.handleRpcRequest(event, replyTo, correlationId, deliveryTag);
        } else {
            // Fire-and-forget: dispatch to local event bus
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
        final Class<? extends E> eventType = (Class<? extends E>) event.getClass();
        final List<EventSubscription<? super E, ?>> subscriptions = (List<EventSubscription<? super E, ?>>)
                ((EventRegistry) this.eventRegistry).subscriptions(eventType);
        if (subscriptions.isEmpty()) {
            this.safeNack(deliveryTag);
            return;
        }

        final EventSubscription<E, RPCEventSubscriber<? super E>> subscription = (EventSubscription<E, RPCEventSubscriber<? super E>>) subscriptions.getFirst();
        try {
            subscription.subscriber().onEvent(event)
                    .thenAccept(result -> {
                        if (result == null) {
                            System.err.println("RPC handler returned null for event type: " + eventType.getName());
                            return;
                        }
                        this.sendRpcResponse(result.getResponse(), replyTo, correlationId);
                        this.safeAck(deliveryTag);
                    })
                    .exceptionally(ex -> {
                        System.err.println("Failed to handle rpc request: " + correlationId);
                        ex.printStackTrace();
                        this.safeNack(deliveryTag);
                        return null;
                    });
        } catch (Throwable e) {
            System.err.println("Failed to handle RPC request for event type: " + eventType.getName());
            e.printStackTrace();
            this.safeNack(deliveryTag);
        }
    }

    protected void sendRpcResponse(
            final @Nullable Object result,
            final @NotNull String replyTo,
            final @NotNull String correlationId
    ) {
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

    private void publishEvent(
            final @NotNull E event,
            final @NotNull String routingKey,
            final @NotNull Map<String, Object> headers
    ) {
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

    private Map<String, Object> buildHeaders(final @NotNull RabbitEvent event) {
        final Map<String, Object> headers = new HashMap<>();
        headers.put("x-event-type", event.getEventId());
        headers.put("x-source-instance", this.instanceId);
        return headers;
    }

    private void safeAck(final long deliveryTag) {
        try {
            if (this.channel.isOpen()) this.channel.basicAck(deliveryTag, false);
        } catch (IOException e) {
            System.err.println("Failed to ACK message " + deliveryTag);
            e.printStackTrace();
        }
    }

    private void safeNack(final long deliveryTag) {
        try {
            if (this.channel.isOpen()) this.channel.basicNack(deliveryTag, false, false);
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