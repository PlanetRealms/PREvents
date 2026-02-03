package gg.mylittleplanet.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import gg.mylittleplanet.event.bus.EventBus;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * This manager handles RPCs between instances, using
 * RabbitMQ's Direct Reply-To feature.
 * @param <E> The base type of RabbitEvents handled by this manager.
 */
public class RabbitRPCManager<E extends RabbitEvent> {
    private static final String replyTo = "amq.rabbitmq.reply-to";

    private final RabbitManager rabbitManager;
    private final String exchangeName;
    private final Gson gson;
    private final EventBus<E> eventBus;
    private final String instanceId;
    private final Map<String, PendingRPC<?>> pendingRequests = new ConcurrentHashMap<>();

    private final Channel rpcChannel;

    /**
     * Initializes the RPC Manager and establishes a dedicated channel.
     */
    public RabbitRPCManager(@NotNull RabbitManager rabbitManager,
                            @NotNull String exchangeName,
                            @NotNull Gson gson,
                            @NotNull EventBus<E> eventBus,
                            @NotNull String instanceId) {
        this.rabbitManager = rabbitManager;
        this.instanceId = instanceId;
        this.gson = gson;
        this.eventBus = eventBus;
        this.exchangeName = exchangeName;

        try {
            this.rpcChannel = rabbitManager.createChannel();
        } catch (IOException e) {
            throw new RuntimeException("Failed to initialize RabbitMQ connection or channel", e);
        }
    }

    /**
     * Declares and binds a queue for this RPC manager, and creates a listener.
     */
    public void startListening() throws IOException {
        final String queueName = this.instanceId + ".rpc";
        this.rabbitManager.declareAndBindEphemeralQueue(queueName, this.exchangeName, this.instanceId);
        this.rpcChannel.basicConsume(replyTo, true, (tag, delivery) -> {
            String correlationId = delivery.getProperties().getCorrelationId();
            PendingRPC<?> pending = this.pendingRequests.remove(correlationId);

            if (pending != null) {
                String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
                Object response = this.gson.fromJson(json, pending.responseClass());

                ((CompletableFuture<Object>) pending.future()).complete(response);
            }
        }, tag -> {});

        final RabbitListener<E> rpcListener = new RabbitListener<>(
                this.rpcChannel,
                this.gson,
                this.eventBus,
                this.instanceId
        );

        rpcListener.startListening(queueName);
    }

    /**
     * Dispatches a request to a remote instance and returns a future for the result.
     * <p>
     * The method attaches a unique {@code correlationId} to the message properties.
     * When a response arrives with the same ID, the returned future is completed.
     * @param <T>            The expected type of the response event.
     * @param event          The request event to send.
     * @param targetInstance The ID of the server that should process this request.
     * @param responseType   The class of the expected response for deserialization.
     * @return A CompletableFuture that resolves with the response,
     * or fails if the target doesn't reply within 15 seconds.
     */
    public <T extends RabbitEvent> CompletableFuture<T> call(
            final @NotNull E event,
            final @NotNull String targetInstance,
            final @NotNull Class<T> responseType) {
        final String correlationId = UUID.randomUUID().toString();
        final CompletableFuture<T> future = new CompletableFuture<>();

        this.pendingRequests.put(correlationId, new PendingRPC<>(future, responseType));

        final Map<String, Object> headers = this.buildBaseHeaders(event);
        headers.put("x-target-instance", targetInstance);

        try {
            this.rpcChannel.basicPublish(
                    this.exchangeName,
                    targetInstance,
                    new AMQP.BasicProperties.Builder()
                            .contentType("application/json")
                            .headers(headers)
                            .replyTo("amq.rabbitmq.reply-to")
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

    /**
     * Builds the base headers that are included with every published message.
     *
     * @param event The event being published
     * @return A mutable map containing the base headers
     */
    private Map<String, Object> buildBaseHeaders(final @NotNull E event) {
        final Map<String, Object> headers = new HashMap<>();
        headers.put("x-event-type", event.getEventId());
        headers.put("x-source-instance", this.instanceId);
        return headers;
    }

    public record PendingRPC<T>(CompletableFuture<T> future, Class<T> responseClass) {}
}