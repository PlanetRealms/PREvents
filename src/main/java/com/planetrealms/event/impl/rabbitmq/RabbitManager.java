package com.planetrealms.event.impl.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import lombok.Getter;
import org.jetbrains.annotations.NotNullByDefault;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.UnknownNullability;

import java.io.IOException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;

/**
 * Manages RabbitMQ connections, channels, and queues.
 */
@NotNullByDefault
public final class RabbitManager {
    @UnknownNullability
    private Connection connection;
    @Getter
    @UnknownNullability
    private Channel channel;
    private final ConnectionFactory factory;
    private final @Nullable Runnable shutdownCallback;

    private final Set<Channel> channels = new HashSet<>();

    /**
     * Sets parameters for the RabbitMQ factory.
     */
    public RabbitManager(String user,
                         String password,
                         String ip,
                         Integer port,
                         @Nullable Runnable shutdownCallback) {
        this.shutdownCallback = shutdownCallback;
        this.factory = new ConnectionFactory();
        this.factory.setUsername(user);
        this.factory.setPassword(password);
        this.factory.setHost(ip);
        this.factory.setPort(port);
    }

    public void initializeConnection() {
        try {
            this.connection = factory.newConnection();
            this.channel = this.createChannel();
        } catch (IOException | TimeoutException e) {
            throw new RuntimeException("Failed to initialize RabbitMQ connection or channel", e);
        }
    }

    /**
     * Create a channel and adds it to the channel pool.
     * You don't need to close the channels yourself,
     * just call the shutdown function of this manager.
     *
     * @return New channel instance
     * @throws IOException when the channel could not be created
     */
    public Channel createChannel() throws IOException {
        final Channel channel = this.connection.createChannel();
        this.channels.add(channel);
        channel.addShutdownListener(_ -> {
            if (shutdownCallback != null)
                shutdownCallback.run();
        });

        return channel;
    }

    /**
     * Declares a topic exchange and binds an ephemeral queue with the specified routing patterns.
     * <p>
     * The queue will receive messages matching any of the provided routing keys.
     * Common patterns:
     * <ul>
     *   <li>{@code broadcast} — receive all broadcast messages</li>
     *   <li>{@code <instanceId>} — receive messages targeted at this specific instance</li>
     *   <li>{@code <groupName>} — receive messages targeted at a server group</li>
     * </ul>
     *
     * @param queueName    The name of the queue to declare
     * @param exchangeName The name of the exchange to declare and bind to
     * @param timeToLive   How long should the message be retained for?
     * @param routingKeys  The routing keys to bind the queue with
     */
    public void declareAndBindEphemeralQueue(String queueName,
                                             String exchangeName,
                                             long timeToLive,
                                             String... routingKeys) {
        try {
            final Map<String, Object> args = Map.of(
                    "x-message-ttl", timeToLive
            );

            channel.exchangeDeclare(exchangeName, "topic", false, true, null);
            channel.queueDeclare(queueName, false, true, true, args);

            for (final String routingKey : routingKeys)
                channel.queueBind(queueName, exchangeName, routingKey);
        } catch (IOException e) {
            throw new RuntimeException("Failed to declare or bind queue", e);
        }
    }

    /**
     * Close all connections, channels
     * and set {@link ConnectionFactory} to null
     */
    public void shutdown() throws IOException, TimeoutException {
        for (Channel channel : this.channels) {
            if (channel.isOpen())
                channel.close();
        }

        if (connection != null && connection.isOpen())
            connection.close();
    }
}