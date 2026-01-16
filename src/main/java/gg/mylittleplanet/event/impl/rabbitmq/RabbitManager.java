package gg.mylittleplanet.event.impl.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import lombok.Getter;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.util.concurrent.TimeoutException;

/**
 * Manages RabbitMQ connections, channels, and queues.
 */
public final class RabbitManager {
    private Connection connection;
    @Getter
    private Channel channel;
    private final ConnectionFactory factory;
    private final @Nullable Runnable shutdownCallback;

    /**
     * Sets parameters and creates new channel and queue.
     */
    public RabbitManager(@NotNull String user,
                         @NotNull String password,
                         @NotNull String ip,
                         @NotNull Integer port,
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
            this.channel = connection.createChannel();

            this.connection.addShutdownListener(cause -> {
                if (shutdownCallback != null)
                    shutdownCallback.run();
            });
            this.channel.addShutdownListener(cause -> {
                if (shutdownCallback != null)
                    shutdownCallback.run();
            });
        } catch (IOException | TimeoutException e) {
            throw new RuntimeException("Failed to initialize RabbitMQ connection or channel", e);
        }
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
     * @param routingKeys  The routing keys to bind the queue with
     */
    public void declareAndBindEphemeralQueue(@NotNull String queueName,
                                             @NotNull String exchangeName,
                                             @NotNull String @NotNull ... routingKeys) {
        try {
            channel.exchangeDeclare(exchangeName, "topic", false, true, null);
            channel.queueDeclare(queueName, false, true, true, null);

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
        if (channel != null && channel.isOpen())
            channel.close();
        if (connection != null && connection.isOpen())
            connection.close();
    }
}