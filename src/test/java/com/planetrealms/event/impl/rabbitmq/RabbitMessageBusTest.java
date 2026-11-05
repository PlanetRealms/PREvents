package com.planetrealms.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.planetrealms.event.EventSubscription;
import com.planetrealms.event.bus.EventBus;
import com.planetrealms.event.bus.SimpleEventBus;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCRequest;
import com.planetrealms.event.impl.rabbitmq.rpc.RemoteRequestException;
import com.planetrealms.event.registry.SimpleEventRegistry;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.LongString;
import org.jetbrains.annotations.NotNullByDefault;
import org.jetbrains.annotations.UnknownNullability;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Field;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@NotNullByDefault
class RabbitMessageBusTest {
    private final Gson gson = new Gson();
    private Channel channel;
    private RabbitMessageBus<RabbitMessage> bus;
    @UnknownNullability
    private DeliverCallback mainConsumer;
    @UnknownNullability
    private DeliverCallback replyConsumer;
    private AtomicInteger notifications;

    @BeforeEach
    void setUp() throws Exception {
        this.channel = mock(Channel.class);
        this.notifications = new AtomicInteger();
        when(channel.isOpen()).thenReturn(true);
        when(channel.basicConsume(
                anyString(),
                anyBoolean(),
                any(DeliverCallback.class),
                any(CancelCallback.class)
        )).thenAnswer(call -> {
            if (call.getArgument(1, Boolean.class)) {
                this.replyConsumer = call.getArgument(2);
            } else {
                this.mainConsumer = call.getArgument(2);
            }
            return "consumer";
        });

        final SimpleEventRegistry<RabbitMessage> registry = new SimpleEventRegistry<>(RabbitMessage.class);
        registry.subscribe(TestNotification.class, _ -> {
            notifications.incrementAndGet();
            return null;
        });
        final EventBus<RabbitMessage> local = new SimpleEventBus<>(registry, new EventBus.EventExceptionHandler() {
            @Override
            public <T> void eventExceptionCaught(
                    EventBus<? super T> eventBus, EventSubscription<? super T, ?> subscription,
                    T message, Throwable failure
            ) {
                fail(failure);
            }
        });

        bus = new RabbitMessageBus<>(RabbitMessage.class, "events", gson, channel, "receiver", local);
        bus.startListening("receiver.events");
    }

    @Test
    void notificationsAreDispatched() throws Exception {
        mainConsumer.handle("tag", this.delivery(new TestNotification(), false));
        assertEquals(1, notifications.get());
        verify(channel).basicAck(1L, false);
    }

    @Test
    void notificationsAreDispatchedWithAmqpLongStringHeaders() throws Exception {
        mainConsumer.handle("tag", this.delivery(new TestNotification(), false, true));
        assertEquals(1, notifications.get());
        verify(channel).basicAck(1L, false);
    }

    @Test
    void requestsAreDispatchedWithAmqpLongStringHeaders() throws Exception {
        bus.registerRequestHandler(
                TestRequest.class,
                _ -> CompletableFuture.completedFuture("ok")
        );

        mainConsumer.handle("tag", this.delivery(new TestRequest(), true, true));

        verify(channel).basicPublish(
                eq(""),
                eq("reply-queue"),
                any(AMQP.BasicProperties.class),
                any(byte[].class)
        );
        verify(channel).basicAck(1L, false);
    }

    @Test
    void requestsCannotUseNotificationMethods() {
        final TestRequest request = new TestRequest();
        assertThrows(IllegalArgumentException.class, () -> bus.broadcast(request));
        assertThrows(IllegalArgumentException.class, () -> bus.send(request, "target"));
        assertThrows(IllegalArgumentException.class, () -> bus.sendToGroup(request, "group"));
    }

    @Test
    void onlyOneHandlerIsAllowedPerRequestClass() {
        bus.registerRequestHandler(TestRequest.class, _ -> CompletableFuture.completedFuture("first"));
        assertThrows(
                IllegalStateException.class,
                () -> bus.registerRequestHandler(
                        TestRequest.class,
                        _ -> CompletableFuture.completedFuture("second")
                )
        );
    }

    @Test
    void handlerReturnsResponseDirectlyWithoutResponseWrapper() throws Exception {
        bus.registerRequestHandler(
                TestRequest.class,
                _ -> CompletableFuture.completedFuture("ok")
        );

        mainConsumer.handle("tag", this.delivery(new TestRequest(), true));

        final ArgumentCaptor<AMQP.BasicProperties> props = ArgumentCaptor.forClass(AMQP.BasicProperties.class);
        final ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);

        verify(channel).basicPublish(eq(""), eq("reply-queue"), props.capture(), body.capture());
        assertEquals("\"ok\"", new String(body.getValue(), StandardCharsets.UTF_8));
        assertNull(props.getValue().getHeaders());
        verify(channel).basicAck(1L, false);
    }

    @Test
    void missingHandlerReturnsExplicitFailure() throws Exception {
        mainConsumer.handle("tag", this.delivery(new TestRequest(), true));

        final ArgumentCaptor<AMQP.BasicProperties> props = ArgumentCaptor.forClass(AMQP.BasicProperties.class);
        verify(channel).basicPublish(eq(""), eq("reply-queue"), props.capture(), any(byte[].class));
        assertEquals(true, props.getValue().getHeaders().get("x-rpc-error"));
        verify(channel).basicAck(1L, false);
    }

    @Test
    void exceptionalHandlerReturnsExplicitFailure() throws Exception {
        bus.registerRequestHandler(
                TestRequest.class,
                _ -> CompletableFuture.failedFuture(new IllegalArgumentException("problem"))
        );

        mainConsumer.handle("tag", this.delivery(new TestRequest(), true));

        final ArgumentCaptor<AMQP.BasicProperties> props = ArgumentCaptor.forClass(AMQP.BasicProperties.class);
        final ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);

        verify(channel).basicPublish(eq(""), eq("reply-queue"), props.capture(), body.capture());
        assertEquals(true, props.getValue().getHeaders().get("x-rpc-error"));

        assertTrue(gson.fromJson(new String(body.getValue(), StandardCharsets.UTF_8), String.class).contains("problem"));
        verify(channel).basicAck(1L, false);
    }

    @Test
    void invalidRequestMetadataIsRejected() throws Exception {
        mainConsumer.handle("tag", this.delivery(new TestRequest(), false));
        verify(channel).basicNack(1L, false, false);
        verify(channel, never()).basicAck(1L, false);
    }

    @Test
    void notificationWithReplyMetadataIsRejected() throws Exception {
        mainConsumer.handle("tag", this.delivery(new TestNotification(), true));
        verify(channel).basicNack(1L, false, false);
        verify(channel, never()).basicAck(1L, false);
    }

    @Test
    void remoteFailureCompletesRequestExceptionally() throws Exception {
        final CompletableFuture<String> response = bus.request(new TestRequest(), "target");
        final ArgumentCaptor<AMQP.BasicProperties> props = ArgumentCaptor.forClass(AMQP.BasicProperties.class);
        verify(channel).basicPublish(eq("events"), eq("target"), props.capture(), any(byte[].class));

        final AMQP.BasicProperties reply = new AMQP.BasicProperties.Builder()
                .correlationId(props.getValue().getCorrelationId())
                .headers(Map.of("x-rpc-error", true))
                .build();
        replyConsumer.handle(
                "tag",
                new Delivery(
                        new Envelope(2L, false, "", ""),
                        reply,
                        gson.toJson("remote failed").getBytes(StandardCharsets.UTF_8)
                )
        );

        final CompletionException exception = assertThrows(CompletionException.class, response::join);
        assertInstanceOf(RemoteRequestException.class, exception.getCause());
        assertEquals("remote failed", exception.getCause().getMessage());
    }

    @Test
    void successfulResponseIsDecodedUsingDeclaredType() throws Exception {
        final CompletableFuture<String> response = bus.request(new TestRequest(), "target");
        final ArgumentCaptor<AMQP.BasicProperties> props = ArgumentCaptor.forClass(AMQP.BasicProperties.class);
        verify(channel).basicPublish(eq("events"), eq("target"), props.capture(), any(byte[].class));

        final AMQP.BasicProperties reply = new AMQP.BasicProperties.Builder()
                .correlationId(props.getValue().getCorrelationId())
                .build();
        replyConsumer.handle(
                "tag",
                new Delivery(
                        new Envelope(2L, false, "", ""),
                        reply,
                        gson.toJson("done").getBytes(StandardCharsets.UTF_8)
                )
        );
        assertEquals("done", response.join());
    }

    @Test
    void timedOutRequestsAreRemoved() throws Exception {
        final CompletableFuture<String> response = bus.request(new TestRequest(), "target", 20);
        final CompletionException error = assertThrows(CompletionException.class, response::join);
        assertInstanceOf(TimeoutException.class, error.getCause());

        final Field field = RabbitMessageBus.class.getDeclaredField("pendingRequests");
        field.setAccessible(true);
        final Map<?, ?> pending = (Map<?, ?>) field.get(bus);
        for (int i = 0; i < 50 && !pending.isEmpty(); i++) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertTrue(pending.isEmpty());
    }

    private Delivery delivery(final RabbitMessage message, final boolean requestMetadata) {
        return this.delivery(message, requestMetadata, false);
    }

    private Delivery delivery(
            final RabbitMessage message,
            final boolean requestMetadata,
            final boolean amqpLongStringHeaders
    ) {
        final Object messageType = amqpLongStringHeaders
                ? longString(message.getMessageType())
                : message.getMessageType();
        final Object sourceInstance = amqpLongStringHeaders
                ? longString("remote")
                : "remote";
        final AMQP.BasicProperties.Builder props = new AMQP.BasicProperties.Builder()
                .headers(Map.of(
                        "x-message-type", messageType,
                        "x-source-instance", sourceInstance
                ));
        if (requestMetadata) {
            props.replyTo("reply-queue").correlationId("correlation-123");
        }
        return new Delivery(
                new Envelope(1L, false, "events", "receiver"),
                props.build(),
                gson.toJson(message, message.getClass()).getBytes(StandardCharsets.UTF_8)
        );
    }

    private static LongString longString(final String value) {
        final LongString header = mock(LongString.class);
        when(header.getBytes()).thenReturn(value.getBytes(StandardCharsets.UTF_8));
        return header;
    }

    public static final class TestNotification implements RabbitMessage {
        @Override
        public String getOriginInstanceId() {
            return "remote";
        }
    }

    public static final class TestRequest implements RPCRequest<String> {
        @Override
        public String getOriginInstanceId() {
            return "remote";
        }

        @Override
        public Type getResponseType() {
            return String.class;
        }
    }
}
