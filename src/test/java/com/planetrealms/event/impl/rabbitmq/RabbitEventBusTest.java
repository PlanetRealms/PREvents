package com.planetrealms.event.impl.rabbitmq;

import com.google.gson.Gson;
import com.planetrealms.event.EventSubscription;
import com.planetrealms.event.bus.EventBus;
import com.planetrealms.event.bus.SimpleEventBus;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCEvent;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCEventSubscriber;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCResponse;
import com.planetrealms.event.impl.rabbitmq.rpc.RemoteRPCException;
import com.planetrealms.event.registry.SimpleEventRegistry;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RabbitEventBusTest {

    private final Gson gson = new Gson();
    private Channel channel;
    private SimpleEventRegistry<RabbitEvent> registry;
    private RabbitEventBus<RabbitEvent> bus;
    private DeliverCallback mainConsumer;
    private DeliverCallback replyConsumer;

    @BeforeEach
    void setUp() throws Exception {
        this.channel = mock(Channel.class);
        when(this.channel.isOpen()).thenReturn(true);
        when(this.channel.basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class),
                any(com.rabbitmq.client.CancelCallback.class))).thenAnswer(invocation -> {
            final DeliverCallback callback = invocation.getArgument(2);
            if (invocation.getArgument(1, Boolean.class)) {
                this.replyConsumer = callback;
            } else {
                this.mainConsumer = callback;
            }
            return "consumer-tag";
        });

        this.registry = new SimpleEventRegistry<>(RabbitEvent.class);
        this.bus = new RabbitEventBus<>("events", gson, channel, "receiver",
                new SimpleEventBus<>(registry, new EventBus.EventExceptionHandler() {
                    @Override
                    public <T> void eventExceptionCaught(EventBus<? super T> eventBus,
                            EventSubscription<? super T, ?> subscription, T event, Throwable error) {
                        fail(error);
                    }
                }),
                registry);
        this.bus.startListening("receiver.events");
    }

    @Test
    void rpcCannotBeSentAsNotification() {
        final TestRequest request = new TestRequest();
        assertThrows(IllegalArgumentException.class, () -> bus.post(request));
        assertThrows(IllegalArgumentException.class, () -> bus.postToServer(request, "server"));
        assertThrows(IllegalArgumentException.class, () -> bus.postToGroup(request, "group"));
    }

    @Test
    void requestWithoutReplyMetadataIsRejected() throws Exception {
        mainConsumer.handle("consumer-tag", delivery(new TestRequest(), false));
        verify(channel).basicNack(1L, false, false);
        verify(channel, never()).basicAck(1L, false);
    }

    @Test
    void notificationWithRpcMetadataIsRejected() throws Exception {
        mainConsumer.handle("consumer-tag", delivery(new TestNotification(), true));
        verify(channel).basicNack(1L, false, false);
        verify(channel, never()).basicAck(1L, false);
    }

    @Test
    void noRpcHandlerReturnsErrorAndAcknowledges() throws Exception {
        mainConsumer.handle("consumer-tag", delivery(new TestRequest(), true));

        final ArgumentCaptor<AMQP.BasicProperties> properties = ArgumentCaptor.forClass(AMQP.BasicProperties.class);
        final ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);
        verify(channel).basicPublish(eq(""), eq("reply-queue"), properties.capture(), body.capture());
        assertEquals(Boolean.TRUE, properties.getValue().getHeaders().get("x-rpc-error"));
        assertTrue(gson.fromJson(new String(body.getValue(), StandardCharsets.UTF_8), String.class)
                .contains("Expected exactly one RPC subscriber"));
        verify(channel).basicAck(1L, false);
    }

    @Test
    void handlerFailureReturnsErrorAndAcknowledges() throws Exception {
        registry.subscribe(TestRequest.class, (RPCEventSubscriber<TestRequest>)
                request -> CompletableFuture.failedFuture(new IllegalStateException("boom")));

        mainConsumer.handle("consumer-tag", delivery(new TestRequest(), true));

        final ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);
        verify(channel).basicPublish(eq(""), eq("reply-queue"), any(AMQP.BasicProperties.class), body.capture());
        assertTrue(gson.fromJson(new String(body.getValue(), StandardCharsets.UTF_8), String.class)
                .contains("boom"));
        verify(channel).basicAck(1L, false);
    }

    @Test
    void successKeepsOriginalResponseWireFormat() throws Exception {
        registry.subscribe(TestRequest.class, (RPCEventSubscriber<TestRequest>)
                request -> CompletableFuture.completedFuture(RPCResponse.forEvent(request, "done")));

        mainConsumer.handle("consumer-tag", delivery(new TestRequest(), true));

        final ArgumentCaptor<AMQP.BasicProperties> properties = ArgumentCaptor.forClass(AMQP.BasicProperties.class);
        final ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);
        verify(channel).basicPublish(eq(""), eq("reply-queue"), properties.capture(), body.capture());
        assertEquals("\"done\"", new String(body.getValue(), StandardCharsets.UTF_8));
        assertNull(properties.getValue().getHeaders());
        verify(channel).basicAck(1L, false);
    }

    @Test
    void remoteErrorCompletesRequestExceptionally() throws Exception {
        final CompletableFuture<String> result = bus.postToServerAndWaitForResponse(new TestRequest(), "server", 1000);

        final ArgumentCaptor<AMQP.BasicProperties> properties = ArgumentCaptor.forClass(AMQP.BasicProperties.class);
        verify(channel).basicPublish(eq("events"), eq("server"), properties.capture(), any(byte[].class));
        final String correlationId = properties.getValue().getCorrelationId();

        final AMQP.BasicProperties errorReply = new AMQP.BasicProperties.Builder()
                .correlationId(correlationId)
                .headers(Map.of("x-rpc-error", true))
                .build();
        replyConsumer.handle("reply-tag", new Delivery(new Envelope(2L, false, "", ""),
                errorReply, gson.toJson("failed remotely").getBytes(StandardCharsets.UTF_8)));

        final CompletionException error = assertThrows(CompletionException.class, result::join);
        assertInstanceOf(RemoteRPCException.class, error.getCause());
        assertEquals("failed remotely", error.getCause().getMessage());
    }

    @Test
    void timedOutRequestsAreRemoved() throws Exception {
        final CompletableFuture<String> result = bus.postToServerAndWaitForResponse(new TestRequest(), "server", 20);
        final CompletionException error = assertThrows(CompletionException.class, result::join);
        assertInstanceOf(TimeoutException.class, error.getCause());

        final Field field = RabbitEventBus.class.getDeclaredField("pendingRequests");
        field.setAccessible(true);
        final Map<?, ?> pending = (Map<?, ?>) field.get(bus);
        for (int i = 0; i < 50 && !pending.isEmpty(); i++) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertTrue(pending.isEmpty(), "Timed-out requests must not remain in pendingRequests");
    }

    private Delivery delivery(RabbitEvent event, boolean rpcMetadata) {
        final AMQP.BasicProperties.Builder properties = new AMQP.BasicProperties.Builder()
                .headers(Map.of("x-event-type", event.getEventId(), "x-source-instance", "remote"));
        if (rpcMetadata) {
            properties.replyTo("reply-queue").correlationId("correlation-123");
        }
        return new Delivery(new Envelope(1L, false, "events", "receiver"), properties.build(),
                gson.toJson(event, event.getClass()).getBytes(StandardCharsets.UTF_8));
    }

    public static final class TestNotification implements RabbitEvent {
        @Override
        public String getOriginServerId() {
            return "remote";
        }
    }

    public static final class TestRequest implements RPCEvent<String> {
        @Override
        public String getOriginServerId() {
            return "remote";
        }

        @Override
        public Type getResponseType() {
            return String.class;
        }
    }
}
