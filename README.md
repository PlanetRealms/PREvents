# PRCommunication

A generic Java event library with **two distinct responsibilities**:

- `EventBus`, `SimpleEventBus` and `EventRegistry`: in-process events and subscriptions.
- `RabbitMessageBus`: RabbitMQ notifications and point-to-point requests.

The transport layer does **not** know which instance is a proxy or backend. Restrict communication direction and allowed message subclasses in the consuming protocol (e.g. PRProtocol).

## Distributed API

| Purpose | Type / method |
|---|---|
| Base wire type | `RabbitMessage` |
| Request with a response of type `R` | `RPCRequest<R>` |
| Async request handler | `RPCRequestHandler<Q, R>` |
| Notification to one instance | `RabbitMessageBus.send(message, instanceId)` |
| Notification to all instances | `RabbitMessageBus.broadcast(message)` |
| Notification to a group | `RabbitMessageBus.sendToGroup(message, groupName)` |
| Request to one instance | `RabbitMessageBus.request(request, instanceId)` |

### Sending

```java
RabbitMessageBus<RabbitMessage> bus = new RabbitMessageBus<>(
        RabbitMessage.class, "exchange", gson, channel, instanceId, localEventBus
);
bus.startListening(queueName);

bus.broadcast(new ServerStartedNotification(...));
bus.send(new PlanetUpdatedNotification(...), targetInstance);
bus.request(new LoadPlanetRequest(...), targetInstance)
        .thenAccept(loaded -> System.out.println("Loaded: " + loaded));
```

The concrete example message classes above are application-owned.

### Handling

Ordinary notifications are dispatched through the supplied local `EventBus` and its `EventRegistry`. RPC requests are registered on the message bus itself:

```java
bus.registerRequestHandler(LoadPlanetRequest.class, request ->
        loadPlanetAsync(request.getPlanetId()) // CompletionStage<Boolean>
);
```

Handlers return `CompletionStage<R>` directly. There is no `RPCResponse` wrapper, no `RPCEventSubscription` and no RPC event subscriber interface. One exact handler is allowed per request class on each bus.

### Rules

- Requests cannot be published using `broadcast`, `send` or `sendToGroup`.
- Request methods require exactly one destination instance and a positive timeout.
- Incoming request wire metadata must agree with `RPCRequest`.
- Unknown request types and failing handlers return an explicit `x-rpc-error: true` reply with a JSON error string; the caller receives `RemoteRequestException`.
- Successful replies are serialized directly as JSON according to the request's `getResponseType()`.
- Pending futures are removed on completion, cancellation, failure or timeout. Sending and acknowledgements synchronize on the RabbitMQ channel.

## Breaking API migration

This version intentionally removes the old distributed naming and redundant response-wrapper abstractions:

| Removed | Replacement |
|---|---|
| `RabbitEvent` | `RabbitMessage` |
| `RabbitEventBus` | `RabbitMessageBus` |
| `RPCEvent<R>` | `RPCRequest<R>` |
| `RPCEventSubscriber` | `RPCRequestHandler<Q,R>` |
| `RPCResponse` | Return `CompletionStage<R>` directly |
| `RPCEventSubscription` | `RabbitMessageBus.registerRequestHandler(...)` |
| `RemoteRPCException` | `RemoteRequestException` |
| `post/postToServer/postToGroup` | `broadcast/send/sendToGroup` |
| `postToServerAndWaitForResponse` | `request` |
| `getOriginServerId` | `getOriginInstanceId` |
| `getEventId` | `getMessageType` |

Wire metadata uses `x-message-type` (formerly `x-event-type`) and keeps the `x-source-instance` and `x-rpc-error` headers. **This is not wire-compatible with the previous version.** Do not deploy independently: migrate PRProtocol, PRToolkit, PRSkyblock and PRProxy together.

## Tests

```bash
./gradlew test
```
