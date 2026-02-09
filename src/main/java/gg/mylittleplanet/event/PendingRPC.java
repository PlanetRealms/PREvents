package gg.mylittleplanet.event;

import java.util.concurrent.CompletableFuture;

public record PendingRPC<T>(CompletableFuture<T> future, Class<T> responseClass) {
}
