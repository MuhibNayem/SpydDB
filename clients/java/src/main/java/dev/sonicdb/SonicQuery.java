package dev.sonicdb;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A statement in flight. The identifier is chosen by the client before the
 * request is sent, so {@link #cancel()} works while the statement runs. A read
 * that is retried after a transport failure uses a new identifier for each
 * attempt; the result's {@code queryId} is the final one.
 */
public final class SonicQuery {
    private final AtomicLong id;
    private final CompletableFuture<SonicResult> future;
    private final SonicClient client;

    SonicQuery(long id, CompletableFuture<SonicResult> future, SonicClient client) {
        this.id = new AtomicLong(id);
        this.future = future;
        this.client = client;
    }

    public long id() {
        return id.get();
    }

    void setId(long value) {
        id.set(value);
    }

    public CompletableFuture<SonicResult> future() {
        return future;
    }

    public SonicResult get() {
        try {
            return future.get();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new SonicException(
                    "the wait for the query was interrupted", "client_interrupted", 0, null, id(), error);
        } catch (ExecutionException error) {
            Throwable cause = error.getCause();
            if (cause instanceof SonicException sonic) {
                throw sonic;
            }
            throw new SonicException(
                    cause == null ? "the query failed" : cause.getMessage(),
                    "client_transport",
                    0,
                    null,
                    id(),
                    cause);
        }
    }

    public SonicResult get(long timeout, TimeUnit unit) throws TimeoutException {
        try {
            return future.get(timeout, unit);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new SonicException(
                    "the wait for the query was interrupted", "client_interrupted", 0, null, id(), error);
        } catch (ExecutionException error) {
            Throwable cause = error.getCause();
            if (cause instanceof SonicException sonic) {
                throw sonic;
            }
            throw new SonicException(
                    cause == null ? "the query failed" : cause.getMessage(),
                    "client_transport",
                    0,
                    null,
                    id(),
                    cause);
        }
    }

    /** Ask the server to stop the statement. Returns whether it was still running. */
    public boolean cancel() {
        return client.cancel(id());
    }

    public boolean isDone() {
        return future.isDone();
    }

    @Override
    public String toString() {
        return "SonicQuery(id=" + id() + ", done=" + future.isDone() + ")";
    }
}
