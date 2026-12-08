package pl.loglab.poller.sender;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Niezależny Circuit Breaker dla pojedynczego endpointu (HAProxy primary lub węzeł Vector fallback).
 * Stany: CLOSED -> OPEN -> HALF_OPEN -> CLOSED.
 */
public class EndpointCircuitBreaker {
    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    private final String url;
    private final boolean primary;
    private final int failureThreshold;
    private final long openDurationMs;

    private final AtomicReference<State> state = new AtomicReference<>(State.CLOSED);
    private final AtomicInteger consecutiveFailures = new AtomicInteger(0);
    private final AtomicLong openedAtMs = new AtomicLong(0);
    private final AtomicReference<String> lastError = new AtomicReference<>(null);

    public EndpointCircuitBreaker(String url, boolean primary, int failureThreshold, long openDurationMs) {
        this.url = url;
        this.primary = primary;
        this.failureThreshold = Math.max(1, failureThreshold);
        this.openDurationMs = Math.max(1000L, openDurationMs);
    }

    public String url() {
        return url;
    }

    public boolean isPrimary() {
        return primary;
    }

    public synchronized boolean allowRequest() {
        State current = state.get();
        if (current == State.CLOSED) {
            return true;
        }
        if (current == State.OPEN) {
            if (System.currentTimeMillis() - openedAtMs.get() >= openDurationMs) {
                state.set(State.HALF_OPEN);
                return true;
            }
            return false;
        }
        // HALF_OPEN: pozwól jednej sondzie przejść (kolejne poczekają aż ta wróci z wynikiem)
        return false;
    }

    public synchronized void recordSuccess() {
        consecutiveFailures.set(0);
        lastError.set(null);
        state.set(State.CLOSED);
    }

    public synchronized void recordFailure(String error) {
        lastError.set(error);
        int fails = consecutiveFailures.incrementAndGet();
        if (state.get() == State.HALF_OPEN || fails >= failureThreshold) {
            state.set(State.OPEN);
            openedAtMs.set(System.currentTimeMillis());
        }
    }

    public State state() {
        return state.get();
    }

    public boolean isOpen() {
        return state.get() == State.OPEN;
    }

    public Map<String, Object> statusSnapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("url", url);
        m.put("role", primary ? "primary" : "fallback");
        m.put("state", state.get().name());
        m.put("consecutive_failures", consecutiveFailures.get());
        m.put("last_error", lastError.get());
        return m;
    }
}
