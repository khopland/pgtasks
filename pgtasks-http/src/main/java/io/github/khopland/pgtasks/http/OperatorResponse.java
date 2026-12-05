package io.github.khopland.pgtasks.http;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Transport-neutral HTTP status and JSON-ready response body produced by {@link OperatorApi}.
 */
public final class OperatorResponse {

    private final int status;
    private final @Nullable Object body;

    private OperatorResponse(int status, @Nullable Object body) {
        this.status = status;
        this.body = body;
    }

    /** A {@code 200 OK} response with the given body. */
    public static OperatorResponse ok(Object body) {
        return new OperatorResponse(200, Objects.requireNonNull(body, "body"));
    }

    /** A response with the given HTTP status and no body. */
    public static OperatorResponse status(int status) {
        return new OperatorResponse(status, null);
    }

    /** A response with the given HTTP status and optional body. */
    public static OperatorResponse of(int status, @Nullable Object body) {
        return new OperatorResponse(status, body);
    }

    /** The HTTP status code. */
    public int status() {
        return status;
    }

    /** The JSON-serializable body (typically a {@code Map}), or {@code null} for an empty response. */
    public @Nullable Object body() {
        return body;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof OperatorResponse that
            && status == that.status
            && Objects.equals(body, that.body);
    }

    @Override
    public int hashCode() {
        return Objects.hash(status, body);
    }

    @Override
    public String toString() {
        return "OperatorResponse[status=" + status + ", body=" + body + "]";
    }
}
