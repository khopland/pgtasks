package io.github.khopland.pgtasks.feed.source;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * A message received from an {@link AckSource}, with what acknowledges it.
 *
 * @param <E> the message
 * @param <R> its receipt
 */
public final class Delivery<E, R> {

    private final E entry;
    private final R receipt;

    private Delivery(E entry, R receipt) {
        this.entry = Objects.requireNonNull(entry, "entry");
        this.receipt = Objects.requireNonNull(receipt, "receipt");
    }

    /** A message and its receipt. */
    public static <E, R> Delivery<E, R> of(E entry, R receipt) {
        return new Delivery<>(entry, receipt);
    }

    /** The message. */
    public E entry() {
        return entry;
    }

    /** What acknowledges it. */
    public R receipt() {
        return receipt;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof Delivery<?, ?> that && entry.equals(that.entry) && receipt.equals(that.receipt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(entry, receipt);
    }

    @Override
    public String toString() {
        return "Delivery[" + entry + "]";
    }
}
