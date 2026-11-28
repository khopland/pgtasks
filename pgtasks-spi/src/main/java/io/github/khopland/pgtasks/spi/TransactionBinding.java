package io.github.khopland.pgtasks.spi;

import java.util.Optional;

/**
 * Finds the application transaction the calling code runs in, so {@code Tasks.push} can join it
 * or hold its pushes back until it commits. A Spring integration resolves the current Spring
 * transaction.
 */
@FunctionalInterface
public interface TransactionBinding {

    /** The application transaction the calling thread runs in, if any. */
    Optional<AppTransaction> current();

    /** No application transactions: {@code Tasks.push} then throws, and pushes go through {@code on(connection)} or {@code independently()}. */
    static TransactionBinding none() {
        return Optional::empty;
    }
}
