package io.github.khopland.pgtasks;

import java.io.Serial;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import org.jspecify.annotations.Nullable;

/**
 * A payload, or another value a codec stored, can't be read any more because the key it was
 * encrypted with was deleted on purpose: crypto-shredding. Thrown by a codec's {@code decode}.
 *
 * <p>It is an outcome, not a failure: the engine finishes a task whose payload is shredded as
 * {@link Outcome#FILTERED}, with no attempt and no dead letter, and a workflow whose values are
 * shredded ends {@code FAILED} without running its compensations. Whoever else decodes a stored
 * value, such as {@code RunHandle.result()}, gets this exception.
 */
public class PayloadShreddedException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final String keyId;

    /** A value encrypted with the key of this id, which no longer exists. */
    public PayloadShreddedException(String keyId) {
        super("The value was encrypted with key " + Objects.requireNonNull(keyId, "keyId") + ", which was deleted: it is shredded");
        this.keyId = keyId;
    }

    /** The id of the deleted key. */
    public String keyId() {
        return keyId;
    }

    /** The shredding that caused this throwable, itself or a cause of it, if any. */
    public static Optional<PayloadShreddedException> in(@Nullable Throwable thrown) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable each = thrown; each != null && seen.add(each); each = each.getCause()) {
            if (each instanceof PayloadShreddedException shredded) {
                return Optional.of(shredded);
            }
        }
        return Optional.empty();
    }
}
