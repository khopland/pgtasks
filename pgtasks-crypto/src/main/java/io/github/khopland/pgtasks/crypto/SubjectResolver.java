package io.github.khopland.pgtasks.crypto;

import java.util.Objects;

import io.github.khopland.pgtasks.PayloadContext;

import org.jspecify.annotations.Nullable;

/**
 * Whose data a value is, for a {@link KeyProvider} with a key per subject: chosen from the value,
 * or from where it is stored, the task's identifier or headers or a workflow run's key
 * ({@link PayloadContext}). Null for a value that belongs to no subject, encrypted with the
 * provider's key for those.
 *
 * <p>Make it give the same subject for a value however it is written, or a subject's shredding
 * misses some: a workflow's step results are often plain strings or numbers, so for workflows, the
 * run's key (the context's identifier) is usually the place to find the subject.
 */
@FunctionalInterface
public interface SubjectResolver {

    /**
     * The value's subject, or null.
     *
     * @param context where the value is stored, or null if whoever encodes it set none
     * @param value   the value being encoded, before encoding
     */
    @Nullable String subject(@Nullable PayloadContext context, Object value);

    /** No subjects: every value is encrypted with the provider's key for none. */
    static SubjectResolver none() {
        return (context, value) -> null;
    }

    /** The task's identifier, or the workflow run's key. */
    static SubjectResolver identifier() {
        return (context, value) -> context == null ? null : context.identifier();
    }

    /**
     * The part of the task's identifier, or the workflow run's key, before the first
     * {@code separator}, or all of it if there is none: {@code customer-42} for
     * {@code customer-42/order-7} with {@code '/'}.
     */
    static SubjectResolver identifierPrefix(char separator) {
        return (context, value) -> {
            if (context == null) {
                return null;
            }
            String identifier = context.identifier();
            int end = identifier.indexOf(separator);
            return end < 0 ? identifier : identifier.substring(0, end);
        };
    }

    /** A header of the task, if it has it. Workflow values have no headers. */
    static SubjectResolver header(String name) {
        Objects.requireNonNull(name, "name");
        return (context, value) -> context == null ? null : context.headers().get(name);
    }

    /** This resolver's subject, or if it gives none, the other's. */
    default SubjectResolver orElse(SubjectResolver other) {
        Objects.requireNonNull(other, "other");
        return (context, value) -> {
            String subject = subject(context, value);
            return subject != null ? subject : other.subject(context, value);
        };
    }
}
