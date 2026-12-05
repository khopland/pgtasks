package io.github.khopland.pgtasks;

import java.util.Locale;

/** How a finished task ended, as recorded in pgtasks.task. */
public enum Outcome {
    /** Its handler decided {@link Decision#success()}. */
    SUCCEEDED,
    /** Its handler decided {@link Decision#filtered}: not needed, and nothing ran downstream. */
    FILTERED,
    /** A dead letter an operator discarded; see {@code TaskAdmin.discard}. */
    FAILED,
    /**
     * Made redundant by a later push of its identifier: before it ran, by {@link Insertion#SUPERSEDE}
     * or {@link Insertion#REPLACE}, or after it finished, by {@code REPLACE}, which keeps the
     * outcome it had as {@code previous_outcome}.
     */
    REDUNDANT,

    /** Taken out of the queue by an operator before it ran to an end; see {@code TaskAdmin.cancel}. */
    CANCELLED,

    /** Expired past its deadline ({@link Creation#ttl} / {@link Creation#expiresAt}) before starting. */
    EXPIRED;

    /** The outcome as stored and shown, in lower case, such as {@code succeeded}. */
    public String label() {
        return name().toLowerCase(Locale.ROOT);
    }

    /** The outcome with this label, whatever its case. */
    public static Outcome of(String label) {
        try {
            return valueOf(label.strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                "Unknown outcome '" + label + "': succeeded, filtered, failed, redundant, cancelled or expired", e);
        }
    }
}
