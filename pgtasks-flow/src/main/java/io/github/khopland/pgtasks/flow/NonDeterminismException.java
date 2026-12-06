package io.github.khopland.pgtasks.flow;

import java.io.Serial;

/**
 * The workflow's code made a call that doesn't match its journal, so it can't be replayed: say
 * the code now calls step 'reserve-v2' where the journal has step 'reserve', after a deploy that
 * changed it. The run becomes {@link RunStatus#STUCK} and its driver task is dead-lettered with
 * this message, so it is visible and nothing goes on wrongly; fix the code (or version the
 * change) and revive the task.
 */
public final class NonDeterminismException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    NonDeterminismException(String message) {
        super(message);
    }
}
