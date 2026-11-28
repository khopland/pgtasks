package io.github.khopland.pgtasks;

import java.sql.SQLException;

/**
 * A push, or another call into task storage, failed: the database refused or couldn't be
 * reached. Unchecked, like the rest of the library's failures; the cause says more.
 */
public class TaskStorageException extends RuntimeException {

    /** A failure the database reported. */
    public TaskStorageException(String message, SQLException cause) {
        super(message, cause);
    }

    /** A failure on the way to or from the database, such as a pool that gave no connection. */
    public TaskStorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
