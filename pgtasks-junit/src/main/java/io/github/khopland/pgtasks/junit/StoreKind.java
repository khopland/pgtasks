package io.github.khopland.pgtasks.junit;

/** Which store an {@link EveryStore} run is on; a test method may take it as a parameter. */
public enum StoreKind {
    /** The in-memory store, with a manual clock. */
    MEMORY,
    /** Postgres, on a database of the run's own. */
    POSTGRES
}
