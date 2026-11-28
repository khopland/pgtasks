/**
 * JUnit Jupiter support: an engine per test on the in-memory store with a manual clock, and
 * {@code @EveryStore} for a test that runs on every store, Postgres included when it is on the
 * test class path.
 */
module io.github.khopland.pgtasks.junit {
    requires transitive io.github.khopland.pgtasks.engine;
    requires transitive io.github.khopland.pgtasks.memory;
    requires transitive org.junit.jupiter.api;
    requires java.sql;

    exports io.github.khopland.pgtasks.junit;
}
