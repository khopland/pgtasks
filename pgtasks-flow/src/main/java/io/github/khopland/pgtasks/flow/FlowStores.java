package io.github.khopland.pgtasks.flow;

import java.util.Optional;

import io.github.khopland.pgtasks.spi.StoreCapability;
import io.github.khopland.pgtasks.spi.TaskStore;

/**
 * Gives {@link Flows} its tables on the Postgres store and the in-memory one. A service provider:
 * the engine finds it on the class path; applications don't use it.
 */
public final class FlowStores implements StoreCapability {

    /** Made by the service loader. */
    public FlowStores() {
    }

    @Override
    public <C> Optional<C> create(Class<C> type, TaskStore store) {
        if (type != FlowStore.class) {
            return Optional.empty();
        }
        if (Postgres.is(store)) {
            return Optional.of(type.cast(Postgres.create(store)));
        }
        if (Memory.is(store)) {
            return Optional.of(type.cast(new MemoryFlowStore()));
        }
        return Optional.empty();
    }

    /** Postgres, if pgtasks-postgres is there: its classes are only loaded when it is. */
    private static final class Postgres {
        static boolean is(TaskStore store) {
            try {
                return store instanceof io.github.khopland.pgtasks.postgres.PostgresTaskStore;
            } catch (LinkageError absent) {
                return false;
            }
        }

        static FlowStore create(TaskStore store) {
            return new PostgresFlowStore((io.github.khopland.pgtasks.postgres.PostgresTaskStore) store);
        }
    }

    /** The in-memory store, if pgtasks-memory is there. */
    private static final class Memory {
        static boolean is(TaskStore store) {
            try {
                return store instanceof io.github.khopland.pgtasks.memory.InMemoryTaskStore;
            } catch (LinkageError absent) {
                return false;
            }
        }
    }
}
