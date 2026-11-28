package io.github.khopland.pgtasks.junit;

import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.postgres.PostgresTaskStore;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterAll;

import static org.assertj.core.api.Assertions.assertThat;

class EveryStoreTest {

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    private static final Set<StoreKind> RAN = ConcurrentHashMap.newKeySet();

    /** Counts the tasks it sees completed, in its data. */
    private static final class Counting implements Extension {
        ExtensionContext context;

        @Override
        public void install(ExtensionContext context) {
            this.context = context;
            context.completionHook(batch -> context.data().update(batch.transaction(), "done",
                count -> String.valueOf((count == null ? 0 : Integer.parseInt(count)) + batch.tasks().size())));
        }
    }

    @EveryStore
    void an_extension_runs_on_each_store(TaskStore store, StoreKind kind) {
        RAN.add(kind);
        assertThat(store).isInstanceOf(kind == StoreKind.MEMORY ? InMemoryTaskStore.class : PostgresTaskStore.class);
        assertThat(store.clock() instanceof ManualClock).isEqualTo(kind == StoreKind.MEMORY);

        Counting counting = new Counting();
        try (TaskEngine engine = TaskEngine.builder().store(store).extension(counting)
            .configure("work", tasks -> tasks.eachTask(WORK, task -> { })).build().start()) {
            engine.tasks().independently().push(WORK, "a", "x");
            engine.tasks().independently().push(WORK, "b", "y");
            TaskTester.of(engine).drain(WORK, Duration.ofSeconds(10));
            Optional<ExtensionEntry> done = counting.context.transact("Reading", transaction -> counting.context.data().get(transaction, "done"));
            assertThat(done.map(ExtensionEntry::value)).contains("2");
        }
    }

    @AfterAll
    static void ran_on_both() {
        assertThat(RAN).containsExactlyInAnyOrder(StoreKind.MEMORY, StoreKind.POSTGRES);
    }
}
