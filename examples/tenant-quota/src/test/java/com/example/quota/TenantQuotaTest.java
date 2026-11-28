package com.example.quota;

import java.time.Duration;
import java.util.List;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskEngineBuilder;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.junit.StoreKind;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.TaskStore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Each test runs on the in-memory store and on Postgres, as the extension must work on both. */
class TenantQuotaTest {

    private static final TopicRef<String> ORDERS = TopicRef.of("orders", String.class);

    private static TaskEngineBuilder engine(TaskStore store, Extension... more) {
        return TaskEngine.builder().store(store).extension(new TenantQuota()).extension(more)
            .configure("orders", tasks -> tasks.eachTask(ORDERS, order -> { }, options -> options.set(TenantQuota.PER_DAY, 2L)));
    }

    private static void push(TaskEngine engine, String tenant, String order) {
        engine.tasks().independently().push(ORDERS, Insertion.APPEND, Creation.of(order, "order " + order).withHeader("tenant", tenant));
    }

    /** Keeps its context, to read the quota's data under its name, or to push in a transaction of its own. */
    private static final class Kept implements Extension {
        private final String name;
        ExtensionContext context;

        Kept(String name) {
            this.name = name;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public void install(ExtensionContext context) {
            this.context = context;
        }
    }

    @EveryStore
    void a_tenant_pushes_its_quota_and_no_more(TaskStore store) {
        try (TaskEngine engine = engine(store).build().prepare()) {
            push(engine, "north", "1");
            push(engine, "north", "2");
            assertThatThrownBy(() -> push(engine, "north", "3"))
                .isInstanceOf(QuotaExceededException.class).hasMessageContaining("north has pushed its 2 tasks to orders");
            push(engine, "south", "4");

            assertThat(TaskTester.of(engine).counts(ORDERS).ready()).as("the refused push wrote nothing").isEqualTo(3);
        }
    }

    @EveryStore
    void a_push_that_rolls_back_is_not_counted(TaskStore store) {
        Kept pusher = new Kept("pusher");
        try (TaskEngine engine = engine(store, pusher).build().prepare()) {
            assertThatThrownBy(() -> pusher.context.transact("Pushing, then failing", transaction -> {
                pusher.context.tasks(transaction).push(ORDERS, Insertion.APPEND, Creation.of("1", "x").withHeader("tenant", "north"));
                pusher.context.tasks(transaction).push(ORDERS, Insertion.APPEND, Creation.of("2", "x").withHeader("tenant", "north"));
                throw new IllegalStateException("the order failed");
            })).hasMessageContaining("the order failed");

            push(engine, "north", "3");
            push(engine, "north", "4");
            assertThat(TaskTester.of(engine).counts(ORDERS).ready()).isEqualTo(2);
        }
    }

    @EveryStore
    void operators_see_todays_counts_and_reset_one(TaskStore store) throws Exception {
        try (TaskEngine engine = engine(store).build().prepare()) {
            push(engine, "north", "1");
            push(engine, "north", "2");
            OperatorView quotas = engine.operatorViews().getFirst();
            assertThat(quotas.rows()).singleElement().satisfies(row -> {
                assertThat(row.values()).containsEntry("tenant", "north").containsEntry("topic", "orders").containsEntry("pushes", 2L);
                assertThat(row.actions()).containsExactly("reset");
            });

            quotas.actions().getFirst().perform().perform(quotas.rows().getFirst().key());
            push(engine, "north", "3");
            assertThat(quotas.rows()).singleElement().satisfies(row -> assertThat(row.values()).containsEntry("pushes", 1L));
        }
    }

    @EveryStore
    void earlier_days_are_forgotten(TaskStore store, StoreKind kind) throws Exception {
        assumeTrue(kind == StoreKind.MEMORY, "moves the clock, which only the in-memory store can");
        Kept reader = new Kept("TenantQuota");
        try (TaskEngine engine = engine(store).build().start();
             TaskEngine reading = TaskEngine.builder().store(store).extension(reader).build()) {
            push(engine, "north", "1");
            TaskTester tester = TaskTester.of(engine);
            tester.advance(Duration.ofDays(1));

            List<ExtensionEntry> left = reader.context.transact("Reading", transaction -> reader.context.data().list(transaction, ""));
            assertThat(left).as("yesterday's count, forgotten by the job").isEmpty();
            assertThat(reading.running()).isFalse();
        }
    }
}
