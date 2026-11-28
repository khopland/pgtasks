package io.github.khopland.pgtasks.recurring;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;

import static org.assertj.core.api.Assertions.assertThat;

/** Several nodes on one store, in memory and on Postgres: each run fires once. */
class RecurringClusterTest {

    private static final TopicRef<String> REPORTS = TopicRef.of("reports", String.class);
    private static final TopicRef<Broken> BROKEN = TopicRef.of("broken", Broken.class);
    /** Never due by itself in a test: each test makes a run due with runNow. */
    private static final Cron YEARLY = Cron.parse("@yearly");

    private final List<TaskEngine> engines = new ArrayList<>();
    private final List<String> ran = new CopyOnWriteArrayList<>();

    record Broken(String name) {
    }

    @AfterEach
    void stop() {
        engines.forEach(TaskEngine::close);
    }

    private TaskEngine start(TaskStore store, String node, Recurring recurring) {
        TaskEngine engine = TaskEngine.builder()
            .store(store)
            .node(node)
            .codec(Broken.class, PayloadCodec.of(payload -> {
                throw new IllegalStateException("can't encode " + payload);
            }, Broken::new))
            .configure("reports", tasks -> tasks
                .eachTask(REPORTS, task -> ran.add(task.payload()))
                .eachTask(BROKEN, task -> ran.add(task.payload().name())))
            .extension(recurring)
            .set(Recurring.INTERVAL, Duration.ofMillis(20))
            .build()
            .start();
        engines.add(engine);
        return engine;
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }

    @EveryStore
    void nodes_that_declare_a_schedule_push_each_run_once(TaskStore store) throws Exception {
        Recurring recurring = Recurring.of(Schedule.of(REPORTS, "yearly", YEARLY, "report"));
        start(store, "node-a", recurring);
        start(store, "node-b", recurring);
        start(store, "node-c", recurring);
        assertThat(recurring.status()).singleElement().satisfies(status -> assertThat(status.cron()).isEqualTo("@yearly"));

        for (int run = 1; run <= 5; run++) {
            assertThat(recurring.runNow("reports", "yearly")).isTrue();
            int expected = run;
            await("run " + run, () -> ran.size() >= expected);
            await("the schedule to move on", () -> recurring.status().getFirst().nextRunAt().isAfter(store.clock().instant()));
        }
        Thread.sleep(200);
        TaskTester.of(engines).awaitIdle();
        assertThat(ran).as("five runs, each pushed by one of three nodes").hasSize(5);
        assertThat(recurring.status().getFirst().lastRunAt()).isNotNull();
    }

    @EveryStore
    void a_run_whose_push_fails_is_rolled_back_alone(TaskStore store) throws Exception {
        Recurring recurring = Recurring.of(Schedule.of(BROKEN, "broken", YEARLY, new Broken("broken")),
            Schedule.of(REPORTS, "yearly", YEARLY, "report"));
        TaskEngine engine = start(store, "node-a", recurring);
        Instant asked = store.clock().instant();
        assertThat(recurring.runNow("broken", "broken")).isTrue();
        assertThat(recurring.runNow("reports", "yearly")).isTrue();

        await("the other schedule's run", () -> ran.contains("report"));
        await("the failed run to be put off", () -> recurring.status().stream().anyMatch(status -> status.name().equals("broken")
            && status.lastRunAt() == null && status.nextRunAt().isAfter(asked.plus(Duration.ofSeconds(30)))
            && status.nextRunAt().isBefore(asked.plus(Duration.ofDays(1)))));
        assertThat(recurring.status()).filteredOn(status -> status.name().equals("broken")).singleElement()
            .satisfies(status -> assertThat(status.nextRunAt()).isBefore(store.clock().instant().plus(Duration.ofSeconds(61))));
        assertThat(TaskTester.of(engine).counts(BROKEN).total()).as("nothing of it was written").isZero();
        assertThat(recurring.status()).filteredOn(status -> status.name().equals("yearly")).singleElement()
            .satisfies(status -> assertThat(status.lastRunAt()).isNotNull());
    }
}
