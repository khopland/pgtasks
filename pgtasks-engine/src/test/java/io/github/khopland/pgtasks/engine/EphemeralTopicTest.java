package io.github.khopland.pgtasks.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Period;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import io.github.khopland.pgtasks.BatchResource;
import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Decisions;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static io.github.khopland.pgtasks.engine.EngineFixture.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ephemeral / zero-history topics: succeeded and filtered tasks with {@link Period#ZERO} retention
 * delete their rows directly in the completion transaction, while failures and dead letters keep
 * full state for inspection and revive.
 */
class EphemeralTopicTest {

    @RegisterExtension
    static PostgresExtension postgres = EngineFixture.extension();

    private static final TopicRef<String> EVENTS = TopicRef.of("events", String.class);
    private static final TopicRef<String> DOWNSTREAM = TopicRef.of("downstream", String.class);

    @Test
    void ephemeral_deletes_succeeded_and_filtered_on_completion_while_preserving_dead_letters_for_revive() throws Exception {
        AtomicBoolean failIt = new AtomicBoolean(true);
        try (TaskEngine engine = TaskEngine.builder()
            .store(new InMemoryTaskStore(ManualClock.startingNow()))
            .globals(globals -> globals.housekeeping(housekeeping -> housekeeping.purgeEvery(Duration.ofDays(365))))
            .configure("events", tasks -> tasks.topic(EVENTS, batch -> batch.decide(task -> switch (task.payload()) {
                case "ok" -> Decision.success("result-ok");
                case "skip" -> Decision.filtered("not-needed");
                case "bad" -> failIt.get() ? Decision.failed("kaboom") : Decision.success("recovered");
                default -> Decision.success();
            }), options -> options.ephemeral().retry(Retry.none())))
            .build().start()) {

            TaskTester tester = TaskTester.of(engine);
            long okId = engine.tasks().independently().push(EVENTS, "a", "ok").id();
            long skipId = engine.tasks().independently().push(EVENTS, "b", "skip").id();
            long badId = engine.tasks().independently().push(EVENTS, "c", "bad").id();
            tester.awaitIdle();

            // Succeeded and filtered rows are deleted immediately in the completion transaction, with no purge run.
            assertThat(engine.admin().find(okId)).isEmpty();
            assertThat(engine.admin().find(skipId)).isEmpty();

            // Failed task lands in dead_letter with full payload and error JSON.
            TaskView dead = engine.admin().find(badId).orElseThrow();
            assertThat(dead.state()).isEqualTo("dead_letter");
            assertThat(dead.finished()).isFalse();
            assertThat(dead.payload()).isEqualTo("bad");
            assertThat(dead.error()).contains("kaboom");

            // Reviving the dead letter succeeds and deletes its row on completion.
            failIt.set(false);
            assertThat(engine.admin().revive(EVENTS.name(), List.of(badId))).isEqualTo(1);
            tester.awaitIdle();

            assertThat(engine.admin().find(badId)).as("deleted once revived and completed").isEmpty();
            assertThat(tester.counts(EVENTS).total()).isZero();
        }
    }

    @Test
    void selective_zero_retention_only_deletes_the_configured_outcome() throws Exception {
        try (TaskEngine engine = TaskEngine.builder()
            .store(new InMemoryTaskStore(ManualClock.startingNow()))
            .globals(globals -> globals.housekeeping(housekeeping -> housekeeping.purgeEvery(Duration.ofDays(365))))
            .configure("events", tasks -> tasks.topic(EVENTS, batch -> batch.decide(task ->
                "ok".equals(task.payload()) ? Decision.success("ok-out") : Decision.filtered("filtered-out")),
                options -> options.retain(Outcome.SUCCEEDED, Period.ZERO).retain(Outcome.FILTERED, Period.ofDays(7))))
            .build().start()) {

            TaskTester tester = TaskTester.of(engine);
            long okId = engine.tasks().independently().push(EVENTS, "a", "ok").id();
            long skipId = engine.tasks().independently().push(EVENTS, "b", "skip").id();
            tester.awaitIdle();

            assertThat(engine.admin().find(okId)).as("SUCCEEDED has P0D retention").isEmpty();
            assertThat(engine.admin().find(skipId)).get().satisfies(view -> {
                assertThat(view.state()).isEqualTo("filtered");
                assertThat(view.output()).isEqualTo("filtered-out");
            });
        }
    }

    @Test
    void batch_resource_completion_hook_listener_and_observer_still_see_full_decisions_and_output() throws Exception {
        List<String> beforeCommitSeen = new CopyOnWriteArrayList<>();
        List<String> afterCommitSeen = new CopyOnWriteArrayList<>();
        List<TaskObserver.Result> hookSeen = new CopyOnWriteArrayList<>();
        List<TaskObserver.Result> listenerSeen = new CopyOnWriteArrayList<>();
        List<TaskObserver.Result> observerSeen = new CopyOnWriteArrayList<>();

        BatchResource<String> resource = new BatchResource<>() {
            @Override
            public String open(TopicRef<?> topic, List<Task<?>> tasks) {
                return "opened";
            }

            @Override
            public void beforeCommit(String value, Decisions decisions, Connection connection) {
                decisions.verdicts().forEach(verdict -> beforeCommitSeen.add(describe(verdict)));
            }

            @Override
            public void afterCommit(String value, Decisions decisions) {
                decisions.verdicts().forEach(verdict -> afterCommitSeen.add(describe(verdict)));
            }
        };

        Extension hooks = Extension.of("capture", context -> {
            context.completionHook(completing -> completing.tasks().forEach(completed -> hookSeen.add(completed.result())));
            context.batchListener((topic, completed) -> completed.forEach(item -> listenerSeen.add(item.result())));
        });

        TaskObserver observer = new TaskObserver() {
            @Override
            public BatchObservation batch(TopicRef<?> topic, List<Task<?>> tasks) {
                return new BatchObservation() {
                    @Override
                    public void completed(Map<Result, Integer> results) {
                        results.forEach((result, count) -> {
                            for (int i = 0; i < count; i++) {
                                observerSeen.add(result);
                            }
                        });
                    }
                };
            }
        };

        try (TaskEngine engine = TaskEngine.builder()
            .store(new InMemoryTaskStore(ManualClock.startingNow()))
            .observer(observer)
            .extension(hooks)
            .configure("events", tasks -> tasks
                .topic(EVENTS, batch -> batch.decide(task -> switch (task.payload()) {
                    case "ok" -> {
                        task.push(DOWNSTREAM, task.identifier(), "child");
                        yield Decision.success("full-output");
                    }
                    default -> Decision.filtered("full-reason");
                }), options -> options.ephemeral().resources(resource))
                .topic(DOWNSTREAM, batch -> batch.decide(task -> Decision.success())))
            .build().start()) {

            TaskTester tester = TaskTester.of(engine);
            long okId = engine.tasks().independently().push(EVENTS, "a", "ok").id();
            long skipId = engine.tasks().independently().push(EVENTS, "b", "skip").id();
            tester.awaitIdle();

            assertThat(engine.admin().find(okId)).isEmpty();
            assertThat(engine.admin().find(skipId)).isEmpty();
            assertThat(beforeCommitSeen).containsExactlyInAnyOrder("a:success:full-output", "b:filtered:full-reason");
            assertThat(afterCommitSeen).containsExactlyInAnyOrder("a:success:full-output", "b:filtered:full-reason");
            assertThat(hookSeen).contains(TaskObserver.Result.SUCCEEDED, TaskObserver.Result.FILTERED);
            assertThat(listenerSeen).contains(TaskObserver.Result.SUCCEEDED, TaskObserver.Result.FILTERED);
            assertThat(observerSeen).contains(TaskObserver.Result.SUCCEEDED, TaskObserver.Result.FILTERED);
            assertThat(tester.pushed(DOWNSTREAM)).singleElement().extracting(Creation::payload).isEqualTo("child");
        }
    }

    @Test
    void failed_before_commit_rolls_back_ephemeral_delete_and_preserves_task_as_dead_letter() throws Exception {
        BatchResource<String> failingResource = new BatchResource<>() {
            @Override
            public String open(TopicRef<?> topic, List<Task<?>> tasks) {
                return "opened";
            }

            @Override
            public void beforeCommit(String value, Decisions decisions, Connection connection) throws SQLException {
                throw new SQLException("downstream write failed");
            }
        };

        try (TaskEngine engine = TaskEngine.builder()
            .store(new InMemoryTaskStore(ManualClock.startingNow()))
            .configure("events", tasks -> tasks.topic(EVENTS, batch -> batch.decide(task -> Decision.success("done")),
                options -> options.ephemeral().retry(Retry.none()).resources(failingResource)))
            .build().start()) {

            TaskTester tester = TaskTester.of(engine);
            long id = engine.tasks().independently().push(EVENTS, "a", "payload-a").id();
            tester.awaitIdle();

            TaskView view = engine.admin().find(id).orElseThrow();
            assertThat(view.state()).isEqualTo("dead_letter");
            assertThat(view.payload()).isEqualTo("payload-a");
            assertThat(view.error()).contains("downstream write failed");
        }
    }

    @Test
    void steady_state_postgres_completing_ten_thousand_ephemeral_tasks_leaves_zero_rows_without_purge(PostgresDatabase database) throws Exception {
        int total = 10_000;
        AtomicInteger processed = new AtomicInteger();
        try (TaskEngine engine = TaskEngine.builder()
            .dataSource(database.newPool("ephemeral", 12))
            .globals(globals -> globals.housekeeping(housekeeping -> housekeeping.purgeEvery(Duration.ofHours(24))))
            .configure("events", tasks -> tasks.topic(EVENTS, batch -> {
                processed.addAndGet(batch.tasks().size());
                return batch.decide(task -> (task.id() % 10 == 0) ? Decision.filtered("sampled-out") : Decision.success("ok"));
            }, options -> options.ephemeral().batchSize(500).concurrency(4)))
            .build().start()) {

            EngineHealth.JobStatus beforePush = retentionJob(engine);

            int chunk = 1_000;
            for (int offset = 0; offset < total; offset += chunk) {
                int start = offset;
                List<Creation<String>> creations = IntStream.range(start, start + chunk)
                    .mapToObj(i -> Creation.of("event-" + i, "payload-" + i))
                    .toList();
                engine.tasks().independently().push(EVENTS, Insertion.APPEND, creations);
            }

            await("all 10,000 ephemeral tasks processed", Duration.ofSeconds(30), () -> processed.get() == total);
            await("queue and task tables empty", Duration.ofSeconds(10),
                () -> database.count("SELECT count(*) FROM pgtasks.queue") == 0
                    && database.count("SELECT count(*) FROM pgtasks.task") == 0);

            assertThat(database.count("SELECT count(*) FROM pgtasks.queue")).isZero();
            assertThat(database.count("SELECT count(*) FROM pgtasks.task")).isZero();
            assertThat(retentionJob(engine).lastRun()).as("no retention purge ran during the 10,000-task run").isEqualTo(beforePush.lastRun());
        }
    }

    private static EngineHealth.JobStatus retentionJob(TaskEngine engine) {
        return engine.health().jobs().stream()
            .filter(job -> job.name().equals("retention"))
            .findFirst()
            .orElseThrow();
    }

    private static String describe(Decisions.Verdict verdict) {
        return switch (verdict.decision()) {
            case Decision.Success success -> verdict.task().identifier() + ":success:" + success.output();
            case Decision.Filtered filtered -> verdict.task().identifier() + ":filtered:" + filtered.reason();
            default -> verdict.task().identifier() + ":" + verdict.decision();
        };
    }
}
