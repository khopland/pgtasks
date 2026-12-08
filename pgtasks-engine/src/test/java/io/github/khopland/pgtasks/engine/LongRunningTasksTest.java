package io.github.khopland.pgtasks.engine;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.pgtasks.BatchHandler;
import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Decisions;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskProgress;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Long-running tasks: progress, a deadline the handler extends, and an operator's request that a running task stop. */
class LongRunningTasksTest {

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    private static final TopicRef<String> NEXT = TopicRef.of("next", String.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final MemoryEngines engines = new MemoryEngines();
    private final CountDownLatch release = new CountDownLatch(1);

    @AfterEach
    void tearDown() {
        release.countDown();
        engines.close();
    }

    private Topic<String> next() {
        return Topic.of(NEXT, batch -> batch.decide(task -> Decision.success()));
    }

    private static long push(TaskEngine engine, String identifier) {
        return engine.tasks().independently().push(WORK, Insertion.APPEND, List.of(Creation.of(identifier, "x"))).getFirst().id();
    }

    private static List<Long> push(TaskEngine engine, String... identifiers) {
        return engine.tasks().independently().push(WORK, Insertion.APPEND,
            List.of(identifiers).stream().map(id -> Creation.of(id, "x")).toList()).stream().map(pushed -> pushed.id()).toList();
    }

    private static TaskView view(TaskEngine engine, long id) {
        return engine.admin().find(id).orElseThrow();
    }

    private static void awaitState(TaskEngine engine, long id, String state) throws InterruptedException {
        EngineFixture.await("task " + id + " to be " + state, TIMEOUT, () -> view(engine, id).state().equals(state));
    }

    // --- Progress ------------------------------------------------------------------------------

    @Test
    void progress_a_handler_reports_shows_on_the_running_task_and_goes_with_it() throws Exception {
        CountDownLatch reported = new CountDownLatch(1);
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            task.progress(0.1, "starting");
            task.progress(0.4, "page 12/30");
            reported.countDown();
            release.await();
        }))));
        long id = push(engine, "a");
        assertThat(reported.await(10, TimeUnit.SECONDS)).isTrue();

        EngineFixture.await("the progress to be written", TIMEOUT, () -> view(engine, id).progress() != null
            && "page 12/30".equals(view(engine, id).progress().message()));
        TaskProgress progress = view(engine, id).progress();
        assertThat(progress.fraction()).isEqualTo(0.4);
        assertThat(view(engine, id).state()).isEqualTo("active");

        release.countDown();
        awaitState(engine, id, "succeeded");
        assertThat(view(engine, id).progress()).isNull();
    }

    @Test
    void a_message_alone_is_progress_too() throws Exception {
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            task.progress("waiting for the upstream export");
            release.await();
        }))));
        long id = push(engine, "a");

        EngineFixture.await("the progress to be written", TIMEOUT, () -> view(engine, id).progress() != null);
        assertThat(view(engine, id).progress().fraction()).isNull();
        assertThat(view(engine, id).progress().message()).isEqualTo("waiting for the upstream export");
    }

    @Test
    void however_often_handlers_report_a_node_writes_at_most_about_once_a_second() throws Exception {
        AtomicInteger writes = new AtomicInteger();
        TaskStore counting = countingProgressWrites(engines.store, writes);
        AtomicInteger started = new AtomicInteger();
        TaskEngine engine = engines.add(new TaskEngine(counting, MemoryEngines.settings("node-a").withNotifier(engines.store.notifier()),
            List.of(Topic.of(WORK, batch -> batch.decideConcurrently(4, task -> {
                started.incrementAndGet();
                long until = System.nanoTime() + Duration.ofMillis(2_500).toNanos();
                for (int i = 0; System.nanoTime() < until; i++) {
                    task.progress(Math.min(1.0, i / 1e7), "step " + i);
                    Thread.onSpinWait();
                }
                return Decision.success();
            })).with(TopicSettings.defaults().withBatchSize(4))))).start();
        List<Long> ids = push(engine, "a", "b", "c", "d");

        for (long id : ids) {
            awaitState(engine, id, "succeeded");
        }
        assertThat(started).hasValue(4);
        assertThat(writes.get()).as("millions of reports from four tasks over 2.5 s").isBetween(1, 5);
    }

    @Test
    void a_batch_handler_reports_progress_of_its_tasks_by_task() throws Exception {
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, batch -> {
            for (Task<String> task : batch.tasks()) {
                batch.progress(task, 0.5, "half of " + task.identifier());
            }
            assertThatThrownBy(() -> batch.progress(Task.of(WORK, -1, "elsewhere", "x"), 0.5, null))
                .isInstanceOf(IllegalArgumentException.class);
            release.await();
            return Decisions.all(batch.tasks(), Decision.success());
        })));
        long id = push(engine, "a");

        EngineFixture.await("the progress to be written", TIMEOUT, () -> view(engine, id).progress() != null);
        assertThat(view(engine, id).progress().message()).isEqualTo("half of a");
    }

    @Test
    void a_fraction_out_of_range_is_refused_where_it_is_reported() throws Exception {
        AtomicReference<Throwable> refused = new AtomicReference<>();
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            try {
                task.progress(1.5, null);
            } catch (IllegalArgumentException e) {
                refused.set(e);
            }
        }))));
        long id = push(engine, "a");

        awaitState(engine, id, "succeeded");
        assertThat(refused.get()).hasMessageContaining("from 0 to 1");
    }

    // --- Deadline ------------------------------------------------------------------------------

    @Test
    void a_handler_that_extends_its_deadline_runs_past_the_topic_s_batch_deadline() throws Exception {
        AtomicReference<Instant> before = new AtomicReference<>();
        AtomicReference<Instant> after = new AtomicReference<>();
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            before.set(task.deadline());
            after.set(task.extendDeadline(Duration.ofSeconds(30)));
            Thread.sleep(800);
        })).with(TopicSettings.defaults().withBatchDeadline(Duration.ofMillis(300)))));
        long id = push(engine, "a");

        awaitState(engine, id, "succeeded");
        assertThat(view(engine, id).attempt()).as("not cut off at 300 ms").isEqualTo(1);
        assertThat(after.get()).isAfter(before.get().plusSeconds(25));
    }

    @Test
    void an_extension_never_moves_the_deadline_earlier() throws Exception {
        AtomicReference<Instant> first = new AtomicReference<>();
        AtomicReference<Instant> second = new AtomicReference<>();
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            first.set(task.extendDeadline(Duration.ofMinutes(10)));
            second.set(task.extendDeadline(Duration.ofSeconds(1)));
        }))));
        long id = push(engine, "a");

        awaitState(engine, id, "succeeded");
        assertThat(second.get()).isAfterOrEqualTo(first.get().minusMillis(50));
    }

    @Test
    void without_an_extension_the_batch_deadline_still_cuts_the_handler_off() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            if (runs.incrementAndGet() == 1) {
                Thread.sleep(Duration.ofMinutes(5));
            }
        })).with(TopicSettings.defaults().withBatchDeadline(Duration.ofMillis(300)))));
        long id = push(engine, "a");

        engines.tester().drain(WORK);
        assertThat(view(engine, id).state()).isEqualTo("succeeded");
        assertThat(view(engine, id).attempt()).isEqualTo(2);
    }

    @Test
    void health_doesn_t_count_a_task_whose_deadline_was_extended_as_stuck() throws Exception {
        CountDownLatch extended = new CountDownLatch(1);
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            task.extendDeadline(Duration.ofMinutes(10));
            extended.countDown();
            release.await();
        })).with(TopicSettings.defaults().withBatchDeadline(Duration.ofMillis(100)))));
        long id = push(engine, "a");
        assertThat(extended.await(10, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(400);

        assertThat(view(engine, id).state()).isEqualTo("active");
        assertThat(engine.health().stuck()).isEmpty();
    }

    // --- Cancelling a running task -------------------------------------------------------------

    @Test
    void a_running_task_asked_to_stop_is_interrupted_and_finishes_as_cancelled() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            running.countDown();
            try {
                Thread.sleep(Duration.ofMinutes(5));
            } catch (InterruptedException e) {
                interrupted.set(task.cancelRequested());
                throw e;
            }
            task.push(NEXT, "never", "x");
        })), next()));
        long id = push(engine, "a");
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

        assertThat(engine.admin().cancel("work", List.of(id))).as("cancel leaves a running task alone").isZero();
        assertThat(engine.admin().cancelRunning("work", List.of(id))).isEqualTo(1);

        awaitState(engine, id, "cancelled");
        TaskView view = view(engine, id);
        assertThat(view.outcome()).isEqualTo(Outcome.CANCELLED);
        assertThat(view.output()).isEqualTo(RunningTask.CANCELLED);
        assertThat(view.attempt()).isEqualTo(1);
        assertThat(interrupted).as("the handler was interrupted, and could tell why").isTrue();
        assertThat(engines.tester().pushedIdentifiers(NEXT)).isEmpty();
    }

    @Test
    void a_handler_that_checks_between_steps_stops_and_its_return_still_counts_as_cancelled() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        AtomicInteger steps = new AtomicInteger();
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            running.countDown();
            while (!task.cancelRequested()) {
                steps.incrementAndGet();
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    // A step that can't be cut short: it finishes, and the loop checks.
                }
            }
            task.push(NEXT, "from-a", "x");
        })), next()));
        long id = push(engine, "a");
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

        engine.admin().cancelRunning("work", TaskQuery.ALL.withIdentifier("a"));

        awaitState(engine, id, "cancelled");
        assertThat(engines.tester().pushedIdentifiers(NEXT)).as("nothing downstream of a cancelled task").isEmpty();
    }

    @Test
    void a_handler_that_ignores_the_request_runs_to_its_end_and_is_recorded_as_cancelled() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        AtomicBoolean finished = new AtomicBoolean();
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            running.countDown();
            long until = System.nanoTime() + Duration.ofMillis(500).toNanos();
            while (System.nanoTime() < until) {
                Thread.onSpinWait();
            }
            finished.set(true);
        }))));
        long id = push(engine, "a");
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

        engine.admin().cancelRunning("work", List.of(id));

        awaitState(engine, id, "cancelled");
        assertThat(finished).isTrue();
    }

    @Test
    void under_decide_the_tasks_after_the_cancelled_one_still_run() throws Exception {
        CountDownLatch blocked = new CountDownLatch(1);
        Set<String> ran = ConcurrentHashMap.newKeySet();
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, batch -> batch.decide(task -> {
            ran.add(task.identifier());
            if (task.identifier().equals("b")) {
                blocked.countDown();
                Thread.sleep(Duration.ofMinutes(5));
            }
            assertThat(Thread.currentThread().isInterrupted()).as("the request's interrupt is cleared").isFalse();
            return Decision.success();
        })).with(TopicSettings.defaults().withBatchSize(3))));
        List<Long> ids = push(engine, "a", "b", "c");
        assertThat(blocked.await(10, TimeUnit.SECONDS)).isTrue();

        engine.admin().cancelRunning("work", List.of(ids.get(1)));

        awaitState(engine, ids.get(2), "succeeded");
        assertThat(view(engine, ids.get(0)).state()).isEqualTo("succeeded");
        assertThat(view(engine, ids.get(1)).state()).isEqualTo("cancelled");
        assertThat(view(engine, ids.get(2)).attempt()).isEqualTo(1);
        assertThat(ran).containsExactlyInAnyOrder("a", "b", "c");
    }

    @Test
    void under_decide_concurrently_only_the_asked_task_stops() throws Exception {
        CountDownLatch blocked = new CountDownLatch(3);
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, batch -> batch.decideConcurrently(3, task -> {
            blocked.countDown();
            if (task.identifier().equals("b")) {
                Thread.sleep(Duration.ofMinutes(5));
            } else {
                release.await();
            }
            return Decision.success();
        })).with(TopicSettings.defaults().withBatchSize(3))));
        List<Long> ids = push(engine, "a", "b", "c");
        assertThat(blocked.await(10, TimeUnit.SECONDS)).isTrue();

        engine.admin().cancelRunning("work", List.of(ids.get(1)));
        Thread.sleep(100);
        release.countDown();

        awaitState(engine, ids.get(1), "cancelled");
        assertThat(view(engine, ids.get(0)).state()).isEqualTo("succeeded");
        assertThat(view(engine, ids.get(2)).state()).isEqualTo("succeeded");
    }

    @Test
    void a_batch_handler_asks_the_batch_which_tasks_were_asked_to_stop() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, batch -> {
            running.countDown();
            Task<String> first = batch.tasks().getFirst();
            while (!batch.cancelRequested(first)) {
                Thread.sleep(10);
            }
            return Decisions.all(batch.tasks(), Decision.success());
        }).with(TopicSettings.defaults().withBatchSize(2))));
        List<Long> ids = push(engine, "a", "b");
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

        engine.admin().cancelRunning("work", List.of(ids.get(0)));

        awaitState(engine, ids.get(0), "cancelled");
        awaitState(engine, ids.get(1), "succeeded");
    }

    @Test
    void a_handler_may_cancel_a_task_itself() throws Exception {
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, batch -> batch.decide(task -> Decision.cancelled("order withdrawn")))));
        long id = push(engine, "a");

        awaitState(engine, id, "cancelled");
        assertThat(view(engine, id).output()).isEqualTo("order withdrawn");
    }

    @Test
    void another_node_hears_the_request_and_stops_its_task() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        engines.start("worker", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            running.countDown();
            Thread.sleep(Duration.ofMinutes(5));
        }))));
        TaskEngine operator = engines.start("operator", List.of());
        long id = push(operator, "a");
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

        assertThat(operator.admin().cancelRunning("work", TaskQuery.ALL)).isEqualTo(1);

        awaitState(operator, id, "cancelled");
    }

    @Test
    void a_task_whose_earlier_run_was_asked_to_stop_is_cancelled_at_its_next_claim_without_running() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        engines.createTopics("work");
        // An earlier run on a node that died: claimed, asked to stop, and never completed.
        long id;
        try (StoreTransaction transaction = engines.store.begin()) {
            int topic = engines.store.findTopic(transaction, "work").orElseThrow();
            id = engines.store.push(transaction, TaskStore.PushRequest.of(topic, Insertion.APPEND,
                List.of(TaskStore.NewTask.of("a", "\"x\"", null)))).getFirst().id();
            int ghost = engines.store.registerNode(transaction, "ghost", null, Duration.ofSeconds(1));
            engines.store.claim(transaction, TaskStore.ClaimRequest.of(topic, ghost, Ordering.FIFO, 1));
            engines.store.requestCancel(transaction, topic, TaskQuery.ALL, 10);
            transaction.commit();
        }
        engines.clock.advance(Duration.ofMinutes(1));
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> runs.incrementAndGet()))));
        EngineFixture.await("the ghost's task to be requeued", TIMEOUT, () -> !view(engine, id).state().equals("active"));
        engines.clock.advance(Duration.ofHours(1));

        awaitState(engine, id, "cancelled");
        assertThat(view(engine, id).output()).isEqualTo(BatchRun.CANCELLED_EARLIER);
        assertThat(runs).as("never ran").hasValue(0);
    }

    @Test
    void a_waiter_on_a_task_cancelled_while_it_ran_is_told() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        TaskEngine engine = engines.start("node-a", List.of(Topic.of(WORK, BatchHandler.each(task -> {
            running.countDown();
            Thread.sleep(Duration.ofMinutes(5));
        }))));
        long id = engine.tasks().independently().push(WORK, Insertion.APPEND, Creation.of("a", "x").awaited()).id();
        var result = engine.tasks().result(id);
        assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

        engine.admin().cancelRunning("work", List.of(id));

        assertThat(result.get(10, TimeUnit.SECONDS).outcome()).isEqualTo(Outcome.CANCELLED);
    }

    /** The store, counting the calls that write progress. */
    private static TaskStore countingProgressWrites(TaskStore store, AtomicInteger writes) {
        InvocationHandler handler = (proxy, method, arguments) -> {
            if (method.getName().equals("recordProgress")) {
                writes.incrementAndGet();
            }
            try {
                return method.invoke(store, arguments);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        };
        return (TaskStore) Proxy.newProxyInstance(TaskStore.class.getClassLoader(), new Class<?>[] {TaskStore.class}, handler);
    }
}
