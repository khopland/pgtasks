package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.TaskFailedException;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.FinishedQuery;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.spi.Notifier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Waiting for a task's result on one node while another runs it: woken by the result channel, or by a heartbeat. */
class PushAndAwaitTest {

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    /** A heartbeat far longer than any test here: only the result channel can wake a waiter in time. */
    private static final Duration NO_HEARTBEAT = Duration.ofHours(1);

    private final MemoryEngines engines = new MemoryEngines();

    @AfterEach
    void close() {
        engines.close();
    }

    /** A node that runs no topics, so it only waits, and hears only through the result channel. */
    private TaskEngine waiter() throws Exception {
        return engines.start("waiter", List.of(), settings -> settings.withHeartbeat(NO_HEARTBEAT, Duration.ofDays(1)));
    }

    private void worker(Decision decision) throws Exception {
        engines.start("worker", List.of(Topic.of(WORK, batch -> batch.decide(task -> decision))
            .with(TopicSettings.defaults().withRetry(Retry.none()))));
    }

    @Test
    void returns_the_output_of_the_handler_on_another_node() throws Exception {
        TaskEngine waiter = waiter();
        engines.start("worker", List.of(Topic.of(WORK, batch -> batch.decide(task -> Decision.success("receipt for " + task.payload())))));

        assertThat(waiter.tasks().pushAndAwait(WORK, "a", "invoice 7", Duration.ofSeconds(10))).isEqualTo("receipt for invoice 7");
        assertThat(waiter.admin().finished("work", FinishedQuery.ALL, 10)).singleElement()
            .satisfies(task -> assertThat(task.headers()).containsEntry(Creation.AWAITED, "true"));
    }

    @Test
    void a_filtered_task_returns_no_output() throws Exception {
        TaskEngine waiter = waiter();
        worker(Decision.filtered("not ours"));

        assertThat(waiter.tasks().pushAndAwait(WORK, "a", "x", Duration.ofSeconds(10))).isNull();
    }

    @Test
    void a_dead_lettered_task_fails_the_wait() throws Exception {
        TaskEngine waiter = waiter();
        worker(Decision.failed("no such customer"));

        assertThatThrownBy(() -> waiter.tasks().pushAndAwait(WORK, "a", "x", Duration.ofSeconds(10)))
            .isInstanceOfSatisfying(TaskFailedException.class, failed -> {
                assertThat(failed.task().queueState()).isEqualTo(QueueState.DEAD_LETTER);
                assertThat(failed.task().error()).contains("no such customer");
            })
            .hasMessageContaining("dead_letter").hasMessageContaining("no such customer");
    }

    @Test
    void a_retry_keeps_it_waiting() throws Exception {
        TaskEngine waiter = waiter();
        AtomicInteger attempts = new AtomicInteger();
        engines.start("worker", List.of(Topic.of(WORK, batch -> batch.decide(task -> attempts.incrementAndGet() == 1
            ? Decision.failed("flaky", Duration.ZERO)
            : Decision.success("second time")))
            .with(TopicSettings.defaults().withRetry(Retry.exponential(Duration.ofMillis(10), Duration.ofMillis(10)).attempts(3)))));

        long id = waiter.tasks().independently().push(WORK, Insertion.APPEND, Creation.of("a", "x").awaited()).id();
        CompletableFuture<TaskView> result = waiter.tasks().result(id);
        EngineFixture.await("the first attempt failed", Duration.ofSeconds(10),
            () -> waiter.admin().find(id).orElseThrow().queueState() == QueueState.RETRYING);
        assertThat(result).isNotDone();
        engines.clock.advance(Duration.ofSeconds(1));

        assertThat(result.get(10, TimeUnit.SECONDS).output()).isEqualTo("second time");
        assertThat(attempts).hasValue(2);
    }

    @Test
    void times_out_and_leaves_the_task_to_run() throws Exception {
        TaskEngine waiter = waiter();
        CountDownLatch release = new CountDownLatch(1);
        engines.start("worker", List.of(Topic.of(WORK, batch -> batch.decide(task -> {
            release.await();
            return Decision.success("late");
        }))));

        assertThatThrownBy(() -> waiter.tasks().pushAndAwait(WORK, "a", "x", Duration.ofMillis(200)))
            .isInstanceOf(TimeoutException.class).hasMessageContaining("didn't finish within");
        release.countDown();
        engines.tester().awaitIdle();
        assertThat(waiter.admin().finished("work", FinishedQuery.ALL, 10))
            .singleElement().satisfies(task -> assertThat(task.output()).isEqualTo("late"));
    }

    @Test
    void refuses_on_a_node_whose_engine_isnt_running_and_pushes_nothing() throws Exception {
        TaskEngine producer = engines.create("producer", List.of(), settings -> settings);
        engines.createTopics("work");
        producer.prepare();

        assertThatThrownBy(() -> producer.tasks().pushAndAwait(WORK, "a", "x", Duration.ofSeconds(1)))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("isn't running");
        assertThatThrownBy(() -> producer.tasks().result(1)).isInstanceOf(IllegalStateException.class);
        assertThat(producer.admin().tasks("work", TaskQuery.ALL, 10)).isEmpty();
    }

    @Test
    void refuses_a_push_that_stores_no_task() throws Exception {
        TaskEngine waiter = waiter();
        engines.createTopics("work");
        waiter.tasks().independently().push(WORK, Insertion.APPEND, Creation.of("a", "first").withDedupKey("order-1"));

        assertThatThrownBy(() -> waiter.tasks().pushAndAwait(WORK, Creation.of("b", "second").withDedupKey("order-1"), Duration.ofSeconds(1)))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("DUPLICATE").hasMessageContaining("order-1");
    }

    @Test
    void a_task_pushed_awaited_in_a_transaction_of_its_own_is_heard_of_at_once() throws Exception {
        TaskEngine waiter = waiter();
        CountDownLatch release = new CountDownLatch(1);
        engines.start("worker", List.of(Topic.of(WORK, batch -> batch.decide(task -> {
            release.await();
            return Decision.success("done");
        }))));

        long id = waiter.tasks().independently().push(WORK, Insertion.APPEND, Creation.of("a", "x").awaited()).id();
        CompletableFuture<TaskView> result = waiter.tasks().result(id);
        assertThat(result).isNotDone();
        // Finishes only once the waiter has looked and found it running: the channel must say so.
        release.countDown();
        TaskView done = result.get(10, TimeUnit.SECONDS);

        assertThat(done.outcome()).isEqualTo(Outcome.SUCCEEDED);
        assertThat(done.output()).isEqualTo("done");
    }

    @Test
    void a_task_that_ends_another_way_is_noticed_on_the_heartbeat() throws Exception {
        // The default test heartbeat, 50 ms: an operator's cancel sends nothing on the result channel.
        TaskEngine waiter = engines.start("waiter", List.of());
        engines.createTopics("work");
        long id = waiter.tasks().independently().push(WORK, Insertion.APPEND, Creation.of("a", "x").asSuspended()).id();
        CompletableFuture<TaskView> result = waiter.tasks().result(id);
        assertThat(result).isNotDone();

        waiter.admin().cancel("work", List.of(id));

        assertThat(result.get(10, TimeUnit.SECONDS).outcome()).isEqualTo(Outcome.CANCELLED);
    }

    @Test
    void a_task_that_doesnt_exist_fails_the_future() throws Exception {
        TaskEngine waiter = waiter();

        assertThatThrownBy(() -> waiter.tasks().result(424242).get(10, TimeUnit.SECONDS))
            .isInstanceOf(ExecutionException.class).cause().isInstanceOf(NoSuchElementException.class).hasMessageContaining("424242");
    }

    @Test
    void an_extension_cant_take_the_result_channel() {
        assertThatThrownBy(() -> TaskEngine.builder().store(engines.store)
            .extension(context -> context.channel(TaskResults.CHANNEL, () -> { }))
            .build())
            .hasStackTraceContaining("Invalid channel 'result'");
    }

    @Test
    void a_long_list_of_ids_is_split_over_messages_postgres_accepts() throws Exception {
        List<String> messages = new CopyOnWriteArrayList<>();
        engines.store.notifier().start(new Notifier.Listener() {
            @Override
            public void ready(int topicId) {
            }

            @Override
            public void notified(String channel, String payload) {
                if (channel.equals(TaskResults.CHANNEL)) {
                    messages.add(payload);
                }
            }

            @Override
            public void missed() {
            }
        }, Set.of(TaskResults.CHANNEL));
        List<Long> ids = new ArrayList<>();
        for (long i = 0; i < 2_000; i++) {
            ids.add(1_000_000_000_000L + i);
        }

        try (var transaction = engines.store.begin()) {
            TaskResults.announce(engines.store, transaction, ids);
            transaction.commit();
        }

        EngineFixture.await("every message arrived", Duration.ofSeconds(10),
            () -> messages.stream().mapToLong(message -> message.split(",").length).sum() == ids.size());
        assertThat(messages).hasSizeGreaterThan(1).allSatisfy(message -> assertThat(message.length()).isLessThan(8_000));
        assertThat(messages.stream().flatMap(message -> Arrays.stream(message.split(","))).map(Long::parseLong).toList())
            .containsExactlyElementsOf(ids);
    }
}
