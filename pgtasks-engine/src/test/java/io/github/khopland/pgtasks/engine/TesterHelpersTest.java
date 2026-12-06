package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.pgtasks.BatchResource;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Decisions;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link TaskTester#drainOnly} and {@link TaskTester#deliverTwice}. */
class TesterHelpersTest {

    private static final TopicRef<String> ORDERS = TopicRef.of("orders", String.class);
    private static final TopicRef<String> INVOICES = TopicRef.of("invoices", String.class);

    private final List<String> invoiced = new CopyOnWriteArrayList<>();

    private TaskConfigurer flow(BatchResource<?>... resources) {
        return tasks -> tasks
            .topic(ORDERS, batch -> batch.decide(task -> {
                task.push(INVOICES, task.identifier(), "invoice for " + task.payload());
                return Decision.success();
            }), options -> options.resources(resources))
            .topic(INVOICES, batch -> batch.decide(task -> {
                invoiced.add(task.payload());
                return Decision.success();
            }));
    }

    @Test
    void claim_only_runs_one_step_and_leaves_the_next_queued_until_closed() throws Exception {
        try (TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore(ManualClock.startingNow())).configure(flow()).build().start()) {
            TaskTester tester = TaskTester.of(engine);
            try (TaskTester.Hold hold = tester.claimOnly(ORDERS)) {
                engine.tasks().independently().push(ORDERS, "o-1", "o-1");
                engine.tasks().independently().push(ORDERS, "o-2", "o-2");

                assertThat(tester.drain(ORDERS).total()).isZero();

                assertThat(invoiced).isEmpty();
                assertThat(tester.counts(INVOICES).ready()).isEqualTo(2);
                tester.assertPushed(INVOICES, 2);
                // Held in memory only: nothing is paused in the store.
                assertThat(engine.admin().topic(INVOICES.name()).orElseThrow().pausedAt()).isNull();
            }
            tester.awaitIdle();
            assertThat(invoiced).containsExactlyInAnyOrder("invoice for o-1", "invoice for o-2");
        }
    }

    @Test
    void drain_only_holds_the_downstream_topic_back_while_it_runs() throws Exception {
        CountDownLatch go = new CountDownLatch(1);
        List<Boolean> heldWhileRunning = new CopyOnWriteArrayList<>();
        AtomicReference<TaskEngine> started = new AtomicReference<>();
        TaskConfigurer gated = tasks -> tasks
            .topic(ORDERS, batch -> batch.decide(task -> {
                // Waits until drainOnly holds the other topics back, so the invoice can't run before it.
                go.await(5, TimeUnit.SECONDS);
                task.push(INVOICES, task.identifier(), "invoice for " + task.payload());
                return Decision.success();
            }))
            .topic(INVOICES, batch -> batch.decide(task -> {
                // drain waits for every running batch, so one claimed during drainOnly would run while the hold is on.
                heldWhileRunning.add(started.get().testerControls().holds(INVOICES.name()));
                invoiced.add(task.payload());
                return Decision.success();
            }));
        try (TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore(ManualClock.startingNow())).configure(gated).build().start()) {
            started.set(engine);
            TaskTester tester = TaskTester.of(engine);
            engine.tasks().independently().push(ORDERS, "o-1", "o-1");
            // Lets the order go once the hold is in place: drainOnly first holds every topic back and
            // waits out the claims already under way, then frees ORDERS. Going at the first step would
            // let an invoice claim that started before the hold take the invoice.
            Thread.ofVirtual().start(() -> {
                while (!engine.testerControls().holds(INVOICES.name()) || engine.testerControls().holds(ORDERS.name())) {
                    Thread.onSpinWait();
                }
                go.countDown();
            });

            assertThat(tester.drainOnly(ORDERS).total()).isZero();

            tester.assertPushed(INVOICES, 1);
            assertThat(engine.testerControls().holds(INVOICES.name())).isFalse();
            // Restored: the invoice runs now, and didn't while the order drained.
            tester.awaitIdle();
            assertThat(invoiced).containsExactly("invoice for o-1");
            assertThat(heldWhileRunning).containsExactly(false);
        }
    }

    @Test
    void drain_only_lets_the_other_topics_go_when_it_times_out() throws Exception {
        CountDownLatch slow = new CountDownLatch(1);
        TaskConfigurer slowOrders = tasks -> tasks
            .topic(ORDERS, batch -> batch.decide(task -> {
                slow.await(5, TimeUnit.SECONDS);
                return Decision.success();
            }))
            .topic(INVOICES, batch -> batch.decide(task -> {
                invoiced.add(task.payload());
                return Decision.success();
            }));
        try (TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore()).configure(slowOrders).build().start()) {
            TaskTester tester = TaskTester.of(engine);
            engine.tasks().independently().push(ORDERS, "o-1", "o-1");

            assertThatThrownBy(() -> tester.drainOnly(ORDERS, Duration.ofMillis(300)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Not idle");
            assertThat(engine.testerControls().holds(INVOICES.name())).isFalse();
            slow.countDown();

            engine.tasks().independently().push(INVOICES, "i-1", "afterwards");
            tester.awaitIdle();
            assertThat(invoiced).containsExactly("afterwards");
        }
    }

    /** Notes each delivery when it opens, and charges a card in afterCommit, as a resource would. */
    private static final class Ledger implements BatchResource<List<Task<?>>> {
        final List<String> charged = new CopyOnWriteArrayList<>();
        final List<String> deliveries = new CopyOnWriteArrayList<>();

        @Override
        public List<Task<?>> open(TopicRef<?> topic, List<Task<?>> tasks) {
            tasks.forEach(task -> deliveries.add(task.id() + "/" + task.identifier() + "/" + task.payload() + "/" + task.idempotencyKey()
                + "/" + task.attempt()));
            return tasks;
        }

        @Override
        public void afterCommit(List<Task<?>> tasks, Decisions decisions) {
            tasks.forEach(task -> charged.add(task.idempotencyKey()));
        }
    }

    @Test
    void deliver_twice_runs_the_task_again_after_throwing_its_first_completion_away() throws Exception {
        Ledger ledger = new Ledger();
        try (TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore(ManualClock.startingNow())).configure(flow(ledger)).build().start()) {
            TaskTester tester = TaskTester.of(engine);
            tester.deliverTwice(ORDERS);
            long id = engine.tasks().independently().push(ORDERS, "o-1", "o-1").id();

            tester.drain(ORDERS);

            // The handler ran twice, on the very same task.
            assertThat(ledger.deliveries).hasSize(2);
            assertThat(ledger.deliveries.get(1)).isEqualTo(ledger.deliveries.get(0)).startsWith(id + "/o-1/o-1/").endsWith("/1");
            // The first run's resource writes rolled back with its completion, and its afterCommit never ran.
            assertThat(ledger.charged).hasSize(1);
            // The first completion's downstream push was lost with it: one invoice is committed.
            tester.assertPushed(INVOICES, 1);
            assertThat(tester.task(id).state()).isEqualTo("succeeded");

            // Off again: the next task runs once.
            tester.deliverOnce(ORDERS);
            engine.tasks().independently().push(ORDERS, "o-2", "o-2");
            tester.drain(ORDERS);
            assertThat(ledger.deliveries).hasSize(3);
            assertThat(ledger.charged).hasSize(2);
        }
    }
}
