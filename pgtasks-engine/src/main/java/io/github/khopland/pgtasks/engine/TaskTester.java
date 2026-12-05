package io.github.khopland.pgtasks.engine;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.QueueCounts;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.jspecify.annotations.Nullable;

/**
 * Test helpers for one or more engines that share a store: jump the clock, wait until nothing
 * is left to do, drain a topic (or run only that one), deliver tasks twice, and capture committed
 * pushes. Clock jumps need the in-memory store with a {@link ManualClock}; the rest works on any
 * store.
 */
public final class TaskTester {

    /** One creation of a committed push, as the code pushed it, and what the push did with it. */
    public record Captured<T>(TopicRef<T> topic, Insertion insertion, Creation<T> creation, Pushed result) {
    }

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    private final List<TaskEngine> engines;
    private final TaskStore store;
    private final List<Captured<?>> captured = new CopyOnWriteArrayList<>();
    /** The topics whose tasks are delivered twice; see {@link #deliverTwice}. */
    private final Set<String> twice = ConcurrentHashMap.newKeySet();
    /** The tasks whose first completion was thrown away, so it isn't thrown away again. */
    private final Set<Long> lost = ConcurrentHashMap.newKeySet();

    @SuppressWarnings("ReferenceEquality") // the same store instance, not an equal one
    private TaskTester(List<TaskEngine> engines) {
        if (engines.isEmpty()) {
            throw new IllegalArgumentException("Give the tester at least one engine");
        }
        this.engines = List.copyOf(engines);
        this.store = engines.getFirst().store();
        for (TaskEngine engine : engines) {
            if (engine.store() != store) {
                throw new IllegalArgumentException("Every engine must share one store");
            }
            engine.defaultTasks().observe(this::capture);
            engine.testerControls().lose(this::loses);
        }
    }

    /** A tester for these engines, which must share one store: the nodes of one test cluster. */
    public static TaskTester of(TaskEngine... engines) {
        return new TaskTester(List.of(engines));
    }

    /** A tester for these engines, which must share one store. */
    public static TaskTester of(List<TaskEngine> engines) {
        return new TaskTester(engines);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void capture(TopicRef<?> topic, Insertion insertion, List<? extends Creation<?>> creations, List<Pushed> results) {
        for (int index = 0; index < creations.size(); index++) {
            captured.add(new Captured(topic, insertion, creations.get(index), results.get(index)));
        }
    }

    /**
     * Moves the store's clock forward, then runs every engine's housekeeping at once: the engines
     * were alive all along, so they all heartbeat first; then the housekeeping leader requeues
     * tasks of dead nodes, promotes due tasks, applies retention and snapshots counts, each
     * extension leader job runs on the node holding its lease, and every engine runs its
     * extensions' every-node jobs, such as recurring tasks that came due. Needs a store with a
     * {@link ManualClock}.
     */
    public Instant advance(Duration duration) {
        if (!(store.clock() instanceof ManualClock clock)) {
            throw new IllegalStateException("advance(...) needs a store with a ManualClock, such as new InMemoryTaskStore(ManualClock.startingNow())");
        }
        Instant now = clock.advance(duration);
        housekeep();
        return now;
    }

    /** Waits, up to 30 s, until no engine has anything left to do now; see {@link #awaitIdle(Duration)}. */
    public void awaitIdle() {
        awaitIdle(DEFAULT_TIMEOUT);
    }

    /**
     * Waits until no engine has anything left to do now: every topic polled after the last wake-up
     * and found nothing, no batch is running, and a whole round claimed nothing new. Doesn't move
     * the clock, so delayed tasks and retries stay where they are.
     */
    public void awaitIdle(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            long before = claimed();
            housekeep();
            Map<TopicWorker<?>, Long> marks = new HashMap<>();
            for (TaskEngine engine : engines) {
                for (TopicWorker<?> worker : engine.workers()) {
                    marks.put(worker, worker.claims());
                    worker.wake();
                }
            }
            while (!marks.entrySet().stream().allMatch(mark -> mark.getKey().quietSince(mark.getValue()))) {
                if (System.nanoTime() > deadline) {
                    List<String> busy = marks.entrySet().stream()
                        .filter(mark -> !mark.getKey().quietSince(mark.getValue()))
                        .map(mark -> mark.getKey().topic().ref().name())
                        .toList();
                    throw new IllegalStateException("Not idle after " + timeout + "; still busy: " + busy);
                }
                pause();
            }
            if (claimed() == before) {
                return;
            }
        }
    }

    /**
     * Runs until nothing in the topic can run any more, jumping the clock past delays, backoffs
     * and the waits of claim gates (such as a circuit breaker's next probe) when the store has a
     * {@link ManualClock}. Suspended and dead-lettered tasks stay, and a topic a gate holds back
     * for good doesn't drain, nor does a paused topic. Every engine's topics run meanwhile, not only
     * this one, and see the clock jumps too; {@link #drainOnly(TopicRef)} and {@link #claimOnly}
     * hold the others back.
     */
    public QueueCounts drain(TopicRef<?> topic) {
        return drain(topic, DEFAULT_TIMEOUT);
    }

    /**
     * Like {@link #drain(TopicRef)}, waiting at most this long in real time.
     *
     * @return the topic's counts once nothing in it can run
     * @throws IllegalStateException if the topic hasn't drained in time
     */
    public QueueCounts drain(TopicRef<?> topic, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            awaitIdle(Duration.ofNanos(Math.max(1, deadline - System.nanoTime())));
            QueueCounts counts = counts(topic);
            Instant next = counts.nextRunAt();
            if (counts.ready() > 0) {
                // Ready tasks that a claim gate holds back until then.
                Instant held = engines.stream().flatMap(engine -> engine.workers().stream())
                    .filter(worker -> worker.topic().ref().name().equals(topic.name()))
                    .map(TopicWorker::heldBack).filter(Objects::nonNull).map(each -> Objects.requireNonNull(each).until())
                    .min(Instant::compareTo).orElse(null);
                next = held == null || (next != null && next.isBefore(held)) ? next : held;
            }
            if (next == null) {
                return counts;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Could not drain " + topic + " within " + timeout + ": " + counts);
            }
            Duration until = Duration.between(store.clock().instant(), next);
            if (store.clock() instanceof ManualClock) {
                advance(until.isNegative() ? Duration.ZERO : until);
            } else if (until.isPositive()) {
                sleep(until);
            }
        }
    }

    /** Drains only this topic, waiting at most 30 s; see {@link #drainOnly(TopicRef, Duration)}. */
    public QueueCounts drainOnly(TopicRef<?> topic) {
        return drainOnly(topic, DEFAULT_TIMEOUT);
    }

    /**
     * Like {@link #drain(TopicRef, Duration)}, but only this topic's workers claim meanwhile, as in
     * {@link #claimOnly(TopicRef)}: what the topic pushes downstream stays queued for the test to
     * look at. Every topic claims again once it returns or throws.
     *
     * <p>Other topics are held back from the call on. What this topic ran before it, as soon as
     * the test pushed its input, may have been taken further downstream already; to hold the
     * other topics back from before the push, push and drain inside {@code claimOnly}.
     *
     * @return the topic's counts once nothing in it can run
     * @throws IllegalStateException if the topic hasn't drained in time
     */
    public QueueCounts drainOnly(TopicRef<?> topic, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        try (Hold ignored = claimOnly(topic, deadline, timeout)) {
            return drain(topic, Duration.ofNanos(Math.max(1, deadline - System.nanoTime())));
        }
    }

    /**
     * Holds back every topic's workers but this one's, on these engines, until the hold is closed,
     * so a test can push a step's input and run that step alone, with what it pushes downstream
     * left queued:
     *
     * <pre>{@code
     * try (TaskTester.Hold hold = tester.claimOnly(ORDERS)) {
     *     tasks.independently().push(ORDERS, "o-1", order);
     *     tester.drain(ORDERS);
     *     assertThat(tester.counts(INVOICES).ready()).isEqualTo(1);
     * }
     * }</pre>
     *
     * Held back in this process's memory, not with {@link TaskAdmin#pause pause}: other nodes on
     * the store aren't affected, and nothing stays paused if the test fails. A batch another topic
     * claimed before the call finishes first, within 30 s; then nothing but this topic is claimed.
     * Housekeeping and clock jumps act on every topic as before: delayed tasks of the held topics
     * come due, and wait to be claimed. Closing the hold puts back whatever was held before it.
     *
     * @throws IllegalStateException if a batch of another topic still runs after 30 s
     */
    public Hold claimOnly(TopicRef<?> topic) {
        return claimOnly(topic, System.nanoTime() + DEFAULT_TIMEOUT.toNanos(), DEFAULT_TIMEOUT);
    }

    /** What {@link #claimOnly} holds back, until closed. */
    public static final class Hold implements AutoCloseable {

        private final Runnable release;
        private boolean closed;

        private Hold(Runnable release) {
            this.release = release;
        }

        /** Lets the topics held back claim again, as before the hold. */
        @Override
        public synchronized void close() {
            if (!closed) {
                closed = true;
                release.run();
            }
        }
    }

    private Hold claimOnly(TopicRef<?> topic, long deadline, Duration timeout) {
        String name = topic.name();
        Map<TaskEngine, @Nullable Predicate<String>> before = new HashMap<>();
        Hold hold = new Hold(() -> {
            for (TaskEngine engine : engines) {
                engine.testerControls().hold(before.get(engine));
                engine.workers().forEach(TopicWorker::wake);
            }
        });
        try {
            // First hold back everything, this topic too, and wait until no other topic's claim
            // that started before the hold is under way; then let this topic go. So nothing this
            // topic pushes is claimed by another topic that was polling just then.
            for (TaskEngine engine : engines) {
                before.put(engine, engine.testerControls().hold(each -> true));
            }
            Map<TopicWorker<?>, Long> marks = new HashMap<>();
            for (TaskEngine engine : engines) {
                for (TopicWorker<?> worker : engine.workers()) {
                    if (!worker.topic().ref().name().equals(name)) {
                        marks.put(worker, worker.claims());
                        worker.wake();
                    }
                }
            }
            while (!marks.entrySet().stream().allMatch(mark -> mark.getKey().heldSince(mark.getValue()))) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("Could not hold back the topics other than " + topic + " within " + timeout
                        + ": a batch they claimed before still runs");
                }
                pause();
            }
            for (TaskEngine engine : engines) {
                engine.testerControls().hold(each -> !each.equals(name));
                engine.wake(name);
            }
            return hold;
        } catch (RuntimeException | Error e) {
            hold.close();
            throw e;
        }
    }

    /**
     * Delivers every task of the topic twice from now on, to prove that its handler and batch
     * resources survive at-least-once delivery. This simulates a node that dies just before its
     * completion commits: the handler runs and has its side effects, every resource reviews the
     * decisions and writes its {@code beforeCommit} effects, the completion hooks run, and then the
     * completion's transaction is rolled back, so the decisions, the downstream pushes and the
     * resources' JDBC writes are all lost, and {@code afterCommit} and the batch listeners never
     * run. The task is delivered again, the same task: same id, identifier, payload, headers and
     * idempotency key, and that completion commits.
     *
     * <p>Unlike a real crash, the tasks are handed back at once, without counting the attempt (the
     * second delivery has the same attempt number), rather than after the node's expiry, which
     * counts it; nothing else of the node is affected. As in a crash,
     * a completion is lost whole: a task batched with one run for the first time runs again too.
     * Lasts until {@link #deliverOnce(TopicRef)}.
     */
    public void deliverTwice(TopicRef<?> topic) {
        twice.add(topic.name());
    }

    /** Stops delivering the topic's tasks twice; see {@link #deliverTwice(TopicRef)}. */
    public void deliverOnce(TopicRef<?> topic) {
        twice.remove(topic.name());
    }

    /** Whether to throw away the completion of a batch of these tasks: the first of any of them, in a topic delivered twice. */
    private boolean loses(String topic, List<Long> taskIds) {
        if (!twice.contains(topic)) {
            return false;
        }
        boolean first = false;
        for (Long id : taskIds) {
            first |= lost.add(id);
        }
        return first;
    }

    /** The committed pushes to a topic, in order. */
    @SuppressWarnings("unchecked")
    public <T> List<Creation<T>> pushed(TopicRef<T> topic) {
        List<Creation<T>> pushed = new ArrayList<>();
        for (Captured<?> each : captured) {
            if (each.topic().name().equals(topic.name()) && each.result().status() != Pushed.Status.PENDING) {
                pushed.add((Creation<T>) each.creation());
            }
        }
        return pushed;
    }

    /** The payloads of the committed pushes to a topic, in order. */
    public <T> List<T> pushedPayloads(TopicRef<T> topic) {
        return pushed(topic).stream().map(Creation::payload).toList();
    }

    /** The identifiers of the committed pushes to a topic, in order. */
    public List<String> pushedIdentifiers(TopicRef<?> topic) {
        return pushed(topic).stream().map(Creation::identifier).toList();
    }

    /** Fails unless exactly this many committed pushes went to the topic, saying which did. */
    public void assertPushed(TopicRef<?> topic, int count) {
        List<String> identifiers = pushedIdentifiers(topic);
        if (identifiers.size() != count) {
            throw new AssertionError("Expected " + count + " push(es) to " + topic + ", but " + identifiers.size() + " committed"
                + (identifiers.isEmpty() ? "" : ", for identifiers " + identifiers));
        }
    }

    /** Fails if any committed push went to the topic. */
    public void assertNothingPushed(TopicRef<?> topic) {
        assertPushed(topic, 0);
    }

    /** The task, finished or not; fails if the store doesn't have it. */
    public TaskView task(long taskId) {
        return find(taskId).orElseThrow(() -> new AssertionError("No task " + taskId));
    }

    /** Every creation of every committed push so far, in order. */
    public List<Captured<?>> captured() {
        return List.copyOf(captured);
    }

    /** Forgets the pushes captured so far. */
    public void clearCaptured() {
        captured.clear();
    }

    /** The topic's unfinished tasks per state, counted now. */
    public QueueCounts counts(TopicRef<?> topic) {
        return read(transaction -> {
            int id = engines.getFirst().defaultTasks().topicId(transaction, topic.name());
            return store.count(transaction, id);
        });
    }

    /** The task, finished or not, if the store has it. */
    public Optional<TaskView> find(long taskId) {
        return read(transaction -> store.find(transaction, taskId));
    }

    @FunctionalInterface
    private interface Read<T> {
        T run(StoreTransaction transaction) throws SQLException;
    }

    private <T> T read(Read<T> read) {
        try {
            return EngineCore.transact(store, read::run);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private long claimed() {
        return engines.stream().flatMap(engine -> engine.workers().stream()).mapToLong(TopicWorker::claimedTasks).sum();
    }

    private void housekeep() {
        try {
            for (TaskEngine engine : engines) {
                engine.heartbeatNow();
            }
            for (TaskEngine engine : engines) {
                engine.runJobsNow();
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void pause() {
        sleep(Duration.ofMillis(2));
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted", e);
        }
    }
}
