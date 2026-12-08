package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.PayloadContext;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One activation of a run: the {@link Flow} its workflow runs with. Each call takes the next seq
 * of the thread's cursor (the workflow's, or a branch's under it); one the journal has returns what
 * it says, and one it doesn't does the work and journals it, in a transaction fenced by the
 * activation number, so an activation that lost its run to a later one writes nothing more.
 */
final class Activation implements Flow {

    private static final Logger LOGGER = LoggerFactory.getLogger(Activation.class);

    private static final String STEP = "step";
    /** A step that failed and waits for its next attempt: replaced by the step once it ends. */
    private static final String STEP_RETRY = "step_retry";
    private static final String SLEEP = "sleep";
    /** An await that found no signal and waits: replaced by its signal or its timeout. */
    private static final String AWAIT = "await";
    private static final String SIGNAL = "signal";
    private static final String TIMEOUT = "timeout";
    private static final String NOW = "now";
    private static final String UUID_KIND = "uuid";
    private static final String RANDOM = "random";
    private static final String CHILD = "child";
    private static final String ANY = "any";
    private static final String COMPENSATION = "compensation";
    private static final String VERSION = "version";
    private static final String PUBLISH = "publish";
    private static final Set<String> STEP_KINDS = Set.of(STEP, STEP_RETRY);
    private static final Set<String> AWAIT_KINDS = Set.of(AWAIT, SIGNAL, TIMEOUT);
    /** A step's next attempt waits on the activation's thread up to this long; longer, the run waits. */
    static final Duration INLINE_RETRY_MAX = Duration.ofSeconds(5);
    /** The signal a child run sends its parent when it finishes. */
    private static final String CHILD_SIGNAL = "~child:";

    private final FlowRunner runner;
    private final RunView run;
    /** The journal as loaded: read by every thread of the activation, never changed. */
    private final Map<String, EventView> journal = new HashMap<>();
    /** The seqs of the journal the code has come to again. */
    private final Set<String> consumed = ConcurrentHashMap.newKeySet();
    private final Map<Thread, Cursor> cursors = new ConcurrentHashMap<>();
    private final Cursor root = new Cursor("");
    private final ClassLoader loader;
    /** After how many checkpoints of this activation a test wants it to crash. */
    private final int crashAfter;
    private final AtomicInteger ordinal = new AtomicInteger();
    private final AtomicInteger written = new AtomicInteger();
    /** What this activation journaled and its listeners weren't told yet: told once it commits. */
    private final java.util.Queue<EventView> fresh = new java.util.concurrent.ConcurrentLinkedQueue<>();
    /** Whether this only replays the journal, stopping where the code would do new work: {@link FlowTester#replay}. */
    private volatile boolean replayOnly;
    private volatile @Nullable FlowInterrupt interrupt;
    private volatile @Nullable NonDeterminismException nonDeterminism;
    /** Why the run is to stop, if it is: the first call that does new work throws. */
    private volatile @Nullable String cancelReason;
    private volatile @Nullable CancelledException cancellation;
    private final List<Compensation> compensations = Collections.synchronizedList(new ArrayList<>());
    private volatile boolean compensating;
    private volatile boolean warnedLength;

    /** One thread's place in the journal: the workflow's, or a branch's, whose seqs are {@code <prefix>.<n>}. */
    private static final class Cursor {
        final String prefix;
        int count;
        /** The wait this thread's code ended in, remembered if the code swallows it. */
        volatile @Nullable FlowInterrupt waiting;
        /** Set on a branch of {@link #any} that lost: its next call ends it. */
        volatile boolean dropped;

        Cursor(String prefix) {
            this.prefix = prefix;
        }

        String next() {
            return at(++count);
        }

        String peek() {
            return at(count + 1);
        }

        void back() {
            count--;
        }

        private String at(int n) {
            return prefix.isEmpty() ? String.valueOf(n) : prefix + "." + n;
        }
    }

    private record Compensation(String name, StepOptions options, Step<?> work) {
    }

    Activation(FlowRunner runner, RunView run, List<EventView> events, ClassLoader loader, int crashAfter, @Nullable String cancelReason) {
        this.runner = runner;
        this.run = run;
        this.loader = loader;
        this.crashAfter = crashAfter;
        this.cancelReason = cancelReason;
        int next = 0;
        for (EventView event : events) {
            journal.put(event.seq(), event);
            next = Math.max(next, event.ordinal() + 1);
        }
        ordinal.set(next);
        cursors.put(Thread.currentThread(), root);
    }

    @Override
    public String workflow() {
        return run.workflow();
    }

    @Override
    public String runKey() {
        return run.runKey();
    }

    @Override
    public long runId() {
        return run.runId();
    }

    @Override
    public long activation() {
        return run.activation();
    }

    /** What ended the activation from inside a call, if anything did, swallowed or not: a stop, or the workflow's wait. */
    @Nullable FlowInterrupt interrupt() {
        FlowInterrupt stop = interrupt;
        return stop != null ? stop : root.waiting;
    }

    /** The cancellation thrown into the workflow, if one was, caught or not. */
    @Nullable CancelledException cancellation() {
        return cancellation;
    }

    /** The mismatch with the journal, if the code made one, caught or not. */
    @Nullable NonDeterminismException nonDeterminism() {
        return nonDeterminism;
    }

    /**
     * The workflow returned: checks it ended where its journal does. A workflow that returns
     * without coming to every call its journal has changed since the journal was written.
     */
    void returned() {
        guard();
        journal.keySet().stream().filter(seq -> !consumed.contains(seq)).min(Seqs.ORDER).ifPresent(seq -> {
            EventView event = Objects.requireNonNull(journal.get(seq));
            throw nonDeterministic("The workflow returned without coming to journal seq " + seq + " (" + describe(event.kind(), event.name())
                + "): the code changed since the run started");
        });
    }

    // --- steps

    @Override
    public <R extends @Nullable Object> R step(String name, Step<R> work) {
        return step(name, StepOptions.DEFAULT, work);
    }

    @Override
    public <R extends @Nullable Object> R step(String name, StepOptions options, Step<R> work) {
        Objects.requireNonNull(work, "work");
        return execute(name, options, key -> work.run(), null);
    }

    @Override
    public <R extends @Nullable Object> R call(String name, Call<R> work) {
        return call(name, StepOptions.DEFAULT, work);
    }

    @Override
    public <R extends @Nullable Object> R call(String name, StepOptions options, Call<R> work) {
        return execute(name, options, Objects.requireNonNull(work, "work"), null);
    }

    @Override
    public <R extends @Nullable Object> R transact(String name, Transactional<R> work) {
        return transact(name, StepOptions.DEFAULT, work);
    }

    @Override
    public <R extends @Nullable Object> R transact(String name, StepOptions options, Transactional<R> work) {
        return execute(name, options, null, Objects.requireNonNull(work, "work"));
    }

    /** What a step threw, carried out of the checkpoint's transaction so it rolls back. */
    private static final class StepThrew extends RuntimeException {
        private static final long serialVersionUID = 1L;

        StepThrew(Exception cause) {
            super(cause);
        }
    }

    @SuppressWarnings({"unchecked", "NullAway"}) // R is nullable: a step may return null
    private <R extends @Nullable Object> R execute(String name, StepOptions options, @Nullable Call<R> outside, @Nullable Transactional<R> inside) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(options, "options");
        String at = guard().next();
        EventView done = replayed(at, STEP_KINDS, name);
        if (done != null && done.kind().equals(STEP)) {
            return (R) result(done);
        }
        beforeNewWork();
        int first = 1;
        Instant started = runner.now();
        if (done != null) {
            // Failed before and waits for its next attempt: due yet?
            Instant due = Instant.parse(Objects.requireNonNull(done.result()));
            if (runner.now().isBefore(due)) {
                throw waitFor("attempt " + (done.attempts() + 1) + " of step '" + name + "'", due);
            }
            first = done.attempts() + 1;
            started = done.startedAt() == null ? started : done.startedAt();
        }
        boolean replace = done != null;
        String key = run.workflow() + "/" + run.runKey() + "/" + at;
        Encoded encoded;
        for (int attempt = first; ; attempt++) {
            try {
                encoded = inside != null ? inTransaction(at, name, attempt, started, replace, inside)
                    : outside(at, name, attempt, started, replace, key, Objects.requireNonNull(outside));
                break;
            } catch (FlowInterrupt stop) {
                throw stop;
            } catch (Exception failure) {
                Exception cause = failure instanceof StepThrew threw ? (Exception) Objects.requireNonNull(threw.getCause()) : failure;
                String type = cause.getClass().getName();
                String message = cause.getMessage() == null ? null : Errors.cut(cause.getMessage());
                if (attempt >= options.attempts() || !options.retryOn().test(cause)) {
                    checkpoint(new EventView(at, nextOrdinal(), STEP, name, null, null, type, message, attempt, started, runner.now()), replace);
                    throw new StepFailedException(name, type, message, attempt, cause);
                }
                Duration delay = options.delayAfter(attempt);
                if (delay.compareTo(INLINE_RETRY_MAX) > 0) {
                    // Too long to hold a thread for: the run waits, and an activation then makes the next attempt.
                    Instant due = runner.now().plus(delay);
                    checkpoint(new EventView(at, nextOrdinal(), STEP_RETRY, name, due.toString(), null, type, message, attempt, started,
                        runner.now()), replace);
                    throw waitFor("attempt " + (attempt + 1) + " of step '" + name + "'", due);
                }
                pause(delay);
            }
        }
        // What a step returns the first time is what it will return on replay: decoded from what was journaled.
        return (R) decode(encoded.text(), encoded.type());
    }

    private <R extends @Nullable Object> Encoded outside(String at, String name, int attempt, Instant started, boolean replace, String key,
        Call<R> work) throws Exception {
        Encoded encoded = encode(work.run(key));
        checkpoint(new EventView(at, nextOrdinal(), STEP, name, encoded.text(), encoded.type(), null, null, attempt, started, runner.now()),
            replace);
        return encoded;
    }

    /** Runs the work and journals it in one transaction, fenced first, so both commit or neither does. */
    private <R extends @Nullable Object> Encoded inTransaction(String at, String name, int attempt, Instant started, boolean replace,
        Transactional<R> work) {
        return checkpointed(name, transaction -> {
            if (!runner.store().fence(transaction, run.runId(), run.activation())) {
                throw fenced();
            }
            Encoded result;
            try {
                result = encode(work.run(transaction.connection()));
            } catch (Exception threw) {
                throw new StepThrew(threw);
            }
            append(transaction, new EventView(at, nextOrdinal(), STEP, name, result.text(), result.type(), null, null, attempt, started,
                runner.now()), replace);
            return result;
        });
    }

    private @Nullable Object result(EventView event) {
        if (event.failed()) {
            throw new StepFailedException(Objects.requireNonNull(event.name()), Objects.requireNonNull(event.errorType()), event.error(),
                event.attempts(), null);
        }
        return decode(event.result(), event.resultType());
    }

    private void pause(Duration delay) {
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw stopped(FlowInterrupt.Reason.INFRASTRUCTURE, "Interrupted while waiting to try a step again", e);
        }
    }

    // --- values journaled once

    @Override
    public Instant now() {
        String at = guard().next();
        EventView done = replayed(at, Set.of(NOW), null);
        if (done != null) {
            return Instant.parse(Objects.requireNonNull(done.result()));
        }
        beforeNewWork();
        Instant now = runner.now();
        checkpoint(new EventView(at, nextOrdinal(), NOW, null, now.toString(), null, null, null, 1, null, now), false);
        return now;
    }

    @Override
    public UUID uuid() {
        String at = guard().next();
        EventView done = replayed(at, Set.of(UUID_KIND), null);
        if (done != null) {
            return UUID.fromString(Objects.requireNonNull(done.result()));
        }
        beforeNewWork();
        UUID uuid = UUID.randomUUID();
        checkpoint(new EventView(at, nextOrdinal(), UUID_KIND, null, uuid.toString(), null, null, null, 1, null, runner.now()), false);
        return uuid;
    }

    @Override
    public Random random() {
        String at = guard().next();
        EventView done = replayed(at, Set.of(RANDOM), null);
        if (done != null) {
            return new Random(Long.parseLong(Objects.requireNonNull(done.result())));
        }
        beforeNewWork();
        long seed = new java.security.SecureRandom().nextLong();
        checkpoint(new EventView(at, nextOrdinal(), RANDOM, null, Long.toString(seed), null, null, null, 1, null, runner.now()), false);
        return new Random(seed);
    }

    @Override
    public int version(String changeId, int minSupported, int current) {
        Objects.requireNonNull(changeId, "changeId");
        if (minSupported < DEFAULT_VERSION || current < 1 || minSupported > current) {
            throw new IllegalArgumentException("A change's versions go from " + DEFAULT_VERSION + " up, with current at least 1 and at least "
                + "minSupported: not " + minSupported + ".." + current);
        }
        Cursor cursor = guard();
        String at = cursor.next();
        EventView event = journal.get(at);
        int version;
        if (event != null && event.kind().equals(VERSION) && changeId.equals(event.name())) {
            consumed.add(at);
            version = Integer.parseInt(Objects.requireNonNull(event.result()));
        } else if (event != null) {
            // The run got past here before the call existed: its journal has the next call at this seq.
            cursor.back();
            version = DEFAULT_VERSION;
        } else {
            beforeNewWork();
            checkpoint(new EventView(at, nextOrdinal(), VERSION, changeId, Integer.toString(current), null, null, null, 1, null, runner.now()),
                false);
            version = current;
        }
        if (version < minSupported || version > current) {
            throw nonDeterministic("The run took version " + version + " of change '" + changeId + "', but the code supports only "
                + minSupported + " to " + current);
        }
        return version;
    }

    @Override
    public void publish(String key, Object value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        String at = guard().next();
        if (replayed(at, Set.of(PUBLISH), key) != null) {
            return;
        }
        beforeNewWork();
        Encoded encoded = encode(value);
        Instant now = runner.now();
        checkpointed("publishing '" + key + "'", transaction -> {
            runner.store().publish(transaction, run.runId(), key,
                new FlowStore.Value(Objects.requireNonNull(encoded.text()), Objects.requireNonNull(encoded.type())), now);
            append(transaction, new EventView(at, nextOrdinal(), PUBLISH, key, null, null, null, null, 1, null, now), false);
            return null;
        });
    }

    // --- waiting

    @Override
    public void sleep(Duration duration) {
        Objects.requireNonNull(duration, "duration");
        if (duration.isNegative()) {
            throw new IllegalArgumentException("A sleep can't be negative: " + duration);
        }
        sleep(duration, null);
    }

    @Override
    public void sleepUntil(Instant time) {
        sleep(null, Objects.requireNonNull(time, "time"));
    }

    private void sleep(@Nullable Duration duration, @Nullable Instant time) {
        Cursor cursor = guard();
        String at = cursor.next();
        EventView done = replayed(at, Set.of(SLEEP), null);
        Instant due;
        if (done == null) {
            beforeNewWork();
            Instant now = runner.now();
            due = time != null ? time : now.plus(Objects.requireNonNull(duration));
            checkpoint(new EventView(at, nextOrdinal(), SLEEP, null, due.toString(), null, null, null, 1, now, now), false);
        } else {
            due = Instant.parse(Objects.requireNonNull(done.result()));
        }
        // Over once it is due, or once the code went on past it: the journal has what came next.
        if (journal.containsKey(cursor.peek()) || !runner.now().isBefore(due)) {
            return;
        }
        beforeNewWork();
        throw waitFor("a timer", due);
    }

    @Override
    public <T> T await(SignalRef<T> signal) {
        Objects.requireNonNull(signal, "signal");
        return payload(signal, awaitSignal(signal.name(), null, "signal '" + signal.name() + "'", typed(signal)).orElseThrow());
    }

    @Override
    public <T> Optional<T> await(SignalRef<T> signal, Duration timeout) {
        Objects.requireNonNull(signal, "signal");
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("A timeout can't be negative: " + timeout);
        }
        return awaitSignal(signal.name(), timeout, "signal '" + signal.name() + "'", typed(signal)).map(received -> payload(signal, received));
    }

    private <T> T payload(SignalRef<T> signal, FlowStore.Signal received) {
        return runner.context().codec(signal.type()).decode(received.payload());
    }

    /**
     * A signal as it is journaled: as sent, or for one an operator typed (as JSON, say), as the
     * signal's codec stores such text ({@link io.github.khopland.pgtasks.PayloadCodec#encodeText}),
     * encrypted if the codec encrypts.
     */
    private UnaryOperator<FlowStore.Signal> typed(SignalRef<?> signal) {
        return received -> {
            if (!FlowRunner.OPERATOR_SIGNAL.equals(received.payloadType())) {
                return received;
            }
            ExtensionContext context = runner.context();
            String typed = context.codec(String.class).decode(received.payload());
            String text = PayloadContext.of("flow." + run.workflow(), run.runKey()).call(() -> context.codec(signal.type()).encodeText(typed));
            return new FlowStore.Signal(text, received.payloadType());
        };
    }

    /** Waits for the oldest signal of the name, or until the timeout: empty then. */
    private Optional<FlowStore.Signal> awaitSignal(String name, @Nullable Duration timeout, String what, UnaryOperator<FlowStore.Signal> journaled) {
        String at = guard().next();
        EventView done = replayed(at, AWAIT_KINDS, name);
        if (done != null && done.kind().equals(SIGNAL)) {
            return Optional.of(new FlowStore.Signal(Objects.requireNonNull(done.result()), Objects.requireNonNull(done.resultType())));
        }
        if (done != null && done.kind().equals(TIMEOUT)) {
            if (timeout == null) {
                throw nonDeterministic("Journal seq " + at + " is an await of '" + name + "' that timed out, but the code now awaits it "
                    + "without a timeout: the code changed since the run started");
            }
            return Optional.empty();
        }
        beforeNewWork();
        Instant now = runner.now();
        Instant started = done == null || done.startedAt() == null ? now : done.startedAt();
        @Nullable Instant due = done != null ? (done.result() == null ? null : Instant.parse(done.result()))
            : timeout == null ? null : now.plus(timeout);
        boolean replace = done != null;
        // The oldest signal of the name, consumed in the transaction that journals it.
        Optional<FlowStore.Signal> taken = inCheckpoint("'" + name + "'", transaction -> {
            Optional<FlowStore.Signal> found = runner.store().take(transaction, run.runId(), name, at).map(journaled);
            if (found.isPresent()) {
                append(transaction, new EventView(at, nextOrdinal(), SIGNAL, name, found.get().payload(), found.get().payloadType(), null, null,
                    1, started, runner.now()), replace);
            }
            return found;
        });
        if (taken.isPresent()) {
            wrote();
            return taken;
        }
        if (due != null && !now.isBefore(due)) {
            checkpoint(new EventView(at, nextOrdinal(), TIMEOUT, name, null, null, null, null, 1, started, now), replace);
            return Optional.empty();
        }
        if (done == null) {
            checkpoint(new EventView(at, nextOrdinal(), AWAIT, name, due == null ? null : due.toString(), null, null, null, 1, now, now), false);
        }
        beforeNewWork();
        throw waitFor(what, due);
    }

    // --- children

    /** The name of the signal a child run sends its parent when it finishes. */
    static String childSignal(String workflow, String key) {
        return CHILD_SIGNAL + workflow + "/" + key;
    }

    @Override
    public <I, O> ChildHandle<O> startChild(WorkflowRef<I, O> workflow, String key, I input) {
        Objects.requireNonNull(workflow, "workflow");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(input, "input");
        WorkflowRegistration<?, ?> registration = runner.registration(workflow);
        String name = workflow.name() + "/" + key;
        String at = guard().next();
        if (replayed(at, Set.of(CHILD), name) == null) {
            beforeNewWork();
            String encoded = runner.encode(workflow.input(), input, workflow.name(), key);
            Instant now = runner.now();
            try {
                checkpointed("child " + name, transaction -> {
                    startChild(transaction, registration, key, encoded, now);
                    append(transaction, new EventView(at, nextOrdinal(), CHILD, name, null, null, null, null, 1, now, now), false);
                    return null;
                });
            } catch (StepThrew threw) {
                throw (RuntimeException) Objects.requireNonNull(threw.getCause());
            }
        }
        return new Child<>(workflow, key);
    }

    private void startChild(StoreTransaction transaction, WorkflowRegistration<?, ?> registration, String key, String input, Instant now)
        throws Exception {
        FlowStore store = runner.store();
        String workflow = registration.ref().name();
        Duration deadline = registration.options().deadline();
        if (store.insert(transaction, new FlowStore.NewRun(workflow, key, registration.options().version(), input,
            registration.ref().input().getName(), deadline == null ? null : now.plus(deadline), run.runId()), now)) {
            runner.context().tasks(transaction).push(Flows.topic(registration.ref()), Insertion.APPEND,
                Creation.of(key, input).withDedupKey("start:" + key));
            return;
        }
        RunView existing = store.find(transaction, workflow, key).orElseThrow();
        if (!store.adopt(transaction, existing.runId(), run.runId())) {
            throw new StepThrew(new IllegalStateException("Run " + workflow + "/" + key + " is the child of run " + existing.parentRunId()
                + " already"));
        }
        if (existing.status().finished()) {
            runner.toParent(transaction, existing.workflow(), existing.runKey(), run.runId(), existing.status(), existing.output(),
                existing.error(), false);
        }
    }

    /** A child of this run, awaited through the signal it sends when it finishes. */
    private final class Child<O> implements ChildHandle<O> {

        private final WorkflowRef<?, O> workflow;
        private final String key;

        Child(WorkflowRef<?, O> workflow, String key) {
            this.workflow = workflow;
            this.key = key;
        }

        @Override
        public WorkflowRef<?, O> workflow() {
            return workflow;
        }

        @Override
        public String key() {
            return key;
        }

        @Override
        public @Nullable O result() {
            FlowStore.Signal done = awaitSignal(childSignal(workflow.name(), key), null, "child run " + workflow.name() + "/" + key,
                UnaryOperator.identity()).orElseThrow();
            return FlowRunner.childOutcome(runner.context(), workflow, key, done);
        }
    }

    // --- branches

    /** How a branch ended. */
    private record Outcome<R>(boolean returned, @Nullable R value, @Nullable Throwable thrown) {
    }

    @Override
    public <R extends @Nullable Object> List<R> all(List<Branch<R>> branches) throws Exception {
        Objects.requireNonNull(branches, "branches");
        String at = guard().next();
        notJournaled(at, "all(...)");
        List<Outcome<R>> outcomes = runBranches(at, branches, null);
        guard();
        for (Outcome<R> outcome : outcomes) {
            Throwable thrown = outcome.thrown();
            if (thrown != null && !isWait(thrown)) {
                throw rethrow(thrown);
            }
        }
        waits(outcomes);
        List<R> results = new ArrayList<>();
        outcomes.forEach(outcome -> results.add(outcome.value()));
        return results;
    }

    @Override
    @SuppressWarnings({"unchecked", "NullAway"}) // R is nullable: a branch may return null
    public <R extends @Nullable Object> R any(List<Branch<R>> branches) throws Exception {
        Objects.requireNonNull(branches, "branches");
        if (branches.isEmpty()) {
            throw new IllegalArgumentException("any(...) needs a branch");
        }
        String at = guard().next();
        EventView done = replayed(at, Set.of(ANY), null);
        if (done != null) {
            consumeUnder(at);
            return (R) decode(done.result(), done.resultType());
        }
        AtomicInteger winner = new AtomicInteger(-1);
        List<Outcome<R>> outcomes = runBranches(at, branches, winner);
        guard();
        consumeUnder(at);
        int won = winner.get();
        if (won >= 0) {
            beforeNewWork();
            Encoded encoded = encode(outcomes.get(won).value());
            checkpoint(new EventView(at, nextOrdinal(), ANY, null, encoded.text(), encoded.type(), null, null, won + 1, null, runner.now()), false);
            return (R) decode(encoded.text(), encoded.type());
        }
        waits(outcomes);
        throw rethrow(Objects.requireNonNull(outcomes.getFirst().thrown()));
    }

    /** Runs each branch on a virtual thread of its own, under its cursor, and waits for all; with {@code winner}, the first to return wins. */
    private <R extends @Nullable Object> List<Outcome<R>> runBranches(String at, List<Branch<R>> branches, @Nullable AtomicInteger winner) {
        List<Cursor> under = new ArrayList<>();
        Map<Integer, Outcome<R>> outcomes = new ConcurrentHashMap<>();
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < branches.size(); i++) {
            Branch<R> branch = Objects.requireNonNull(branches.get(i), "branch");
            Cursor cursor = new Cursor(at + "." + (i + 1));
            under.add(cursor);
            int index = i;
            threads.add(Thread.ofVirtual().name("flow-" + run.runId() + "-branch-" + cursor.prefix).unstarted(() -> {
                cursors.put(Thread.currentThread(), cursor);
                try {
                    R value = branch.run();
                    outcomes.put(index, new Outcome<>(true, value, null));
                    if (winner != null && winner.compareAndSet(-1, index)) {
                        under.forEach(other -> other.dropped = !isSame(other, cursor));
                    }
                } catch (Throwable thrown) {
                    FlowInterrupt waiting = cursor.waiting;
                    outcomes.put(index, new Outcome<>(false, null, waiting != null ? waiting : thrown));
                } finally {
                    cursors.remove(Thread.currentThread());
                }
            }));
        }
        threads.forEach(Thread::start);
        try {
            for (Thread thread : threads) {
                thread.join();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            under.forEach(cursor -> cursor.dropped = true);
            throw stopped(FlowInterrupt.Reason.INFRASTRUCTURE, "Interrupted while running branches", e);
        }
        List<Outcome<R>> ended = new ArrayList<>();
        for (int i = 0; i < branches.size(); i++) {
            ended.add(Objects.requireNonNull(outcomes.get(i)));
        }
        return ended;
    }

    @SuppressWarnings("ReferenceEquality") // this cursor, not an equal one
    private static boolean isSame(Cursor one, Cursor other) {
        return one == other;
    }

    private static boolean isWait(Throwable thrown) {
        return thrown instanceof FlowInterrupt stop && (stop.reason() == FlowInterrupt.Reason.WAIT || stop.reason() == FlowInterrupt.Reason.DROPPED);
    }

    /** If branches wait, the code calling them waits: until the soonest of their times, if any has one. */
    private <R extends @Nullable Object> void waits(List<Outcome<R>> outcomes) {
        List<FlowInterrupt> waits = outcomes.stream().map(Outcome::thrown).filter(thrown -> thrown instanceof FlowInterrupt stop
            && stop.reason() == FlowInterrupt.Reason.WAIT).map(FlowInterrupt.class::cast).toList();
        if (waits.isEmpty()) {
            return;
        }
        Instant soonest = waits.stream().map(FlowInterrupt::wakeAt).filter(Objects::nonNull).min(Instant::compareTo).orElse(null);
        throw waitFor(waits.stream().map(FlowInterrupt::waitingFor).filter(Objects::nonNull).distinct().collect(Collectors.joining(", ")), soonest);
    }

    private static Exception rethrow(Throwable thrown) {
        if (thrown instanceof Error error) {
            throw error;
        }
        return (Exception) thrown;
    }

    /** Marks the journal under a seq as come to: the branches of an {@code any}, whose losers may have journaled calls it won't make again. */
    private void consumeUnder(String at) {
        String prefix = at + ".";
        journal.keySet().stream().filter(seq -> seq.startsWith(prefix)).forEach(consumed::add);
    }

    private void notJournaled(String at, String call) {
        EventView event = journal.get(at);
        if (event != null) {
            throw nonDeterministic("Journal seq " + at + " is " + describe(event.kind(), event.name()) + ", but the code now calls " + call
                + ": the code changed since the run started");
        }
    }

    // --- compensation

    @Override
    public void onFailure(String name, Step<?> compensation) {
        onFailure(name, StepOptions.DEFAULT, compensation);
    }

    @Override
    public void onFailure(String name, StepOptions options, Step<?> compensation) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(compensation, "compensation");
        String at = guard().next();
        if (replayed(at, Set.of(COMPENSATION), name) == null) {
            beforeNewWork();
            checkpoint(new EventView(at, nextOrdinal(), COMPENSATION, name, null, null, null, null, 1, null, runner.now()), false);
        }
        compensations.add(new Compensation(name, options, compensation));
    }

    /** Whether the workflow registered compensations. */
    boolean compensates() {
        return !compensations.isEmpty();
    }

    /**
     * Runs the compensations, last registered first, as steps on the workflow's thread: what a
     * compensation threw after its last attempt, or null if they all ran. A wait or a stop throws.
     */
    @Nullable StepFailedException compensate() {
        compensating = true;
        root.waiting = null;
        List<Compensation> undo = new ArrayList<>(compensations);
        Collections.reverse(undo);
        for (Compensation compensation : undo) {
            try {
                step("undo " + compensation.name(), compensation.options(), compensation.work());
            } catch (StepFailedException failed) {
                return failed;
            }
        }
        return null;
    }

    // --- continuing as new

    @Override
    public void continueAsNew(Object input) {
        Objects.requireNonNull(input, "input");
        guard();
        cancellable();
        FlowInterrupt stop = FlowInterrupt.continuing(input);
        interrupt = stop;
        throw stop;
    }

    // --- the journal

    /** Checks the call is allowed now, on a thread of the run's: what ended the activation, if anything, is thrown again. */
    private Cursor guard() {
        Cursor cursor = cursors.get(Thread.currentThread());
        if (cursor == null) {
            throw new IllegalStateException("A Flow is used only on the thread that runs the workflow or one of its branches, not on "
                + Thread.currentThread());
        }
        FlowInterrupt stop = interrupt;
        if (stop != null) {
            throw stop;
        }
        FlowInterrupt waiting = cursor.waiting;
        if (waiting != null) {
            throw waiting;
        }
        if (cursor.dropped) {
            FlowInterrupt dropped = new FlowInterrupt(FlowInterrupt.Reason.DROPPED, "Another branch of any(...) returned first", null);
            cursor.waiting = dropped;
            throw dropped;
        }
        NonDeterminismException mismatch = nonDeterminism;
        if (mismatch != null) {
            throw mismatch;
        }
        CancelledException cancelled = cancellation;
        if (cancelled != null && !compensating) {
            throw cancelled;
        }
        return cursor;
    }

    /** How many events of the journal the code came to. */
    int consumed() {
        return (int) consumed.stream().filter(journal::containsKey).count();
    }

    /** Makes this only replay the journal, stopping where the code would do new work. */
    void replayOnly() {
        replayOnly = true;
    }

    private void replayEnds() {
        if (replayOnly) {
            throw stopped(FlowInterrupt.Reason.REPLAYED, "The replay came to the end of the journal", null);
        }
    }

    /** Throws into the workflow if the run is to stop or its journal is full, before it does new work. */
    private void beforeNewWork() {
        replayEnds();
        cancellable();
        int length = journal.size() + written.get();
        if (length >= MAX_JOURNAL) {
            throw new IllegalStateException("Run " + run.runId() + " (" + run.workflow() + "/" + run.runKey() + ") journaled " + length
                + " events, the most a run may: continue it as new (Flow.continueAsNew) before it gets there");
        }
        if (!warnedLength && length >= MAX_JOURNAL * 8 / 10) {
            warnedLength = true;
            LOGGER.warn("Run {} ({}/{}) journaled {} events of the {} a run may: continue it as new (Flow.continueAsNew)", run.runId(),
                run.workflow(), run.runKey(), length, MAX_JOURNAL);
        }
    }

    private void cancellable() {
        String reason = cancelReason;
        if (reason != null && !compensating) {
            CancelledException cancelled = new CancelledException(reason);
            cancellation = cancelled;
            throw cancelled;
        }
    }

    /** What the journal has at this seq, checked against the call the code makes now; null if nothing. */
    private @Nullable EventView replayed(String at, Set<String> kinds, @Nullable String name) {
        EventView event = journal.get(at);
        if (event == null) {
            return null;
        }
        if (!kinds.contains(event.kind()) || !Objects.equals(event.name(), name)) {
            String kind = kinds.contains(STEP) ? STEP : kinds.contains(AWAIT) ? AWAIT : kinds.iterator().next();
            throw nonDeterministic("Journal seq " + at + " is " + describe(event.kind(), event.name()) + ", but the code now calls "
                + describe(kind, name) + ": the code changed since the run started");
        }
        consumed.add(at);
        return event;
    }

    private static String describe(String kind, @Nullable String name) {
        return name == null ? kind + "()" : kind + " '" + name + "'";
    }

    private NonDeterminismException nonDeterministic(String message) {
        NonDeterminismException mismatch = new NonDeterminismException("Run " + run.runId() + " (" + run.workflow() + "/" + run.runKey() + "): " + message);
        nonDeterminism = mismatch;
        return mismatch;
    }

    private int nextOrdinal() {
        return ordinal.getAndIncrement();
    }

    /** Journals an event in a transaction of its own; with {@code replace}, in place of the wait at its seq. */
    private void checkpoint(EventView event, boolean replace) {
        checkpointed(describe(event.kind(), event.name()), transaction -> {
            append(transaction, event, replace);
            return null;
        });
    }

    private void append(StoreTransaction transaction, EventView event, boolean replace) throws Exception {
        switch (runner.store().append(transaction, run.runId(), run.activation(), event, replace, event.finishedAt())) {
            case WRITTEN -> {
            }
            case CANCEL_REQUESTED -> {
                // Cancelled while this activation ran: its next call throws.
                if (cancelReason == null) {
                    cancelReason = runner.store().find(transaction, run.runId()).map(RunView::cancelRequested).orElse("cancelled");
                }
            }
            case FENCED -> throw fenced();
        }
        fresh.add(event);
        transaction.onRollback(() -> fresh.remove(event));
    }

    /**
     * Runs a checkpoint's transaction: what it journals counts once it commits. A failure of the
     * store ends the activation; one a step threw comes out as it was, to be tried again.
     */
    private <T extends @Nullable Object> T checkpointed(String what, ExtensionContext.Work<T> work) {
        T result = inCheckpoint(what, work);
        wrote();
        return result;
    }

    /** Runs a checkpoint's transaction; {@link #wrote()} counts it once it journaled something. */
    private <T extends @Nullable Object> T inCheckpoint(String what, ExtensionContext.Work<T> work) {
        replayEnds();
        try {
            return runner.context().transact("Journaling " + what + " of run " + run.runId(), work);
        } catch (FlowInterrupt | StepThrew passed) {
            throw passed;
        } catch (RuntimeException failure) {
            throw stopped(FlowInterrupt.Reason.INFRASTRUCTURE, "A checkpoint of run " + run.runId() + " failed: " + failure.getMessage(), failure);
        }
    }

    /** A checkpoint committed: a crash here if a test asked for one. */
    private void wrote() {
        for (EventView event = fresh.poll(); event != null; event = fresh.poll()) {
            if (event.kind().equals(STEP)) {
                EventView step = event;
                runner.tell(listener -> listener.step(run, step));
            }
        }
        if (written.incrementAndGet() == crashAfter) {
            throw stopped(FlowInterrupt.Reason.CRASH, "Crashed after checkpoint " + crashAfter + ", as the test asked", null);
        }
    }

    private FlowInterrupt fenced() {
        return stopped(FlowInterrupt.Reason.FENCED, "Run " + run.runId() + " has an activation after " + run.activation()
            + ": this one lost the run (its claim went stale) and stops", null);
    }

    private FlowInterrupt stopped(FlowInterrupt.Reason reason, String message, @Nullable Throwable cause) {
        FlowInterrupt stop = new FlowInterrupt(reason, message, cause);
        interrupt = stop;
        return stop;
    }

    /** Ends this thread's code: it waits for this, until this time if any. */
    private FlowInterrupt waitFor(String what, @Nullable Instant until) {
        FlowInterrupt wait = FlowInterrupt.waiting(what, until);
        Objects.requireNonNull(cursors.get(Thread.currentThread())).waiting = wait;
        return wait;
    }

    // --- values as stored

    /** A value as journaled: its encoding and the class to decode it as. */
    record Encoded(@Nullable String text, @Nullable String type) {
    }

    @SuppressWarnings("unchecked")
    private <R extends @Nullable Object> Encoded encode(R value) {
        if (value == null) {
            return new Encoded(null, null);
        }
        Class<Object> type = (Class<Object>) value.getClass();
        return new Encoded(runner.encode(type, value, run.workflow(), run.runKey()), type.getName());
    }

    private @Nullable Object decode(@Nullable String text, @Nullable String type) {
        if (text == null || type == null) {
            return null;
        }
        Class<?> decoded;
        try {
            decoded = Class.forName(type, false, loader);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("Run " + run.runId() + " journaled a " + type + ", which this node can't load", e);
        }
        return runner.context().codec(decoded).decode(text);
    }
}
