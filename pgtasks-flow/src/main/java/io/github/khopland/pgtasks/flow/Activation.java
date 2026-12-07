package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;

import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;

/**
 * One activation of a run: the {@link Flow} its workflow runs with. Each call takes the next seq;
 * one the journal has returns what it says, and one it doesn't does the work and journals it, in a
 * transaction fenced by the activation number, so an activation that lost its run to a later one
 * writes nothing more.
 */
final class Activation implements Flow {

    private static final String STEP = "step";
    /** A step that failed and waits for its next attempt: replaced by the step once it ends. */
    private static final String STEP_RETRY = "step_retry";
    private static final String SLEEP = "sleep";
    /** An await that found no signal and waits: replaced by its signal or its timeout. */
    private static final String AWAIT = "await";
    private static final String SIGNAL = "signal";
    private static final String TIMEOUT = "timeout";
    private static final Set<String> STEP_KINDS = Set.of(STEP, STEP_RETRY);
    private static final Set<String> AWAIT_KINDS = Set.of(AWAIT, SIGNAL, TIMEOUT);
    /** A step's next attempt waits on the activation's thread up to this long; longer, the run waits. */
    static final Duration INLINE_RETRY_MAX = Duration.ofSeconds(5);
    private static final String NOW = "now";
    private static final String UUID_KIND = "uuid";
    private static final String RANDOM = "random";

    private final FlowRunner runner;
    private final RunView run;
    private final Map<String, EventView> journal = new HashMap<>();
    private final Thread thread = Thread.currentThread();
    private final ClassLoader loader;
    /** How many checkpoints this activation wrote, for {@link FlowTester}'s crashes. */
    private final int crashAfter;
    private int seq;
    private int ordinal;
    private int written;
    private @Nullable FlowInterrupt interrupt;
    private @Nullable NonDeterminismException nonDeterminism;
    /** Why the run is to stop, if it is: the first call that does new work throws. */
    private @Nullable String cancelReason;
    private @Nullable CancelledException cancellation;

    Activation(FlowRunner runner, RunView run, List<EventView> events, ClassLoader loader, int crashAfter, @Nullable String cancelReason) {
        this.runner = runner;
        this.run = run;
        this.loader = loader;
        this.crashAfter = crashAfter;
        this.cancelReason = cancelReason;
        for (EventView event : events) {
            journal.put(event.seq(), event);
            ordinal = Math.max(ordinal, event.ordinal() + 1);
        }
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

    /** What ended the activation from inside a call, if anything did, swallowed or not. */
    @Nullable FlowInterrupt interrupt() {
        return interrupt;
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
     * before replaying all of it changed since the journal was written.
     */
    void returned() {
        guard();
        if (seq < journal.size()) {
            throw nonDeterministic("The workflow returned after " + seq + " calls, but its journal has " + journal.size()
                + ": the code changed since the run started");
        }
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
        guard();
        String at = String.valueOf(++seq);
        EventView done = replayed(at, STEP_KINDS, name);
        if (done != null && done.kind().equals(STEP)) {
            return (R) result(done);
        }
        cancellable();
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
                    checkpoint(new EventView(at, ordinal, STEP, name, null, null, type, message, attempt, started, runner.now()), replace);
                    throw new StepFailedException(name, type, message, attempt, cause);
                }
                Duration delay = options.delayAfter(attempt);
                if (delay.compareTo(INLINE_RETRY_MAX) > 0) {
                    // Too long to hold a thread for: the run waits, and an activation then makes the next attempt.
                    Instant due = runner.now().plus(delay);
                    checkpoint(new EventView(at, ordinal, STEP_RETRY, name, due.toString(), null, type, message, attempt, started, runner.now()),
                        replace);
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
        checkpoint(new EventView(at, ordinal, STEP, name, encoded.text(), encoded.type(), null, null, attempt, started, runner.now()), replace);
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
            append(transaction, new EventView(at, ordinal, STEP, name, result.text(), result.type(), null, null, attempt, started, runner.now()),
                replace);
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
        guard();
        String at = String.valueOf(++seq);
        EventView done = replayed(at, Set.of(NOW), null);
        if (done != null) {
            return Instant.parse(Objects.requireNonNull(done.result()));
        }
        cancellable();
        Instant now = runner.now();
        checkpoint(new EventView(at, ordinal, NOW, null, now.toString(), null, null, null, 1, null, now), false);
        return now;
    }

    @Override
    public UUID uuid() {
        guard();
        String at = String.valueOf(++seq);
        EventView done = replayed(at, Set.of(UUID_KIND), null);
        if (done != null) {
            return UUID.fromString(Objects.requireNonNull(done.result()));
        }
        cancellable();
        UUID uuid = UUID.randomUUID();
        checkpoint(new EventView(at, ordinal, UUID_KIND, null, uuid.toString(), null, null, null, 1, null, runner.now()), false);
        return uuid;
    }

    @Override
    public Random random() {
        guard();
        String at = String.valueOf(++seq);
        EventView done = replayed(at, Set.of(RANDOM), null);
        if (done != null) {
            return new Random(Long.parseLong(Objects.requireNonNull(done.result())));
        }
        cancellable();
        long seed = new java.security.SecureRandom().nextLong();
        checkpoint(new EventView(at, ordinal, RANDOM, null, Long.toString(seed), null, null, null, 1, null, runner.now()), false);
        return new Random(seed);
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
        guard();
        String at = String.valueOf(++seq);
        EventView done = replayed(at, Set.of(SLEEP), null);
        Instant due;
        if (done == null) {
            cancellable();
            Instant now = runner.now();
            due = time != null ? time : now.plus(Objects.requireNonNull(duration));
            checkpoint(new EventView(at, ordinal, SLEEP, null, due.toString(), null, null, null, 1, now, now), false);
        } else {
            due = Instant.parse(Objects.requireNonNull(done.result()));
        }
        // Over once it is due, or once the code went on past it: the journal has what came next.
        if (journal.containsKey(String.valueOf(seq + 1)) || !runner.now().isBefore(due)) {
            return;
        }
        cancellable();
        throw waitFor("a timer", due);
    }

    @Override
    public <T> T await(SignalRef<T> signal) {
        Objects.requireNonNull(signal, "signal");
        return awaitSignal(signal, null).orElseThrow();
    }

    @Override
    public <T> Optional<T> await(SignalRef<T> signal, Duration timeout) {
        Objects.requireNonNull(signal, "signal");
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("A timeout can't be negative: " + timeout);
        }
        return awaitSignal(signal, timeout);
    }

    private <T> Optional<T> awaitSignal(SignalRef<T> signal, @Nullable Duration timeout) {
        guard();
        String at = String.valueOf(++seq);
        EventView done = replayed(at, AWAIT_KINDS, signal.name());
        if (done != null && done.kind().equals(SIGNAL)) {
            return Optional.of(payload(signal, Objects.requireNonNull(done.result())));
        }
        if (done != null && done.kind().equals(TIMEOUT)) {
            if (timeout == null) {
                throw nonDeterministic("Journal seq " + at + " is an await of signal '" + signal.name() + "' that timed out, but the code now "
                    + "awaits it without a timeout: the code changed since the run started");
            }
            return Optional.empty();
        }
        cancellable();
        Instant now = runner.now();
        @Nullable Instant due = done != null ? (done.result() == null ? null : Instant.parse(done.result()))
            : timeout == null ? null : now.plus(timeout);
        boolean replace = done != null;
        // The oldest signal of the name, consumed in the transaction that journals it.
        Optional<FlowStore.Signal> taken = inCheckpoint("signal '" + signal.name() + "'", transaction -> {
            Optional<FlowStore.Signal> found = runner.store().take(transaction, run.runId(), signal.name(), at);
            if (found.isPresent()) {
                append(transaction, new EventView(at, ordinal, SIGNAL, signal.name(), found.get().payload(), found.get().payloadType(), null, null,
                    1, done == null ? now : done.startedAt(), runner.now()), replace);
            }
            return found;
        });
        if (taken.isPresent()) {
            wrote();
            return Optional.of(payload(signal, taken.get().payload()));
        }
        if (due != null && !now.isBefore(due)) {
            checkpoint(new EventView(at, ordinal, TIMEOUT, signal.name(), null, null, null, null, 1, done == null ? now : done.startedAt(), now),
                replace);
            return Optional.empty();
        }
        if (done == null) {
            checkpoint(new EventView(at, ordinal, AWAIT, signal.name(), due == null ? null : due.toString(), null, null, null, 1, now, now), false);
        }
        cancellable();
        throw waitFor("signal '" + signal.name() + "'", due);
    }

    private <T> T payload(SignalRef<T> signal, String payload) {
        return runner.context().codec(signal.type()).decode(payload);
    }

    /** Ends the activation: the run waits for this, until this time if any. */
    private FlowInterrupt waitFor(String what, @Nullable Instant until) {
        FlowInterrupt wait = FlowInterrupt.waiting(what, until);
        interrupt = wait;
        return wait;
    }

    /** Throws into the workflow if the run is to stop, before it does new work. */
    private void cancellable() {
        String reason = cancelReason;
        if (reason != null) {
            CancelledException cancelled = new CancelledException(reason);
            cancellation = cancelled;
            throw cancelled;
        }
    }

    // --- the journal

    /** Checks the call is allowed now: on the workflow's thread, and not after the activation ended. */
    private void guard() {
        if (Thread.currentThread() != thread) {
            throw new IllegalStateException("A Flow is used only on the thread that runs the workflow, not on " + Thread.currentThread());
        }
        FlowInterrupt stop = interrupt;
        if (stop != null) {
            throw stop;
        }
        NonDeterminismException mismatch = nonDeterminism;
        if (mismatch != null) {
            throw mismatch;
        }
        CancelledException cancelled = cancellation;
        if (cancelled != null) {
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
        try {
            return runner.context().transact("Journaling " + what + " of run " + run.runId(), work);
        } catch (FlowInterrupt | StepThrew passed) {
            throw passed;
        } catch (RuntimeException failure) {
            throw stopped(FlowInterrupt.Reason.INFRASTRUCTURE, "A checkpoint of run " + run.runId() + " failed: " + failure.getMessage(), failure);
        }
    }

    /** A checkpoint committed: the next event's ordinal, and a crash here if a test asked for one. */
    private void wrote() {
        ordinal++;
        if (++written == crashAfter) {
            throw stopped(FlowInterrupt.Reason.CRASH, "Crashed after checkpoint " + written + ", as the test asked", null);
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
        return new Encoded(runner.context().codec(type).encode(value), type.getName());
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
