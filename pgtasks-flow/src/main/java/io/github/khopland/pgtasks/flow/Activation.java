package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.UUID;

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

    Activation(FlowRunner runner, RunView run, List<EventView> events, ClassLoader loader, int crashAfter) {
        this.runner = runner;
        this.run = run;
        this.loader = loader;
        this.crashAfter = crashAfter;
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
        EventView done = replayed(at, STEP, name);
        if (done != null) {
            return (R) result(done);
        }
        Instant started = runner.now();
        String key = run.workflow() + "/" + run.runKey() + "/" + at;
        Encoded encoded;
        for (int attempt = 1; ; attempt++) {
            try {
                encoded = inside != null ? inTransaction(at, name, attempt, started, inside) : outside(at, name, attempt, started, key, Objects.requireNonNull(outside));
                break;
            } catch (FlowInterrupt stop) {
                throw stop;
            } catch (Exception failure) {
                Exception cause = failure instanceof StepThrew threw ? (Exception) Objects.requireNonNull(threw.getCause()) : failure;
                if (attempt >= options.attempts() || !options.retryOn().test(cause)) {
                    String type = cause.getClass().getName();
                    String message = cause.getMessage() == null ? null : Errors.cut(cause.getMessage());
                    checkpoint(new EventView(at, ordinal, STEP, name, null, null, type, message, attempt, started, runner.now()));
                    throw new StepFailedException(name, type, message, attempt, cause);
                }
                pause(options.delayAfter(attempt));
            }
        }
        // What a step returns the first time is what it will return on replay: decoded from what was journaled.
        return (R) decode(encoded.text(), encoded.type());
    }

    private <R extends @Nullable Object> Encoded outside(String at, String name, int attempt, Instant started, String key, Call<R> work)
        throws Exception {
        Encoded encoded = encode(work.run(key));
        checkpoint(new EventView(at, ordinal, STEP, name, encoded.text(), encoded.type(), null, null, attempt, started, runner.now()));
        return encoded;
    }

    /** Runs the work and journals it in one transaction, fenced first, so both commit or neither does. */
    private <R extends @Nullable Object> Encoded inTransaction(String at, String name, int attempt, Instant started, Transactional<R> work) {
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
            append(transaction, new EventView(at, ordinal, STEP, name, result.text(), result.type(), null, null, attempt, started, runner.now()));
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
        EventView done = replayed(at, NOW, null);
        if (done != null) {
            return Instant.parse(Objects.requireNonNull(done.result()));
        }
        Instant now = runner.now();
        checkpoint(new EventView(at, ordinal, NOW, null, now.toString(), null, null, null, 1, null, now));
        return now;
    }

    @Override
    public UUID uuid() {
        guard();
        String at = String.valueOf(++seq);
        EventView done = replayed(at, UUID_KIND, null);
        if (done != null) {
            return UUID.fromString(Objects.requireNonNull(done.result()));
        }
        UUID uuid = UUID.randomUUID();
        checkpoint(new EventView(at, ordinal, UUID_KIND, null, uuid.toString(), null, null, null, 1, null, runner.now()));
        return uuid;
    }

    @Override
    public Random random() {
        guard();
        String at = String.valueOf(++seq);
        EventView done = replayed(at, RANDOM, null);
        if (done != null) {
            return new Random(Long.parseLong(Objects.requireNonNull(done.result())));
        }
        long seed = new java.security.SecureRandom().nextLong();
        checkpoint(new EventView(at, ordinal, RANDOM, null, Long.toString(seed), null, null, null, 1, null, runner.now()));
        return new Random(seed);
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
    }

    /** What the journal has at this seq, checked against the call the code makes now; null if nothing. */
    private @Nullable EventView replayed(String at, String kind, @Nullable String name) {
        EventView event = journal.get(at);
        if (event == null) {
            return null;
        }
        if (!event.kind().equals(kind) || !Objects.equals(event.name(), name)) {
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

    /** Journals an event in a transaction of its own. */
    private void checkpoint(EventView event) {
        checkpointed(describe(event.kind(), event.name()), transaction -> {
            append(transaction, event);
            return null;
        });
    }

    private void append(StoreTransaction transaction, EventView event) throws Exception {
        if (!runner.store().append(transaction, run.runId(), run.activation(), event, event.finishedAt())) {
            throw fenced();
        }
    }

    /**
     * Runs a checkpoint's transaction: what it journals counts once it commits. A failure of the
     * store ends the activation; one a step threw comes out as it was, to be tried again.
     */
    private <T extends @Nullable Object> T checkpointed(String what, io.github.khopland.pgtasks.engine.extension.ExtensionContext.Work<T> work) {
        T result;
        try {
            result = runner.context().transact("Journaling " + what + " of run " + run.runId(), work);
        } catch (FlowInterrupt | StepThrew passed) {
            throw passed;
        } catch (RuntimeException failure) {
            throw stopped(FlowInterrupt.Reason.INFRASTRUCTURE, "A checkpoint of run " + run.runId() + " failed: " + failure.getMessage(), failure);
        }
        ordinal++;
        if (++written == crashAfter) {
            throw stopped(FlowInterrupt.Reason.CRASH, "Crashed after checkpoint " + written + ", as the test asked", null);
        }
        return result;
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
