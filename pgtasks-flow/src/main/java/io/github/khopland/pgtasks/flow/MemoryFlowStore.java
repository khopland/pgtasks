package io.github.khopland.pgtasks.flow;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;

/**
 * The flow tables in memory, next to the in-memory store's tasks: one per store, every change
 * undone if its transaction rolls back. The store runs one transaction at a time, and this locks
 * itself too, for reads made outside one.
 */
final class MemoryFlowStore implements FlowStore {

    private final Map<Long, RunView> runs = new HashMap<>();
    private final Map<String, Long> byKey = new HashMap<>();
    /** Each run's journal by seq. */
    private final Map<Long, TreeMap<String, EventView>> events = new HashMap<>();
    /** Each run's signals, oldest first. */
    private final Map<Long, List<StoredSignal>> signals = new HashMap<>();
    /** Each run's published values by key. */
    private final Map<Long, Map<String, Value>> states = new HashMap<>();
    private long lastId;
    private long lastSignalId;

    /** A signal as kept: consumed by the await at {@code consumedSeq}, once one took it. */
    private static final class StoredSignal {
        final long id;
        final String name;
        final String payload;
        final String payloadType;
        final @Nullable String dedupKey;
        @Nullable String consumedSeq;

        StoredSignal(long id, String name, String payload, String payloadType, @Nullable String dedupKey) {
            this.id = id;
            this.name = name;
            this.payload = payload;
            this.payloadType = payloadType;
            this.dedupKey = dedupKey;
        }
    }

    private static String key(String workflow, String key) {
        return workflow + '\u0000' + key;
    }

    @Override
    public void prepare() {
    }

    @Override
    public synchronized boolean insert(StoreTransaction transaction, NewRun run, Instant now) {
        String key = key(run.workflow(), run.key());
        if (byKey.containsKey(key)) {
            return false;
        }
        long id = ++lastId;
        runs.put(id, new RunView(id, run.workflow(), run.key(), run.version(), RunStatus.PENDING, 0, run.input(), null, null, 0, null, null,
            null, run.deadline(), run.parentRunId(), 0, now, now, null));
        byKey.put(key, id);
        transaction.onRollback(() -> {
            synchronized (this) {
                runs.remove(id);
                byKey.remove(key);
                events.remove(id);
                signals.remove(id);
                states.remove(id);
            }
        });
        return true;
    }

    @Override
    public synchronized Optional<RunView> find(StoreTransaction transaction, String workflow, String key) {
        Long id = byKey.get(key(workflow, key));
        return id == null ? Optional.empty() : Optional.ofNullable(runs.get(id));
    }

    @Override
    public synchronized Optional<RunView> find(StoreTransaction transaction, long runId) {
        return Optional.ofNullable(runs.get(runId));
    }

    @Override
    public synchronized List<RunView> runs(StoreTransaction transaction, RunQuery query, int limit) {
        return runs.values().stream().filter(query::matches).sorted(Comparator.comparingLong(RunView::runId).reversed()).limit(limit).toList();
    }

    @Override
    public synchronized Optional<RunView> activate(StoreTransaction transaction, String workflow, String key, Set<RunStatus> from, Instant now) {
        Optional<RunView> found = find(transaction, workflow, key).filter(run -> from.contains(run.status()));
        found.ifPresent(run -> replace(transaction, run, changed(run, RunStatus.RUNNING, run.activation() + 1, run.output(), run.error(),
            run.journalLength(), run.waitingFor(), run.wakeAt(), run.cancelRequested(), now, run.finishedAt())));
        return found.map(run -> runs.get(run.runId()));
    }

    private static RunView changed(RunView run, RunStatus status, long activation, @Nullable String output, @Nullable String error,
        int journalLength, @Nullable String waitingFor, @Nullable Instant wakeAt, @Nullable String cancelRequested, Instant updatedAt,
        @Nullable Instant finishedAt) {
        return new RunView(run.runId(), run.workflow(), run.runKey(), run.version(), status, activation, run.input(), output, error,
            journalLength, waitingFor, wakeAt, cancelRequested, run.deadline(), run.parentRunId(), run.generation(), run.createdAt(), updatedAt,
            finishedAt);
    }

    private void replace(StoreTransaction transaction, RunView before, RunView after) {
        runs.put(after.runId(), after);
        transaction.onRollback(() -> {
            synchronized (this) {
                runs.put(before.runId(), before);
            }
        });
    }

    @Override
    public synchronized List<EventView> journal(StoreTransaction transaction, long runId) {
        TreeMap<String, EventView> journal = events.get(runId);
        return journal == null ? List.of() : List.copyOf(journal.values());
    }

    @Override
    public synchronized boolean fence(StoreTransaction transaction, long runId, long activation) {
        RunView run = runs.get(runId);
        return run != null && run.activation() == activation;
    }

    @Override
    public synchronized Appended append(StoreTransaction transaction, long runId, long activation, EventView event, boolean replace,
        Instant now) {
        RunView run = runs.get(runId);
        if (run == null || run.activation() != activation) {
            return Appended.FENCED;
        }
        TreeMap<String, EventView> journal = events.computeIfAbsent(runId, id -> new TreeMap<>(Seqs.ORDER));
        EventView before = journal.put(event.seq(), event);
        if (before != null && !replace) {
            journal.put(event.seq(), before);
            throw new IllegalStateException("Run " + runId + " already journaled seq " + event.seq());
        }
        transaction.onRollback(() -> {
            synchronized (this) {
                TreeMap<String, EventView> current = events.get(runId);
                if (current != null) {
                    if (before == null) {
                        current.remove(event.seq());
                    } else {
                        current.put(event.seq(), before);
                    }
                }
            }
        });
        replace(transaction, run, changed(run, run.status(), run.activation(), run.output(), run.error(),
            run.journalLength() + (before == null ? 1 : 0), run.waitingFor(), run.wakeAt(), run.cancelRequested(), now, run.finishedAt()));
        return run.cancelRequested() == null ? Appended.WRITTEN : Appended.CANCEL_REQUESTED;
    }

    @Override
    public synchronized boolean waiting(StoreTransaction transaction, long runId, long activation, String waitingFor, @Nullable Instant wakeAt,
        Instant now) {
        RunView run = runs.get(runId);
        if (run == null || run.activation() != activation) {
            return false;
        }
        replace(transaction, run, changed(run, RunStatus.WAITING, run.activation(), run.output(), run.error(), run.journalLength(), waitingFor,
            wakeAt, run.cancelRequested(), now, null));
        return true;
    }

    @Override
    public synchronized boolean settle(StoreTransaction transaction, long runId, long activation, RunStatus status, @Nullable String output,
        @Nullable String error, Instant now) {
        RunView run = runs.get(runId);
        if (run == null || run.activation() != activation) {
            return false;
        }
        replace(transaction, run, changed(run, status, run.activation(), output, error, run.journalLength(), null, null, run.cancelRequested(),
            now, status.finished() ? now : null));
        return true;
    }

    @Override
    public synchronized boolean signal(StoreTransaction transaction, String workflow, String key, String name, String payload,
        String payloadType, @Nullable String dedupKey, Instant now) {
        Optional<RunView> run = find(transaction, workflow, key).filter(found -> !found.status().finished());
        if (run.isEmpty()) {
            return false;
        }
        long runId = run.get().runId();
        List<StoredSignal> kept = signals.computeIfAbsent(runId, id -> new ArrayList<>());
        if (dedupKey != null && kept.stream().anyMatch(signal -> dedupKey.equals(signal.dedupKey))) {
            return false;
        }
        StoredSignal added = new StoredSignal(++lastSignalId, name, payload, payloadType, dedupKey);
        kept.add(added);
        transaction.onRollback(() -> {
            synchronized (this) {
                List<StoredSignal> current = signals.get(runId);
                if (current != null) {
                    current.removeIf(signal -> signal.id == added.id);
                }
            }
        });
        return true;
    }

    @Override
    public synchronized Optional<Signal> take(StoreTransaction transaction, long runId, String name, String seq) {
        for (StoredSignal signal : signals.getOrDefault(runId, List.of())) {
            if (signal.consumedSeq == null && signal.name.equals(name)) {
                signal.consumedSeq = seq;
                transaction.onRollback(() -> {
                    synchronized (this) {
                        signal.consumedSeq = null;
                    }
                });
                return Optional.of(new Signal(signal.payload, signal.payloadType));
            }
        }
        return Optional.empty();
    }

    @Override
    public synchronized int pendingSignals(StoreTransaction transaction, long runId) {
        return (int) signals.getOrDefault(runId, List.of()).stream().filter(signal -> signal.consumedSeq == null).count();
    }

    @Override
    public synchronized boolean cancel(StoreTransaction transaction, String workflow, String key, String reason, Instant now) {
        Optional<RunView> found = find(transaction, workflow, key).filter(run -> !run.status().finished());
        if (found.isEmpty()) {
            return false;
        }
        RunView run = found.get();
        if (run.cancelRequested() == null) {
            replace(transaction, run, changed(run, run.status(), run.activation(), run.output(), run.error(), run.journalLength(),
                run.waitingFor(), run.wakeAt(), Objects.requireNonNull(reason, "reason"), now, run.finishedAt()));
        }
        return true;
    }

    @Override
    public synchronized boolean adopt(StoreTransaction transaction, long runId, long parentRunId) {
        RunView run = runs.get(runId);
        if (run == null) {
            return false;
        }
        if (run.parentRunId() != null) {
            return run.parentRunId() == parentRunId;
        }
        replace(transaction, run, new RunView(run.runId(), run.workflow(), run.runKey(), run.version(), run.status(), run.activation(), run.input(),
            run.output(), run.error(), run.journalLength(), run.waitingFor(), run.wakeAt(), run.cancelRequested(), run.deadline(), parentRunId,
            run.generation(), run.createdAt(), run.updatedAt(), run.finishedAt()));
        return true;
    }

    @Override
    public synchronized List<RunView> children(StoreTransaction transaction, long parentRunId) {
        return runs.values().stream().filter(run -> Objects.equals(run.parentRunId(), parentRunId) && !run.status().finished())
            .sorted(Comparator.comparingLong(RunView::runId)).toList();
    }

    @Override
    public synchronized boolean restart(StoreTransaction transaction, long runId, long activation, String input, Instant now) {
        RunView run = runs.get(runId);
        if (run == null || run.activation() != activation) {
            return false;
        }
        TreeMap<String, EventView> journal = events.remove(runId);
        if (journal != null) {
            transaction.onRollback(() -> {
                synchronized (this) {
                    events.put(runId, journal);
                }
            });
        }
        replace(transaction, run, new RunView(run.runId(), run.workflow(), run.runKey(), run.version(), RunStatus.PENDING, run.activation(), input,
            null, null, 0, null, null, run.cancelRequested(), run.deadline(), run.parentRunId(), run.generation() + 1, run.createdAt(), now, null));
        return true;
    }

    @Override
    public synchronized void publish(StoreTransaction transaction, long runId, String key, Value value, Instant now) {
        Map<String, Value> state = states.computeIfAbsent(runId, id -> new HashMap<>());
        Value before = state.put(key, value);
        transaction.onRollback(() -> {
            synchronized (this) {
                Map<String, Value> current = states.get(runId);
                if (current != null) {
                    if (before == null) {
                        current.remove(key);
                    } else {
                        current.put(key, before);
                    }
                }
            }
        });
    }

    @Override
    public synchronized Optional<Value> state(StoreTransaction transaction, long runId, String key) {
        return Optional.ofNullable(states.getOrDefault(runId, Map.of()).get(key));
    }

    @Override
    public synchronized List<HourCount> finished(StoreTransaction transaction, Set<String> workflows, Instant since) {
        Map<String, HourCount> counts = new TreeMap<>();
        for (RunView run : runs.values()) {
            Instant finished = run.finishedAt();
            if (finished == null || finished.isBefore(since) || !workflows.contains(run.workflow())) {
                continue;
            }
            long hour = Math.floorDiv(finished.getEpochSecond(), 3600);
            counts.merge(run.workflow() + '\u0000' + hour + '\u0000' + run.status().stored(), new HourCount(run.workflow(), run.status(), hour, 1),
                (a, b) -> new HourCount(a.workflow(), a.status(), a.hour(), a.runs() + b.runs()));
        }
        return List.copyOf(counts.values());
    }

    @Override
    public synchronized List<StatusCount> counts(StoreTransaction transaction) {
        Map<String, StatusCount> counts = new java.util.TreeMap<>();
        for (RunView run : runs.values()) {
            if (run.status() == RunStatus.COMPLETED) {
                continue;
            }
            counts.merge(run.workflow() + '\u0000' + run.status().stored(), new StatusCount(run.workflow(), run.status(), 1, run.updatedAt()),
                (a, b) -> new StatusCount(a.workflow(), a.status(), a.runs() + b.runs(), a.oldest().isBefore(b.oldest()) ? a.oldest() : b.oldest()));
        }
        return List.copyOf(counts.values());
    }

    @Override
    public synchronized int purge(StoreTransaction transaction, String workflow, Instant before, int limit) {
        List<RunView> old = runs.values().stream().filter(run -> run.workflow().equals(workflow) && run.finishedAt() != null
            && run.finishedAt().isBefore(before)).sorted(Comparator.comparingLong(RunView::runId)).limit(limit).toList();
        for (RunView run : old) {
            runs.remove(run.runId());
            byKey.remove(key(run.workflow(), run.runKey()));
            TreeMap<String, EventView> journal = events.remove(run.runId());
            List<StoredSignal> kept = signals.remove(run.runId());
            Map<String, Value> state = states.remove(run.runId());
            transaction.onRollback(() -> {
                synchronized (this) {
                    runs.put(run.runId(), run);
                    byKey.put(key(run.workflow(), run.runKey()), run.runId());
                    if (journal != null) {
                        events.put(run.runId(), journal);
                    }
                    if (kept != null) {
                        signals.put(run.runId(), kept);
                    }
                    if (state != null) {
                        states.put(run.runId(), state);
                    }
                }
            });
        }
        return old.size();
    }

    @Override
    public synchronized Optional<RunView> terminate(StoreTransaction transaction, long runId, String reason, Instant now) {
        RunView run = runs.get(runId);
        if (run == null || run.status().finished()) {
            return Optional.empty();
        }
        replace(transaction, run, new RunView(run.runId(), run.workflow(), run.runKey(), run.version(), RunStatus.TERMINATED,
            run.activation() + 1, run.input(), null, reason, run.journalLength(), null, null, run.cancelRequested(), run.deadline(),
            run.parentRunId(), run.generation(), run.createdAt(), now, now));
        return Optional.of(run);
    }

    @Override
    public synchronized Optional<RunView> reopen(StoreTransaction transaction, long runId, Set<RunStatus> from, Set<String> forget,
        @Nullable EventView replacing, Instant now) {
        RunView run = runs.get(runId);
        if (run == null || !from.contains(run.status())) {
            return Optional.empty();
        }
        TreeMap<String, EventView> journal = events.computeIfAbsent(runId, id -> new TreeMap<>(Seqs.ORDER));
        TreeMap<String, EventView> before = new TreeMap<>(journal);
        forget.forEach(journal::remove);
        if (replacing != null) {
            journal.put(replacing.seq(), replacing);
        }
        transaction.onRollback(() -> {
            synchronized (this) {
                events.put(runId, before);
            }
        });
        replace(transaction, run, new RunView(run.runId(), run.workflow(), run.runKey(), run.version(), RunStatus.PENDING, run.activation() + 1,
            run.input(), null, null, journal.size(), null, null, run.cancelRequested(), run.deadline(), run.parentRunId(), run.generation(),
            run.createdAt(), now, null));
        return Optional.of(run);
    }

    /** For tests: every run's events, so a test can check nothing was journaled twice. */
    synchronized List<EventView> allEvents() {
        List<EventView> all = new ArrayList<>();
        events.values().forEach(journal -> all.addAll(journal.values()));
        return all;
    }
}
