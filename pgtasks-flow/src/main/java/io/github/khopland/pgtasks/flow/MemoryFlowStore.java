package io.github.khopland.pgtasks.flow;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
    private long lastId;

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
        runs.put(id, new RunView(id, run.workflow(), run.key(), run.version(), RunStatus.PENDING, 0, run.input(), null, null, 0, now, now, null));
        byKey.put(key, id);
        transaction.onRollback(() -> {
            synchronized (this) {
                runs.remove(id);
                byKey.remove(key);
                events.remove(id);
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
        found.ifPresent(run -> replace(transaction, run, new RunView(run.runId(), run.workflow(), run.runKey(), run.version(), RunStatus.RUNNING,
            run.activation() + 1, run.input(), run.output(), run.error(), run.journalLength(), run.createdAt(), now, run.finishedAt())));
        return found.map(run -> runs.get(run.runId()));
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
    public synchronized boolean append(StoreTransaction transaction, long runId, long activation, EventView event, Instant now) {
        RunView run = runs.get(runId);
        if (run == null || run.activation() != activation) {
            return false;
        }
        TreeMap<String, EventView> journal = events.computeIfAbsent(runId, id -> new TreeMap<>(Seqs.ORDER));
        if (journal.putIfAbsent(event.seq(), event) != null) {
            throw new IllegalStateException("Run " + runId + " already journaled seq " + event.seq());
        }
        transaction.onRollback(() -> {
            synchronized (this) {
                TreeMap<String, EventView> current = events.get(runId);
                if (current != null) {
                    current.remove(event.seq());
                }
            }
        });
        replace(transaction, run, new RunView(run.runId(), run.workflow(), run.runKey(), run.version(), run.status(), run.activation(),
            run.input(), run.output(), run.error(), run.journalLength() + 1, run.createdAt(), now, run.finishedAt()));
        return true;
    }

    @Override
    public synchronized boolean settle(StoreTransaction transaction, long runId, long activation, RunStatus status, @Nullable String output,
        @Nullable String error, Instant now) {
        RunView run = runs.get(runId);
        if (run == null || run.activation() != activation) {
            return false;
        }
        replace(transaction, run, new RunView(run.runId(), run.workflow(), run.runKey(), run.version(), status, run.activation(),
            run.input(), output, error, run.journalLength(), run.createdAt(), now, status.finished() ? now : null));
        return true;
    }

    /** For tests: every run's events, so a test can check nothing was journaled twice. */
    synchronized List<EventView> allEvents() {
        List<EventView> all = new ArrayList<>();
        events.values().forEach(journal -> all.addAll(journal.values()));
        return all;
    }
}
