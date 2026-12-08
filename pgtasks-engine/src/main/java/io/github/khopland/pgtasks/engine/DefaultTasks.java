package io.github.khopland.pgtasks.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BinaryOperator;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.PayloadContext;
import io.github.khopland.pgtasks.PayloadShreddedException;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TaskFailedException;
import io.github.khopland.pgtasks.TaskStorageException;
import io.github.khopland.pgtasks.TaskWriter;
import io.github.khopland.pgtasks.Tasks;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.engine.extension.PushHook;
import io.github.khopland.pgtasks.spi.AppTransaction;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.spi.TransactionBinding;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Transaction-aware enqueue. Only {@link #independently()} ever commits on its own. With a store
 * that keeps its tasks outside the application's database, {@link #push} holds the pushes back
 * until the application transaction commits.
 */
final class DefaultTasks implements Tasks {

    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultTasks.class);

    /**
     * Sees pushes once they are committed, for tests that capture pushes. Pushes on an explicit
     * connection are seen when written, since their commit is the caller's.
     */
    interface Observer {
        void pushed(TopicRef<?> topic, Insertion insertion, List<? extends Creation<?>> creations, List<Pushed> results);
    }

    private final TaskStore store;
    /** SQLSTATE of a foreign key violation: a push to a topic id that no longer exists. */
    private static final String FOREIGN_KEY_VIOLATION = "23503";

    private final TopicDirectory topics;
    private final Map<String, PayloadCodec<?>> topicCodecs;
    private final Map<Class<?>, PayloadCodec<?>> typeCodecs;
    private final TransactionBinding transactions;
    private final IntConsumer wakeLocally;
    private final Predicate<String> keepsRedundantHistory;
    private final int maxPayloadLength;
    private final ReadyNotices notices;
    private final TaskResults results;
    /** Set again only while extensions are installed, before anything is pushed. */
    private volatile TaskObserver taskObserver;
    private volatile @Nullable PayloadCodecs fallbackCodecs;
    private final Map<Class<?>, PayloadCodec<?>> fallbackByType = new ConcurrentHashMap<>();
    private volatile Observer observer = (topic, insertion, creations, results) -> { };

    DefaultTasks(
        TaskStore store,
        TopicDirectory topics,
        Map<String, PayloadCodec<?>> topicCodecs,
        Map<Class<?>, PayloadCodec<?>> typeCodecs,
        TransactionBinding transactions,
        IntConsumer wakeLocally,
        TaskObserver taskObserver,
        Predicate<String> keepsRedundantHistory,
        int maxPayloadLength,
        TaskResults results
    ) {
        this.store = store;
        this.results = Objects.requireNonNull(results, "results");
        this.topics = topics;
        this.topicCodecs = Map.copyOf(topicCodecs);
        this.typeCodecs = Map.copyOf(typeCodecs);
        this.transactions = transactions;
        this.wakeLocally = wakeLocally;
        this.keepsRedundantHistory = Objects.requireNonNull(keepsRedundantHistory, "keepsRedundantHistory");
        this.maxPayloadLength = maxPayloadLength;
        this.notices = new ReadyNotices(store);
        this.taskObserver = taskObserver;
    }

    /** The observer of every push from now on: the builder's and the extensions'. */
    void taskObserver(TaskObserver taskObserver) {
        this.taskObserver = Objects.requireNonNull(taskObserver);
    }

    /** The extensions' push hooks, asked in every push's transaction; added while the extensions install. */
    private final List<PushHook> pushHooks = new CopyOnWriteArrayList<>();

    void pushHook(PushHook hook) {
        pushHooks.add(Objects.requireNonNull(hook, "hook"));
    }

    void fallbackCodecs(@Nullable PayloadCodecs codecs) {
        this.fallbackCodecs = codecs;
    }

    void observe(Observer observer) {
        this.observer = Objects.requireNonNull(observer);
    }

    /** Pairs of handler topic and target topic already warned about, so each is logged once. */
    private final Set<String> warnedHandlers = ConcurrentHashMap.newKeySet();

    @Override
    public <T> List<Pushed> push(TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations) {
        return pushInCurrentTransaction(topic, insertion, creations, null, "push");
    }

    @Override
    public <T> List<Pushed> coalesce(TopicRef<T> topic, List<Creation<T>> creations) {
        return pushInCurrentTransaction(topic, Insertion.COALESCE, creations, null, "coalesce");
    }

    @Override
    public <T> List<Pushed> merge(TopicRef<T> topic, List<Creation<T>> creations, BinaryOperator<T> merger) {
        Objects.requireNonNull(merger, "merger");
        return pushInCurrentTransaction(topic, Insertion.COALESCE, creations, merger, "merge");
    }

    private <T> List<Pushed> pushInCurrentTransaction(TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations,
                                                      @Nullable BinaryOperator<T> merger, String method) {
        AppTransaction transaction = requireTransaction(topic, method);
        if (store.joinsApplicationTransactions()) {
            Connection connection = transaction.connection().orElseThrow(() -> new IllegalStateException(
                "The current transaction has no JDBC connection, so a push to " + store + " can't join it."));
            Set<Integer> ready = new LinkedHashSet<>();
            StoreTransaction joined = store.join(connection);
            List<Pushed> results = merger != null
                ? writeCoalesced(joined, topic, creations, merger, ready)
                : write(joined, topic, insertion, creations, null, parent -> TaskObserver.Scope.NONE, ready);
            transaction.afterCommit(() -> {
                observed(topic, insertion, creations, results);
                committed(ready);
            });
            return results;
        }
        // The store can't join the transaction: check now, store once it has committed.
        List<Creation<T>> held = List.copyOf(creations);
        PayloadCodec<T> codec = codec(topic);
        held.forEach(creation -> encode(topic, codec, creation));
        try {
            EngineCore.transact(store, storeTransaction -> topics.id(storeTransaction, topic.name()));
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new TaskStorageException("Could not look up topic " + topic, e);
        }
        transaction.afterCommit(() -> {
            try {
                if (merger != null) {
                    independently().merge(topic, held, merger);
                } else {
                    independently().push(topic, insertion, held);
                }
            } catch (RuntimeException e) {
                LOGGER.error("Could not store pushes to {} after the transaction committed", topic, e);
                throw e;
            }
        });
        return held.stream().map(creation -> new Pushed(creation.identifier(), Pushed.Status.PENDING, null)).toList();
    }

    private AppTransaction requireTransaction(TopicRef<?> topic, String method) {
        String handler = HandlerThread.topic();
        AppTransaction transaction = transactions.current().orElseThrow(() -> new IllegalStateException(handler != null
            ? "tasks." + method + "(...) to " + topic + " from a handler of " + handler + ": there is no transaction to join. Stage the push with "
                + "task.push(...) on the task, so it commits with the task's completion and only if the task succeeds, "
                + "or use tasks.independently() for a push of its own."
            : "tasks." + method + "(...) joins the current transaction, but there is none. Run it inside a transaction, "
                + "use tasks.on(connection) to push on an explicit connection, or tasks.independently() to commit on its own."
        ));
        if (handler != null && warnedHandlers.add(handler + " -> " + topic.name())) {
            LOGGER.warn("A handler of {} pushed to {} in a transaction of its own, which commits before the task completes: if the task "
                + "fails or its completion is lost, the retry pushes again. Stage downstream work with task.push(...) unless that is what "
                + "you want. (Logged once.)", handler, topic);
        }
        return transaction;
    }

    @Override
    public TaskWriter on(Connection connection) {
        Objects.requireNonNull(connection, "connection");
        if (!store.joinsApplicationTransactions()) {
            throw new UnsupportedOperationException(store + " keeps its tasks outside your database, so a push can't join a JDBC "
                + "transaction. Use tasks.push(...) inside a transaction, which holds the push back until it commits, "
                + "or tasks.independently().");
        }
        return writer(() -> store.join(connection));
    }

    /**
     * Writes in a store transaction that its owner, an extension, commits: see
     * {@link io.github.khopland.pgtasks.engine.extension.ExtensionContext#tasks(StoreTransaction)}.
     */
    TaskWriter in(StoreTransaction transaction) {
        return in(transaction, null, null);
    }

    /**
     * Writes in a store transaction with explicit workflow lineage ({@code parentId} and
     * {@code rootId}): see {@link io.github.khopland.pgtasks.engine.extension.ExtensionContext#tasks(StoreTransaction, Long, Long)}.
     */
    TaskWriter in(StoreTransaction transaction, @Nullable Long parentId, @Nullable Long rootId) {
        Objects.requireNonNull(transaction, "transaction");
        return writer(() -> transaction, parentId, rootId);
    }

    private TaskWriter writer(Supplier<StoreTransaction> transaction) {
        return writer(transaction, null, null);
    }

    private TaskWriter writer(Supplier<StoreTransaction> transaction, @Nullable Long parentId, @Nullable Long rootId) {
        return new TaskWriter() {
            @Override
            public <T> List<Pushed> push(TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations) {
                // The engine doesn't see this commit, so the push notifies inside the caller's transaction.
                List<Pushed> results = write(transaction.get(), topic, insertion, creations, null, parent -> TaskObserver.Scope.NONE, null, Map.of(),
                    parentId, rootId);
                observed(topic, insertion, creations, results);
                return results;
            }

            @Override
            public <T> List<Pushed> coalesce(TopicRef<T> topic, List<Creation<T>> creations) {
                return push(topic, Insertion.COALESCE, creations);
            }

            @Override
            public <T> List<Pushed> merge(TopicRef<T> topic, List<Creation<T>> creations, BinaryOperator<T> merger) {
                Objects.requireNonNull(merger, "merger");
                List<Pushed> results = writeCoalesced(transaction.get(), topic, creations, merger, null, parentId, rootId);
                observed(topic, Insertion.COALESCE, creations, results);
                return results;
            }
        };
    }

    @Override
    public <T> @Nullable String pushAndAwait(TopicRef<T> topic, Creation<T> creation, Duration timeout)
        throws TaskFailedException, TimeoutException, InterruptedException {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(creation, "creation");
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative: " + timeout);
        }
        results.requireRunning(topic + "/" + creation.identifier());
        Pushed pushed = independently().push(topic, Insertion.APPEND, creation.awaited());
        Long id = pushed.id();
        if (id == null) {
            throw new IllegalStateException("The push of " + creation.identifier() + " to " + topic + " stored no task to await ("
                + pushed.status() + (creation.dedupKey() == null ? "" : ": an unfinished task has dedup key " + creation.dedupKey()) + ")");
        }
        CompletableFuture<TaskView> waiting = results.await(id);
        TaskView done;
        try {
            done = waiting.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            waiting.cancel(false);
            throw new TimeoutException("Task " + id + " (" + topic + "/" + creation.identifier() + ") didn't finish within " + timeout
                + "; it still runs");
        } catch (InterruptedException e) {
            waiting.cancel(false);
            throw e;
        } catch (ExecutionException e) {
            throw new IllegalStateException("Awaiting task " + id + " in " + topic + " failed", e.getCause());
        }
        return switch (done.outcome()) {
            case SUCCEEDED -> done.output();
            case FILTERED -> null;
            case null, default -> throw new TaskFailedException(done);
        };
    }

    @Override
    public CompletableFuture<TaskView> result(long taskId) {
        return results.await(taskId);
    }

    @Override
    public TaskWriter independently() {
        return new TaskWriter() {
            @Override
            public <T> List<Pushed> push(TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations) {
                return run(topic, insertion, creations, null);
            }

            @Override
            public <T> List<Pushed> coalesce(TopicRef<T> topic, List<Creation<T>> creations) {
                return run(topic, Insertion.COALESCE, creations, null);
            }

            @Override
            public <T> List<Pushed> merge(TopicRef<T> topic, List<Creation<T>> creations, BinaryOperator<T> merger) {
                Objects.requireNonNull(merger, "merger");
                return run(topic, Insertion.COALESCE, creations, merger);
            }

            private <T> List<Pushed> run(TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations, @Nullable BinaryOperator<T> merger) {
                List<Pushed> pushed;
                Set<Integer> ready = new LinkedHashSet<>();
                try {
                    pushed = EngineCore.transact(store, transaction -> {
                        ready.clear();
                        return merger != null
                            ? writeCoalesced(transaction, topic, creations, merger, ready)
                            : write(transaction, topic, insertion, creations, null, parent -> TaskObserver.Scope.NONE, ready);
                    });
                } catch (SQLException e) {
                    throw new TaskStorageException("Could not push to " + topic, e);
                } catch (RuntimeException e) {
                    throw e;
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                observed(topic, insertion, creations, pushed);
                committed(ready);
                return pushed;
            }
        };
    }

    void observed(TopicRef<?> topic, Insertion insertion, List<? extends Creation<?>> creations, List<Pushed> results) {
        taskObserver.pushed(topic, results);
        try {
            observer.pushed(topic, insertion, creations, results);
        } catch (RuntimeException e) {
            LOGGER.warn("A push observer failed", e);
        }
    }

    /**
     * Wakes this node's workers and, through the debounced {@link ReadyNotices}, every other node,
     * for topics written with a {@code ready} set once their transaction has committed.
     */
    void committed(Set<Integer> ready) {
        for (int topicId : ready) {
            wakeLocally.accept(topicId);
            notices.ready(topicId);
        }
    }

    /**
     * Writes in the given store transaction without committing. {@code parents}, if given, holds
     * the task that staged each creation, for the lineage columns; {@code context} opens a parent
     * task's observation, so the observers see each parent's downstream work pushed from it.
     *
     * <p>{@code ready} is for a caller that sees the transaction commit: the push doesn't notify
     * inside the transaction, the topic is added to {@code ready} if the push queued a task that
     * is ready now, and the caller passes it to {@link #committed} after the commit. With
     * {@code null} the push notifies at commit, whoever commits.
     */
    <T> List<Pushed> write(StoreTransaction transaction, TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations,
                           @Nullable List<? extends Task<?>> parents, Function<Task<?>, TaskObserver.Scope> context, @Nullable Set<Integer> ready) {
        return write(transaction, topic, insertion, creations, parents, context, ready, Map.of());
    }

    /** Like the other, with payloads {@link #encode encoded} before, by creation (an identity map). */
    <T> List<Pushed> write(StoreTransaction transaction, TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations,
                           @Nullable List<? extends Task<?>> parents, Function<Task<?>, TaskObserver.Scope> context, @Nullable Set<Integer> ready,
                           Map<Creation<?>, @Nullable String> encoded) {
        return write(transaction, topic, insertion, creations, parents, context, ready, encoded, null, null);
    }

    private <T> List<Pushed> write(StoreTransaction transaction, TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations,
                                   @Nullable List<? extends Task<?>> parents, Function<Task<?>, TaskObserver.Scope> context, @Nullable Set<Integer> ready,
                                   Map<Creation<?>, @Nullable String> encoded, @Nullable Long defaultParentId, @Nullable Long defaultRootId) {
        try {
            return store(transaction, topic, insertion, creations, parents, context, ready, encoded, defaultParentId, defaultRootId);
        } catch (SQLException e) {
            throw new TaskStorageException("Could not push to " + topic, e);
        }
    }

    private <T> List<Pushed> store(StoreTransaction transaction, TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations,
                                   @Nullable List<? extends Task<?>> parents, Function<Task<?>, TaskObserver.Scope> context,
                                   @Nullable Set<Integer> ready, Map<Creation<?>, @Nullable String> encoded,
                                   @Nullable Long defaultParentId, @Nullable Long defaultRootId) throws SQLException {
        if (creations.isEmpty()) {
            return List.of();
        }
        if (insertion == Insertion.COALESCE) {
            return storeCoalesced(transaction, topic, creations, null, parents, context, ready, encoded, defaultParentId, defaultRootId);
        }
        PayloadCodec<T> codec = codec(topic);
        hooks(transaction, topic, insertion, creations);
        int topicId = topics.id(transaction, topic.name());
        List<TaskObserver.PushObservation> observations = new ArrayList<>();
        try {
            List<Map<String, String>> headers = observe(topic, creations.size(), parents, context, observations);
            List<TaskStore.NewTask> tasks = newTasks(topic, codec, creations, parents, headers, encoded, defaultParentId, defaultRootId);
            TaskStore.WakeUp wakeUp = ready == null ? TaskStore.WakeUp.AT_COMMIT : TaskStore.WakeUp.BY_CALLER;
            TaskStore.PushRequest request = TaskStore.PushRequest.of(topicId, insertion, tasks)
                .withWakeUp(wakeUp)
                .withKeepRedundantHistory(keepsRedundantHistory.test(topic.name()));
            List<Pushed> results = store.push(transaction, request);
            if (ready != null && readyNow(tasks, results)) {
                ready.add(topicId);
            }
            return results;
        } catch (SQLException e) {
            failed(topic.name(), topicId, e);
            throw e;
        } finally {
            observations.reversed().forEach(TaskObserver.PushObservation::close);
        }
    }

    private <T> List<Pushed> writeCoalesced(StoreTransaction transaction, TopicRef<T> topic, List<Creation<T>> creations,
                                            @Nullable BinaryOperator<T> merger, @Nullable Set<Integer> ready) {
        return writeCoalesced(transaction, topic, creations, merger, ready, null, null);
    }

    private <T> List<Pushed> writeCoalesced(StoreTransaction transaction, TopicRef<T> topic, List<Creation<T>> creations,
                                            @Nullable BinaryOperator<T> merger, @Nullable Set<Integer> ready,
                                            @Nullable Long defaultParentId, @Nullable Long defaultRootId) {
        try {
            return storeCoalesced(transaction, topic, creations, merger, null, parent -> TaskObserver.Scope.NONE, ready, Map.of(),
                defaultParentId, defaultRootId);
        } catch (SQLException e) {
            throw new TaskStorageException("Could not push to " + topic, e);
        }
    }

    private <T> List<Pushed> storeCoalesced(StoreTransaction transaction, TopicRef<T> topic, List<Creation<T>> creations,
                                            @Nullable BinaryOperator<T> merger, @Nullable List<? extends Task<?>> parents,
                                            Function<Task<?>, TaskObserver.Scope> context, @Nullable Set<Integer> ready,
                                            Map<Creation<?>, @Nullable String> encoded,
                                            @Nullable Long defaultParentId, @Nullable Long defaultRootId) throws SQLException {
        if (creations.isEmpty()) {
            return List.of();
        }
        PayloadCodec<T> codec = codec(topic);
        hooks(transaction, topic, Insertion.COALESCE, creations);
        int topicId = topics.id(transaction, topic.name());
        List<TaskObserver.PushObservation> observations = new ArrayList<>();
        try {
            List<Map<String, String>> observed = observe(topic, creations.size(), parents, context, observations);
            Map<String, List<Integer>> byIdentifier = new LinkedHashMap<>();
            for (int index = 0; index < creations.size(); index++) {
                byIdentifier.computeIfAbsent(creations.get(index).identifier(), ignored -> new ArrayList<>()).add(index);
            }
            store.lockIdentifiers(transaction, topicId, byIdentifier.keySet());
            Map<String, TaskStore.WaitingTask> existingByIdentifier = store.lockWaiting(transaction, topicId, byIdentifier.keySet());
            record PlannedUpdate(long taskId, TaskStore.NewTask task, List<Integer> indexes) {
            }
            record PlannedInsert(TaskStore.NewTask task, List<Integer> indexes) {
            }
            List<PlannedUpdate> updates = new ArrayList<>();
            List<PlannedInsert> inserts = new ArrayList<>();
            // Compute every merged payload before writing anything, so a merger failure leaves no partial writes.
            for (Map.Entry<String, List<Integer>> entry : byIdentifier.entrySet()) {
                String identifier = entry.getKey();
                List<Integer> indexes = entry.getValue();
                TaskStore.WaitingTask existing = existingByIdentifier.get(identifier);
                @Nullable T payload = null;
                @Nullable String reference = null;
                Map<String, String> headers = new LinkedHashMap<>();
                boolean hasPayload = false;
                if (existing != null && merger != null) {
                    try {
                        payload = existing.payload() == null ? null : codec.decode(existing.payload(), existing.payloadType());
                        hasPayload = true;
                    } catch (PayloadShreddedException shredded) {
                        // Nothing left to merge with: the push's payload takes its place.
                        payload = null;
                    }
                    reference = existing.reference();
                    headers.putAll(existing.headers());
                }
                for (int index : indexes) {
                    Creation<T> creation = creations.get(index);
                    if (merger == null) {
                        payload = creation.payload();
                        reference = creation.reference();
                        headers = new LinkedHashMap<>(observed.get(index));
                        headers.putAll(creation.headers());
                    } else {
                        T incomingPayload = creation.payload();
                        if (!hasPayload) {
                            payload = incomingPayload;
                            hasPayload = true;
                        } else if (payload == null) {
                            payload = incomingPayload;
                        } else if (incomingPayload != null) {
                            payload = merger.apply(payload, incomingPayload);
                        }
                        if (creation.reference() != null) {
                            reference = creation.reference();
                        }
                        headers.putAll(observed.get(index));
                        headers.putAll(creation.headers());
                    }
                }
                int lastIndex = indexes.getLast();
                Creation<T> last = creations.get(lastIndex);
                Task<?> parent = parents == null ? null : parents.get(lastIndex);
                @Nullable String encodedPayload = merger == null && encoded.containsKey(last)
                    ? encoded.get(last)
                    : encodePayload(topic, codec, payload, identifier, headers);
                TaskStore.NewTask newTask = TaskStore.NewTask.builder(identifier)
                    .payload(encodedPayload, codec.type())
                    .reference(reference)
                    .delay(last.delay())
                    .suspended(last.suspended())
                    .priority(last.priority())
                    .dedupKey(last.dedupKey())
                    .flow(parent == null ? defaultParentId : Long.valueOf(parent.id()),
                        parent == null ? defaultRootId : Long.valueOf(parent.flowRootId()))
                    .headers(headers)
                    .runAt(last.runAt())
                    .ttl(last.ttl())
                    .expiresAt(last.expiresAt())
                    .group(last.group())
                    .build();
                if (existing != null) {
                    updates.add(new PlannedUpdate(existing.id(), newTask, indexes));
                } else {
                    inserts.add(new PlannedInsert(newTask, indexes));
                }
            }
            TaskStore.WakeUp wakeUp = ready == null ? TaskStore.WakeUp.AT_COMMIT : TaskStore.WakeUp.BY_CALLER;
            @Nullable Pushed[] results = new @Nullable Pushed[creations.size()];
            boolean anyReady = false;
            if (!updates.isEmpty()) {
                List<TaskStore.WaitingUpdate> batch = updates.stream()
                    .map(update -> TaskStore.WaitingUpdate.of(update.taskId(), update.task()))
                    .toList();
                Set<Long> updatedIds = store.updateWaiting(transaction, topicId, batch, wakeUp);
                for (PlannedUpdate update : updates) {
                    if (updatedIds.contains(update.taskId())) {
                        Pushed coalesced = new Pushed(update.task().identifier(), Pushed.Status.COALESCED, update.taskId());
                        for (int index : update.indexes()) {
                            results[index] = coalesced;
                        }
                        if (!update.task().suspended() && due(update.task())) {
                            anyReady = true;
                        }
                    } else {
                        inserts.add(new PlannedInsert(update.task(), update.indexes()));
                    }
                }
            }
            if (!inserts.isEmpty()) {
                List<TaskStore.NewTask> toInsert = inserts.stream().map(PlannedInsert::task).toList();
                List<Pushed> inserted = store.push(transaction, TaskStore.PushRequest.of(topicId, Insertion.APPEND, toInsert).withWakeUp(wakeUp));
                for (int i = 0; i < inserts.size(); i++) {
                    PlannedInsert insert = inserts.get(i);
                    Pushed first = inserted.get(i);
                    if (first.status() == Pushed.Status.QUEUED && !insert.task().suspended() && due(insert.task())) {
                        anyReady = true;
                    }
                    List<Integer> indexes = insert.indexes();
                    results[indexes.getFirst()] = first;
                    Pushed rest = first.status() == Pushed.Status.QUEUED
                        ? new Pushed(first.identifier(), Pushed.Status.COALESCED, first.id())
                        : first;
                    for (int j = 1; j < indexes.size(); j++) {
                        results[indexes.get(j)] = rest;
                    }
                }
            }
            if (ready != null && anyReady) {
                ready.add(topicId);
            }
            List<Pushed> completed = new ArrayList<>(results.length);
            for (Pushed each : results) {
                completed.add(Objects.requireNonNull(each));
            }
            return List.copyOf(completed);
        } catch (SQLException e) {
            failed(topic.name(), topicId, e);
            throw e;
        } finally {
            observations.reversed().forEach(TaskObserver.PushObservation::close);
        }
    }

    /** Asks every push hook, in the push's transaction, before anything is written; one that throws stops the push. */
    private void hooks(StoreTransaction transaction, TopicRef<?> topic, Insertion insertion, List<? extends Creation<?>> creations) throws SQLException {
        if (pushHooks.isEmpty()) {
            return;
        }
        PushHook.Pushing push = new Pushing(topic, insertion, List.copyOf(creations), transaction);
        for (PushHook hook : pushHooks) {
            try {
                hook.pushing(push);
            } catch (RuntimeException | SQLException e) {
                throw e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new TaskStorageException("A push hook was interrupted while pushing to " + topic, e);
            } catch (Exception e) {
                throw new TaskStorageException("A push hook failed for a push to " + topic + ": " + e.getMessage(), e);
            }
        }
    }

    private record Pushing(TopicRef<?> topic, Insertion insertion, List<Creation<?>> tasks, StoreTransaction transaction) implements PushHook.Pushing {
    }

    /**
     * How far the store's clock, as this node reads it, may be behind the store itself: half a
     * sample's round trip, and the time the push took to commit. A run time this close to now may
     * be ready by the store, so the push wakes workers. A wake-up too many costs one poll.
     */
    private static final Duration CLOCK_SKEW = Duration.ofSeconds(1);

    /** Whether the push queued a task that can run now, not suspended or delayed. */
    private boolean readyNow(List<TaskStore.NewTask> tasks, List<Pushed> results) {
        for (int index = 0; index < tasks.size(); index++) {
            TaskStore.NewTask task = tasks.get(index);
            Pushed.Status status = results.get(index).status();
            if (status == Pushed.Status.QUEUED && !task.suspended() && due(task)) {
                return true;
            }
        }
        return false;
    }

    private boolean due(TaskStore.NewTask task) {
        Instant runAt = task.runAt();
        if (runAt != null) {
            return !runAt.isAfter(store.clock().instant().plus(CLOCK_SKEW));
        }
        return task.delay() == null || task.delay().isZero();
    }

    /**
     * Starts the push's observations, each closed by the caller once the write is done: one for
     * the push, or one per parent task, started with that task opened. Returns the headers the
     * observers give each creation.
     */
    private List<Map<String, String>> observe(TopicRef<?> topic, int size, @Nullable List<? extends Task<?>> parents,
                                              Function<Task<?>, TaskObserver.Scope> context, List<TaskObserver.PushObservation> observations) {
        if (parents == null) {
            TaskObserver.PushObservation observation = taskObserver.pushing(topic, size);
            observations.add(observation);
            return Collections.nCopies(size, observation.headers());
        }
        Map<Long, List<Integer>> byParent = new LinkedHashMap<>();
        for (int index = 0; index < size; index++) {
            byParent.computeIfAbsent(parents.get(index).id(), id -> new ArrayList<>()).add(index);
        }
        List<Map<String, String>> headers = new ArrayList<>(Collections.nCopies(size, Map.of()));
        for (List<Integer> indexes : byParent.values()) {
            try (TaskObserver.Scope ignored = context.apply(parents.get(indexes.getFirst()))) {
                TaskObserver.PushObservation observation = taskObserver.pushing(topic, indexes.size());
                observations.add(observation);
                Map<String, String> observed = observation.headers();
                indexes.forEach(index -> headers.set(index, observed));
            }
        }
        return headers;
    }

    private <T> List<TaskStore.NewTask> newTasks(TopicRef<T> topic, PayloadCodec<T> codec, List<Creation<T>> creations,
                                                       @Nullable List<? extends Task<?>> parents, List<Map<String, String>> observed,
                                                       Map<Creation<?>, @Nullable String> encoded,
                                                       @Nullable Long defaultParentId, @Nullable Long defaultRootId) {
        List<TaskStore.NewTask> tasks = new ArrayList<>(creations.size());
        for (int index = 0; index < creations.size(); index++) {
            Creation<T> creation = creations.get(index);
            Task<?> parent = parents == null ? null : parents.get(index);
            Map<String, String> headers = observed.get(index);
            if (!creation.headers().isEmpty()) {
                headers = new LinkedHashMap<>(headers);
                headers.putAll(creation.headers());
            }
            tasks.add(TaskStore.NewTask.builder(creation.identifier())
                .payload(encoded.containsKey(creation) ? encoded.get(creation) : encode(topic, codec, creation), codec.type())
                .reference(creation.reference())
                .delay(creation.delay())
                .suspended(creation.suspended())
                .priority(creation.priority())
                .dedupKey(creation.dedupKey())
                .flow(parent == null ? defaultParentId : Long.valueOf(parent.id()),
                    parent == null ? defaultRootId : Long.valueOf(parent.flowRootId()))
                .headers(headers)
                .runAt(creation.runAt())
                .ttl(creation.ttl())
                .expiresAt(creation.expiresAt())
                .group(creation.group())
                .build());
        }
        return tasks;
    }

    /**
     * A creation's payload as the store keeps it, encoded by the codec. Fails, as the codec does,
     * if the payload can't be stored: a NUL character can't be held in text by Postgres, and
     * fails the whole write there, so it fails here for every store alike.
     */
    private <T> @Nullable String encode(TopicRef<T> topic, PayloadCodec<T> codec, Creation<T> creation) {
        return encodePayload(topic, codec, creation.payload(), creation.identifier(), creation.headers());
    }

    /** Encodes a payload with its task's {@link PayloadContext}, for a codec that picks its key by it. */
    private <T> @Nullable String encodePayload(TopicRef<T> topic, PayloadCodec<T> codec, @Nullable T payload, String identifier,
                                               Map<String, String> headers) {
        if (payload == null) {
            return null;
        }
        String encoded = new PayloadContext(topic.name(), identifier, headers).call(() -> codec.encode(payload));
        if (encoded != null) {
            checkStorable(topic.toString(), encoded);
        }
        return encoded;
    }

    /**
     * Fails if the store can't hold this payload text as a topic's payload: a NUL character, or
     * longer than {@link GlobalOptions#maxPayloadLength}. Every push checks it, and so does an
     * operator's edited payload.
     */
    void checkStorable(String topic, String encoded) {
        if (encoded.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("A payload for " + topic + " encodes to text with the NUL character (\\u0000), which the store "
                + "can't hold; encode it another way, such as with PayloadCodec.binary");
        }
        if (maxPayloadLength > 0 && encoded.length() > maxPayloadLength) {
            throw new IllegalArgumentException("Encoded payload for " + topic + " is " + encoded.length()
                + " characters, exceeding the limit of " + maxPayloadLength
                + "; store large documents elsewhere and pass a reference, or wrap the codec with PayloadCodec.gzip");
        }
    }

    /** {@link #encode} with the topic's codec. */
    <T> @Nullable String encode(TopicRef<T> topic, Creation<T> creation) {
        return encode(topic, codec(topic), creation);
    }

    /**
     * Fails now, in the handler, if downstream work for this topic couldn't be written at the
     * completion: no codec for its payloads, or no such topic. Otherwise one task's mistake would
     * fail the whole batch's completion. The topic is looked up once, then known.
     */
    void checkTarget(TopicRef<?> topic) {
        codec(topic);
        if (topics.known(topic.name())) {
            return;
        }
        try {
            EngineCore.transact(store, transaction -> topics.id(transaction, topic.name()));
        } catch (SQLException e) {
            throw new TaskStorageException("Could not look up topic " + topic, e);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    int topicId(StoreTransaction transaction, String topic) throws SQLException {
        return topics.id(transaction, topic);
    }

    /**
     * After a write to a topic by its id failed: on a foreign key violation the topic is most
     * likely gone (deleted on another node), so its cached id is dropped and looked up again next
     * time, instead of failing every push until a heartbeat or restart.
     */
    private void failed(String topic, int topicId, SQLException e) {
        if (FOREIGN_KEY_VIOLATION.equals(e.getSQLState())) {
            topics.forget(topic, topicId);
        }
    }

    @SuppressWarnings("unchecked")
    <T> PayloadCodec<T> codec(TopicRef<T> topic) {
        PayloadCodec<?> codec = topicCodecs.get(topic.name());
        if (codec == null) {
            codec = typeCodec(topic.payloadType());
        }
        if (codec == null) {
            throw new IllegalArgumentException("No payload codec for " + topic.payloadType().getName() + " (topic " + topic + ")");
        }
        return (PayloadCodec<T>) codec;
    }

    /** The codec for a type outside any topic: one given for the type, the string codec, or the fallback's. */
    @SuppressWarnings("unchecked")
    <T> PayloadCodec<T> codec(Class<T> type) {
        PayloadCodec<?> codec = typeCodec(type);
        if (codec == null) {
            throw new IllegalArgumentException("No payload codec for " + type.getName()
                + ": give one with TaskEngineBuilder.codec, or codecs for every type with TaskEngineBuilder.codecs (pgtasks-jackson)");
        }
        return (PayloadCodec<T>) codec;
    }

    private @Nullable PayloadCodec<?> typeCodec(Class<?> type) {
        PayloadCodec<?> codec = typeCodecs.get(type);
        if (codec == null && type == String.class) {
            codec = PayloadCodec.string();
        }
        PayloadCodecs fallback = fallbackCodecs;
        if (codec == null && fallback != null) {
            codec = fallbackByType.computeIfAbsent(type, fallback::codecFor);
        }
        return codec;
    }
}
