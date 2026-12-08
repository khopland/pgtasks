package io.github.khopland.pgtasks.engine;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.IntFunction;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.PayloadContext;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.TaskStorageException;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.FinishedQuery;
import io.github.khopland.pgtasks.admin.NodeView;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskSearch;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.admin.TopicSnapshot;
import io.github.khopland.pgtasks.admin.TopicStatus;
import io.github.khopland.pgtasks.engine.extension.BatchListener;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The operator's side of an engine, from {@link TaskEngine#admin()}: topics, tasks (searched,
 * across every topic too, released when suspended, run now, cancelled, replayed), dead letters
 * (revived, with an edited payload too, or discarded) and retention. Everything here reads or changes the store directly, so it works on a node that
 * only pushes, and acts on the whole cluster.
 * Failures are unchecked: {@link TaskStorageException} when the store fails,
 * {@link IllegalArgumentException} for a topic that doesn't exist.
 *
 * <p>A bulk action (revive, discard, release, run now, cancel) works in batches and takes each row it can
 * lock. A row that stays locked by another transaction, such as a claim or a push, through the
 * action's few re-reads is left as it is; the count it returns says how many it took.
 */
public final class TaskAdmin {

    private static final Logger LOGGER = LoggerFactory.getLogger(TaskAdmin.class);

    private static final int BATCH = 1_000;
    /** How often a bulk action reads which matching rows it skipped as locked, and takes them; see {@link #inBatches}. */
    private static final int RESCANS = 3;
    private static final Duration RESCAN_PAUSE = Duration.ofMillis(50);

    private final TaskEngine engine;
    private final TaskStore store;

    TaskAdmin(TaskEngine engine, TaskStore store) {
        this.engine = engine;
        this.store = store;
    }

    /**
     * Deletes a topic that is no longer used, with its history and counts, and
     * stops it on every node. It must have no unfinished tasks: let them finish, or discard its
     * dead letters, first. A node that registers the topic by name creates it again when it
     * starts, so remove it from the configuration before deleting it.
     *
     * @return how many finished tasks were deleted with it
     * @throws IllegalStateException if it has unfinished tasks
     */
    public long deleteTopic(String name) {
        return Unchecked.call("Deleting topic " + name, () -> {
            int id = topicId(name);
            long unfinished = EngineCore.transact(store, transaction -> store.count(transaction, id)).total();
            if (unfinished > 0) {
                throw new IllegalStateException("Topic " + name + " has " + unfinished + " unfinished task(s): let them finish, "
                    + "or discard its dead letters, before deleting it");
            }
            long deleted = 0;
            int batch;
            do {
                batch = EngineCore.transact(store, transaction -> store.purgeAll(transaction, id, BATCH));
                deleted += batch;
            } while (batch == BATCH);
            if (!EngineCore.transact(store, transaction -> store.deleteTopic(transaction, id))) {
                throw new IllegalStateException("Topic " + name + " got new tasks while it was being deleted; it stays");
            }
            if (engine.registersByName(name)) {
                LOGGER.warn("Deleted topic {}, which this node's configuration registers: it is created again when this node starts", name);
            }
            engine.reconcileTopics();
            return deleted;
        });
    }

    /** Every topic in the store, by name. */
    public List<TopicStatus> topics() {
        return Unchecked.call("Listing topics", () -> {
            List<TaskStore.TopicInfo> all = EngineCore.transact(store, store::topics);
            Map<String, TopicSnapshot> counts = new HashMap<>();
            snapshots().forEach(snapshot -> counts.put(snapshot.topic(), snapshot));
            Map<String, String> modules = new HashMap<>();
            engine.effectiveSettings().forEach(settings -> modules.put(settings.topic(), settings.module()));
            Set<String> processing = engine.processing();
            return all.stream()
                .sorted(Comparator.comparing(TaskStore.TopicInfo::name))
                .map(topic -> {
                    TopicSnapshot snapshot = counts.get(topic.name());
                    return TopicStatus.of(topic.name(), processing.contains(topic.name()))
                        .withModule(modules.get(topic.name()))
                        .withPausedAt(topic.pausedAt())
                        .withCounts(snapshot == null ? null : snapshot.counts(), snapshot == null ? null : snapshot.takenAt());
                })
                .toList();
        });
    }

    /** One topic, if the store has it. */
    public Optional<TopicStatus> topic(String name) {
        return topics().stream().filter(status -> status.name().equals(name)).findFirst();
    }

    /**
     * Every topic's queue counts as the housekeeping leader last recorded them, by topic name. They
     * are at most one snapshot interval old (a minute by default), so dashboards and health checks
     * can read them as often as they like without counting the queue.
     */
    public List<TopicSnapshot> snapshots() {
        return Unchecked.call("Reading queue counts", () -> EngineCore.transact(store, store::snapshots));
    }

    /**
     * Every node registered in the store, this one included, with its last heartbeat and the
     * cluster-wide jobs it leads. A node whose heartbeat is late has stopped or lost the database.
     */
    public List<NodeView> nodes() {
        return Unchecked.call("Listing nodes", () -> EngineCore.transact(store, store::nodes));
    }

    /** A task, finished or not, as pgtasks.task_view shows it. */
    public Optional<TaskView> find(long taskId) {
        return Unchecked.call("Finding task " + taskId, () -> EngineCore.transact(store, transaction -> store.find(transaction, taskId)));
    }

    /**
     * All tasks in the workflow containing {@code taskId} (its root task and every descendant,
     * across topics, finished and unfinished alike), ordered by task id ascending, up to
     * {@code limit}. Returns an empty list if {@code taskId} does not exist.
     */
    public List<TaskView> flow(long taskId, int limit) {
        checkLimit(limit);
        return Unchecked.call("Reading flow of task " + taskId, () -> EngineCore.transact(store, transaction -> {
            Optional<TaskView> found = store.find(transaction, taskId);
            if (found.isEmpty()) {
                return List.of();
            }
            TaskView task = found.get();
            Long root = task.rootId();
            long rootId = root != null ? root : task.id();
            return store.flow(transaction, rootId, limit);
        }));
    }

    /** A page of a topic's dead letters, lowest id first, after {@code afterId} (0 for the first page). */
    public List<TaskView> deadLetters(String topic, long afterId, int limit) {
        return deadLetters(topic, TaskQuery.ALL.after(afterId), limit);
    }

    /** A page of the dead letters that match. */
    public List<TaskView> deadLetters(String topic, TaskQuery query, int limit) {
        Objects.requireNonNull(query, "query");
        checkLimit(limit);
        if (!query.states().isEmpty() && !query.states().contains(QueueState.DEAD_LETTER)) {
            return List.of();
        }
        TaskQuery dead = query.inStates(QueueState.DEAD_LETTER);
        return Unchecked.call("Reading the dead letters of " + topic, () -> {
            int id = topicId(topic);
            return EngineCore.transact(store, transaction -> store.deadLetters(transaction, id, dead, limit));
        });
    }

    /**
     * Gives these dead letters another round of attempts, with the topic's whole retry policy.
     * Ids that aren't dead letters of the topic are skipped.
     *
     * @return how many were revived
     */
    public int revive(String topic, Collection<Long> taskIds) {
        return revive(topic, TaskQuery.ids(Objects.requireNonNull(taskIds, "taskIds")));
    }

    /**
     * Revives the dead letters that match, such as those with one error type, identifier, header, or
     * first failed in a time range; {@link TaskQuery#ALL} for every one.
     */
    public int revive(String topic, TaskQuery query) {
        return mutate(topic, query, EnumSet.of(QueueState.DEAD_LETTER), "Reviving dead letters of " + topic,
            this::deadLetterPaging, (id, tx, batch, limit) -> store.revive(tx, id, batch, limit), null);
    }

    /**
     * Gives one dead letter a new payload and another round of attempts, in one transaction: for
     * a task that failed on a bad field, fixed by hand. It keeps its payload type. See
     * {@link #reviveWithPayload(String, long, String, String)}.
     *
     * @return whether it was revived: false if it isn't a dead letter of the topic
     */
    public boolean reviveWithPayload(String topic, long taskId, String payload) {
        return reviveWithPayload(topic, taskId, payload, true, null);
    }

    /**
     * Gives one dead letter a new payload and payload type, and another round of attempts, in one
     * transaction: it becomes ready with its attempts and failures back at zero, as
     * {@link #revive(String, Collection)} does, and runs with the new payload.
     *
     * <p>The payload is text in the codec's format, as {@link TaskView#payload()} shows it for most
     * codecs, and is stored as {@link io.github.khopland.pgtasks.PayloadCodec#encodeText} makes it:
     * as it is, or compressed or encrypted by a codec that does that to what it stores (an encrypting
     * codec keeps text that is already encrypted as it is). Before anything is written it is checked as a push's payload is, against
     * {@link GlobalOptions#maxPayloadLength}, and decoded with the codec this node's handler of the
     * topic uses, {@link io.github.khopland.pgtasks.PayloadCodec#decode(String, String)} with the
     * payload type: a payload that doesn't decode is refused and nothing changes. So this node has
     * to process the topic. A new payload type is for a payload rewritten to another version of
     * the codec's format; null stores none.
     *
     * <p>Only a dead letter is taken: a suspended task hasn't failed, and is released as it is.
     *
     * @return whether it was revived: false if it isn't a dead letter of the topic
     * @throws IllegalArgumentException if the payload can't be stored or doesn't decode, or the topic doesn't exist
     * @throws IllegalStateException if this node doesn't process the topic, so it has no codec to check the payload with
     */
    public boolean reviveWithPayload(String topic, long taskId, String payload, @Nullable String payloadType) {
        return reviveWithPayload(topic, taskId, payload, false, payloadType);
    }

    private boolean reviveWithPayload(String topic, long taskId, String payload, boolean keepType, @Nullable String payloadType) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(payload, "payload");
        PayloadCodec<?> codec = engine.payloadCodec(topic).orElseThrow(() -> new IllegalStateException("This node doesn't process topic "
            + topic + ", so it has no codec to check the new payload with: edit it on a node that does"));
        return Unchecked.call("Reviving task " + taskId + " of " + topic + " with a new payload", () -> {
            int id = topicId(topic);
            boolean revived = EngineCore.transact(store, transaction -> {
                Optional<TaskView> found = store.find(transaction, taskId);
                if (found.isEmpty() || !isDeadLetterOf(found.get(), topic)) {
                    return false;
                }
                String type = keepType ? found.get().payloadType() : payloadType;
                // Stored as the codec stores its own: compressed or encrypted, if it does that.
                String stored = new PayloadContext(topic, found.get().identifier(), found.get().headers()).call(() -> codec.encodeText(payload));
                engine.defaultTasks().checkStorable(topic, stored);
                try {
                    codec.decode(stored, type);
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException("The new payload doesn't decode with the codec of " + topic
                        + (type == null ? "" : " as payload type " + type) + ": "
                        + Objects.requireNonNullElse(e.getMessage(), e.getClass().getSimpleName()), e);
                }
                return store.reviveWithPayload(transaction, id, taskId, stored, type);
            });
            if (revived) {
                LOGGER.info("Revived task {} of {} with an edited payload", taskId, topic);
                engine.wake(topic);
            }
            return revived;
        });
    }

    private static boolean isDeadLetterOf(TaskView view, String topic) {
        return !view.finished() && view.topic().equals(topic) && QueueState.DEAD_LETTER.label().equals(view.state());
    }

    /**
     * Pushes a task again: a new task in the same topic with the original's identifier, payload,
     * payload type, headers, reference, group and priority, as it is stored (the payload isn't decoded),
     * for work that finished but has to run again, or a dead letter to run beside the original.
     * It is the original's child in its workflow: its parent is the original, its root the
     * original's root, so {@link #flow} shows the two together.
     *
     * <p>It is appended ({@link io.github.khopland.pgtasks.Insertion#APPEND}), ready at once, so it
     * never supersedes or replaces a task already queued with the identifier, and waits behind
     * them as the topic's ordering says. It has no dedup key, whatever the original had: the store
     * doesn't keep a finished task's key, and the replay of a dead letter would otherwise be
     * refused as a duplicate of it. Headers are copied as they are, extensions' too; push hooks
     * and push observers aren't run, since nothing is pushed by application code.
     *
     * @return the new task's id
     * @throws IllegalArgumentException if there is no such task
     * @throws IllegalStateException if the task is unfinished and not a dead letter: it still runs
     */
    public long replay(long taskId) {
        return Unchecked.call("Replaying task " + taskId, () -> {
            TaskView original = find(taskId).orElseThrow(() -> new IllegalArgumentException("No task " + taskId));
            if (!original.finished() && !QueueState.DEAD_LETTER.label().equals(original.state())) {
                throw new IllegalStateException("Task " + taskId + " is " + original.state()
                    + ": replay a finished or dead-lettered task, not one that will still run");
            }
            int id = topicId(original.topic());
            Long root = original.rootId();
            TaskStore.NewTask task = TaskStore.NewTask.builder(original.identifier())
                .payload(original.payload(), original.payloadType())
                .reference(original.reference())
                .group(original.group())
                .priority(original.priority())
                .headers(original.headers())
                .flow(original.id(), root != null ? root : original.id())
                .build();
            List<Pushed> pushed = EngineCore.transact(store,
                transaction -> store.push(transaction, TaskStore.PushRequest.of(id, Insertion.APPEND, List.of(task))));
            Long replayed = pushed.getFirst().id();
            if (replayed == null) {
                throw new IllegalStateException("Replaying task " + taskId + " stored no task: " + pushed.getFirst().status());
            }
            LOGGER.info("Replayed task {} of {} as task {}", taskId, original.topic(), replayed);
            engine.wake(original.topic());
            return replayed;
        });
    }

    /**
     * Gives up on these dead letters: they finish as failed, kept as long as the topic's retention
     * for failed tasks says, and tasks they held back under an ordering run next.
     *
     * @return how many were discarded
     */
    public int discard(String topic, Collection<Long> taskIds) {
        return discard(topic, TaskQuery.ids(Objects.requireNonNull(taskIds, "taskIds")));
    }

    /** Discards the dead letters that match; {@link TaskQuery#ALL} for every one. */
    public int discard(String topic, TaskQuery query) {
        return terminate(topic, query, EnumSet.of(QueueState.DEAD_LETTER), "Discarding dead letters of " + topic,
            this::deadLetterPaging, store::discardTasks, TaskObserver.Result.DISCARDED, null);
    }

    /**
     * A page of a topic's unfinished tasks that match, in any state, lowest id first: by identifier,
     * reference, state, a header and when they were pushed. Page with {@link TaskQuery#after}.
     * Without an identifier, a reference or ids, a search reads the topic's whole backlog, as
     * counting it does.
     */
    public List<TaskView> tasks(String topic, TaskQuery query, int limit) {
        checkLimit(limit);
        return Unchecked.call("Searching the tasks of " + topic, () -> {
            int id = topicId(topic);
            return EngineCore.transact(store, transaction -> store.tasks(transaction, id, query, limit));
        });
    }

    /**
     * A page of a topic's finished tasks that match, ordered by {@link FinishedQuery#order()}
     * (newest completed first by default): by identifier, reference, outcome, a header, error, when
     * they were pushed and when they completed. Page with {@link FinishedQuery#after(TaskView)} or
     * {@link FinishedQuery#after(FinishedQuery.Cursor)}.
     */
    public List<TaskView> finished(String topic, FinishedQuery query, int limit) {
        Objects.requireNonNull(query, "query");
        checkLimit(limit);
        return Unchecked.call("Searching the finished tasks of " + topic, () -> {
            int id = topicId(topic);
            return EngineCore.transact(store, transaction -> store.finished(transaction, id, query, limit));
        });
    }

    /**
     * The tasks of every topic with a reference, an identifier or both, unfinished and finished
     * alike (queued, in history, archived), highest id first, up to {@code limit}: to find what
     * happened to one request or entity without knowing its topic. Page with
     * {@link TaskSearch#before(long)} and the last id shown.
     */
    public List<TaskView> search(TaskSearch search, int limit) {
        Objects.requireNonNull(search, "search");
        checkLimit(limit);
        return Unchecked.call("Searching every topic for " + search, () -> EngineCore.transact(store, transaction -> store.search(transaction, search, limit)));
    }

    /**
     * Releases these suspended tasks: see {@link #release(String, TaskQuery)}. Ids that aren't
     * suspended tasks of the topic are skipped.
     *
     * @return how many were released
     */
    public int release(String topic, Collection<Long> taskIds) {
        return release(topic, TaskQuery.ids(Objects.requireNonNull(taskIds, "taskIds")));
    }

    /**
     * Makes the matching suspended tasks ready, so they run again: a task its handler suspended
     * ({@link io.github.khopland.pgtasks.Decision#suspended()}) once what it waited for is there,
     * or one pushed suspended. They keep their attempts and failures, and take their place in
     * line by id, as any ready task does under the topic's ordering. Tasks in other states are
     * skipped; {@link TaskQuery#ALL} releases every suspended task of the topic.
     *
     * @return how many were released
     */
    public int release(String topic, TaskQuery query) {
        return mutate(topic, query, EnumSet.of(QueueState.SUSPENDED), "Releasing suspended tasks of " + topic,
            this::taskPaging, (id, tx, batch, limit) -> store.releaseSuspended(tx, id, batch, limit), "Released {} suspended task(s) of {}");
    }

    /**
     * Cancels these unfinished tasks: see {@link #cancel(String, TaskQuery)}. Ids that aren't
     * unfinished tasks of the topic, or are active, are skipped.
     *
     * @return how many were cancelled
     */
    public int cancel(String topic, Collection<Long> taskIds) {
        return cancel(topic, TaskQuery.ids(Objects.requireNonNull(taskIds, "taskIds")));
    }

    /**
     * Takes the matching unfinished tasks out of the queue, so they never run: they finish as
     * {@link Outcome#CANCELLED}, with the attempts they took, and are kept as long as the topic's
     * retention for cancelled tasks says. Ready, delayed, retrying, suspended and dead-lettered
     * tasks are cancelled, and tasks they held back under an ordering run next. A running task is
     * skipped: its handler must be asked to stop, with {@link #cancelRunning(String, TaskQuery)}.
     * {@link TaskQuery#ALL} cancels every task of the topic that isn't running.
     *
     * <p>It commits on its own, in batches, like the other bulk actions: it doesn't join a
     * transaction the caller has open.
     *
     * @return how many were cancelled
     */
    public int cancel(String topic, TaskQuery query) {
        return terminate(topic, query, EnumSet.complementOf(EnumSet.of(QueueState.ACTIVE)), "Cancelling tasks of " + topic,
            this::taskPaging, store::cancelTasks, TaskObserver.Result.CANCELLED, "Cancelled {} task(s) of {}");
    }

    /**
     * Asks these running tasks to stop: see {@link #cancelRunning(String, TaskQuery)}. Ids that
     * aren't running tasks of the topic are skipped.
     *
     * @return how many were asked
     */
    public int cancelRunning(String topic, Collection<Long> taskIds) {
        return cancelRunning(topic, TaskQuery.ids(Objects.requireNonNull(taskIds, "taskIds")));
    }

    /**
     * Asks the matching running tasks to stop, as {@link #cancel(String, TaskQuery)} can't: their
     * nodes are told at once, and each interrupts the thread running the task's handler, whose
     * {@link io.github.khopland.pgtasks.Work#cancelRequested()} now says so. However the handler
     * then ends, the task finishes as {@link Outcome#CANCELLED}, with nothing downstream, unless
     * its decision was in before the request reached its node. A handler that ignores the request
     * runs to its end and is recorded as cancelled all the same. A run that ends without finishing
     * the task, by its node dying or the batch being handed back, leaves the request with it, and
     * the next claim cancels it without running it. Tasks in other states are skipped: cancel
     * those with {@link #cancel(String, TaskQuery)}.
     *
     * <p>It commits on its own, in batches, like the other bulk actions: it doesn't join a
     * transaction the caller has open.
     *
     * @return how many were asked, those asked before included
     */
    public int cancelRunning(String topic, TaskQuery query) {
        List<Long> asked = new ArrayList<>();
        int count = mutate(topic, query, EnumSet.of(QueueState.ACTIVE), "Asking running tasks of " + topic + " to stop", this::taskPaging,
            (id, tx, batch, limit) -> {
                List<Long> ids = store.requestCancel(tx, id, batch, limit);
                RunningTasks.announce(store, tx, ids);
                asked.addAll(ids);
                tx.onRollback(() -> asked.subList(asked.size() - ids.size(), asked.size()).clear());
                return ids;
            }, "Asked {} running task(s) of {} to stop");
        // This node without waiting for the notification, which a store without one never sends.
        engine.runningTasks().cancel(asked);
        return count;
    }

    /**
     * Runs these delayed or retrying tasks now: see {@link #runNow(String, TaskQuery)}. Ids that
     * aren't delayed or retrying tasks of the topic are skipped.
     *
     * @return how many were made ready
     */
    public int runNow(String topic, Collection<Long> taskIds) {
        return runNow(topic, TaskQuery.ids(Objects.requireNonNull(taskIds, "taskIds")));
    }

    /**
     * Makes the matching delayed and retrying tasks ready at once, as if their time had come: a
     * task pushed with a delay or a run time, one its handler put off with
     * {@link io.github.khopland.pgtasks.Decision#later(Duration) later}, or one
     * backing off after a failure. They keep their attempts and failures, so a further failure
     * backs off from where it was, and take their place in line by id under the topic's ordering.
     * Tasks in other states are skipped; {@link TaskQuery#ALL} runs every delayed and retrying task
     * of the topic now.
     *
     * <p>It commits on its own, in batches, like the other bulk actions: it doesn't join a
     * transaction the caller has open.
     *
     * @return how many were made ready
     */
    public int runNow(String topic, TaskQuery query) {
        return mutate(topic, query, EnumSet.of(QueueState.SCHEDULED, QueueState.RETRYING), "Running tasks of " + topic + " now",
            this::taskPaging, (id, tx, batch, limit) -> store.runNow(tx, id, batch, limit), "Made {} delayed or retrying task(s) of {} ready");
    }

    @FunctionalInterface
    private interface TopicBulk {
        List<Long> apply(int topicId, StoreTransaction transaction, TaskQuery query, int limit) throws Exception;
    }

    @FunctionalInterface
    private interface TerminalBulk {
        List<TaskView> apply(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;
    }

    private int terminate(String topic, TaskQuery query, Set<QueueState> allowed, String what,
                          IntFunction<Matching> paging, TerminalBulk work, TaskObserver.Result result, @Nullable String logFormat) {
        TopicRef<?> ref = engine.topicRef(topic);
        List<BatchListener.Completed> committed = new ArrayList<>();
        int count = mutate(topic, query, allowed, what, paging, (id, tx, batch, limit) -> {
            List<TaskView> terminated = work.apply(tx, id, batch, limit);
            if (!terminated.isEmpty()) {
                List<BatchListener.Completed> completed = terminated.stream()
                    .map(view -> new BatchListener.Completed(view.id(), view.identifier(), view.attempt(), result)
                        .withHeaders(view.headers())
                        .withReference(view.reference())
                        .withLineage(view.parentId(), view.rootId()))
                    .toList();
                engine.runCompletionHooks(ref, completed, tx);
                committed.addAll(completed);
                tx.onRollback(() -> committed.subList(committed.size() - completed.size(), committed.size()).clear());
            }
            return terminated.stream().map(TaskView::id).toList();
        }, logFormat);
        if (!committed.isEmpty()) {
            engine.notifyBatchListeners(ref, committed);
        }
        return count;
    }

    private int mutate(String topic, TaskQuery query, Set<QueueState> allowed, String what,
                       IntFunction<Matching> paging, TopicBulk work, @Nullable String logFormat) {
        Objects.requireNonNull(query, "query");
        Set<QueueState> states = EnumSet.copyOf(allowed);
        if (!query.states().isEmpty()) {
            states.retainAll(query.states());
        }
        if (states.isEmpty()) {
            return 0;
        }
        TaskQuery scoped = query.inStates(states);
        return Unchecked.call(what, () -> {
            int id = topicId(topic);
            int count = inBatches(scoped, (transaction, batch, limit) -> work.apply(id, transaction, batch, limit), paging.apply(id));
            if (count > 0) {
                if (logFormat != null) {
                    LOGGER.info(logFormat, count, topic);
                }
                engine.wake(topic);
            }
            return count;
        });
    }

    /**
     * Pauses a topic on every node: once this returns, no node claims from it until it is
     * {@linkplain #resume resumed}. Pushes still go in and wait; batches already running finish.
     * It stays paused across restarts and deploys. Every node of a version that knows pausing
     * honours it; pause only once every node does.
     *
     * @return false if it was paused already
     * @throws IllegalArgumentException for a topic the store doesn't have
     */
    public boolean pause(String topic) {
        return Unchecked.call("Pausing " + topic, () -> {
            int id = topicId(topic);
            boolean paused = EngineCore.transact(store, transaction -> store.pauseTopic(transaction, id));
            if (paused) {
                LOGGER.info("Paused topic {} on every node", topic);
            }
            return paused;
        });
    }

    /**
     * Resumes a paused topic: every node claims from it again at once, the tasks pushed meanwhile
     * first, in their usual order.
     *
     * @return false if it wasn't paused
     * @throws IllegalArgumentException for a topic the store doesn't have
     */
    public boolean resume(String topic) {
        return Unchecked.call("Resuming " + topic, () -> {
            int id = topicId(topic);
            boolean resumed = EngineCore.transact(store, transaction -> store.resumeTopic(transaction, id));
            if (resumed) {
                LOGGER.info("Resumed topic {} on every node", topic);
                engine.wake(topic);
            }
            return resumed;
        });
    }

    /** Deletes a topic's finished tasks with an outcome that finished before a time, as retention does. Returns how many. */
    public long purge(String topic, Outcome outcome, Instant finishedBefore) {
        return Unchecked.call("Purging " + topic, () -> {
            int id = topicId(topic);
            long total = 0;
            while (true) {
                int purged = EngineCore.transact(store, transaction -> store.purge(transaction, id, outcome, finishedBefore, BATCH));
                total += purged;
                if (purged < BATCH) {
                    return total;
                }
            }
        });
    }

    /**
     * Deletes a topic's carried-over per-identifier last outputs ({@code keepLastOutput}) last
     * updated before {@code updatedBefore}, as {@code lastOutputRetention} housekeeping does.
     * Returns how many entries were deleted.
     */
    public long purgeIdentifierState(String topic, Instant updatedBefore) {
        Objects.requireNonNull(updatedBefore, "updatedBefore");
        return Unchecked.call("Purging identifier state of " + topic, () -> {
            int id = topicId(topic);
            long total = 0;
            while (true) {
                int purged = EngineCore.transact(store, transaction -> store.purgeIdentifierState(transaction, id, updatedBefore, BATCH));
                total += purged;
                if (purged < BATCH) {
                    return total;
                }
            }
        });
    }

    /** A page holds at least one task: a limit below that is a mistake, refused alike by every store. */
    private static void checkLimit(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least 1, not " + limit);
        }
    }

    @FunctionalInterface
    private interface Work {
        List<Long> apply(StoreTransaction transaction, TaskQuery query, int limit) throws Exception;
    }

    /** Reads the ids of matching rows without locking them, for rescans after skipped locked rows. */
    @FunctionalInterface
    private interface Matching {
        List<Long> ids(StoreTransaction transaction, TaskQuery query, int limit) throws Exception;
    }

    private Matching taskPaging(int topicId) {
        return (transaction, query, limit) -> store.tasks(transaction, topicId, query, limit).stream().map(TaskView::id).toList();
    }

    private Matching deadLetterPaging(int topicId) {
        return (transaction, query, limit) -> store.deadLetters(transaction, topicId, query, limit).stream().map(TaskView::id).toList();
    }

    /**
     * Given ids in one transaction; otherwise a batch per transaction, so a large topic doesn't
     * hold locks for long. Each batch starts after the last one's highest id: a revived task that
     * fails straight back into the dead letters isn't revived again by the same call.
     *
     * <p>The store skips rows locked at that moment, by a claim, a promotion or a push, and a
     * batch that starts after a skipped row's id never meets it again. So the action then reads
     * which matching rows are left, without locking them, and takes those by id: up to
     * {@value #RESCANS} times, while rows are left. Rows this call has already taken are never
     * taken again, so a revived task that failed straight back is left alone. A row still locked
     * after that is left as it is, and the count says how many were taken.
     */
    private int inBatches(TaskQuery query, Work work, Matching matching) throws Exception {
        Set<Long> taken = new HashSet<>();
        Collection<Long> ids = query.taskIds();
        if (ids == null) {
            TaskQuery next = query;
            while (true) {
                TaskQuery batch = next;
                List<Long> done = EngineCore.transact(store, transaction -> work.apply(transaction, batch, BATCH));
                taken.addAll(done);
                if (done.size() < BATCH) {
                    break;
                }
                next = batch.after(done.stream().mapToLong(Long::longValue).max().orElseThrow());
            }
        } else if (ids.isEmpty()) {
            return 0;
        } else {
            taken.addAll(EngineCore.transact(store, transaction -> work.apply(transaction, query, ids.size())));
        }
        for (int round = 0; round < RESCANS; round++) {
            if (round > 0) {
                Thread.sleep(RESCAN_PAUSE.toMillis() * round);
            }
            List<Long> left = left(query, matching, taken);
            if (left.isEmpty()) {
                break;
            }
            for (int from = 0; from < left.size(); from += BATCH) {
                List<Long> chunk = left.subList(from, Math.min(left.size(), from + BATCH));
                TaskQuery byIds = query.withIds(chunk);
                taken.addAll(EngineCore.transact(store, transaction -> work.apply(transaction, byIds, chunk.size())));
            }
        }
        return taken.size();
    }

    /** The ids of rows the query still matches that this call hasn't taken, read without locks. */
    private List<Long> left(TaskQuery query, Matching matching, Set<Long> taken) throws Exception {
        List<Long> left = new ArrayList<>();
        TaskQuery next = query;
        while (true) {
            TaskQuery page = next;
            List<Long> found = EngineCore.transact(store, transaction -> matching.ids(transaction, page, BATCH));
            found.stream().filter(id -> !taken.contains(id)).forEach(left::add);
            if (found.size() < BATCH) {
                return left;
            }
            next = page.after(found.getLast());
        }
    }

    private int topicId(String topic) throws Exception {
        return EngineCore.transact(store, transaction -> store.findTopic(transaction, topic))
            .orElseThrow(() -> new IllegalArgumentException("Unknown topic '" + topic + "'"));
    }

    @Override
    public String toString() {
        return "TaskAdmin[" + engine + "]";
    }
}
