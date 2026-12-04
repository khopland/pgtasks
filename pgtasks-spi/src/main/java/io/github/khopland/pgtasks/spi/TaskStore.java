package io.github.khopland.pgtasks.spi;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.Period;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Supplier;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.admin.NodeView;
import io.github.khopland.pgtasks.admin.QueueCounts;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.admin.TopicSnapshot;

import org.jspecify.annotations.Nullable;

/**
 * Storage for tasks. Every operation runs in a {@link StoreTransaction} and never commits it.
 * Two implementations pass the same TCK: Postgres, and the in-memory store for local runs and
 * fast tests.
 */
public interface TaskStore {

    /** Called once when an engine starts, before anything else: check, or migrate, the storage. */
    default void prepare() throws SQLException {
    }

    /**
     * The clock the store stamps tasks with, as this node reads it. The engine compares it with
     * times the store stamped, such as when a task first failed or finished, and keeps its
     * housekeeping lease by it, so a store on another machine must give its own time here, not
     * this node's. Postgres reads the database's time at each heartbeat and moves it on with the
     * JVM's monotonic clock in between; the in-memory store takes an injectable clock.
     */
    default InstantSource clock() {
        return InstantSource.system();
    }

    /**
     * Wake-ups for one engine on this store, such as LISTEN/NOTIFY, or null to rely on polling.
     * Each engine asks for its own.
     */
    default @Nullable Notifier notifier() {
        return null;
    }

    /** Starts a transaction for the engine's own work. */
    StoreTransaction begin() throws SQLException;

    /**
     * Whether pushes can join the application's JDBC transactions, because the tasks live in
     * the application's database. If not, pushes made in an application transaction are held
     * back until it commits.
     */
    default boolean joinsApplicationTransactions() {
        return false;
    }

    /** Wraps an application's JDBC transaction; only for stores that join them. */
    default StoreTransaction join(Connection connection) {
        throw new UnsupportedOperationException(this + " keeps its tasks outside the application's database and can't join its transactions");
    }

    /** Registers a topic and creates its storage, if it doesn't exist yet. Returns its id. */
    int createTopic(StoreTransaction transaction, String name) throws SQLException;

    /** The id of the topic of this name, if it is registered. */
    OptionalInt findTopic(StoreTransaction transaction, String name) throws SQLException;

    /** Every registered topic, by id. Nodes compare it with the topics they run on every heartbeat. */
    List<TopicInfo> topics(StoreTransaction transaction) throws SQLException;

    /**
     * Pauses a topic: from the commit on, a {@link #claim} on it gets nothing, on every node,
     * until it is resumed. Pushes still go in, and claims already made finish. It stays paused
     * across restarts.
     *
     * @return false if it was paused already
     */
    boolean pauseTopic(StoreTransaction transaction, int topicId) throws SQLException;

    /**
     * Resumes a paused topic, and wakes its workers on every node once the transaction commits,
     * as a push of ready work does.
     *
     * @return false if it wasn't paused
     */
    boolean resumeTopic(StoreTransaction transaction, int topicId) throws SQLException;

    /**
     * Pushes all tasks in one step, in order, applying the insertion policy. Other nodes are woken
     * when the transaction commits, whoever commits it.
     */
    List<Pushed> push(StoreTransaction transaction, int topicId, Insertion insertion, List<NewTask> tasks) throws SQLException;

    /** Who tells the other nodes about tasks a push made ready. */
    enum WakeUp {
        /** The store, when the transaction commits; see {@link #push(StoreTransaction, int, Insertion, List)}. */
        AT_COMMIT,
        /**
         * The caller, who sees the transaction commit and then calls {@link #notifyReady}. A store
         * that can't leave it to the caller wakes at commit, as with {@link #AT_COMMIT}.
         */
        BY_CALLER
    }

    /**
     * Pushes like {@link #push(StoreTransaction, int, Insertion, List)}, leaving the wake-up to the
     * caller if asked. Postgres serializes the commits of all transactions that notify, so a
     * wake-up sent inside a busy application's transactions caps its commit rate; the engine
     * sends its own after the commit instead.
     */
    default List<Pushed> push(StoreTransaction transaction, int topicId, Insertion insertion, List<NewTask> tasks, WakeUp wakeUp) throws SQLException {
        return push(transaction, topicId, insertion, tasks);
    }

    /**
     * Acquires transaction-scoped locks on these identifiers in the topic, in a fixed order so
     * concurrent coalescing, merging, superseding or replacing writes for overlapping identifiers
     * serialize without deadlocking. Must be called before {@link #lockWaiting}.
     */
    default void lockIdentifiers(StoreTransaction transaction, int topicId, Collection<String> identifiers) throws SQLException {
        throw new UnsupportedOperationException("lockIdentifiers is not supported by " + getClass().getName());
    }

    /**
     * Finds and row-locks the latest waiting ({@code ready}, {@code scheduled}, or {@code retrying})
     * task for this identifier in the topic, if any. Callers must call {@link #lockIdentifiers}
     * first. Active, suspended and dead-lettered tasks are never returned or locked.
     */
    default Optional<WaitingTask> lockWaiting(StoreTransaction transaction, int topicId, String identifier) throws SQLException {
        throw new UnsupportedOperationException("lockWaiting is not supported by " + getClass().getName());
    }

    /**
     * Updates a locked waiting task in place (both its queue and task rows), replacing its payload,
     * payload type, reference, headers, state, run time and priority, and resetting error backoff
     * ({@code failures = 0, first_failed_at = NULL}) without touching its {@code attempt} or
     * {@code dedup_key}. Returns {@code false} if the task is no longer waiting.
     */
    default boolean updateWaiting(StoreTransaction transaction, int topicId, long taskId, NewTask replacement, WakeUp wakeUp) throws SQLException {
        throw new UnsupportedOperationException("updateWaiting is not supported by " + getClass().getName());
    }

    /**
     * Tells every node that these topics got ready work, in a transaction of the caller's own
     * that holds nothing else, for pushes made with {@link WakeUp#BY_CALLER} once they have
     * committed. A hint like any wake-up. Does nothing in a store that wakes at commit anyway.
     */
    default void notifyReady(StoreTransaction transaction, Collection<Integer> topicIds) throws SQLException {
    }

    /**
     * Sends a message on a channel ({@link Notifier#CHANNEL}) to every node whose notifier
     * listens to it, once the transaction commits; nothing if it rolls back. A hint, like a
     * wake-up: a node may miss it, so a listener also reloads on every heartbeat. Keep the
     * payload short, such as an id: Postgres refuses one of 8000 bytes or more, failing the
     * transaction, and the listener should read what changed from the store anyway.
     */
    void send(StoreTransaction transaction, String channel, String payload) throws SQLException;

    /**
     * Claims up to {@code request.limit()} ready tasks, honouring the ordering, and none from a
     * {@linkplain #pauseTopic paused} topic. Each claim increments the task's attempt.
     */
    Claim claim(StoreTransaction transaction, ClaimRequest request) throws SQLException;

    /**
     * Applies the completions, fenced: a completion only matches a task that is still active
     * under this node with the same attempt. If any doesn't match, throws
     * {@link StaleClaimException} and the caller must roll back.
     */
    void complete(StoreTransaction transaction, int topicId, int nodeId, List<Completion> completions) throws SQLException;

    /**
     * Like {@link #complete(StoreTransaction, int, int, List)}, optionally recording each
     * {@link Outcome#SUCCEEDED succeeded} task's non-null output as its identifier's latest output
     * in the same transaction when {@code keepLastOutput} is {@code true}.
     */
    default void complete(StoreTransaction transaction, int topicId, int nodeId, List<Completion> completions, boolean keepLastOutput) throws SQLException {
        complete(transaction, topicId, nodeId, completions);
    }

    /**
     * Like {@link #complete}, but applies whatever still matches and skips the rest. For
     * recording failures after a completion transaction rolled back. Returns how many matched.
     */
    int completeMatching(StoreTransaction transaction, int topicId, int nodeId, List<Completion> completions) throws SQLException;

    /**
     * Leaves an error on tasks this node still holds active, and changes nothing else, so
     * operators can see why a task stays active: its handler ignored cancellation and still runs.
     * Only claims that still match, by node and attempt as in {@link #completeMatching}. Returns how many
     * it marked.
     */
    int noteError(StoreTransaction transaction, int topicId, int nodeId, List<ActiveClaim> claims, String error) throws SQLException;

    /**
     * Makes up to {@code limit} due delayed tasks and retries ready, earliest first. Returns how
     * many it promoted, so a caller knows whether more are due, and the topics that got work.
     */
    Promoted promoteDue(StoreTransaction transaction, int limit) throws SQLException;

    /**
     * What a promotion did.
     *
     * @param tasks  how many tasks became ready
     * @param topics the topics they belong to, each once
     */
    record Promoted(int tasks, List<Integer> topics) {
        /** A promotion that made no tasks ready. */
        public static final Promoted NONE = new Promoted(0, List.of());

        public Promoted {
            topics = List.copyOf(topics);
        }
    }

    /**
     * Requeues the active tasks of other nodes whose heartbeat is older than their own expiry, the
     * one they registered with, or {@code expiry} for a node registered without one. The attempt
     * is kept, so the expired run counts. Returns the affected topics.
     *
     * <p>Each node is judged by its own expiry because it fences itself by it (stops claiming and
     * cancels its handlers shortly before it runs out). Judged by the leader's, a node configured
     * with a longer expiry, during a rolling deploy that changes it or in another service sharing
     * the schema, would have its tasks requeued while it still ran them.
     */
    List<Integer> requeueExpired(StoreTransaction transaction, int nodeId, Duration expiry, Expiries expiries) throws SQLException;

    /**
     * What an expiry does to a task, apart from its retry policy, so a task that takes its node
     * down can't do so forever. Each expiry counts as a failure and keeps the attempt.
     *
     * @param deadLetterAt the expiry that dead-letters the task, such as the third
     * @param backoff      how long the first expiry waits before the task is ready again, doubling
     *                     with each further one, up to 2^20 times; zero makes it ready at once. At
     *                     most 100 days, so the longest wait stays within what Postgres can hold
     */
    record Expiries(int deadLetterAt, Duration backoff) {
        /** Ready at once and never dead-lettered: an expiry that costs the task nothing. */
        public static final Expiries UNCOUNTED = new Expiries(Integer.MAX_VALUE, Duration.ZERO);

        public Expiries {
            Objects.requireNonNull(backoff, "backoff");
            if (deadLetterAt < 1) {
                throw new IllegalArgumentException("deadLetterAt must be at least 1");
            }
            if (backoff.isNegative() || backoff.compareTo(Duration.ofDays(100)) > 0) {
                throw new IllegalArgumentException("backoff must be between zero and 100 days, not " + backoff);
            }
        }
    }

    /**
     * The tasks this node holds active. A node compares them with what it is actually processing,
     * to release claims it lost track of, such as one whose commit succeeded but whose reply never
     * arrived.
     */
    List<ActiveClaim> activeClaims(StoreTransaction transaction, int nodeId) throws SQLException;

    /**
     * Like {@link #activeClaims(StoreTransaction, int)}, but only the claims made at least
     * {@code claimedFor} ago, by the clock the store stamps claims with: a claim's time and the
     * cutoff must come from one clock, or a node whose clock runs ahead of the database's would
     * take a claim still on its way to its worker for one it lost track of. Zero means every claim.
     */
    default List<ActiveClaim> activeClaims(StoreTransaction transaction, int nodeId, Duration claimedFor) throws SQLException {
        Instant cutoff = clock().instant().minus(claimedFor);
        return activeClaims(transaction, nodeId).stream().filter(claim -> claimedFor.isZero() || !claim.claimedAt().isAfter(cutoff)).toList();
    }

    /** Registers a node without an expiry of its own; see {@link #registerNode(StoreTransaction, String, String, Duration)}. */
    default int registerNode(StoreTransaction transaction, String name, @Nullable String version) throws SQLException {
        return registerNode(transaction, name, version, null);
    }

    /**
     * Registers a node, alive as of now.
     *
     * @param expiry how long the node may go without a heartbeat before {@link #requeueExpired}
     *               takes its tasks; null for whatever the node that requeues them uses
     */
    int registerNode(StoreTransaction transaction, String name, @Nullable String version, @Nullable Duration expiry) throws SQLException;

    /**
     * Takes or renews this node's lease on a group of cluster-wide jobs, such as housekeeping. At
     * most one node holds a lease at a time. The holder keeps it by renewing it within its term;
     * once a term runs out, the lease goes to whichever node asks next, so a node that dies or
     * hangs loses it without closing anything.
     *
     * @return whether this node holds the lease for {@code term}, counted from the start of the
     *         transaction
     */
    boolean lead(StoreTransaction transaction, String name, int nodeId, Duration term) throws SQLException;

    /**
     * A value kept as long as this store, one per type, made on first use: for state an extension
     * keeps in memory next to the store's own, such as its tables on the in-memory store, so every
     * engine on the store shares it, as the nodes of a {@code TaskTester} do. Changes to it in a
     * transaction are undone with {@link StoreTransaction#onRollback}.
     */
    <V> V shared(Class<V> type, Supplier<? extends V> create);

    /** Gives a lease up at once, if this node holds it. */
    void resign(StoreTransaction transaction, String name, int nodeId) throws SQLException;

    /**
     * The extension's entry of this key, if it has one. Extensions keep their state in these,
     * through the engine's {@code ExtensionData}, so they need no table or store-specific code of
     * their own. Entries are by extension name, shared by every node and application on the store.
     */
    Optional<ExtensionEntry> extensionEntry(StoreTransaction transaction, String extension, String key) throws SQLException;

    /**
     * The extension's entries whose keys start with the prefix (taken literally, wildcards and
     * all), in key order by code point, after the key {@code after} if given, at most {@code limit}.
     */
    List<ExtensionEntry> extensionEntries(StoreTransaction transaction, String extension, String prefix, @Nullable String after, int limit)
        throws SQLException;

    /**
     * Writes the extension's entry of this key: whatever is there, with a {@code version} of null;
     * otherwise only if the entry is at that version, 0 meaning it doesn't exist yet. A write raises
     * the version by one, or starts it at 1.
     *
     * @return the entry as written, or empty if it wasn't at the version
     */
    Optional<ExtensionEntry> putExtensionEntry(StoreTransaction transaction, String extension, String key, String value, @Nullable Long version)
        throws SQLException;

    /**
     * Deletes the extension's entry of this key: whatever its version, with a {@code version} of
     * null, otherwise only at that version.
     *
     * @return whether it deleted one
     */
    boolean deleteExtensionEntry(StoreTransaction transaction, String extension, String key, @Nullable Long version) throws SQLException;

    /**
     * Deletes up to {@code limit} finished tasks with this outcome that completed before the cutoff.
     * Unfinished tasks are never touched. Returns how many were deleted.
     */
    int purge(StoreTransaction transaction, int topicId, Outcome outcome, Instant completedBefore, int limit) throws SQLException;

    /**
     * Deletes up to {@code limit} of a topic's finished tasks, whatever their outcome, with their
     * attempts: the history of a topic about to be deleted. Returns how many.
     */
    int purgeAll(StoreTransaction transaction, int topicId, int limit) throws SQLException;

    /**
     * Deletes a topic that has no tasks left, finished or not, with its counts, and tells every node, as for a new topic. Locks the topic first, so a push can't
     * add a task meanwhile. False, and nothing deleted, if it still has tasks.
     */
    boolean deleteTopic(StoreTransaction transaction, int topicId) throws SQLException;

    /**
     * Records how long a topic's finished tasks are kept per outcome, so that whichever node leads
     * housekeeping applies it, also to topics that node doesn't run. Every node sets it when it
     * starts with the topic, so the last one to start wins; a topic nobody set it for keeps its
     * tasks forever. An outcome that isn't listed is kept forever.
     */
    void setRetention(StoreTransaction transaction, int topicId, Map<Outcome, Period> retention) throws SQLException;

    /** The recorded retention of every topic that has one, by topic id. */
    Map<Integer, Map<Outcome, Period>> retention(StoreTransaction transaction) throws SQLException;

    /** Records every topic's queue counts now. */
    void snapshotCounts(StoreTransaction transaction) throws SQLException;

    /** The last recorded queue counts per topic. */
    List<TopicSnapshot> snapshots(StoreTransaction transaction) throws SQLException;

    /**
     * Records that the node is alive. False if the node isn't registered, such as one
     * {@link #deleteDeadNodes} forgot while its process was suspended: it must register again.
     */
    boolean heartbeat(StoreTransaction transaction, int nodeId) throws SQLException;

    /**
     * Deletes the rows of nodes whose last heartbeat is older than {@code deadFor} and that hold
     * no claims: every start adds a row, so rolling deploys and autoscaling would grow the table
     * forever. Returns how many.
     */
    int deleteDeadNodes(StoreTransaction transaction, Duration deadFor) throws SQLException;

    /**
     * Forgets a node that stopped on purpose: deletes its row, and with it its leases, so
     * operators no longer see it. A node that still holds claims stays, until it counts as dead
     * and its tasks are requeued. Returns whether the row was deleted.
     */
    boolean deregisterNode(StoreTransaction transaction, int nodeId) throws SQLException;

    /** Every registered node, by id, with the leases whose term hasn't run out. */
    List<NodeView> nodes(StoreTransaction transaction) throws SQLException;

    /** One task as pgtasks.task_view shows it. */
    Optional<TaskView> find(StoreTransaction transaction, long taskId) throws SQLException;

    /** The unfinished tasks of a topic, by queue state. */
    QueueCounts count(StoreTransaction transaction, int topicId) throws SQLException;

    /** A topic's dead letters that match the query, lowest id first, each with its last error. */
    List<TaskView> deadLetters(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /** All of a topic's dead letters after an id: see {@link #deadLetters(StoreTransaction, int, TaskQuery, int)}. */
    default List<TaskView> deadLetters(StoreTransaction transaction, int topicId, long afterId, int limit) throws SQLException {
        return deadLetters(transaction, topicId, TaskQuery.ALL.after(afterId), limit);
    }

    /**
     * Gives the matching dead letters, the lowest ids first, another round of attempts: they become
     * ready, their attempts and failures back at zero, so the topic's whole retry policy applies
     * again. Only dead letters are taken, whatever states the query names.
     *
     * @return the revived ids
     */
    List<Long> revive(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /** Revives these dead letters, or the topic's oldest {@code limit} if null; others are skipped. */
    default List<Long> revive(StoreTransaction transaction, int topicId, @Nullable Collection<Long> taskIds, int limit) throws SQLException {
        return revive(transaction, topicId, taskIds == null ? TaskQuery.ALL : TaskQuery.ids(taskIds), limit);
    }

    /**
     * Gives up on the matching dead letters: they leave the queue and finish as failed, kept as
     * long as the topic's retention for failed tasks says. Tasks they held back under an ordering
     * run next. Only dead letters are taken, whatever states the query names.
     *
     * @return the discarded ids
     */
    List<Long> discard(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /** Discards these dead letters, or all of the topic's for null; see {@link #discard(StoreTransaction, int, TaskQuery, int)}. */
    default List<Long> discard(StoreTransaction transaction, int topicId, @Nullable Collection<Long> taskIds, int limit) throws SQLException {
        return discard(transaction, topicId, taskIds == null ? TaskQuery.ALL : TaskQuery.ids(taskIds), limit);
    }

    /** A topic's unfinished tasks that match the query, in any state, lowest id first. */
    List<TaskView> tasks(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /**
     * Makes the matching suspended tasks ready, the lowest ids first, keeping their attempts and
     * failures. Only suspended tasks are taken, whatever states the query names. Like
     * {@link #revive}, it skips rows another transaction holds locked, and wakes the topic's
     * workers once it commits.
     *
     * @return the released ids
     */
    List<Long> releaseSuspended(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /**
     * Takes the matching unfinished tasks out of the queue, the lowest ids first: they finish as
     * {@link Outcome#CANCELLED cancelled}, with the attempts they took,
     * and never run. Ready, delayed, retrying, suspended and dead-lettered tasks are taken, in the
     * states the query names if it names any; active ones never are, since a node runs them and its
     * completion must still find them. Like {@link #revive}, it skips rows another transaction
     * holds locked. Tasks they held back under an ordering run next: the store wakes the topic's
     * workers once it commits.
     *
     * @return the cancelled ids
     */
    List<Long> cancel(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /**
     * Makes the matching delayed and retrying tasks ready at once, the lowest ids first, as if
     * their time had come: they keep their attempts, failures and expiries, so a further failure
     * backs off from where it was. Only delayed and retrying tasks are taken, in the states the
     * query names if it names either. Like {@link #revive}, it skips rows another transaction
     * holds locked, and wakes the topic's workers once it commits.
     *
     * @return the ids made ready
     */
    List<Long> runNow(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /**
     * A task to store. Payload and type are already encoded. {@code headers} are stored as they
     * are and come back with every claim; an empty map stores none. {@code runAt} is an absolute
     * time, compared with the store's clock: a time not after it makes the task ready at once.
     * At most one of {@code delay}, {@code runAt} and {@code suspended} is set.
     */
    final class NewTask {

        private final String identifier;
        private final @Nullable String payload;
        private final @Nullable String payloadType;
        private final @Nullable String reference;
        private final @Nullable Duration delay;
        private final boolean suspended;
        private final int priority;
        private final @Nullable String dedupKey;
        private final @Nullable Long parentId;
        private final @Nullable Long rootId;
        private final Map<String, String> headers;
        private final @Nullable Instant runAt;

        private NewTask(Builder builder) {
            this.identifier = Objects.requireNonNull(builder.identifier, "identifier");
            this.payload = builder.payload;
            this.payloadType = builder.payloadType;
            this.reference = builder.reference;
            this.delay = builder.delay;
            this.suspended = builder.suspended;
            this.priority = builder.priority;
            this.dedupKey = builder.dedupKey;
            this.parentId = builder.parentId;
            this.rootId = builder.rootId;
            this.headers = Map.copyOf(builder.headers);
            this.runAt = builder.runAt;
            if ((runAt != null ? 1 : 0) + (delay != null ? 1 : 0) + (suspended ? 1 : 0) > 1) {
                throw new IllegalArgumentException("a task runs at a time, after a delay or when released, not more than one");
            }
        }

        /** Starts building a {@link NewTask} for this identifier. */
        public static Builder builder(String identifier) {
            return new Builder(identifier);
        }

        /** A ready task with this identifier, encoded payload, and payload type. */
        public static NewTask of(String identifier, @Nullable String payload, @Nullable String payloadType) {
            return builder(identifier).payload(payload, payloadType).build();
        }

        /** The application key used for insertion policies and ordering. */
        public String identifier() {
            return identifier;
        }

        /** The encoded payload, or null. */
        public @Nullable String payload() {
            return payload;
        }

        /** The codec's payload type name, or null. */
        public @Nullable String payloadType() {
            return payloadType;
        }

        /** The optional correlation reference. */
        public @Nullable String reference() {
            return reference;
        }

        /** The relative delay before becoming ready, or null. */
        public @Nullable Duration delay() {
            return delay;
        }

        /** Whether the task waits until released. */
        public boolean suspended() {
            return suspended;
        }

        /** Higher runs first; 0 by default. */
        public int priority() {
            return priority;
        }

        /** Optional idempotency key for unfinished tasks. */
        public @Nullable String dedupKey() {
            return dedupKey;
        }

        /** The parent task id, if pushed by a handler. */
        public @Nullable Long parentId() {
            return parentId;
        }

        /** The root task id of the flow, if pushed by a handler. */
        public @Nullable Long rootId() {
            return rootId;
        }

        /** Headers stored with the task. */
        public Map<String, String> headers() {
            return headers;
        }

        /** Absolute time when the task becomes ready, or null. */
        public @Nullable Instant runAt() {
            return runAt;
        }

        /** Whether the task waits for a time: a positive delay, or a run time. */
        public boolean delayed() {
            return runAt != null || (delay != null && !delay.isZero());
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof NewTask that
                && identifier.equals(that.identifier)
                && Objects.equals(payload, that.payload)
                && Objects.equals(payloadType, that.payloadType)
                && Objects.equals(reference, that.reference)
                && Objects.equals(delay, that.delay)
                && suspended == that.suspended
                && priority == that.priority
                && Objects.equals(dedupKey, that.dedupKey)
                && Objects.equals(parentId, that.parentId)
                && Objects.equals(rootId, that.rootId)
                && headers.equals(that.headers)
                && Objects.equals(runAt, that.runAt);
        }

        @Override
        public int hashCode() {
            return Objects.hash(identifier, payload, payloadType, reference, delay, suspended, priority, dedupKey, parentId, rootId,
                headers, runAt);
        }

        @Override
        public String toString() {
            return "NewTask[identifier=" + identifier + ", payload=" + payload + ", payloadType=" + payloadType + ", reference=" + reference
                + ", delay=" + delay + ", suspended=" + suspended + ", priority=" + priority + ", dedupKey=" + dedupKey
                + ", parentId=" + parentId + ", rootId=" + rootId + ", headers=" + headers + ", runAt=" + runAt + "]";
        }

        /** Builds a {@link NewTask}. */
        public static final class Builder {

            private final String identifier;
            private @Nullable String payload;
            private @Nullable String payloadType;
            private @Nullable String reference;
            private @Nullable Duration delay;
            private boolean suspended;
            private int priority;
            private @Nullable String dedupKey;
            private @Nullable Long parentId;
            private @Nullable Long rootId;
            private Map<String, String> headers = Map.of();
            private @Nullable Instant runAt;

            private Builder(String identifier) {
                this.identifier = Objects.requireNonNull(identifier, "identifier");
            }

            /** Sets the encoded payload and its codec type. */
            public Builder payload(@Nullable String payload, @Nullable String payloadType) {
                this.payload = payload;
                this.payloadType = payloadType;
                return this;
            }

            /** Sets the optional correlation reference. */
            public Builder reference(@Nullable String reference) {
                this.reference = reference;
                return this;
            }

            /** Sets the relative delay before becoming ready. */
            public Builder delay(@Nullable Duration delay) {
                this.delay = delay;
                return this;
            }

            /** Sets whether the task starts suspended. */
            public Builder suspended(boolean suspended) {
                this.suspended = suspended;
                return this;
            }

            /** Sets the task's priority. */
            public Builder priority(int priority) {
                this.priority = priority;
                return this;
            }

            /** Sets the optional deduplication key. */
            public Builder dedupKey(@Nullable String dedupKey) {
                this.dedupKey = dedupKey;
                return this;
            }

            /** Sets the parent and root task ids for downstream tasks. */
            public Builder flow(@Nullable Long parentId, @Nullable Long rootId) {
                this.parentId = parentId;
                this.rootId = rootId;
                return this;
            }

            /** Sets the headers stored with the task. */
            public Builder headers(Map<String, String> headers) {
                this.headers = Objects.requireNonNull(headers, "headers");
                return this;
            }

            /** Sets the absolute time when the task becomes ready. */
            public Builder runAt(@Nullable Instant runAt) {
                this.runAt = runAt;
                return this;
            }

            /** Builds the immutable {@link NewTask}. */
            public NewTask build() {
                return new NewTask(this);
            }
        }
    }

    /** @param pausedAt when the topic was paused, or null while it isn't; see {@link #pauseTopic} */
    record TopicInfo(int id, String name, @Nullable Instant pausedAt) {

        /** Whether no node claims from it until it is resumed. */
        public boolean paused() {
            return pausedAt != null;
        }
    }

    /**
     * A waiting ({@code ready}, {@code scheduled}, or {@code retrying}) task locked for in-place
     * coalescing or merging; see {@link #lockWaiting} and {@link #updateWaiting}.
     */
    record WaitingTask(
        long id,
        String identifier,
        @Nullable String payload,
        @Nullable String payloadType,
        @Nullable String reference,
        int priority,
        Map<String, String> headers
    ) {
        public WaitingTask {
            Objects.requireNonNull(identifier, "identifier");
            headers = Map.copyOf(headers);
        }
    }

    /** What a claim asks for. */
    final class ClaimRequest {

        private final int topicId;
        private final int nodeId;
        private final Ordering ordering;
        private final int limit;
        private final boolean includePreviousOutput;

        private ClaimRequest(int topicId, int nodeId, Ordering ordering, int limit, boolean includePreviousOutput) {
            this.topicId = topicId;
            this.nodeId = nodeId;
            this.ordering = Objects.requireNonNull(ordering, "ordering");
            if (limit < 1) {
                throw new IllegalArgumentException("limit must be at least 1");
            }
            this.limit = limit;
            this.includePreviousOutput = includePreviousOutput;
        }

        /** A request to claim up to {@code limit} ready tasks from a topic, without previous outputs. */
        public static ClaimRequest of(int topicId, int nodeId, Ordering ordering, int limit) {
            return new ClaimRequest(topicId, nodeId, ordering, limit, false);
        }

        /** The topic to claim from. */
        public int topicId() {
            return topicId;
        }

        /** The node claiming, which the claimed tasks are marked with. */
        public int nodeId() {
            return nodeId;
        }

        /** The topic's ordering, which decides which ready tasks may run. */
        public Ordering ordering() {
            return ordering;
        }

        /** The most tasks to claim, at least 1. */
        public int limit() {
            return limit;
        }

        /** Whether to join each identifier's latest succeeded output. */
        public boolean includePreviousOutput() {
            return includePreviousOutput;
        }

        /** Returns a copy specifying whether to join each identifier's latest succeeded output. */
        public ClaimRequest withIncludePreviousOutput(boolean includePreviousOutput) {
            return new ClaimRequest(topicId, nodeId, ordering, limit, includePreviousOutput);
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof ClaimRequest that
                && topicId == that.topicId
                && nodeId == that.nodeId
                && ordering == that.ordering
                && limit == that.limit
                && includePreviousOutput == that.includePreviousOutput;
        }

        @Override
        public int hashCode() {
            return Objects.hash(topicId, nodeId, ordering, limit, includePreviousOutput);
        }

        @Override
        public String toString() {
            return "ClaimRequest[topicId=" + topicId + ", nodeId=" + nodeId + ", ordering=" + ordering + ", limit=" + limit
                + ", includePreviousOutput=" + includePreviousOutput + "]";
        }
    }

    /** A task a claim took, as stored; the engine decodes its payload. */
    final class ClaimedTask {

        private final long id;
        private final String identifier;
        private final int attempt;
        private final int priority;
        private final @Nullable String payload;
        private final @Nullable String payloadType;
        private final @Nullable String reference;
        private final @Nullable Long parentId;
        private final @Nullable Long rootId;
        private final Instant createdAt;
        private final Instant claimedAt;
        private final Map<String, String> headers;
        private final int failures;
        private final @Nullable Instant firstFailedAt;
        private final @Nullable String previousOutput;

        private ClaimedTask(Builder builder) {
            this.id = builder.id;
            this.identifier = Objects.requireNonNull(builder.identifier, "identifier");
            this.attempt = builder.attempt;
            this.priority = builder.priority;
            this.payload = builder.payload;
            this.payloadType = builder.payloadType;
            this.reference = builder.reference;
            this.parentId = builder.parentId;
            this.rootId = builder.rootId;
            this.createdAt = Objects.requireNonNull(builder.createdAt, "createdAt");
            this.claimedAt = Objects.requireNonNull(builder.claimedAt, "claimedAt");
            this.headers = Map.copyOf(builder.headers);
            this.failures = builder.failures;
            this.firstFailedAt = builder.firstFailedAt;
            this.previousOutput = builder.previousOutput;
        }

        /** Starts building a {@link ClaimedTask} with its required identity, attempt and timestamps. */
        public static Builder builder(long id, String identifier, int attempt, Instant createdAt, Instant claimedAt) {
            return new Builder(id, identifier, attempt, createdAt, claimedAt);
        }

        /** The task's id. */
        public long id() {
            return id;
        }

        /** The task's identifier. */
        public String identifier() {
            return identifier;
        }

        /** The counted attempt this claim belongs to, from 1. */
        public int attempt() {
            return attempt;
        }

        /** The task's priority. */
        public int priority() {
            return priority;
        }

        /** The encoded payload, or null. */
        public @Nullable String payload() {
            return payload;
        }

        /** The codec's payload type name, or null. */
        public @Nullable String payloadType() {
            return payloadType;
        }

        /** The correlation reference, or null. */
        public @Nullable String reference() {
            return reference;
        }

        /** The parent task id, or null. */
        public @Nullable Long parentId() {
            return parentId;
        }

        /** The root task id, or null. */
        public @Nullable Long rootId() {
            return rootId;
        }

        /** When the task was pushed. */
        public Instant createdAt() {
            return createdAt;
        }

        /** When this attempt was claimed. */
        public Instant claimedAt() {
            return claimedAt;
        }

        /** Headers stored with the task. */
        public Map<String, String> headers() {
            return headers;
        }

        /** The task's failures in a row so far, for the retry policy's backoff. */
        public int failures() {
            return failures;
        }

        /** When the first of those failures was, or null if the last run didn't fail. */
        public @Nullable Instant firstFailedAt() {
            return firstFailedAt;
        }

        /** The latest non-null output from a previous succeeded task for this identifier when requested, or null. */
        public @Nullable String previousOutput() {
            return previousOutput;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof ClaimedTask that
                && id == that.id
                && identifier.equals(that.identifier)
                && attempt == that.attempt
                && priority == that.priority
                && Objects.equals(payload, that.payload)
                && Objects.equals(payloadType, that.payloadType)
                && Objects.equals(reference, that.reference)
                && Objects.equals(parentId, that.parentId)
                && Objects.equals(rootId, that.rootId)
                && createdAt.equals(that.createdAt)
                && claimedAt.equals(that.claimedAt)
                && headers.equals(that.headers)
                && failures == that.failures
                && Objects.equals(firstFailedAt, that.firstFailedAt)
                && Objects.equals(previousOutput, that.previousOutput);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, identifier, attempt, priority, payload, payloadType, reference, parentId, rootId,
                createdAt, claimedAt, headers, failures, firstFailedAt, previousOutput);
        }

        @Override
        public String toString() {
            return "ClaimedTask[id=" + id + ", identifier=" + identifier + ", attempt=" + attempt + ", priority=" + priority
                + ", payload=" + payload + ", payloadType=" + payloadType + ", reference=" + reference + ", parentId=" + parentId
                + ", rootId=" + rootId + ", createdAt=" + createdAt + ", claimedAt=" + claimedAt + ", headers=" + headers
                + ", failures=" + failures + ", firstFailedAt=" + firstFailedAt + ", previousOutput=" + previousOutput + "]";
        }

        /** Builds a {@link ClaimedTask}. */
        public static final class Builder {

            private final long id;
            private final String identifier;
            private final int attempt;
            private final Instant createdAt;
            private final Instant claimedAt;
            private int priority;
            private @Nullable String payload;
            private @Nullable String payloadType;
            private @Nullable String reference;
            private @Nullable Long parentId;
            private @Nullable Long rootId;
            private Map<String, String> headers = Map.of();
            private int failures;
            private @Nullable Instant firstFailedAt;
            private @Nullable String previousOutput;

            private Builder(long id, String identifier, int attempt, Instant createdAt, Instant claimedAt) {
                this.id = id;
                this.identifier = Objects.requireNonNull(identifier, "identifier");
                this.attempt = attempt;
                this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
                this.claimedAt = Objects.requireNonNull(claimedAt, "claimedAt");
            }

            /** Sets the task's priority. */
            public Builder priority(int priority) {
                this.priority = priority;
                return this;
            }

            /** Sets the encoded payload and its codec type. */
            public Builder payload(@Nullable String payload, @Nullable String payloadType) {
                this.payload = payload;
                this.payloadType = payloadType;
                return this;
            }

            /** Sets the correlation reference. */
            public Builder reference(@Nullable String reference) {
                this.reference = reference;
                return this;
            }

            /** Sets the parent and root task ids. */
            public Builder flow(@Nullable Long parentId, @Nullable Long rootId) {
                this.parentId = parentId;
                this.rootId = rootId;
                return this;
            }

            /** Sets the headers stored with the task. */
            public Builder headers(Map<String, String> headers) {
                this.headers = Objects.requireNonNull(headers, "headers");
                return this;
            }

            /** Sets the consecutive failure count and when the first failure occurred. */
            public Builder failures(int failures, @Nullable Instant firstFailedAt) {
                this.failures = failures;
                this.firstFailedAt = firstFailedAt;
                return this;
            }

            /** Sets the latest non-null output from a previous succeeded task for this identifier. */
            public Builder previousOutput(@Nullable String previousOutput) {
                this.previousOutput = previousOutput;
                return this;
            }

            /** Builds the immutable {@link ClaimedTask}. */
            public ClaimedTask build() {
                return new ClaimedTask(this);
            }
        }
    }

    /** @param tasks the claimed tasks */
    record Claim(List<ClaimedTask> tasks) {
        /** A claim that contains no tasks. */
        public static final Claim EMPTY = new Claim(List.of());
    }

    /**
     * What becomes of one claimed task; see {@link #complete} for how it is fenced.
     *
     * @param attempt   the attempt it was claimed with
     * @param claimedAt when it was claimed, for the time it ran
     */
    record Completion(long taskId, int attempt, Instant claimedAt, Resolution resolution) {
        public Completion {
            Objects.requireNonNull(resolution, "resolution");
        }
    }

    /** Whether a completed task leaves the queue or waits in it. */
    sealed interface Resolution {

        /**
         * The task leaves the queue with this outcome, which a completion gives only as
         * {@link Outcome#SUCCEEDED} or {@link Outcome#FILTERED}.
         */
        final class Finished implements Resolution {

            private final Outcome outcome;
            private final @Nullable String output;
            private final boolean deleteOnComplete;

            private Finished(Outcome outcome, @Nullable String output, boolean deleteOnComplete) {
                if (outcome != Outcome.SUCCEEDED && outcome != Outcome.FILTERED) {
                    throw new IllegalArgumentException("A completion finishes a task as succeeded or filtered, not " + outcome);
                }
                this.outcome = outcome;
                this.output = output;
                this.deleteOnComplete = deleteOnComplete;
            }

            /**
             * A finished resolution with the given outcome and optional output or filter reason,
             * keeping the task's history in the task table until housekeeping purges it.
             */
            public static Finished of(Outcome outcome, @Nullable String output) {
                return new Finished(outcome, output, false);
            }

            /** The outcome, {@link Outcome#SUCCEEDED} or {@link Outcome#FILTERED}. */
            public Outcome outcome() {
                return outcome;
            }

            /** What a success keeps, or a filter's reason, or null. */
            public @Nullable String output() {
                return output;
            }

            /**
             * Whether the store deletes the task row itself in the completion transaction instead
             * of updating it as finished history.
             */
            public boolean deleteOnComplete() {
                return deleteOnComplete;
            }

            /**
             * Returns a copy specifying whether the store deletes the task row itself in the
             * completion transaction instead of updating it as finished history.
             */
            public Finished withDeleteOnComplete(boolean deleteOnComplete) {
                return new Finished(outcome, output, deleteOnComplete);
            }

            @Override
            public boolean equals(@Nullable Object other) {
                return other instanceof Finished that
                    && outcome == that.outcome
                    && Objects.equals(output, that.output)
                    && deleteOnComplete == that.deleteOnComplete;
            }

            @Override
            public int hashCode() {
                return Objects.hash(outcome, output, deleteOnComplete);
            }

            @Override
            public String toString() {
                return "Finished[outcome=" + outcome + ", output=" + output + ", deleteOnComplete=" + deleteOnComplete + "]";
            }
        }

        /** The task stays in the queue, waiting. */
        final class Waiting implements Resolution {

            private final WaitState state;
            private final @Nullable Duration delay;
            private final boolean counted;
            private final @Nullable String error;

            private Waiting(WaitState state, @Nullable Duration delay, boolean counted, @Nullable String error) {
                this.state = Objects.requireNonNull(state, "state");
                if ((state == WaitState.SCHEDULED || state == WaitState.RETRYING) != (delay != null)) {
                    throw new IllegalArgumentException(state + " needs a delay exactly when it waits for a time");
                }
                this.delay = delay;
                this.counted = counted;
                this.error = error;
            }

            /** A waiting resolution for the given state, delay, counted flag, and optional error JSON. */
            public static Waiting of(WaitState state, @Nullable Duration delay, boolean counted, @Nullable String error) {
                return new Waiting(state, delay, counted, error);
            }

            /** What it waits in. */
            public WaitState state() {
                return state;
            }

            /** For {@code SCHEDULED} and {@code RETRYING}: until it becomes ready. */
            public @Nullable Duration delay() {
                return delay;
            }

            /** Whether this attempt counts against the retry policy. */
            public boolean counted() {
                return counted;
            }

            /** The failure, as a JSON object, for failed attempts. */
            public @Nullable String error() {
                return error;
            }

            @Override
            public boolean equals(@Nullable Object other) {
                return other instanceof Waiting that
                    && state == that.state
                    && Objects.equals(delay, that.delay)
                    && counted == that.counted
                    && Objects.equals(error, that.error);
            }

            @Override
            public int hashCode() {
                return Objects.hash(state, delay, counted, error);
            }

            @Override
            public String toString() {
                return "Waiting[state=" + state + ", delay=" + delay + ", counted=" + counted + ", error=" + error + "]";
            }
        }
    }

    /** What a task that stays in the queue waits in. */
    enum WaitState {
        /** Delayed; runs at a time, doesn't hold back later tasks under SINGULAR ordering. */
        SCHEDULED,
        /** Backing off after a failure, counted or not; holds its place in line. */
        RETRYING,
        /** Waits until released. */
        SUSPENDED,
        /** Out of attempts; waits for an operator to revive or discard it. */
        DEAD_LETTER
    }

    /**
     * A task a node holds active, as the store records it: for releasing claims the node lost
     * track of, and for leaving an error on one whose handler outlived its deadline.
     */
    record ActiveClaim(int topicId, long taskId, int attempt, Instant claimedAt) {
    }

}
