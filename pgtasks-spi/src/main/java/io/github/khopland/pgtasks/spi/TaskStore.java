package io.github.khopland.pgtasks.spi;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.admin.FinishedQuery;
import io.github.khopland.pgtasks.admin.NodeView;
import io.github.khopland.pgtasks.admin.QueueCounts;
import io.github.khopland.pgtasks.admin.TaskProgress;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskSearch;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.admin.TopicSnapshot;

import org.jspecify.annotations.Nullable;

/**
 * Storage for tasks. Every transactional operation runs in a {@link StoreTransaction} and never
 * commits it. Two implementations pass the same TCK: Postgres, and the in-memory store for local
 * runs and fast tests.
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

    /** Who tells the other nodes about tasks a push or waiting update made ready. */
    enum WakeUp {
        /** The store, when the transaction commits. */
        AT_COMMIT,
        /**
         * The caller, who sees the transaction commit and then calls {@link #notifyReady}. A store
         * that can't leave it to the caller wakes at commit, as with {@link #AT_COMMIT}.
         */
        BY_CALLER
    }

    /**
     * Pushes all tasks in one step, in order, applying the insertion policy and wake-up mode.
     * Postgres serializes the commits of all transactions that notify, so {@link WakeUp#BY_CALLER}
     * lets the engine notify after commit instead.
     */
    List<Pushed> push(StoreTransaction transaction, PushRequest request) throws SQLException;

    /**
     * Acquires transaction-scoped locks on these identifiers in the topic, in a fixed order so
     * concurrent coalescing, merging, superseding or replacing writes for overlapping identifiers
     * serialize without deadlocking. Must be called before {@link #lockWaiting}.
     */
    void lockIdentifiers(StoreTransaction transaction, int topicId, Collection<String> identifiers) throws SQLException;

    /**
     * Finds and row-locks the latest waiting ({@code ready}, {@code scheduled}, or {@code retrying})
     * task for each identifier in the topic, in one batched call. Callers must call
     * {@link #lockIdentifiers} first. Active, suspended and dead-lettered tasks are never returned
     * or locked. Identifiers with no waiting task are absent from the returned map.
     */
    Map<String, WaitingTask> lockWaiting(StoreTransaction transaction, int topicId, Collection<String> identifiers) throws SQLException;

    /**
     * Updates locked waiting tasks in place in one batched call, replacing payload, payload type,
     * reference, headers, state, run time and priority, and resetting error backoff
     * ({@code failures = 0, first_failed_at = NULL}) without touching {@code attempt} or
     * {@code dedup_key}. Returns the task ids that were still waiting and updated.
     */
    Set<Long> updateWaiting(StoreTransaction transaction, int topicId, List<WaitingUpdate> updates, WakeUp wakeUp) throws SQLException;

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
     * {@linkplain #pauseTopic paused} topic. Each claim increments the task's attempt and its
     * {@linkplain ClaimedTask#claim() claim number}.
     *
     * <p>While no ready task of the topic has a {@linkplain NewTask#group() group}, a claim takes
     * the highest priority first, then the lowest id. Otherwise it claims fairly across groups:
     * <ol>
     *   <li>The ready tasks without a group form one shared group, which takes part in every claim
     *       that finds it has ready tasks.
     *   <li>The other groups with ready tasks are visited in order of their names' code points,
     *       starting after {@link ClaimRequest#groupCursor()} (from the first, if it is null),
     *       wrapping around, and ending with the cursor's group itself. A group already running
     *       {@link ClaimRequest#maxActivePerGroup()} tasks is passed over, and so may be one
     *       another claim is taking from at the same time. The visit stops once the claim has taken
     *       {@code limit} groups, one fewer when the shared group takes part (but at least one),
     *       or after {@value ClaimRequest#GROUP_VISITS_PER_TASK} times {@code limit} visits.
     *   <li>Each group taken gets an equal share: {@code limit} divided by the number of groups,
     *       rounded up, and no more than its cap leaves room for. Within a group, tasks are taken
     *       highest priority first, then lowest id.
     *   <li>The claimed tasks come in rounds: every group's first task, then every group's second,
     *       and so on, by priority and id within a round, up to {@code limit} in all.
     * </ol>
     * {@link Claim#groupCursor()} is the last group visited, for the next claim's request, and
     * {@link Claim#moreGroups()} whether the visit stopped before it came back around.
     *
     * <p>{@link ClaimRequest#maxActivePerGroup()} holds whichever claims run at once, on any node:
     * a group never has more active tasks than that, counted when the claim is made. Tasks without
     * a group are never capped.
     */
    Claim claim(StoreTransaction transaction, ClaimRequest request) throws SQLException;

    /**
     * Applies the completions, fenced: a completion only matches a task that is still active
     * under this node with the same {@linkplain ClaimedTask#claim() claim number}, never one of an
     * earlier claim of the task, even one with the same attempt. If any doesn't match, throws
     * {@link StaleClaimException} and the caller must roll back.
     */
    void complete(StoreTransaction transaction, CompleteRequest request) throws SQLException;

    /**
     * Like {@link #complete}, but applies whatever still matches and skips the rest. For
     * recording failures after a completion transaction rolled back. Returns how many matched.
     */
    int completeMatching(StoreTransaction transaction, CompleteRequest request) throws SQLException;

    /**
     * Leaves an error on tasks this node still holds active, and changes nothing else, so
     * operators can see why a task stays active: its handler ignored cancellation and still runs.
     * Only claims that still match, by node and claim number as in {@link #completeMatching}. Returns
     * how many it marked.
     */
    int noteError(StoreTransaction transaction, int topicId, int nodeId, List<ActiveClaim> claims, String error) throws SQLException;

    /**
     * Records how far running tasks have got, replacing what each had: only claims this node still
     * holds active, by node and claim number as in {@link #completeMatching}, and nothing else of
     * the task changes. The store stamps each report with its own clock. A task's progress belongs
     * to its claim: a new claim starts without one, and a task that leaves the active state keeps
     * none in view. Returns how many it recorded.
     */
    int recordProgress(StoreTransaction transaction, int nodeId, List<ProgressReport> reports) throws SQLException;

    /**
     * Asks the matching active tasks to stop, the lowest ids first, and changes nothing else: their
     * node is told (see {@link #cancelRequests}) and its completion finishes them as
     * {@link Outcome#CANCELLED}. A request stays with the task until it finishes, so a claim that
     * ends without finishing it, by its node expiring or by a retry, hands it on to the next one
     * ({@link ClaimedTask#cancelRequested()}). Only active tasks are taken, whatever states the
     * query names; one asked before keeps the time it was first asked. Like {@link #revive}, it
     * skips rows another transaction holds locked.
     *
     * @return the ids of the tasks asked, lowest first, those asked before included
     */
    List<Long> requestCancel(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /** The tasks this node holds active that an operator asked to stop; see {@link #requestCancel}. */
    List<Long> cancelRequests(StoreTransaction transaction, int nodeId) throws SQLException;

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
     * Expires up to {@code limit} tasks whose deadline ({@link NewTask#ttl()} or
     * {@link NewTask#expiresAt()}) has passed by the store's clock before any node claimed them,
     * earliest deadline first: they leave the queue and finish as {@link Outcome#EXPIRED} (written
     * to history unless the topic configures {@code Retention.none()} for {@link Outcome#EXPIRED}),
     * with no attempt taken. A claim clears the deadline, so a task that has started, whether it
     * is running, retrying or a dead letter, never expires. Until it is swept, an expired task is
     * not claimed, promoted, coalesced into or counted as holding back later tasks under an
     * ordering; once swept, the store wakes the topics' workers when it commits.
     *
     * @return the expired tasks, earliest deadline first
     */
    List<TaskView> expireTasks(StoreTransaction transaction, int limit) throws SQLException;

    /**
     * Requeues the active tasks of other nodes whose heartbeat is older than their own expiry, the
     * one they registered with, or {@code expiry} for a node registered without one. The attempt
     * is kept, so the expired run counts. Returns the affected topics.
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
     * The tasks this node holds active whose claim is at least {@code claimedFor} old, by the
     * clock the store stamps claims with. {@link Duration#ZERO} returns every active claim.
     */
    List<ActiveClaim> activeClaims(StoreTransaction transaction, int nodeId, Duration claimedFor) throws SQLException;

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
     * The extension's entry of this key, if it has one that has not expired. Extensions keep their
     * state in these, through the engine's {@code ExtensionData}, so they need no table or
     * store-specific code of their own. Entries are by extension name, shared by every node and
     * application on the store.
     */
    Optional<ExtensionEntry> extensionEntry(StoreTransaction transaction, String extension, String key) throws SQLException;

    /**
     * Locks and returns the extension's entry of this key for the duration of {@code transaction},
     * so concurrent transactions updating the same hot key serialize cleanly instead of racing in
     * compare-and-set loops. Returns empty if absent or already expired (still locking an expired
     * row if present so concurrent recreations serialize).
     */
    Optional<ExtensionEntry> extensionEntryForUpdate(StoreTransaction transaction, String extension, String key) throws SQLException;

    /**
     * The extension's non-expired entries whose keys start with the prefix (taken literally,
     * wildcards and all), in key order by code point, after the key {@code after} if given, at
     * most {@code limit}.
     */
    List<ExtensionEntry> extensionEntries(StoreTransaction transaction, String extension, String prefix, @Nullable String after, int limit)
        throws SQLException;

    /**
     * Writes a permanent (no expiry) entry for this key; equivalent to
     * {@link #putExtensionEntry(StoreTransaction, String, String, String, Long, Duration)} with
     * {@code ttl = null}.
     */
    default Optional<ExtensionEntry> putExtensionEntry(StoreTransaction transaction, String extension, String key, String value,
                                                       @Nullable Long version) throws SQLException {
        return putExtensionEntry(transaction, extension, key, value, version, null);
    }

    /**
     * Writes the extension's entry of this key: whatever is there, with a {@code version} of null;
     * otherwise only if the entry is at that version, 0 meaning it doesn't exist yet (or its
     * previous value has already expired). A write gives the entry a new version, higher than any
     * the store gave before, for any key: a key deleted and written again, or written again once it
     * expired, never gets back a version it had, so a write at a version read before can't match.
     *
     * @param ttl how long the entry lives from the store's clock at write time, or null for no
     *            expiry; when non-null, must be positive
     * @return the entry as written, or empty if it wasn't at the version
     */
    Optional<ExtensionEntry> putExtensionEntry(StoreTransaction transaction, String extension, String key, String value,
                                               @Nullable Long version, @Nullable Duration ttl) throws SQLException;

    /**
     * Deletes the extension's non-expired entry of this key: whatever its version, with a
     * {@code version} of null, otherwise only at that version.
     *
     * @return whether it deleted one
     */
    boolean deleteExtensionEntry(StoreTransaction transaction, String extension, String key, @Nullable Long version) throws SQLException;

    /**
     * Deletes up to {@code limit} expired extension-data entries using non-blocking row locks,
     * oldest expiry first. Called by housekeeping to reclaim storage for TTL entries.
     *
     * @return how many entries were deleted
     */
    int purgeExpiredExtensionData(StoreTransaction transaction, int limit) throws SQLException;

    /**
     * Runs one bounded retention and history maintenance pass on the housekeeping leader, managing
     * its own transactions (and non-transactional partition DDL where applicable). Unpartitioned
     * stores delete expired finished rows in batches up to {@code budget}; partitioned stores
     * pre-create upcoming partitions, evacuate forever/archived rows, and detach/drop expired
     * partitions in O(1).
     */
    default MaintenanceReport maintainHistory(Instant now, Duration budget, BooleanSupplier stillLeading) throws SQLException {
        Objects.requireNonNull(now, "now");
        Objects.requireNonNull(budget, "budget");
        Objects.requireNonNull(stillLeading, "stillLeading");
        int batch = 1_000;
        long deadline = System.nanoTime() + budget.toNanos();
        Map<Integer, Map<Outcome, Retention>> policies;
        try (StoreTransaction tx = begin()) {
            policies = new TreeMap<>(retention(tx));
            tx.commit();
        }
        List<Integer> order = new ArrayList<>(policies.keySet());
        long totalDeleted = 0L;
        for (int topicId : order) {
            for (Map.Entry<Outcome, Retention> kept : Objects.requireNonNull(policies.get(topicId)).entrySet()) {
                Retention policy = kept.getValue();
                if (policy.isForever()) {
                    continue;
                }
                Instant cutoff = now.minus(Objects.requireNonNull(policy.duration()));
                try {
                    int deleted;
                    do {
                        try (StoreTransaction tx = begin()) {
                            deleted = purge(tx, topicId, kept.getKey(), cutoff, batch);
                            tx.commit();
                        }
                        totalDeleted += deleted;
                        if (System.nanoTime() > deadline) {
                            return MaintenanceReport.builder()
                                .deletedRows(totalDeleted)
                                .completedWithinBudget(false)
                                .build();
                        }
                    } while (deleted == batch && stillLeading.getAsBoolean());
                } catch (SQLException e) {
                    String state = e.getSQLState();
                    if (state != null && (state.startsWith("08") || state.startsWith("40") || state.startsWith("53") || state.startsWith("57"))) {
                        throw e;
                    }
                    // Skip this topic/outcome on non-transient errors so other topics still run.
                }
            }
        }
        return MaintenanceReport.builder()
            .deletedRows(totalDeleted)
            .completedWithinBudget(true)
            .build();
    }

    /**
     * Deletes up to {@code limit} finished tasks with this outcome that completed before the cutoff.
     * Unfinished tasks are never touched. Returns how many were deleted.
     */
    int purge(StoreTransaction transaction, int topicId, Outcome outcome, Instant completedBefore, int limit) throws SQLException;

    /**
     * Deletes up to {@code limit} of a topic's finished tasks, whatever their outcome: the history
     * of a topic about to be deleted. Returns how many.
     */
    int purgeAll(StoreTransaction transaction, int topicId, int limit) throws SQLException;

    /**
     * Deletes a topic that has no tasks left, finished or not, with its counts, and tells every
     * node, as for a new topic. Locks the topic first, so a push can't add a task meanwhile.
     * False, and nothing deleted, if it still has tasks.
     */
    boolean deleteTopic(StoreTransaction transaction, int topicId) throws SQLException;

    /**
     * Records how long a topic's finished tasks are kept per outcome, so that whichever node leads
     * housekeeping applies it, also to topics that node doesn't run. Every node sets it when it
     * starts with the topic, so the last one to start wins; an outcome not listed (or set to
     * {@link Retention#forever()}) is kept forever.
     */
    void setRetention(StoreTransaction transaction, int topicId, Map<Outcome, Retention> retention) throws SQLException;

    /** The recorded finite or zero retentions of every topic that has one, by topic id. */
    Map<Integer, Map<Outcome, Retention>> retention(StoreTransaction transaction) throws SQLException;

    /**
     * Records how long idle per-identifier last outputs ({@code keepLastOutput}) are kept for a
     * topic, so whichever node leads housekeeping prunes them. {@code null} keeps them forever.
     *
     * @throws IllegalArgumentException if {@code retention} is non-null and not positive
     */
    void setLastOutputRetention(StoreTransaction transaction, int topicId, @Nullable Duration retention) throws SQLException;

    /** The recorded finite last-output retentions of every topic that has one, by topic id. */
    Map<Integer, Duration> lastOutputRetention(StoreTransaction transaction) throws SQLException;

    /**
     * Deletes up to {@code limit} per-identifier last-output entries for {@code topicId} whose
     * {@code updated_at} is strictly before {@code updatedBefore}, oldest first. Returns how many
     * were deleted.
     */
    int purgeIdentifierState(StoreTransaction transaction, int topicId, Instant updatedBefore, int limit) throws SQLException;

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

    /**
     * Tasks in the workflow rooted at {@code rootId} (the root task itself plus every task with
     * {@code root_id = rootId}), unfinished and finished alike, ordered by task id ascending, up to
     * {@code limit}.
     */
    default List<TaskView> flow(StoreTransaction transaction, long rootId, int limit) throws SQLException {
        return limit > 0 ? find(transaction, rootId).map(List::of).orElse(List.of()) : List.of();
    }

    /** The unfinished tasks of a topic, by queue state. */
    QueueCounts count(StoreTransaction transaction, int topicId) throws SQLException;

    /** A topic's dead letters that match the query, lowest id first, each with its last error. */
    List<TaskView> deadLetters(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /**
     * Gives the matching dead letters, the lowest ids first, another round of attempts: they become
     * ready, their attempts and failures back at zero, so the topic's whole retry policy applies
     * again. Only dead letters are taken, whatever states the query names.
     *
     * @return the revived ids
     */
    List<Long> revive(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /**
     * Replaces one dead letter's payload and payload type and revives it, as {@link #revive} does,
     * in the same write: it becomes ready with its attempts and failures back at zero, and runs
     * with the new payload. The caller has checked the payload; the store writes it as given. Only
     * a dead letter of the topic is taken: a task in any other state, of another topic, or gone,
     * is left as it is. Unlike the bulk actions it waits for a row another transaction holds
     * locked, and wakes the topic's workers once it commits.
     *
     * @return whether the task was a dead letter of the topic, and now is ready with the new payload
     */
    boolean reviveWithPayload(StoreTransaction transaction, int topicId, long taskId, String payload, @Nullable String payloadType)
        throws SQLException;

    /**
     * Gives up on the matching dead letters: they leave the queue and finish as failed (written
     * to history unless the topic configures {@code Retention.none()} for {@link Outcome#FAILED}).
     * Tasks they held back under an ordering run next. Only dead letters are taken, whatever states
     * the query names.
     *
     * @return the discarded tasks, lowest id first
     */
    List<TaskView> discardTasks(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /** Like {@link #discardTasks}, returning only the discarded task ids. */
    default List<Long> discard(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException {
        return discardTasks(transaction, topicId, query, limit).stream().map(TaskView::id).toList();
    }

    /** A topic's unfinished tasks that match the query, in any state, lowest id first. */
    List<TaskView> tasks(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /**
     * A topic's finished tasks that match the query, ordered by {@link FinishedQuery#order()}
     * (newest completed first by default). A finished task is in history when its topic keeps the
     * outcome, and is not in the queue.
     */
    List<TaskView> finished(StoreTransaction transaction, int topicId, FinishedQuery query, int limit) throws SQLException;

    /**
     * The tasks of every topic that match the search, unfinished and finished alike (queued, in
     * history and archived, as {@link #flow} reads them), highest id first, up to {@code limit}. A
     * task is shown once, as {@link #find} would show it. The search names a reference or an
     * identifier, so the store can find them by its per-topic indexes.
     */
    List<TaskView> search(StoreTransaction transaction, TaskSearch search, int limit) throws SQLException;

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
     * {@link Outcome#CANCELLED cancelled} (written to history unless the topic configures
     * {@code Retention.none()} for {@link Outcome#CANCELLED}), with the attempts they took, and
     * never run. Ready, delayed, retrying, suspended and dead-lettered tasks are taken, in the
     * states the query names if it names any; active ones never are, since a node runs them and its
     * completion must still find them. Like {@link #revive}, it skips rows another transaction
     * holds locked. Tasks they held back under an ordering run next: the store wakes the topic's
     * workers once it commits.
     *
     * @return the cancelled tasks, lowest id first
     */
    List<TaskView> cancelTasks(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException;

    /** Like {@link #cancelTasks}, returning only the cancelled task ids. */
    default List<Long> cancel(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException {
        return cancelTasks(transaction, topicId, query, limit).stream().map(TaskView::id).toList();
    }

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

    // --- Value types ---------------------------------------------------------------------------

    /** What a {@link #push} writes. */
    final class PushRequest {

        private final int topicId;
        private final Insertion insertion;
        private final List<NewTask> tasks;
        private final WakeUp wakeUp;
        private final boolean keepRedundantHistory;

        private PushRequest(int topicId, Insertion insertion, List<NewTask> tasks, WakeUp wakeUp, boolean keepRedundantHistory) {
            this.topicId = topicId;
            this.insertion = Objects.requireNonNull(insertion, "insertion");
            if (insertion == Insertion.COALESCE) {
                throw new IllegalArgumentException("COALESCE uses lockIdentifiers / lockWaiting / updateWaiting, not push()");
            }
            this.tasks = List.copyOf(Objects.requireNonNull(tasks, "tasks"));
            this.wakeUp = Objects.requireNonNull(wakeUp, "wakeUp");
            this.keepRedundantHistory = keepRedundantHistory;
        }

        /** A push request waking at commit and recording redundant history for superseded tasks. */
        public static PushRequest of(int topicId, Insertion insertion, List<NewTask> tasks) {
            return new PushRequest(topicId, insertion, tasks, WakeUp.AT_COMMIT, true);
        }

        /** The target topic id. */
        public int topicId() {
            return topicId;
        }

        /** The insertion policy ({@link Insertion#APPEND}, {@link Insertion#SUPERSEDE}, or {@link Insertion#REPLACE}). */
        public Insertion insertion() {
            return insertion;
        }

        /** The tasks to store, in order. */
        public List<NewTask> tasks() {
            return tasks;
        }

        /** Who wakes workers when tasks become ready. */
        public WakeUp wakeUp() {
            return wakeUp;
        }

        /** Whether tasks made redundant by {@code SUPERSEDE}/{@code REPLACE} are recorded in history. */
        public boolean keepRedundantHistory() {
            return keepRedundantHistory;
        }

        /** Returns a copy with the given wake-up mode. */
        public PushRequest withWakeUp(WakeUp wakeUp) {
            return new PushRequest(topicId, insertion, tasks, wakeUp, keepRedundantHistory);
        }

        /** Returns a copy controlling whether superseded/redundant rows are written to history. */
        public PushRequest withKeepRedundantHistory(boolean keepRedundantHistory) {
            return new PushRequest(topicId, insertion, tasks, wakeUp, keepRedundantHistory);
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof PushRequest that
                && topicId == that.topicId
                && insertion == that.insertion
                && tasks.equals(that.tasks)
                && wakeUp == that.wakeUp
                && keepRedundantHistory == that.keepRedundantHistory;
        }

        @Override
        public int hashCode() {
            return Objects.hash(topicId, insertion, tasks, wakeUp, keepRedundantHistory);
        }

        @Override
        public String toString() {
            return "PushRequest[topicId=" + topicId + ", insertion=" + insertion + ", tasks=" + tasks.size()
                + ", wakeUp=" + wakeUp + ", keepRedundantHistory=" + keepRedundantHistory + "]";
        }
    }

    /** What a {@link #complete} or {@link #completeMatching} call writes. */
    final class CompleteRequest {

        private final int topicId;
        private final int nodeId;
        private final List<Completion> completions;
        private final boolean keepLastOutput;

        private CompleteRequest(int topicId, int nodeId, List<Completion> completions, boolean keepLastOutput) {
            this.topicId = topicId;
            this.nodeId = nodeId;
            this.completions = List.copyOf(Objects.requireNonNull(completions, "completions"));
            this.keepLastOutput = keepLastOutput;
        }

        /** A completion request without {@code keepLastOutput}. */
        public static CompleteRequest of(int topicId, int nodeId, List<Completion> completions) {
            return new CompleteRequest(topicId, nodeId, completions, false);
        }

        /** The topic being completed. */
        public int topicId() {
            return topicId;
        }

        /** The node completing its claims. */
        public int nodeId() {
            return nodeId;
        }

        /** The per-task completions to apply. */
        public List<Completion> completions() {
            return completions;
        }

        /** Whether to record each succeeded task's non-null output as its identifier's latest output. */
        public boolean keepLastOutput() {
            return keepLastOutput;
        }

        /** Returns a copy specifying whether to update per-identifier last output state. */
        public CompleteRequest withKeepLastOutput(boolean keepLastOutput) {
            return new CompleteRequest(topicId, nodeId, completions, keepLastOutput);
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof CompleteRequest that
                && topicId == that.topicId
                && nodeId == that.nodeId
                && completions.equals(that.completions)
                && keepLastOutput == that.keepLastOutput;
        }

        @Override
        public int hashCode() {
            return Objects.hash(topicId, nodeId, completions, keepLastOutput);
        }

        @Override
        public String toString() {
            return "CompleteRequest[topicId=" + topicId + ", nodeId=" + nodeId + ", completions=" + completions.size()
                + ", keepLastOutput=" + keepLastOutput + "]";
        }
    }

    /** One in-place replacement of a locked waiting task; see {@link #updateWaiting}. */
    final class WaitingUpdate {

        private final long taskId;
        private final NewTask replacement;

        private WaitingUpdate(long taskId, NewTask replacement) {
            this.taskId = taskId;
            this.replacement = Objects.requireNonNull(replacement, "replacement");
        }

        /** An in-place update for {@code taskId} with {@code replacement}. */
        public static WaitingUpdate of(long taskId, NewTask replacement) {
            return new WaitingUpdate(taskId, replacement);
        }

        /** The locked waiting task id. */
        public long taskId() {
            return taskId;
        }

        /** The replacement task fields. */
        public NewTask replacement() {
            return replacement;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof WaitingUpdate that
                && taskId == that.taskId
                && replacement.equals(that.replacement);
        }

        @Override
        public int hashCode() {
            return Objects.hash(taskId, replacement);
        }

        @Override
        public String toString() {
            return "WaitingUpdate[taskId=" + taskId + ", replacement=" + replacement + "]";
        }
    }

    /** Outcome of one {@link #maintainHistory} pass. */
    final class MaintenanceReport {

        private final long deletedRows;
        private final long archivedRows;
        private final int partitionsCreated;
        private final int partitionsDropped;
        private final boolean completedWithinBudget;

        private MaintenanceReport(Builder builder) {
            this.deletedRows = builder.deletedRows;
            this.archivedRows = builder.archivedRows;
            this.partitionsCreated = builder.partitionsCreated;
            this.partitionsDropped = builder.partitionsDropped;
            this.completedWithinBudget = builder.completedWithinBudget;
        }

        /** Starts building a {@link MaintenanceReport}. */
        public static Builder builder() {
            return new Builder();
        }

        /** Finished rows deleted by batched retention purges. */
        public long deletedRows() {
            return deletedRows;
        }

        /** Rows evacuated into an archive table before dropping a partition. */
        public long archivedRows() {
            return archivedRows;
        }

        /** Upcoming history partitions created. */
        public int partitionsCreated() {
            return partitionsCreated;
        }

        /** Expired history partitions detached and dropped. */
        public int partitionsDropped() {
            return partitionsDropped;
        }

        /** False if the maintenance pass stopped early because its time budget ran out. */
        public boolean completedWithinBudget() {
            return completedWithinBudget;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof MaintenanceReport that
                && deletedRows == that.deletedRows
                && archivedRows == that.archivedRows
                && partitionsCreated == that.partitionsCreated
                && partitionsDropped == that.partitionsDropped
                && completedWithinBudget == that.completedWithinBudget;
        }

        @Override
        public int hashCode() {
            return Objects.hash(deletedRows, archivedRows, partitionsCreated, partitionsDropped, completedWithinBudget);
        }

        @Override
        public String toString() {
            return "MaintenanceReport[deletedRows=" + deletedRows + ", archivedRows=" + archivedRows
                + ", partitionsCreated=" + partitionsCreated + ", partitionsDropped=" + partitionsDropped
                + ", completedWithinBudget=" + completedWithinBudget + "]";
        }

        /** Builds a {@link MaintenanceReport}. */
        public static final class Builder {

            private long deletedRows;
            private long archivedRows;
            private int partitionsCreated;
            private int partitionsDropped;
            private boolean completedWithinBudget = true;

            private Builder() {
            }

            /** Sets the deleted row count. */
            public Builder deletedRows(long deletedRows) {
                this.deletedRows = deletedRows;
                return this;
            }

            /** Sets the archived row count. */
            public Builder archivedRows(long archivedRows) {
                this.archivedRows = archivedRows;
                return this;
            }

            /** Sets the count of created partitions. */
            public Builder partitionsCreated(int partitionsCreated) {
                this.partitionsCreated = partitionsCreated;
                return this;
            }

            /** Sets the count of dropped partitions. */
            public Builder partitionsDropped(int partitionsDropped) {
                this.partitionsDropped = partitionsDropped;
                return this;
            }

            /** Sets whether the run completed within its time budget. */
            public Builder completedWithinBudget(boolean completedWithinBudget) {
                this.completedWithinBudget = completedWithinBudget;
                return this;
            }

            /** Builds the immutable {@link MaintenanceReport}. */
            public MaintenanceReport build() {
                return new MaintenanceReport(this);
            }
        }
    }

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
        private final @Nullable Duration ttl;
        private final @Nullable Instant expiresAt;
        private final @Nullable String group;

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
            this.ttl = builder.ttl;
            this.expiresAt = builder.expiresAt;
            this.group = builder.group;
            if ((runAt != null ? 1 : 0) + (delay != null ? 1 : 0) + (suspended ? 1 : 0) > 1) {
                throw new IllegalArgumentException("a task runs at a time, after a delay or when released, not more than one");
            }
            if (ttl != null && expiresAt != null) {
                throw new IllegalArgumentException("a task takes either a ttl or an expiresAt, not both");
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

        /**
         * How long after the push the task expires if no node has claimed it by then, or null;
         * excludes {@link #expiresAt()}. A coalescing push sets the deadline afresh.
         */
        public @Nullable Duration ttl() {
            return ttl;
        }

        /** When the task expires if no node has claimed it by then, by the store's clock, or null; excludes {@link #ttl()}. */
        public @Nullable Instant expiresAt() {
            return expiresAt;
        }

        /** The group the task is claimed fairly in, such as a tenant, or null for the topic's shared group. */
        public @Nullable String group() {
            return group;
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
                && Objects.equals(runAt, that.runAt)
                && Objects.equals(ttl, that.ttl)
                && Objects.equals(expiresAt, that.expiresAt)
                && Objects.equals(group, that.group);
        }

        @Override
        public int hashCode() {
            return Objects.hash(identifier, payload, payloadType, reference, delay, suspended, priority, dedupKey, parentId, rootId,
                headers, runAt, ttl, expiresAt, group);
        }

        @Override
        public String toString() {
            return "NewTask[identifier=" + identifier + ", payload=" + payload + ", payloadType=" + payloadType + ", reference=" + reference
                + ", delay=" + delay + ", suspended=" + suspended + ", priority=" + priority + ", dedupKey=" + dedupKey
                + ", parentId=" + parentId + ", rootId=" + rootId + ", headers=" + headers + ", runAt=" + runAt
                + ", ttl=" + ttl + ", expiresAt=" + expiresAt + ", group=" + group + "]";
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
            private @Nullable Duration ttl;
            private @Nullable Instant expiresAt;
            private @Nullable String group;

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

            /** Sets the relative time-to-live from push time before the task expires. */
            public Builder ttl(@Nullable Duration ttl) {
                this.ttl = ttl;
                return this;
            }

            /** Sets the absolute time when the task expires if not started in time. */
            public Builder expiresAt(@Nullable Instant expiresAt) {
                this.expiresAt = expiresAt;
                return this;
            }

            /** Sets the group the task is claimed fairly in; null for the topic's shared group. */
            public Builder group(@Nullable String group) {
                this.group = group;
                return this;
            }

            /** Builds the immutable {@link NewTask}. */
            public NewTask build() {
                return new NewTask(this);
            }
        }
    }

    /** A registered topic's metadata. */
    final class TopicInfo {

        private final int id;
        private final String name;
        private final @Nullable Instant pausedAt;

        private TopicInfo(int id, String name, @Nullable Instant pausedAt) {
            this.id = id;
            this.name = Objects.requireNonNull(name, "name");
            this.pausedAt = pausedAt;
        }

        /** An unpaused topic with this id and name. */
        public static TopicInfo of(int id, String name) {
            return new TopicInfo(id, name, null);
        }

        /** The topic's id in the store. */
        public int id() {
            return id;
        }

        /** The topic's name. */
        public String name() {
            return name;
        }

        /** When the topic was paused, or null while it isn't; see {@link #pauseTopic}. */
        public @Nullable Instant pausedAt() {
            return pausedAt;
        }

        /** Whether no node claims from it until it is resumed. */
        public boolean paused() {
            return pausedAt != null;
        }

        /** Returns a copy with the given paused timestamp. */
        public TopicInfo withPausedAt(@Nullable Instant pausedAt) {
            return new TopicInfo(id, name, pausedAt);
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof TopicInfo that
                && id == that.id
                && name.equals(that.name)
                && Objects.equals(pausedAt, that.pausedAt);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, name, pausedAt);
        }

        @Override
        public String toString() {
            return "TopicInfo[id=" + id + ", name=" + name + ", pausedAt=" + pausedAt + "]";
        }
    }

    /**
     * A waiting ({@code ready}, {@code scheduled}, or {@code retrying}) task locked for in-place
     * coalescing or merging; see {@link #lockWaiting} and {@link #updateWaiting}.
     */
    final class WaitingTask {

        private final long id;
        private final String identifier;
        private final @Nullable String payload;
        private final @Nullable String payloadType;
        private final @Nullable String reference;
        private final int priority;
        private final Map<String, String> headers;

        private WaitingTask(Builder builder) {
            this.id = builder.id;
            this.identifier = Objects.requireNonNull(builder.identifier, "identifier");
            this.payload = builder.payload;
            this.payloadType = builder.payloadType;
            this.reference = builder.reference;
            this.priority = builder.priority;
            this.headers = Map.copyOf(builder.headers);
        }

        /** Starts building a {@link WaitingTask}. */
        public static Builder builder(long id, String identifier) {
            return new Builder(id, identifier);
        }

        /** The locked task's id. */
        public long id() {
            return id;
        }

        /** The task's identifier. */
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

        /** The correlation reference, or null. */
        public @Nullable String reference() {
            return reference;
        }

        /** The task's priority. */
        public int priority() {
            return priority;
        }

        /** Headers stored with the task. */
        public Map<String, String> headers() {
            return headers;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof WaitingTask that
                && id == that.id
                && identifier.equals(that.identifier)
                && Objects.equals(payload, that.payload)
                && Objects.equals(payloadType, that.payloadType)
                && Objects.equals(reference, that.reference)
                && priority == that.priority
                && headers.equals(that.headers);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, identifier, payload, payloadType, reference, priority, headers);
        }

        @Override
        public String toString() {
            return "WaitingTask[id=" + id + ", identifier=" + identifier + ", payload=" + payload + ", payloadType=" + payloadType
                + ", reference=" + reference + ", priority=" + priority + ", headers=" + headers + "]";
        }

        /** Builds a {@link WaitingTask}. */
        public static final class Builder {

            private final long id;
            private final String identifier;
            private @Nullable String payload;
            private @Nullable String payloadType;
            private @Nullable String reference;
            private int priority;
            private Map<String, String> headers = Map.of();

            private Builder(long id, String identifier) {
                this.id = id;
                this.identifier = Objects.requireNonNull(identifier, "identifier");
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

            /** Sets the priority. */
            public Builder priority(int priority) {
                this.priority = priority;
                return this;
            }

            /** Sets the stored headers. */
            public Builder headers(Map<String, String> headers) {
                this.headers = Objects.requireNonNull(headers, "headers");
                return this;
            }

            /** Builds the immutable {@link WaitingTask}. */
            public WaitingTask build() {
                return new WaitingTask(this);
            }
        }
    }

    /** What a claim asks for. */
    final class ClaimRequest {

        /** How many groups a fair claim visits at most, per task it may claim; see {@link #claim}. */
        public static final int GROUP_VISITS_PER_TASK = 4;

        private final int topicId;
        private final int nodeId;
        private final Ordering ordering;
        private final int limit;
        private final boolean includePreviousOutput;
        private final @Nullable String groupCursor;
        private final int maxActivePerGroup;

        private ClaimRequest(int topicId, int nodeId, Ordering ordering, int limit, boolean includePreviousOutput,
                             @Nullable String groupCursor, int maxActivePerGroup) {
            this.topicId = topicId;
            this.nodeId = nodeId;
            this.ordering = Objects.requireNonNull(ordering, "ordering");
            if (limit < 1) {
                throw new IllegalArgumentException("limit must be at least 1");
            }
            if (maxActivePerGroup < 0) {
                throw new IllegalArgumentException("maxActivePerGroup must be 0 (no cap) or more");
            }
            this.limit = limit;
            this.includePreviousOutput = includePreviousOutput;
            this.groupCursor = groupCursor;
            this.maxActivePerGroup = maxActivePerGroup;
        }

        /** A request to claim up to {@code limit} ready tasks from a topic, without previous outputs. */
        public static ClaimRequest of(int topicId, int nodeId, Ordering ordering, int limit) {
            return new ClaimRequest(topicId, nodeId, ordering, limit, false, null, 0);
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

        /**
         * The group the previous claim's visit ended at ({@link Claim#groupCursor()}), which this
         * one starts after, or null to start at the first group.
         */
        public @Nullable String groupCursor() {
            return groupCursor;
        }

        /** The most tasks of one group that may be active at once, or 0 for no cap. */
        public int maxActivePerGroup() {
            return maxActivePerGroup;
        }

        /** Returns a copy specifying whether to join each identifier's latest succeeded output. */
        public ClaimRequest withIncludePreviousOutput(boolean includePreviousOutput) {
            return new ClaimRequest(topicId, nodeId, ordering, limit, includePreviousOutput, groupCursor, maxActivePerGroup);
        }

        /** Returns a copy that visits groups after this one first; see {@link #groupCursor()}. */
        public ClaimRequest withGroupCursor(@Nullable String groupCursor) {
            return new ClaimRequest(topicId, nodeId, ordering, limit, includePreviousOutput, groupCursor, maxActivePerGroup);
        }

        /** Returns a copy capping each group's active tasks; 0 for no cap. */
        public ClaimRequest withMaxActivePerGroup(int maxActivePerGroup) {
            return new ClaimRequest(topicId, nodeId, ordering, limit, includePreviousOutput, groupCursor, maxActivePerGroup);
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof ClaimRequest that
                && topicId == that.topicId
                && nodeId == that.nodeId
                && ordering == that.ordering
                && limit == that.limit
                && includePreviousOutput == that.includePreviousOutput
                && Objects.equals(groupCursor, that.groupCursor)
                && maxActivePerGroup == that.maxActivePerGroup;
        }

        @Override
        public int hashCode() {
            return Objects.hash(topicId, nodeId, ordering, limit, includePreviousOutput, groupCursor, maxActivePerGroup);
        }

        @Override
        public String toString() {
            return "ClaimRequest[topicId=" + topicId + ", nodeId=" + nodeId + ", ordering=" + ordering + ", limit=" + limit
                + ", includePreviousOutput=" + includePreviousOutput + ", groupCursor=" + groupCursor
                + ", maxActivePerGroup=" + maxActivePerGroup + "]";
        }
    }

    /** A task a claim took, as stored; the engine decodes its payload. */
    final class ClaimedTask {

        private final long id;
        private final String identifier;
        private final int attempt;
        private final int claim;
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
        private final @Nullable Instant expiresAt;
        private final @Nullable String group;
        private final boolean cancelRequested;

        private ClaimedTask(Builder builder) {
            this.id = builder.id;
            this.identifier = Objects.requireNonNull(builder.identifier, "identifier");
            this.attempt = builder.attempt;
            this.claim = builder.claim;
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
            this.expiresAt = builder.expiresAt;
            this.group = builder.group;
            this.cancelRequested = builder.cancelRequested;
        }

        /** Starts building a {@link ClaimedTask} with its required identity, attempt, claim number and timestamps. */
        public static Builder builder(long id, String identifier, int attempt, int claim, Instant createdAt, Instant claimedAt) {
            return new Builder(id, identifier, attempt, claim, createdAt, claimedAt);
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

        /**
         * How many times the task has been claimed, this claim included: the token its completion
         * is fenced by. Unlike the attempt, which an uncounted failure gives back and a revive
         * resets, it never goes down, so no later claim of the task has the same one.
         */
        public int claim() {
            return claim;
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

        /** The deadline the task had until this claim cleared it, or null if it had none. */
        public @Nullable Instant expiresAt() {
            return expiresAt;
        }

        /** The group the task was pushed in, or null. */
        public @Nullable String group() {
            return group;
        }

        /**
         * Whether an operator asked the task to stop while an earlier claim of it ran, and that run
         * ended without finishing it, such as with its node: the engine then cancels it without
         * running it.
         */
        public boolean cancelRequested() {
            return cancelRequested;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof ClaimedTask that
                && id == that.id
                && identifier.equals(that.identifier)
                && attempt == that.attempt
                && claim == that.claim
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
                && Objects.equals(previousOutput, that.previousOutput)
                && Objects.equals(expiresAt, that.expiresAt)
                && Objects.equals(group, that.group)
                && cancelRequested == that.cancelRequested;
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, identifier, attempt, claim, priority, payload, payloadType, reference, parentId, rootId,
                createdAt, claimedAt, headers, failures, firstFailedAt, previousOutput, expiresAt, group, cancelRequested);
        }

        @Override
        public String toString() {
            return "ClaimedTask[id=" + id + ", identifier=" + identifier + ", attempt=" + attempt + ", claim=" + claim + ", priority=" + priority
                + ", payload=" + payload + ", payloadType=" + payloadType + ", reference=" + reference + ", parentId=" + parentId
                + ", rootId=" + rootId + ", createdAt=" + createdAt + ", claimedAt=" + claimedAt + ", headers=" + headers
                + ", failures=" + failures + ", firstFailedAt=" + firstFailedAt + ", previousOutput=" + previousOutput
                + ", expiresAt=" + expiresAt + ", group=" + group + ", cancelRequested=" + cancelRequested + "]";
        }

        /** Builds a {@link ClaimedTask}. */
        public static final class Builder {

            private final long id;
            private final String identifier;
            private final int attempt;
            private final int claim;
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
            private @Nullable Instant expiresAt;
            private @Nullable String group;
            private boolean cancelRequested;

            private Builder(long id, String identifier, int attempt, int claim, Instant createdAt, Instant claimedAt) {
                this.id = id;
                this.identifier = Objects.requireNonNull(identifier, "identifier");
                this.attempt = attempt;
                this.claim = claim;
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

            /** Sets the task's expiration deadline, if any. */
            public Builder expiresAt(@Nullable Instant expiresAt) {
                this.expiresAt = expiresAt;
                return this;
            }

            /** Sets the group the task was pushed in, if any. */
            public Builder group(@Nullable String group) {
                this.group = group;
                return this;
            }

            /** Sets whether an operator asked the task to stop while an earlier claim of it ran. */
            public Builder cancelRequested(boolean cancelRequested) {
                this.cancelRequested = cancelRequested;
                return this;
            }

            /** Builds the immutable {@link ClaimedTask}. */
            public ClaimedTask build() {
                return new ClaimedTask(this);
            }
        }
    }

    /**
     * What a claim took.
     *
     * @param tasks       the claimed tasks
     * @param groupCursor the last group the claim visited, for the next claim's
     *                    {@link ClaimRequest#withGroupCursor}; null if it visited none
     * @param moreGroups  whether the visit stopped before it came back around to where it started,
     *                    so groups it didn't visit may have work it could take
     */
    record Claim(List<ClaimedTask> tasks, @Nullable String groupCursor, boolean moreGroups) {

        /** A claim that contains no tasks and visited no groups. */
        public static final Claim EMPTY = new Claim(List.of());

        public Claim {
            tasks = List.copyOf(tasks);
        }

        /** A claim of these tasks that visited no groups. */
        public Claim(List<ClaimedTask> tasks) {
            this(tasks, null, false);
        }
    }

    /** What becomes of one claimed task; see {@link #complete} for how it is fenced. */
    final class Completion {

        private final long taskId;
        private final int attempt;
        private final int claim;
        private final Resolution resolution;

        private Completion(long taskId, int attempt, int claim, Resolution resolution) {
            this.taskId = taskId;
            this.attempt = attempt;
            this.claim = claim;
            this.resolution = Objects.requireNonNull(resolution, "resolution");
        }

        /** Creates a completion for the claimed task. */
        public static Completion of(ClaimedTask task, Resolution resolution) {
            return new Completion(task.id(), task.attempt(), task.claim(), resolution);
        }

        /** Creates a completion for a claim this node holds, as the store records it. */
        public static Completion of(ActiveClaim claim, Resolution resolution) {
            return new Completion(claim.taskId(), claim.attempt(), claim.claim(), resolution);
        }

        /** Creates a completion for the claim of this task with this attempt and {@linkplain ClaimedTask#claim() claim number}. */
        public static Completion of(long taskId, int attempt, int claim, Resolution resolution) {
            return new Completion(taskId, attempt, claim, resolution);
        }

        /** The claimed task's id. */
        public long taskId() {
            return taskId;
        }

        /** The attempt it was claimed with. */
        public int attempt() {
            return attempt;
        }

        /** The {@linkplain ClaimedTask#claim() claim number} it is fenced by. */
        public int claim() {
            return claim;
        }

        /** Whether it finished or stays waiting in the queue. */
        public Resolution resolution() {
            return resolution;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Completion that
                && taskId == that.taskId
                && attempt == that.attempt
                && claim == that.claim
                && resolution.equals(that.resolution);
        }

        @Override
        public int hashCode() {
            return Objects.hash(taskId, attempt, claim, resolution);
        }

        @Override
        public String toString() {
            return "Completion[taskId=" + taskId + ", attempt=" + attempt + ", claim=" + claim + ", resolution=" + resolution + "]";
        }
    }

    /** Whether a completed task leaves the queue or waits in it. */
    sealed interface Resolution {

        /**
         * The task leaves the queue with this outcome, which a completion gives only as
         * {@link Outcome#SUCCEEDED}, {@link Outcome#FILTERED} or {@link Outcome#CANCELLED}. When {@link #keepHistory()} is
         * {@code false}, the store deletes the queue row without writing a finished row to history.
         */
        final class Finished implements Resolution {

            private final Outcome outcome;
            private final @Nullable String output;
            private final boolean keepHistory;

            private Finished(Outcome outcome, @Nullable String output, boolean keepHistory) {
                if (outcome != Outcome.SUCCEEDED && outcome != Outcome.FILTERED && outcome != Outcome.CANCELLED) {
                    throw new IllegalArgumentException("A completion finishes a task as succeeded, filtered or cancelled, not " + outcome);
                }
                this.outcome = outcome;
                this.output = output;
                this.keepHistory = keepHistory;
            }

            /** A finished resolution keeping history with the given outcome and optional output or filter reason. */
            public static Finished of(Outcome outcome, @Nullable String output) {
                return new Finished(outcome, output, true);
            }

            /** The outcome, {@link Outcome#SUCCEEDED}, {@link Outcome#FILTERED} or {@link Outcome#CANCELLED}. */
            public Outcome outcome() {
                return outcome;
            }

            /** What a success keeps, or a filter's or cancellation's reason, or null. */
            public @Nullable String output() {
                return output;
            }

            /** Whether to record the finished task in history ({@code true} by default). */
            public boolean keepHistory() {
                return keepHistory;
            }

            /** Returns a copy specifying whether to record the finished task in history. */
            public Finished withKeepHistory(boolean keepHistory) {
                return new Finished(outcome, output, keepHistory);
            }

            /** Returns a copy that skips writing finished history (ephemeral completion). */
            public Finished withoutHistory() {
                return withKeepHistory(false);
            }

            @Override
            public boolean equals(@Nullable Object other) {
                return other instanceof Finished that
                    && outcome == that.outcome
                    && Objects.equals(output, that.output)
                    && keepHistory == that.keepHistory;
            }

            @Override
            public int hashCode() {
                return Objects.hash(outcome, output, keepHistory);
            }

            @Override
            public String toString() {
                return "Finished[outcome=" + outcome + ", output=" + output + ", keepHistory=" + keepHistory + "]";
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
     * How far a running task has got; see {@link #recordProgress}.
     *
     * @param claim    the {@linkplain ClaimedTask#claim() claim number} the report is fenced by
     * @param fraction how much is done, from 0 to 1, or null
     * @param message  what it is doing, at most {@link TaskProgress#MAX_MESSAGE} characters, or null
     */
    record ProgressReport(long taskId, int claim, @Nullable Double fraction, @Nullable String message) {
        public ProgressReport {
            TaskProgress.checkFraction(fraction);
            message = TaskProgress.storable(message);
        }
    }

    /**
     * A task a node holds active, as the store records it: for releasing claims the node lost
     * track of, and for leaving an error on one whose handler outlived its deadline.
     *
     * @param claim the {@linkplain ClaimedTask#claim() claim number} its completion is fenced by
     */
    record ActiveClaim(int topicId, long taskId, int attempt, int claim, Instant claimedAt) {
    }
}
