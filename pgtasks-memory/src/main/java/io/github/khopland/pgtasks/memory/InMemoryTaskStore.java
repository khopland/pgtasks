package io.github.khopland.pgtasks.memory;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.sql.DataSource;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.admin.FinishedQuery;
import io.github.khopland.pgtasks.admin.NodeView;
import io.github.khopland.pgtasks.admin.QueueCounts;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskProgress;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskSearch;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.admin.TopicSnapshot;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.Notifier;
import io.github.khopland.pgtasks.spi.StaleClaimException;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.jspecify.annotations.Nullable;

/**
 * Tasks in memory, for running an app locally without a database and for fast tests. Passes the
 * same TCK as the Postgres store, using the same self-contained queue + append-only finished
 * history model.
 */
public final class InMemoryTaskStore implements TaskStore {

    private static final int PURGE_BATCH = 1_000;
    private static final Pattern JSON_TYPE = Pattern.compile("\"type\"\\s*:\\s*\"((?:[^\"\\\\]|\\\\.)*)\"");
    private static final Pattern JSON_MESSAGE = Pattern.compile("\"message\"\\s*:\\s*\"((?:[^\"\\\\]|\\\\.)*)\"");

    private final InstantSource clock;
    private final @Nullable DataSource dataSource;
    private final ReentrantLock lock = new ReentrantLock(true);
    private final Map<Notifier.Listener, Set<String>> listeners = new ConcurrentHashMap<>();

    private final Map<Integer, Rows.Topic> topics = new LinkedHashMap<>();
    private final Map<Integer, Rows.Node> nodes = new HashMap<>();
    /** Finished tasks only. */
    private final TreeMap<Long, Rows.Task> tasks = new TreeMap<>();
    /** Unfinished tasks, self-contained. */
    private final TreeMap<Long, Rows.Queued> queue = new TreeMap<>();
    private final Map<Integer, TopicSnapshot> snapshots = new HashMap<>();
    private final Map<String, Held> leases = new HashMap<>();
    private final Map<Class<?>, Object> shared = new ConcurrentHashMap<>();
    private final TreeMap<DataKey, ExtensionEntry> extensionData = new TreeMap<>();
    /** The last extension data version given: one sequence for every key, so a key written again never gets back a version it had. */
    private final AtomicLong dataVersions = new AtomicLong();
    private final Map<IdentifierKey, IdentifierOutput> identifierState = new HashMap<>();
    private int nextTopic = 1, nextNode = 1;
    private long nextTask = 1;
    private volatile @Nullable Integer purgeStoppedAt;

    /** A store on the system clock. */
    public InMemoryTaskStore() {
        this(InstantSource.system());
    }

    /** A store on this clock, such as a {@link io.github.khopland.pgtasks.spi.ManualClock} for tests that move time. */
    public InMemoryTaskStore(InstantSource clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.dataSource = null;
    }

    /** A store whose transactions run batch resources' JDBC effects on connections from this data source. */
    public InMemoryTaskStore(InstantSource clock, DataSource dataSource) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public InstantSource clock() {
        return clock;
    }

    @Override
    public Notifier notifier() {
        return new Notifier() {
            private @Nullable Listener listener;

            @Override
            public void start(Listener listener, Set<String> channels) {
                this.listener = Objects.requireNonNull(listener);
                listeners.put(listener, Set.copyOf(channels));
            }

            @Override
            public void close() {
                if (listener != null) {
                    listeners.remove(listener);
                }
            }
        };
    }

    @Override
    public StoreTransaction begin() {
        lock.lock();
        return new MemoryTransaction(this, dataSource);
    }

    void unlock() {
        lock.unlock();
    }

    void notifyReady(Set<Integer> topicIds) {
        for (int topicId : topicIds) {
            listeners.keySet().forEach(listener -> listener.ready(topicId));
        }
    }

    void deliver(Set<MemoryTransaction.Message> messages) {
        for (MemoryTransaction.Message message : messages) {
            listeners.forEach((listener, channels) -> {
                if (channels.contains(message.channel())) {
                    listener.notified(message.channel(), message.payload());
                }
            });
        }
    }

    @Override
    public void send(StoreTransaction transaction, String channel, String payload) {
        if (!Notifier.CHANNEL.matcher(channel).matches() || channel.equals("ready")) {
            throw new IllegalArgumentException("Invalid channel '" + channel + "': a lowercase word other than ready");
        }
        memory(transaction).send(channel, payload);
    }

    private static MemoryTransaction memory(StoreTransaction transaction) {
        if (!(transaction instanceof MemoryTransaction memory)) {
            throw new IllegalArgumentException("Not a transaction of this store: " + transaction);
        }
        return memory;
    }

    private Instant now() {
        return clock.instant();
    }

    private void putQueued(MemoryTransaction transaction, Rows.Queued row) {
        transaction.put(queue, row.taskId(), row);
        if (row.state() == QueueState.READY) {
            transaction.ready(row.topicId());
        }
    }

    @Override
    public int createTopic(StoreTransaction transaction, String name) {
        MemoryTransaction memory = memory(transaction);
        OptionalInt existing = findTopic(transaction, name);
        if (existing.isPresent()) {
            return existing.getAsInt();
        }
        int id = nextTopic++;
        memory.put(topics, id, new Rows.Topic(id, name, null, null, null));
        memory.send(Notifier.TOPIC, name);
        return id;
    }

    @Override
    public List<TopicInfo> topics(StoreTransaction transaction) {
        memory(transaction);
        return topics.values().stream()
            .map(topic -> TopicInfo.of(topic.id(), topic.name()).withPausedAt(topic.pausedAt()))
            .toList();
    }

    @Override
    public boolean pauseTopic(StoreTransaction transaction, int topicId) {
        MemoryTransaction memory = memory(transaction);
        Rows.Topic topic = topics.get(topicId);
        if (topic == null || topic.pausedAt() != null) {
            return false;
        }
        memory.put(topics, topicId, topic.withPausedAt(now()));
        return true;
    }

    @Override
    public boolean resumeTopic(StoreTransaction transaction, int topicId) {
        MemoryTransaction memory = memory(transaction);
        Rows.Topic topic = topics.get(topicId);
        if (topic == null || topic.pausedAt() == null) {
            return false;
        }
        memory.put(topics, topicId, topic.withPausedAt(null));
        memory.ready(topicId);
        return true;
    }

    @Override
    public OptionalInt findTopic(StoreTransaction transaction, String name) {
        memory(transaction);
        return topics.values().stream().filter(topic -> topic.name().equals(name)).mapToInt(Rows.Topic::id).findFirst();
    }

    @Override
    public List<Pushed> push(StoreTransaction transaction, PushRequest request) throws SQLException {
        MemoryTransaction memory = memory(transaction);
        List<NewTask> newTasks = request.tasks();
        if (newTasks.isEmpty()) {
            return List.of();
        }
        int topicId = request.topicId();
        Insertion insertion = request.insertion();
        boolean keepRedundant = request.keepRedundantHistory() && keepsHistory(topicId, Outcome.REDUNDANT);
        if (!topics.containsKey(topicId)) {
            throw new SQLException("No topic with id " + topicId, "23503");
        }
        Instant now = now();
        Map<String, Integer> last = new HashMap<>();
        for (int index = 0; index < newTasks.size(); index++) {
            last.put(newTasks.get(index).identifier(), index);
        }
        Set<Long> before = new HashSet<>(queue.keySet());
        Set<Long> beforeTasks = new HashSet<>(tasks.keySet());
        List<Pushed> results = new ArrayList<>(newTasks.size());
        Set<String> queuedIdentifiers = new LinkedHashSet<>();
        for (int index = 0; index < newTasks.size(); index++) {
            NewTask task = newTasks.get(index);
            boolean superseded = insertion != Insertion.APPEND && last.getOrDefault(task.identifier(), index) != index;
            long id = nextTask++;
            if (superseded) {
                if (keepRedundant) {
                    memory.put(tasks, id, new Rows.Task(topicId, id, task.identifier(), task.reference(), task.payload(),
                        task.payloadType(), task.parentId(), task.rootId(), now, "redundant", null, null, null, 0, now, task.headers(), task.group()));
                    results.add(new Pushed(task.identifier(), Pushed.Status.REDUNDANT, id));
                } else {
                    results.add(new Pushed(task.identifier(), Pushed.Status.REDUNDANT, null));
                }
                continue;
            }
            if (task.dedupKey() != null && queue.values().stream()
                .anyMatch(queued -> queued.topicId() == topicId && task.dedupKey().equals(queued.dedupKey()))) {
                results.add(new Pushed(task.identifier(), Pushed.Status.DUPLICATE, null));
                continue;
            }
            Instant runAt = task.runAt() != null ? task.runAt() : task.delay() != null && !task.delay().isZero() ? now.plus(task.delay()) : null;
            Instant expiresAt = task.expiresAt() != null ? task.expiresAt() : task.ttl() != null ? now.plus(task.ttl()) : null;
            QueueState state = task.suspended() ? QueueState.SUSPENDED : runAt != null && runAt.isAfter(now) ? QueueState.SCHEDULED : QueueState.READY;
            putQueued(memory, new Rows.Queued(id, topicId, task.identifier(), state, task.priority(),
                state == QueueState.SCHEDULED ? runAt : null, 0, 0, null, null, task.dedupKey(), 0, null, 0,
                task.reference(), task.payload(), task.payloadType(), task.parentId(), task.rootId(), task.headers(), null, now, expiresAt,
                task.group(), null, null));
            queuedIdentifiers.add(task.identifier());
            results.add(new Pushed(task.identifier(), Pushed.Status.QUEUED, id));
        }
        if (insertion != Insertion.APPEND && !queuedIdentifiers.isEmpty()) {
            Set<QueueState> covered = insertion == Insertion.SUPERSEDE
                ? EnumSet.of(QueueState.READY, QueueState.SCHEDULED, QueueState.RETRYING)
                : EnumSet.complementOf(EnumSet.of(QueueState.ACTIVE));
            for (Rows.Queued old : List.copyOf(queue.values())) {
                if (before.contains(old.taskId()) && old.topicId() == topicId
                    && queuedIdentifiers.contains(old.identifier()) && covered.contains(old.state())) {
                    memory.remove(queue, old.taskId());
                    if (keepRedundant) {
                        memory.put(tasks, old.taskId(), Rows.Task.fromQueued(old, "redundant", null, old.attempt(), now));
                    }
                }
            }
            if (insertion == Insertion.REPLACE) {
                for (Rows.Task old : List.copyOf(tasks.values())) {
                    if (beforeTasks.contains(old.id()) && old.topicId() == topicId && queuedIdentifiers.contains(old.identifier())
                        && Set.of("succeeded", "filtered", "failed").contains(old.outcome())) {
                        memory.put(tasks, old.id(), old.replaced());
                    }
                }
            }
        }
        return results;
    }

    @Override
    public void lockIdentifiers(StoreTransaction transaction, int topicId, Collection<String> identifiers) {
        memory(transaction);
        Objects.requireNonNull(identifiers, "identifiers");
    }

    @Override
    public Map<String, WaitingTask> lockWaiting(StoreTransaction transaction, int topicId, Collection<String> identifiers) {
        memory(transaction);
        Objects.requireNonNull(identifiers, "identifiers");
        if (identifiers.isEmpty()) {
            return Map.of();
        }
        Instant now = now();
        Set<String> wanted = new HashSet<>(identifiers);
        Map<String, WaitingTask> found = new LinkedHashMap<>();
        for (Rows.Queued row : queue.values()) {
            if (row.topicId() == topicId && wanted.contains(row.identifier())
                && (row.state() == QueueState.READY || row.state() == QueueState.SCHEDULED || row.state() == QueueState.RETRYING)
                && !isTaskExpired(row, now)) {
                found.put(row.identifier(), WaitingTask.builder(row.taskId(), row.identifier())
                    .payload(row.payload(), row.payloadType())
                    .reference(row.reference())
                    .priority(row.priority())
                    .headers(row.headers())
                    .build());
            }
        }
        return found;
    }

    @Override
    public Set<Long> updateWaiting(StoreTransaction transaction, int topicId, List<WaitingUpdate> updates, WakeUp wakeUp) {
        MemoryTransaction memory = memory(transaction);
        if (updates.isEmpty()) {
            return Set.of();
        }
        Instant now = now();
        Set<Long> updated = new LinkedHashSet<>();
        for (WaitingUpdate update : updates) {
            long taskId = update.taskId();
            NewTask replacement = update.replacement();
            Rows.Queued row = queue.get(taskId);
            if (row == null || row.topicId() != topicId || !row.identifier().equals(replacement.identifier())
                || (row.state() != QueueState.READY && row.state() != QueueState.SCHEDULED && row.state() != QueueState.RETRYING)) {
                continue;
            }
            Instant runAt = replacement.runAt() != null ? replacement.runAt()
                : replacement.delay() != null && !replacement.delay().isZero() ? now.plus(replacement.delay()) : null;
            Instant expiresAt = replacement.expiresAt() != null ? replacement.expiresAt()
                : replacement.ttl() != null ? now.plus(replacement.ttl()) : null;
            QueueState state = replacement.suspended() ? QueueState.SUSPENDED
                : runAt != null && runAt.isAfter(now) ? QueueState.SCHEDULED : QueueState.READY;
            putQueued(memory, row.coalesced(state, state == QueueState.SCHEDULED ? runAt : null, replacement.priority(),
                replacement.payload(), replacement.payloadType(), replacement.reference(), replacement.headers(), expiresAt,
                replacement.group()));
            updated.add(taskId);
        }
        return updated;
    }

    @Override
    public Claim claim(StoreTransaction transaction, ClaimRequest request) throws SQLException {
        MemoryTransaction memory = memory(transaction);
        Rows.Topic topic = topics.get(request.topicId());
        if (topic != null && topic.pausedAt() != null) {
            return Claim.EMPTY;
        }
        Instant now = now();
        Set<QueueState> blocking = blocking(request.ordering());
        Predicate<Rows.Queued> claimable = row -> !isTaskExpired(row, now) && (blocking == null || !blocked(row, blocking, now));
        List<Rows.Queued> ready = queue.values().stream()
            .filter(row -> row.topicId() == request.topicId() && row.state() == QueueState.READY)
            .toList();
        List<Rows.Queued> picked;
        String cursor = null;
        boolean moreGroups = false;
        if (ready.stream().allMatch(row -> row.group() == null)) {
            picked = ready.stream().filter(claimable).sorted(BY_PRIORITY).limit(request.limit()).toList();
        } else {
            FairPick pick = pickFairly(request, ready, claimable);
            picked = pick.tasks();
            cursor = pick.cursor();
            moreGroups = pick.moreGroups();
        }
        if (!picked.isEmpty() && !nodes.containsKey(request.nodeId())) {
            // As Postgres's foreign key does: a node forgotten before it registers again claims nothing.
            throw new SQLException("No node with id " + request.nodeId(), "23503");
        }
        List<ClaimedTask> claimed = new ArrayList<>(picked.size());
        for (Rows.Queued row : picked) {
            Rows.Queued active = row.claimedBy(request.nodeId(), now);
            putQueued(memory, active);
            IdentifierOutput savedOutput = request.includePreviousOutput()
                ? identifierState.get(new IdentifierKey(request.topicId(), row.identifier()))
                : null;
            String previousOutput = savedOutput == null ? null : savedOutput.output();
            claimed.add(ClaimedTask.builder(row.taskId(), row.identifier(), active.attempt(), active.claims(), row.createdAt(), now)
                .priority(row.priority())
                .payload(row.payload(), row.payloadType())
                .reference(row.reference())
                .flow(row.parentId(), row.rootId())
                .headers(row.headers())
                .failures(row.failures(), row.firstFailedAt())
                .previousOutput(previousOutput)
                .expiresAt(row.expiresAt())
                .group(row.group())
                .cancelRequested(row.cancelRequestedAt() != null)
                .build());
        }
        return claimed.isEmpty() && cursor == null ? Claim.EMPTY : new Claim(claimed, cursor, moreGroups);
    }

    private static final Comparator<Rows.Queued> BY_PRIORITY =
        Comparator.comparingInt(Rows.Queued::priority).reversed().thenComparingLong(Rows.Queued::taskId);

    /** Group names in the order of their code points, as Postgres orders text in the "C" collation. */
    static final Comparator<String> CODE_POINTS = (left, right) -> {
        int i = 0;
        int j = 0;
        while (i < left.length() && j < right.length()) {
            int a = left.codePointAt(i);
            int b = right.codePointAt(j);
            if (a != b) {
                return Integer.compare(a, b);
            }
            i += Character.charCount(a);
            j += Character.charCount(b);
        }
        return Boolean.compare(i < left.length(), j < right.length());
    };

    private record FairPick(List<Rows.Queued> tasks, @Nullable String cursor, boolean moreGroups) {
    }

    /** A fair claim across groups, as {@link io.github.khopland.pgtasks.spi.TaskStore#claim} describes it. */
    private FairPick pickFairly(ClaimRequest request, List<Rows.Queued> ready, Predicate<Rows.Queued> claimable) {
        int limit = request.limit();
        int cap = request.maxActivePerGroup();
        boolean shared = ready.stream().anyMatch(row -> row.group() == null);
        TreeSet<String> groups = new TreeSet<>(CODE_POINTS);
        ready.forEach(row -> {
            if (row.group() != null) {
                groups.add(row.group());
            }
        });
        String after = request.groupCursor();
        List<String> visit = new ArrayList<>(groups.size());
        if (after == null) {
            visit.addAll(groups);
        } else {
            visit.addAll(groups.tailSet(after, false));
            visit.addAll(groups.headSet(after, true));
        }
        Map<String, Long> active = new HashMap<>();
        if (cap > 0) {
            queue.values().forEach(row -> {
                if (row.topicId() == request.topicId() && row.state() == QueueState.ACTIVE && row.group() != null) {
                    active.merge(row.group(), 1L, Long::sum);
                }
            });
        }
        int slots = Math.max(1, limit - (shared ? 1 : 0));
        int budget = ClaimRequest.GROUP_VISITS_PER_TASK * limit;
        List<String> taken = new ArrayList<>();
        String last = null;
        int visits = 0;
        for (String group : visit) {
            if (taken.size() >= slots || visits >= budget) {
                break;
            }
            visits++;
            last = group;
            if (cap == 0 || active.getOrDefault(group, 0L) < cap) {
                taken.add(group);
            }
        }
        int buckets = taken.size() + (shared ? 1 : 0);
        if (buckets == 0) {
            return new FairPick(List.of(), last, visits < visit.size());
        }
        int quota = (limit + buckets - 1) / buckets;
        record Ranked(Rows.Queued row, int rank) {
        }
        List<Ranked> ranked = new ArrayList<>();
        List<@Nullable String> bucketKeys = new ArrayList<>(taken);
        if (shared) {
            bucketKeys.add(null);
        }
        for (String group : bucketKeys) {
            long room = group == null || cap == 0 ? quota : Math.min(quota, cap - active.getOrDefault(group, 0L));
            List<Rows.Queued> rows = ready.stream()
                .filter(row -> Objects.equals(row.group(), group))
                .filter(claimable)
                .sorted(BY_PRIORITY)
                .limit(Math.max(0, room))
                .toList();
            for (int rank = 0; rank < rows.size(); rank++) {
                ranked.add(new Ranked(rows.get(rank), rank));
            }
        }
        List<Rows.Queued> tasks = ranked.stream()
            .sorted(Comparator.comparingInt(Ranked::rank).thenComparing(Ranked::row, BY_PRIORITY))
            .limit(limit)
            .map(Ranked::row)
            .toList();
        return new FairPick(tasks, last, visits < visit.size());
    }

    private static boolean isTaskExpired(Rows.Queued row, Instant now) {
        return row.expiresAt() != null && !row.expiresAt().isAfter(now);
    }

    private static @Nullable Set<QueueState> blocking(Ordering ordering) {
        return switch (ordering) {
            case FIFO -> null;
            case SINGULAR_BY_IDENTIFIER -> EnumSet.of(QueueState.READY, QueueState.RETRYING);
            case SINGULAR_BY_IDENTIFIER_ON_FAILURE -> EnumSet.of(QueueState.READY, QueueState.RETRYING, QueueState.DEAD_LETTER);
            case SINGULAR_BY_IDENTIFIER_UNTIL_SUCCESS -> EnumSet.of(QueueState.READY, QueueState.RETRYING, QueueState.DEAD_LETTER, QueueState.SUSPENDED, QueueState.SCHEDULED);
        };
    }

    private boolean blocked(Rows.Queued candidate, Set<QueueState> blocking, Instant now) {
        return queue.values().stream().anyMatch(other -> other.topicId() == candidate.topicId()
            && other.identifier().equals(candidate.identifier())
            && other.taskId() != candidate.taskId()
            && (other.state() == QueueState.ACTIVE
                || (other.taskId() < candidate.taskId() && !isTaskExpired(other, now) && blocking.contains(other.state()))));
    }

    @Override
    public void complete(StoreTransaction transaction, CompleteRequest request) throws SQLException {
        Set<Long> matched = apply(memory(transaction), request);
        List<Completion> completions = request.completions();
        if (matched.size() != completions.size()) {
            Set<Long> lost = new LinkedHashSet<>();
            completions.forEach(completion -> {
                if (!matched.contains(completion.taskId())) {
                    lost.add(completion.taskId());
                }
            });
            throw new StaleClaimException(lost);
        }
    }

    @Override
    public int completeMatching(StoreTransaction transaction, CompleteRequest request) {
        return apply(memory(transaction), request).size();
    }

    @Override
    public int noteError(StoreTransaction transaction, int topicId, int nodeId, List<ActiveClaim> claims, String error) {
        MemoryTransaction memory = memory(transaction);
        int marked = 0;
        for (ActiveClaim claim : claims) {
            Rows.Queued row = queue.get(claim.taskId());
            if (row == null || row.topicId() != topicId || row.state() != QueueState.ACTIVE
                || row.claims() != claim.claim() || !Objects.equals(row.nodeId(), nodeId)) {
                continue;
            }
            memory.put(queue, row.taskId(), row.withError(error));
            marked++;
        }
        return marked;
    }

    private Set<Long> apply(MemoryTransaction memory, CompleteRequest request) {
        int topicId = request.topicId();
        int nodeId = request.nodeId();
        List<Completion> completions = request.completions();
        Set<Long> unique = new HashSet<>();
        for (Completion completion : completions) {
            if (!unique.add(completion.taskId())) {
                throw new IllegalArgumentException("Task " + completion.taskId() + " is completed twice");
            }
        }
        Instant now = now();
        Set<Long> matched = new LinkedHashSet<>();
        Map<String, Long> latestTaskByIdentifier = request.keepLastOutput() ? new HashMap<>() : null;
        for (Completion completion : completions) {
            Rows.Queued row = queue.get(completion.taskId());
            if (row == null || row.topicId() != topicId || row.state() != QueueState.ACTIVE
                || row.claims() != completion.claim() || !Objects.equals(row.nodeId(), nodeId)) {
                continue;
            }
            matched.add(row.taskId());
            switch (completion.resolution()) {
                case Resolution.Finished finished -> {
                    memory.remove(queue, row.taskId());
                    if (finished.keepHistory()) {
                        memory.put(tasks, row.taskId(), Rows.Task.fromQueued(row, finished.outcome().label(), finished.output(), row.attempt(), now));
                    }
                    if (latestTaskByIdentifier != null && finished.outcome() == Outcome.SUCCEEDED && finished.output() != null) {
                        Long previous = latestTaskByIdentifier.get(row.identifier());
                        if (previous == null || row.taskId() > previous) {
                            latestTaskByIdentifier.put(row.identifier(), row.taskId());
                            memory.put(identifierState, new IdentifierKey(topicId, row.identifier()),
                                new IdentifierOutput(finished.output(), now));
                        }
                    }
                }
                case Resolution.Waiting waiting -> {
                    QueueState state = switch (waiting.state()) {
                        case SCHEDULED -> QueueState.SCHEDULED;
                        case RETRYING -> QueueState.RETRYING;
                        case SUSPENDED -> QueueState.SUSPENDED;
                        case DEAD_LETTER -> QueueState.DEAD_LETTER;
                    };
                    int attempt = row.attempt() - (waiting.counted() ? 0 : 1);
                    Rows.Queued waited = row.with(state, waiting.delay() == null ? null : now.plus(waiting.delay()), attempt, null, null);
                    boolean decidedToWait = state == QueueState.SCHEDULED || state == QueueState.SUSPENDED;
                    putQueued(memory, waiting.error() != null ? waited.failedAt(now, waiting.error())
                        : decidedToWait ? waited.withoutFailureStreak() : waited);
                }
            }
        }
        return matched;
    }

    @Override
    public Promoted promoteDue(StoreTransaction transaction, int limit) {
        MemoryTransaction memory = memory(transaction);
        Instant now = now();
        Set<Integer> topics = new LinkedHashSet<>();
        List<Rows.Queued> due = queue.values().stream()
            .filter(row -> (row.state() == QueueState.SCHEDULED || row.state() == QueueState.RETRYING)
                && !Objects.requireNonNull(row.runAt()).isAfter(now)
                && !isTaskExpired(row, now))
            .sorted(Comparator.comparing(Rows.Queued::runAt))
            .limit(limit)
            .toList();
        due.forEach(row -> {
            putQueued(memory, row.with(QueueState.READY, null, row.attempt(), null, null));
            topics.add(row.topicId());
        });
        return new Promoted(due.size(), List.copyOf(topics));
    }

    @Override
    public List<TaskView> expireTasks(StoreTransaction transaction, int limit) {
        MemoryTransaction memory = memory(transaction);
        if (limit < 1) {
            return List.of();
        }
        Instant now = now();
        List<Rows.Queued> expired = queue.values().stream()
            .filter(row -> row.state() != QueueState.ACTIVE && isTaskExpired(row, now))
            .sorted(Comparator.comparing((Rows.Queued row) -> Objects.requireNonNull(row.expiresAt())).thenComparingLong(Rows.Queued::taskId))
            .limit(limit)
            .toList();
        List<TaskView> result = new ArrayList<>(expired.size());
        Set<Integer> affectedTopics = new LinkedHashSet<>();
        for (Rows.Queued row : expired) {
            memory.remove(queue, row.taskId());
            Rows.Task finished = Rows.Task.fromQueued(row, "expired", null, row.attempt(), now);
            if (keepsHistory(row.topicId(), Outcome.EXPIRED)) {
                memory.put(tasks, row.taskId(), finished);
            }
            affectedTopics.add(row.topicId());
            result.add(finishedView(finished));
        }
        affectedTopics.forEach(memory::ready);
        return List.copyOf(result);
    }

    @Override
    public List<Integer> requeueExpired(StoreTransaction transaction, int nodeId, Duration expiry, Expiries expiries) {
        MemoryTransaction memory = memory(transaction);
        Instant now = now();
        Set<Integer> stale = new HashSet<>();
        nodes.values().forEach(node -> {
            if (node.id() != nodeId && node.heartbeatAt().isBefore(now.minus(node.expiry() != null ? node.expiry() : expiry))) {
                stale.add(node.id());
            }
        });
        Set<Integer> requeued = new LinkedHashSet<>();
        for (Rows.Queued row : List.copyOf(queue.values())) {
            if (row.state() == QueueState.ACTIVE && stale.contains(row.nodeId())) {
                boolean dead = row.expiries() + 1 >= expiries.deadLetterAt();
                boolean ready = !dead && expiries.backoff().isZero();
                Instant runAt = dead || ready ? null : now.plus(expiries.backoff().multipliedBy(1L << Math.min(row.expiries(), 20)));
                String error = "{\"message\":\"" + (dead ? "Expired " + (row.expiries() + 1)
                    + " times: the node running it stopped every time" : "Expired: the node running it stopped") + "\",\"type\":\"expired\"}";
                putQueued(memory, row.with(dead ? QueueState.DEAD_LETTER : ready ? QueueState.READY : QueueState.RETRYING, runAt, row.attempt(), null, null)
                    .expiredAt(now, error));
                requeued.add(row.topicId());
            }
        }
        return List.copyOf(requeued);
    }

    private record Held(int nodeId, Instant until) {
    }

    private record IdentifierKey(int topicId, String identifier) {
    }

    private record IdentifierOutput(String output, Instant updatedAt) {
    }

    private record DataKey(String extension, String key) implements Comparable<DataKey> {

        @Override
        public int compareTo(DataKey other) {
            int byExtension = byCodePoint(extension, other.extension);
            return byExtension != 0 ? byExtension : byCodePoint(key, other.key);
        }
    }

    private static int byCodePoint(String first, String second) {
        return Arrays.compare(first.codePoints().toArray(), second.codePoints().toArray());
    }

    private static boolean isExpired(@Nullable ExtensionEntry entry, Instant now) {
        return entry != null && entry.expiresAt() != null && !entry.expiresAt().isAfter(now);
    }

    @Override
    public Optional<ExtensionEntry> extensionEntry(StoreTransaction transaction, String extension, String key) {
        memory(transaction);
        ExtensionEntry current = extensionData.get(new DataKey(extension, key));
        return current == null || isExpired(current, now()) ? Optional.empty() : Optional.of(current);
    }

    @Override
    public Optional<ExtensionEntry> extensionEntryForUpdate(StoreTransaction transaction, String extension, String key) {
        return extensionEntry(transaction, extension, key);
    }

    @Override
    public List<ExtensionEntry> extensionEntries(StoreTransaction transaction, String extension, String prefix, @Nullable String after, int limit) {
        memory(transaction);
        Instant now = now();
        NavigableMap<DataKey, ExtensionEntry> from = after != null && byCodePoint(after, prefix) >= 0
            ? extensionData.tailMap(new DataKey(extension, after), false)
            : extensionData.tailMap(new DataKey(extension, prefix), true);
        List<ExtensionEntry> entries = new ArrayList<>();
        for (Map.Entry<DataKey, ExtensionEntry> each : from.entrySet()) {
            if (entries.size() >= limit || !each.getKey().extension().equals(extension) || !each.getKey().key().startsWith(prefix)) {
                break;
            }
            if (!isExpired(each.getValue(), now)) {
                entries.add(each.getValue());
            }
        }
        return entries;
    }

    @Override
    public Optional<ExtensionEntry> putExtensionEntry(StoreTransaction transaction, String extension, String key, String value,
                                                      @Nullable Long version, @Nullable Duration ttl) {
        if (ttl != null && !ttl.isPositive()) {
            throw new IllegalArgumentException("TTL must be positive, not " + ttl);
        }
        MemoryTransaction memory = memory(transaction);
        Instant now = now();
        DataKey at = new DataKey(extension, key);
        ExtensionEntry raw = extensionData.get(at);
        ExtensionEntry current = isExpired(raw, now) ? null : raw;
        if (version != null && version != (current == null ? 0 : current.version())) {
            return Optional.empty();
        }
        Instant expiresAt = ttl == null ? null : now.plus(ttl);
        ExtensionEntry written = new ExtensionEntry(key, value, dataVersions.incrementAndGet(), now, expiresAt);
        memory.put(extensionData, at, written);
        return Optional.of(written);
    }

    @Override
    public boolean deleteExtensionEntry(StoreTransaction transaction, String extension, String key, @Nullable Long version) {
        MemoryTransaction memory = memory(transaction);
        Instant now = now();
        DataKey at = new DataKey(extension, key);
        ExtensionEntry raw = extensionData.get(at);
        if (raw == null || isExpired(raw, now) || (version != null && version != raw.version())) {
            return false;
        }
        memory.remove(extensionData, at);
        return true;
    }

    @Override
    public int purgeExpiredExtensionData(StoreTransaction transaction, int limit) {
        if (limit < 1) {
            return 0;
        }
        MemoryTransaction memory = memory(transaction);
        Instant now = now();
        List<DataKey> doomed = extensionData.entrySet().stream()
            .filter(each -> isExpired(each.getValue(), now))
            .sorted(Comparator.comparing(each -> Objects.requireNonNull(each.getValue().expiresAt())))
            .limit(limit)
            .map(Map.Entry::getKey)
            .toList();
        for (DataKey key : doomed) {
            memory.remove(extensionData, key);
        }
        return doomed.size();
    }

    @Override
    public <V> V shared(Class<V> type, Supplier<? extends V> create) {
        Objects.requireNonNull(create, "create");
        return type.cast(shared.computeIfAbsent(type, ignored -> Objects.requireNonNull(create.get(), "create returned nothing")));
    }

    @Override
    public boolean lead(StoreTransaction transaction, String name, int nodeId, Duration term) {
        MemoryTransaction memory = memory(transaction);
        Instant now = now();
        Held current = leases.get(name);
        if (current != null && current.nodeId() != nodeId && !current.until().isBefore(now)) {
            return false;
        }
        memory.put(leases, name, new Held(nodeId, now.plus(term)));
        return true;
    }

    @Override
    public void resign(StoreTransaction transaction, String name, int nodeId) {
        MemoryTransaction memory = memory(transaction);
        Held current = leases.get(name);
        if (current != null && current.nodeId() == nodeId) {
            memory.remove(leases, name);
        }
    }

    @Override
    public MaintenanceReport maintainHistory(Instant now, Duration budget, BooleanSupplier stillLeading) throws SQLException {
        long deadline = System.nanoTime() + budget.toNanos();
        Map<Integer, Map<Outcome, Retention>> policies;
        try (StoreTransaction tx = begin()) {
            policies = new TreeMap<>(retention(tx));
            tx.commit();
        }
        List<Integer> order = new ArrayList<>(policies.keySet());
        Integer stoppedAt = purgeStoppedAt;
        if (stoppedAt != null) {
            int start = (int) order.stream().filter(id -> id <= stoppedAt).count();
            Collections.rotate(order, -start);
        }
        purgeStoppedAt = null;
        long totalDeleted = 0L;
        for (int topicId : order) {
            for (Map.Entry<Outcome, Retention> kept : Objects.requireNonNull(policies.get(topicId)).entrySet()) {
                Retention policy = kept.getValue();
                if (policy.isForever()) {
                    continue;
                }
                Instant cutoff = now.minus(Objects.requireNonNull(policy.duration()));
                int deleted;
                do {
                    try (StoreTransaction tx = begin()) {
                        deleted = purge(tx, topicId, kept.getKey(), cutoff, PURGE_BATCH);
                        tx.commit();
                    }
                    totalDeleted += deleted;
                    if (System.nanoTime() > deadline) {
                        purgeStoppedAt = topicId;
                        return MaintenanceReport.builder()
                            .deletedRows(totalDeleted)
                            .completedWithinBudget(false)
                            .build();
                    }
                } while (deleted == PURGE_BATCH && stillLeading.getAsBoolean());
            }
        }
        return MaintenanceReport.builder()
            .deletedRows(totalDeleted)
            .completedWithinBudget(true)
            .build();
    }

    @Override
    public int purge(StoreTransaction transaction, int topicId, Outcome outcome, Instant completedBefore, int limit) {
        MemoryTransaction memory = memory(transaction);
        List<Rows.Task> purged = tasks.values().stream()
            .filter(task -> task.topicId() == topicId && outcome.label().equals(task.outcome())
                && task.completedAt().isBefore(completedBefore))
            .sorted(Comparator.comparing(Rows.Task::completedAt))
            .limit(limit)
            .toList();
        purged.forEach(task -> memory.remove(tasks, task.id()));
        return purged.size();
    }

    @Override
    public int purgeAll(StoreTransaction transaction, int topicId, int limit) {
        MemoryTransaction memory = memory(transaction);
        List<Rows.Task> purged = tasks.values().stream()
            .filter(task -> task.topicId() == topicId)
            .limit(limit)
            .toList();
        purged.forEach(task -> memory.remove(tasks, task.id()));
        return purged.size();
    }

    @Override
    public boolean deleteTopic(StoreTransaction transaction, int topicId) {
        MemoryTransaction memory = memory(transaction);
        Rows.Topic topic = topics.get(topicId);
        if (topic == null
            || queue.values().stream().anyMatch(row -> row.topicId() == topicId)
            || tasks.values().stream().anyMatch(task -> task.topicId() == topicId)) {
            return false;
        }
        for (IdentifierKey key : List.copyOf(identifierState.keySet())) {
            if (key.topicId() == topicId) {
                memory.remove(identifierState, key);
            }
        }
        memory.remove(snapshots, topicId);
        memory.remove(topics, topicId);
        memory.send(Notifier.TOPIC, topic.name());
        return true;
    }

    @Override
    public void setRetention(StoreTransaction transaction, int topicId, Map<Outcome, Retention> retention) throws SQLException {
        MemoryTransaction memory = memory(transaction);
        Rows.Topic topic = topics.get(topicId);
        if (topic == null) {
            throw new SQLException("No topic with id " + topicId);
        }
        memory.put(topics, topicId, topic.withRetention(retention));
    }

    @Override
    public Map<Integer, Map<Outcome, Retention>> retention(StoreTransaction transaction) {
        memory(transaction);
        Map<Integer, Map<Outcome, Retention>> result = new LinkedHashMap<>();
        topics.values().stream()
            .filter(topic -> topic.retention() != null && !topic.retention().isEmpty())
            .forEach(topic -> result.put(topic.id(), Objects.requireNonNull(topic.retention())));
        return result;
    }

    @Override
    public void setLastOutputRetention(StoreTransaction transaction, int topicId, @Nullable Duration retention) throws SQLException {
        if (retention != null && !retention.isPositive()) {
            throw new IllegalArgumentException("lastOutputRetention must be positive, not " + retention);
        }
        MemoryTransaction memory = memory(transaction);
        Rows.Topic topic = topics.get(topicId);
        if (topic == null) {
            throw new SQLException("No topic with id " + topicId);
        }
        memory.put(topics, topicId, topic.withLastOutputRetention(retention));
    }

    @Override
    public Map<Integer, Duration> lastOutputRetention(StoreTransaction transaction) {
        memory(transaction);
        Map<Integer, Duration> result = new LinkedHashMap<>();
        topics.values().stream()
            .filter(topic -> topic.lastOutputRetention() != null)
            .sorted(Comparator.comparingInt(Rows.Topic::id))
            .forEach(topic -> result.put(topic.id(), Objects.requireNonNull(topic.lastOutputRetention())));
        return result;
    }

    @Override
    public int purgeIdentifierState(StoreTransaction transaction, int topicId, Instant updatedBefore, int limit) {
        Objects.requireNonNull(updatedBefore, "updatedBefore");
        MemoryTransaction memory = memory(transaction);
        if (limit < 1) {
            return 0;
        }
        List<IdentifierKey> doomed = identifierState.entrySet().stream()
            .filter(entry -> entry.getKey().topicId() == topicId && entry.getValue().updatedAt().isBefore(updatedBefore))
            .sorted(Comparator.<Map.Entry<IdentifierKey, IdentifierOutput>, Instant>comparing(entry -> entry.getValue().updatedAt())
                .thenComparing(entry -> entry.getKey().identifier()))
            .limit(limit)
            .map(Map.Entry::getKey)
            .toList();
        for (IdentifierKey key : doomed) {
            memory.remove(identifierState, key);
        }
        return doomed.size();
    }

    @Override
    public void snapshotCounts(StoreTransaction transaction) {
        MemoryTransaction memory = memory(transaction);
        Instant now = now();
        for (Rows.Topic topic : List.copyOf(topics.values())) {
            memory.put(snapshots, topic.id(), new TopicSnapshot(topic.name(), count(transaction, topic.id()), now));
        }
    }

    @Override
    public List<TopicSnapshot> snapshots(StoreTransaction transaction) {
        memory(transaction);
        return snapshots.values().stream().sorted(Comparator.comparing(TopicSnapshot::topic)).toList();
    }

    @Override
    public List<ActiveClaim> activeClaims(StoreTransaction transaction, int nodeId, Duration claimedFor) {
        memory(transaction);
        Instant cutoff = claimedFor.isZero() ? null : now().minus(claimedFor);
        return queue.values().stream()
            .filter(row -> row.state() == QueueState.ACTIVE && Objects.equals(row.nodeId(), nodeId))
            .filter(row -> cutoff == null || !Objects.requireNonNull(row.claimedAt()).isAfter(cutoff))
            .map(row -> new ActiveClaim(row.topicId(), row.taskId(), row.attempt(), row.claims(), Objects.requireNonNull(row.claimedAt())))
            .toList();
    }

    @Override
    public int registerNode(StoreTransaction transaction, String name, @Nullable String version, @Nullable Duration expiry) {
        if (expiry != null && !expiry.isPositive()) {
            throw new IllegalArgumentException("A node's expiry must be positive, not " + expiry);
        }
        MemoryTransaction memory = memory(transaction);
        int id = nextNode++;
        Instant now = now();
        memory.put(nodes, id, new Rows.Node(id, name, version, now, now, expiry));
        return id;
    }

    @Override
    public boolean heartbeat(StoreTransaction transaction, int nodeId) {
        MemoryTransaction memory = memory(transaction);
        Rows.Node node = nodes.get(nodeId);
        if (node == null) {
            return false;
        }
        memory.put(nodes, nodeId, node.beat(now()));
        return true;
    }

    private Rows.Topic topic(int id) {
        return Objects.requireNonNull(topics.get(id), () -> "No topic " + id);
    }

    @Override
    public List<TaskView> deadLetters(StoreTransaction transaction, int topicId, TaskQuery query, int limit) {
        memory(transaction);
        return unfinished(topicId, query.inStates(QueueState.DEAD_LETTER), EnumSet.of(QueueState.DEAD_LETTER), limit).stream()
            .map(this::queuedView)
            .toList();
    }

    @Override
    public List<Long> revive(StoreTransaction transaction, int topicId, TaskQuery query, int limit) {
        MemoryTransaction memory = memory(transaction);
        List<Rows.Queued> revived = unfinished(topicId, query.inStates(QueueState.DEAD_LETTER), EnumSet.of(QueueState.DEAD_LETTER), limit);
        revived.forEach(row -> putQueued(memory, row.with(QueueState.READY, null, 0, null, null).withoutFailures()));
        return revived.stream().map(Rows.Queued::taskId).toList();
    }

    @Override
    public boolean reviveWithPayload(StoreTransaction transaction, int topicId, long taskId, String payload, @Nullable String payloadType) {
        MemoryTransaction memory = memory(transaction);
        Objects.requireNonNull(payload, "payload");
        Rows.Queued row = queue.get(taskId);
        if (row == null || row.topicId() != topicId || row.state() != QueueState.DEAD_LETTER) {
            return false;
        }
        putQueued(memory, row.with(QueueState.READY, null, 0, null, null).withoutFailures().withPayload(payload, payloadType));
        return true;
    }

    private boolean keepsHistory(int topicId, Outcome outcome) {
        Rows.Topic topic = topics.get(topicId);
        if (topic == null || topic.retention() == null) {
            return true;
        }
        Retention policy = topic.retention().get(outcome);
        return policy == null || !policy.isNone();
    }

    @Override
    public List<TaskView> discardTasks(StoreTransaction transaction, int topicId, TaskQuery query, int limit) {
        MemoryTransaction memory = memory(transaction);
        List<Rows.Queued> discarded = unfinished(topicId, query.inStates(QueueState.DEAD_LETTER), EnumSet.of(QueueState.DEAD_LETTER), limit);
        Instant now = now();
        boolean keep = keepsHistory(topicId, Outcome.FAILED);
        List<TaskView> result = new ArrayList<>(discarded.size());
        for (Rows.Queued row : discarded) {
            memory.remove(queue, row.taskId());
            Rows.Task finished = Rows.Task.fromQueued(row, "failed", null, row.attempt(), now);
            if (keep) {
                memory.put(tasks, row.taskId(), finished);
            }
            result.add(finishedView(finished));
        }
        if (!discarded.isEmpty()) {
            memory.ready(topicId);
        }
        return List.copyOf(result);
    }

    @Override
    public List<TaskView> tasks(StoreTransaction transaction, int topicId, TaskQuery query, int limit) {
        memory(transaction);
        return unfinished(topicId, query, EnumSet.allOf(QueueState.class), limit).stream()
            .map(this::queuedView)
            .toList();
    }

    @Override
    public List<Long> releaseSuspended(StoreTransaction transaction, int topicId, TaskQuery query, int limit) {
        MemoryTransaction memory = memory(transaction);
        List<Rows.Queued> released = unfinished(topicId, query.inStates(QueueState.SUSPENDED), EnumSet.of(QueueState.SUSPENDED), limit);
        released.forEach(row -> putQueued(memory, row.with(QueueState.READY, null, row.attempt(), null, null)));
        return released.stream().map(Rows.Queued::taskId).toList();
    }

    @Override
    public List<TaskView> cancelTasks(StoreTransaction transaction, int topicId, TaskQuery query, int limit) {
        MemoryTransaction memory = memory(transaction);
        List<Rows.Queued> cancelled = unfinished(topicId, query, EnumSet.complementOf(EnumSet.of(QueueState.ACTIVE)), limit);
        Instant now = now();
        boolean keep = keepsHistory(topicId, Outcome.CANCELLED);
        List<TaskView> result = new ArrayList<>(cancelled.size());
        for (Rows.Queued row : cancelled) {
            memory.remove(queue, row.taskId());
            Rows.Task finished = Rows.Task.fromQueued(row, "cancelled", null, row.attempt(), now);
            if (keep) {
                memory.put(tasks, row.taskId(), finished);
            }
            result.add(finishedView(finished));
        }
        if (!cancelled.isEmpty()) {
            memory.ready(topicId);
        }
        return List.copyOf(result);
    }

    @Override
    public List<Long> requestCancel(StoreTransaction transaction, int topicId, TaskQuery query, int limit) {
        MemoryTransaction memory = memory(transaction);
        List<Rows.Queued> running = unfinished(topicId, query, EnumSet.of(QueueState.ACTIVE), limit);
        Instant now = now();
        for (Rows.Queued row : running) {
            if (row.cancelRequestedAt() == null) {
                memory.put(queue, row.taskId(), row.withCancelRequestedAt(now));
            }
        }
        return running.stream().map(Rows.Queued::taskId).toList();
    }

    @Override
    public List<Long> cancelRequests(StoreTransaction transaction, int nodeId) {
        memory(transaction);
        return queue.values().stream()
            .filter(row -> row.state() == QueueState.ACTIVE && Objects.equals(row.nodeId(), nodeId) && row.cancelRequestedAt() != null)
            .map(Rows.Queued::taskId)
            .sorted()
            .toList();
    }

    @Override
    public int recordProgress(StoreTransaction transaction, int nodeId, List<ProgressReport> reports) {
        MemoryTransaction memory = memory(transaction);
        Set<Long> unique = new HashSet<>();
        for (ProgressReport report : reports) {
            if (!unique.add(report.taskId())) {
                throw new IllegalArgumentException("Task " + report.taskId() + " is reported twice");
            }
        }
        Instant now = now();
        int recorded = 0;
        for (ProgressReport report : reports) {
            Rows.Queued row = queue.get(report.taskId());
            if (row == null || row.state() != QueueState.ACTIVE || row.claims() != report.claim() || !Objects.equals(row.nodeId(), nodeId)) {
                continue;
            }
            memory.put(queue, row.taskId(), row.withProgress(new TaskProgress(report.fraction(), report.message(), now)));
            recorded++;
        }
        return recorded;
    }

    @Override
    public List<Long> runNow(StoreTransaction transaction, int topicId, TaskQuery query, int limit) {
        MemoryTransaction memory = memory(transaction);
        List<Rows.Queued> due = unfinished(topicId, query, EnumSet.of(QueueState.SCHEDULED, QueueState.RETRYING), limit);
        due.forEach(row -> putQueued(memory, row.with(QueueState.READY, null, row.attempt(), null, null)));
        return due.stream().map(Rows.Queued::taskId).toList();
    }

    private List<Rows.Queued> unfinished(int topicId, TaskQuery query, Set<QueueState> states, int limit) {
        return queue.values().stream()
            .filter(row -> row.topicId() == topicId && states.contains(row.state()))
            .filter(row -> query.matches(row.taskId(), row.identifier(), row.reference(), row.group(), row.state(),
                row.headers(), row.createdAt(), errorKey(row.error()), row.firstFailedAt()))
            .sorted(Comparator.comparingLong(Rows.Queued::taskId))
            .limit(limit)
            .toList();
    }

    @Override
    public List<TaskView> finished(StoreTransaction transaction, int topicId, FinishedQuery query, int limit) {
        memory(transaction);
        if (limit < 1) {
            return List.of();
        }
        Comparator<Rows.Task> ascending = Comparator.comparing(Rows.Task::completedAt).thenComparingLong(Rows.Task::id);
        Comparator<Rows.Task> order = query.order() == FinishedQuery.Order.NEWEST_FIRST ? ascending.reversed() : ascending;
        return tasks.values().stream()
            .filter(row -> row.topicId() == topicId)
            .filter(row -> query.matches(row.id(), row.identifier(), row.reference(), row.group(), Outcome.of(row.outcome()),
                row.headers(), row.createdAt(), errorKey(row.error()), row.completedAt()))
            .sorted(order)
            .limit(limit)
            .map(this::finishedView)
            .toList();
    }

    @Override
    public Optional<TaskView> find(StoreTransaction transaction, long taskId) {
        memory(transaction);
        Rows.Queued row = queue.get(taskId);
        if (row != null) {
            return Optional.of(queuedView(row));
        }
        Rows.Task task = tasks.get(taskId);
        return task == null ? Optional.empty() : Optional.of(finishedView(task));
    }

    @Override
    public List<TaskView> flow(StoreTransaction transaction, long rootId, int limit) {
        memory(transaction);
        if (limit < 1) {
            return List.of();
        }
        Map<Long, TaskView> byId = new java.util.TreeMap<>();
        for (Rows.Queued row : queue.values()) {
            if (row.taskId() == rootId || Objects.equals(row.rootId(), rootId)) {
                byId.put(row.taskId(), queuedView(row));
            }
        }
        for (Rows.Task task : tasks.values()) {
            if (task.id() == rootId || Objects.equals(task.rootId(), rootId)) {
                byId.putIfAbsent(task.id(), finishedView(task));
            }
        }
        return byId.values().stream().limit(limit).toList();
    }

    @Override
    public List<TaskView> search(StoreTransaction transaction, TaskSearch search, int limit) {
        memory(transaction);
        if (limit < 1) {
            return List.of();
        }
        Map<Long, TaskView> byId = new TreeMap<>(Comparator.reverseOrder());
        for (Rows.Queued row : queue.values()) {
            if (search.matches(row.taskId(), row.identifier(), row.reference())) {
                byId.put(row.taskId(), queuedView(row));
            }
        }
        for (Rows.Task task : tasks.values()) {
            if (search.matches(task.id(), task.identifier(), task.reference())) {
                byId.putIfAbsent(task.id(), finishedView(task));
            }
        }
        return byId.values().stream().limit(limit).toList();
    }

    private TaskView finishedView(Rows.Task task) {
        return TaskView.builder(topic(task.topicId()).name(), task.id(), task.identifier(),
                task.outcome(), task.createdAt())
            .finished(true)
            .attempt(task.attempts())
            .priority(0)
            .reference(task.reference())
            .parentId(task.parentId())
            .rootId(task.rootId())
            .payload(task.payload())
            .payloadType(task.payloadType())
            .output(task.output())
            .error(task.error())
            .previousOutcome(task.previousOutcome() == null ? null : Outcome.of(task.previousOutcome()))
            .completedAt(task.completedAt())
            .failures(0)
            .headers(task.headers())
            .group(task.group())
            .build();
    }

    private TaskView queuedView(Rows.Queued row) {
        return TaskView.builder(topic(row.topicId()).name(), row.taskId(), row.identifier(),
                row.state().label(), row.createdAt())
            .finished(false)
            .attempt(row.attempt())
            .runAt(row.runAt())
            .priority(row.priority())
            .nodeId(row.nodeId())
            .reference(row.reference())
            .parentId(row.parentId())
            .rootId(row.rootId())
            .payload(row.payload())
            .payloadType(row.payloadType())
            .error(row.error())
            .failures(row.failures())
            .firstFailedAt(row.firstFailedAt())
            .headers(row.headers())
            .expiresAt(row.expiresAt())
            .group(row.group())
            .progress(row.state() == QueueState.ACTIVE ? row.progress() : null)
            .cancelRequestedAt(row.cancelRequestedAt())
            .build();
    }

    @Override
    public QueueCounts count(StoreTransaction transaction, int topicId) {
        memory(transaction);
        Instant now = now();
        Map<QueueState, Long> counts = new EnumMap<>(QueueState.class);
        long due = 0;
        Instant next = null;
        Instant oldestReady = null;
        long failing = 0;
        Instant oldestFailing = null;
        for (Rows.Queued row : queue.values()) {
            if (row.topicId() != topicId) {
                continue;
            }
            counts.merge(row.state(), 1L, Long::sum);
            if (row.failures() > 0) {
                failing++;
                Instant failedAt = Objects.requireNonNull(row.firstFailedAt());
                oldestFailing = oldestFailing == null || failedAt.isBefore(oldestFailing) ? failedAt : oldestFailing;
            }
            if (row.state() == QueueState.READY && (oldestReady == null || row.createdAt().isBefore(oldestReady))) {
                oldestReady = row.createdAt();
            }
            if (row.runAt() != null) {
                due += row.runAt().isAfter(now) ? 0 : 1;
                next = next == null || row.runAt().isBefore(next) ? row.runAt() : next;
            }
        }
        return QueueCounts.builder()
            .scheduled(counts.getOrDefault(QueueState.SCHEDULED, 0L))
            .retrying(counts.getOrDefault(QueueState.RETRYING, 0L))
            .ready(counts.getOrDefault(QueueState.READY, 0L))
            .active(counts.getOrDefault(QueueState.ACTIVE, 0L))
            .suspended(counts.getOrDefault(QueueState.SUSPENDED, 0L))
            .deadLetters(counts.getOrDefault(QueueState.DEAD_LETTER, 0L))
            .due(due)
            .nextRunAt(next)
            .oldestReadyAt(oldestReady)
            .failing(failing)
            .oldestFailingAt(oldestFailing)
            .build();
    }

    @Override
    public int deleteDeadNodes(StoreTransaction transaction, Duration deadFor) {
        MemoryTransaction memory = memory(transaction);
        Instant cutoff = now().minus(deadFor);
        Set<Integer> claiming = new HashSet<>();
        queue.values().forEach(row -> {
            if (row.nodeId() != null) {
                claiming.add(row.nodeId());
            }
        });
        List<Rows.Node> dead = nodes.values().stream()
            .filter(node -> node.heartbeatAt().isBefore(cutoff) && !claiming.contains(node.id()))
            .toList();
        dead.forEach(node -> memory.remove(nodes, node.id()));
        return dead.size();
    }

    @Override
    public boolean deregisterNode(StoreTransaction transaction, int nodeId) {
        MemoryTransaction memory = memory(transaction);
        boolean claiming = queue.values().stream().anyMatch(row -> Integer.valueOf(nodeId).equals(row.nodeId()));
        if (claiming || !nodes.containsKey(nodeId)) {
            return false;
        }
        memory.remove(nodes, nodeId);
        return true;
    }

    private static String errorKey(@Nullable String error) {
        String type = jsonField(error, JSON_TYPE);
        if (type != null) {
            return type;
        }
        String message = jsonField(error, JSON_MESSAGE);
        return message != null ? message : "unknown";
    }

    private static @Nullable String jsonField(@Nullable String json, Pattern pattern) {
        if (json == null) {
            return null;
        }
        Matcher matcher = pattern.matcher(json);
        if (!matcher.find()) {
            return null;
        }
        return matcher.group(1).replace("\\\"", "\"").replace("\\\\", "\\");
    }

    @Override
    public List<NodeView> nodes(StoreTransaction transaction) {
        memory(transaction);
        Instant now = now();
        return nodes.values().stream()
            .sorted(Comparator.comparingInt(Rows.Node::id))
            .map(node -> NodeView.of(node.id(), node.name(), node.startedAt(), node.heartbeatAt())
                .withVersion(node.version())
                .withLeases(leases.entrySet().stream()
                    .filter(entry -> entry.getValue().nodeId() == node.id() && !entry.getValue().until().isBefore(now))
                    .map(Map.Entry::getKey)
                    .sorted()
                    .toList()))
            .toList();
    }

    @Override
    public String toString() {
        return "InMemoryTaskStore";
    }
}
