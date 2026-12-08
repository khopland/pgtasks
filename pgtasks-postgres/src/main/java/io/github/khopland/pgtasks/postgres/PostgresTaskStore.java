package io.github.khopland.pgtasks.postgres;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Savepoint;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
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
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.SchemaMode;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The task store on the pgtasks schema, {@value TaskSchema#DEFAULT_SCHEMA} unless named otherwise
 * (see {@link TaskSchema}). Unfinished tasks live in full inside the hot {@code pgtasks.queue}
 * table; {@code pgtasks.task} is append-only finished history (optionally time-partitioned via
 * {@link PostgresHistory#partitioned()}). Ephemeral completions and {@code APPEND} pushes never
 * touch {@code pgtasks.task}.
 */
public final class PostgresTaskStore implements TaskStore {

    private static final Logger LOGGER = LoggerFactory.getLogger(PostgresTaskStore.class);

    /** The first key of the advisory lock SINGULAR_* claims take per topic; never a topic id, which is positive. */
    private static final int SINGULAR_CLAIM_LOCK = -0x7067_6c6b;

    /** The first key of the advisory lock non-APPEND pushes take per topic, shared or exclusive; never a topic id either. */
    private static final int PUSH_LOCK = -0x7075_7368;

    /** Batch size for unpartitioned retention purges in {@link #maintainHistory}. */
    private static final int PURGE_BATCH = 1_000;

    /**
     * The most identifiers a non-APPEND push locks one by one. Each advisory lock takes a slot in
     * the server's shared lock table, which holds about {@code max_locks_per_transaction} (64) times
     * {@code max_connections} for every session together. A push of more locks its whole topic instead.
     */
    static final int MAX_IDENTIFIER_LOCKS = 256;

    /**
     * How long the store's own transactions that hold locks others wait for may sit idle between
     * statements: past this, Postgres ends the session and its locks go with it.
     */
    public static final Duration STUCK_TRANSACTION_TIMEOUT = Duration.ofMinutes(1);

    /**
     * How long a statement of the store's own transactions may wait for the database's reply.
     */
    public static final Duration NETWORK_TIMEOUT = Duration.ofMinutes(5);

    private final DataSource dataSource;
    private final Duration networkTimeout;
    private final SchemaMode mode;
    private final String schema;
    private final PostgresHistory history;
    private final DatabaseClock clock = new DatabaseClock();
    /** What extensions keep in memory next to the store, by type; see {@link #shared}. */
    private final Map<Class<?>, Object> shared = new ConcurrentHashMap<>();
    /** Last topic where an unpartitioned retention run exhausted its budget, for round-robin fairness. */
    private volatile @Nullable Integer purgeStoppedAt;

    private final NamedSql createTopic, findTopic, listTopics, pauseTopic, resumeTopic, registerNode, heartbeat;
    private final NamedSql finish, finishKeepingOutput, wait, noteError, promote, expire, expireTasks, findQueued, findHistory, findArchive;
    private final NamedSql flowQueued, flowHistory, flowArchive;
    private final NamedSql countQueue, activeClaims, settledClaims, purge, purgeAll, purgeAllArchive, snapshot, snapshots, claimPlanning;
    private final NamedSql lockWaiting, updateWaiting, updateWaitingByCaller;
    private final NamedSql deadLetters, revive, reviveWithPayload, discard, notifyReady, notifyChannel, lockTopic, topicHasTasks, deleteTopic;
    private final NamedSql searchTasks, makeReady, cancel, requestCancel, cancelRequests, recordProgress;
    private final NamedSql deleteDeadNodes, deregisterNode, listNodes;
    private final NamedSql lead, resign, setRetention, retention, setLastOutputRetention, lastOutputRetention, purgeIdentifierState;
    private final NamedSql extensionEntry, extensionEntryForUpdate, extensionEntries, purgeExpiredExtensionData;
    private final Guarded putExtensionEntry, insertExtensionEntry, updateExtensionEntry, deleteExtensionEntry, deleteExtensionEntryAt;
    private final NamedSql singularClaimLock, identifierLocks, identifierLocksGuarded, topicLock, topicLockGuarded;
    private final Map<PushKey, NamedSql> pushes = new HashMap<>();
    private final Map<Ordering, NamedSql> polls = new EnumMap<>(Ordering.class);
    private final Map<Ordering, NamedSql> pollsWithPreviousOutput = new EnumMap<>(Ordering.class);
    private final Map<Ordering, NamedSql> fairPolls = new EnumMap<>(Ordering.class);
    private final Map<Ordering, NamedSql> fairPollsWithPreviousOutput = new EnumMap<>(Ordering.class);
    private final NamedSql groupWalk;
    /**
     * Topics whose last claim found grouped ready tasks, so the next goes straight to a fair
     * claim. A guess only: a plain claim that finds grouped tasks claims fairly in the same
     * transaction, and a fair claim that finds none takes the ungrouped tasks all the same.
     */
    private final Set<Integer> groupedTopics = ConcurrentHashMap.newKeySet();

    private record PushKey(Insertion insertion, WakeUp wakeUp, boolean keepRedundantHistory) {
    }

    /**
     * A statement in two forms: with the guard that bounds how long the transaction may then sit
     * idle, for the store's own transactions, and without it, for one the store joined, whose
     * settings are its owner's.
     */
    private record Guarded(NamedSql owned, NamedSql joined) {

        NamedSql in(StoreTransaction transaction) {
            return transaction instanceof PostgresTransaction own && own.owned() ? owned : joined;
        }
    }

    private Guarded guarded(String text, String guard) {
        return new Guarded(sql(text.formatted(guard)), sql(text.formatted("1")));
    }

    /** Starts building a {@link PostgresTaskStore} for {@code dataSource}. */
    public static Builder builder(DataSource dataSource) {
        return new Builder(dataSource);
    }

    /** Builds a {@link PostgresTaskStore}. */
    public static final class Builder {

        private final DataSource dataSource;
        private SchemaMode mode = SchemaMode.MIGRATE;
        private String schema = TaskSchema.DEFAULT_SCHEMA;
        private PostgresHistory history = PostgresHistory.unpartitioned();

        private Builder(DataSource dataSource) {
            this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        }

        /** How the store prepares its schema at startup; {@link SchemaMode#MIGRATE} by default. */
        public Builder schemaMode(SchemaMode mode) {
            this.mode = Objects.requireNonNull(mode, "mode");
            return this;
        }

        /** The Postgres schema name; {@value TaskSchema#DEFAULT_SCHEMA} by default. */
        public Builder schema(String schema) {
            this.schema = TaskSchema.validName(schema);
            return this;
        }

        /** Unpartitioned (default) or time-range partitioned history layout. */
        public Builder history(PostgresHistory history) {
            this.history = Objects.requireNonNull(history, "history");
            return this;
        }

        /** Builds the store. */
        public PostgresTaskStore build() {
            return new PostgresTaskStore(dataSource, mode, schema, history, STUCK_TRANSACTION_TIMEOUT, NETWORK_TIMEOUT);
        }
    }

    /** A store that migrates the schema with the built-in runner when an engine starts. */
    public PostgresTaskStore(DataSource dataSource) {
        this(dataSource, SchemaMode.MIGRATE);
    }

    /** A store in the default schema that treats it as {@code mode} says when an engine starts. */
    public PostgresTaskStore(DataSource dataSource, SchemaMode mode) {
        this(dataSource, mode, TaskSchema.DEFAULT_SCHEMA);
    }

    /**
     * @param schema the schema's name, {@value TaskSchema#DEFAULT_SCHEMA} by default; see
     *               {@link TaskSchema#validName}. Applications that share a database each use their own
     * @throws IllegalArgumentException if the name isn't a plain lowercase identifier
     */
    public PostgresTaskStore(DataSource dataSource, SchemaMode mode, String schema) {
        this(dataSource, mode, schema, PostgresHistory.unpartitioned());
    }

    /**
     * @param schema  the schema's name, {@value TaskSchema#DEFAULT_SCHEMA} by default
     * @param history how finished task history is stored and maintained
     * @throws IllegalArgumentException if the schema name isn't a plain lowercase identifier
     */
    public PostgresTaskStore(DataSource dataSource, SchemaMode mode, String schema, PostgresHistory history) {
        this(dataSource, mode, schema, history, STUCK_TRANSACTION_TIMEOUT, NETWORK_TIMEOUT);
    }

    /** With custom timeouts, for tests that don't want to wait minutes. */
    PostgresTaskStore(DataSource dataSource, SchemaMode mode, String schema, Duration stuckTransactionTimeout, Duration networkTimeout) {
        this(dataSource, mode, schema, PostgresHistory.unpartitioned(), stuckTransactionTimeout, networkTimeout);
    }

    private PostgresTaskStore(DataSource dataSource, SchemaMode mode, String schema, PostgresHistory history,
                              Duration stuckTransactionTimeout, Duration networkTimeout) {
        if (!stuckTransactionTimeout.isPositive() || !networkTimeout.isPositive()) {
            throw new IllegalArgumentException("Timeouts must be positive");
        }
        this.networkTimeout = networkTimeout;
        String guard = "set_config('idle_in_transaction_session_timeout', '" + stuckTransactionTimeout.toMillis() + "', true)";
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.mode = Objects.requireNonNull(mode, "mode");
        this.schema = TaskSchema.validName(schema);
        this.history = Objects.requireNonNull(history, "history");

        createTopic = sql("SELECT pgtasks.create_topic(:name)");
        findTopic = sql("SELECT id FROM pgtasks.topic WHERE name = :name");
        listTopics = sql("SELECT id, name, paused_at FROM pgtasks.topic ORDER BY id");
        pauseTopic = sql("UPDATE pgtasks.topic SET paused_at = now() WHERE id = :topic::integer AND paused_at IS NULL");
        resumeTopic = sql("UPDATE pgtasks.topic SET paused_at = NULL WHERE id = :topic::integer AND paused_at IS NOT NULL");
        registerNode = sql("""
            INSERT INTO pgtasks.node (name, version, expiry) VALUES (:name, :version, :expiry::bigint * interval '1 millisecond')
            RETURNING id, clock_timestamp()
            """);
        heartbeat = sql("UPDATE pgtasks.node SET heartbeat_at = now() WHERE id = :node RETURNING clock_timestamp()");

        for (WakeUp wakeUp : WakeUp.values()) {
            NamedSql append = sql(pushSql(Insertion.APPEND, wakeUp, true)).withGenericPlans();
            pushes.put(new PushKey(Insertion.APPEND, wakeUp, true), append);
            pushes.put(new PushKey(Insertion.APPEND, wakeUp, false), append);
            for (Insertion insertion : List.of(Insertion.SUPERSEDE, Insertion.REPLACE)) {
                for (boolean keepRedundant : new boolean[] {true, false}) {
                    pushes.put(new PushKey(insertion, wakeUp, keepRedundant), sql(pushSql(insertion, wakeUp, keepRedundant)));
                }
            }
        }

        String identifierKeys = """
            FROM (SELECT DISTINCT hashtextextended(identifier, :topic::bigint) AS key FROM unnest(:identifiers::text[]) AS identifier ORDER BY 1) keys
            """;
        String topicShared = "WHERE (SELECT count(*) FROM (SELECT pg_advisory_xact_lock_shared(" + PUSH_LOCK + ", :topic::integer)) AS topic) = 1\n";
        identifierLocks = sql("SELECT count(pg_advisory_xact_lock(key))\n" + identifierKeys + topicShared);
        topicLock = sql("SELECT pg_advisory_xact_lock(" + PUSH_LOCK + ", :topic::integer)");
        identifierLocksGuarded = sql("SELECT count(pg_advisory_xact_lock(key)), max(guard)\n" + identifierKeys
            + "CROSS JOIN (SELECT " + guard + " AS guard) AS guard\n" + topicShared);
        topicLockGuarded = sql("SELECT pg_advisory_xact_lock(" + PUSH_LOCK + ", :topic::integer), " + guard);

        for (Ordering ordering : Ordering.values()) {
            polls.put(ordering, sql(pollSql(ordering, false)));
            pollsWithPreviousOutput.put(ordering, sql(pollSql(ordering, true)));
            fairPolls.put(ordering, sql(fairPollSql(ordering, false)));
            fairPollsWithPreviousOutput.put(ordering, sql(fairPollSql(ordering, true)));
        }
        groupWalk = sql(groupWalkSql());

        // Batched row-lock of waiting tasks for identifiers without SKIP LOCKED, so a producer
        // waiting behind a concurrent claim sees it become active under READ COMMITTED re-evaluation.
        // ORDER BY task_id + 0 keeps queue_pkey from competing with queue_identifier_idx when stats say empty.
        lockWaiting = sql("""
            SELECT q.task_id, q.identifier, q.priority,
                   q.payload, q.payload_type, q.reference, q.headers::text AS headers
            FROM pgtasks.queue q
            WHERE q.topic_id = :topic::integer
              AND q.identifier = ANY (:identifiers::text[])
              AND q.state IN ('ready', 'scheduled', 'retrying')
              AND (q.expires_at IS NULL OR q.expires_at > clock_timestamp())
            ORDER BY q.task_id + 0
            FOR UPDATE OF q
            """);
        updateWaiting = sql(updateWaitingSql(WakeUp.AT_COMMIT));
        updateWaitingByCaller = sql(updateWaitingSql(WakeUp.BY_CALLER));

        claimPlanning = sql("""
            SELECT set_config('enable_seqscan', 'off', true), set_config('enable_bitmapscan', 'off', true),
                   set_config('enable_sort', 'off', true), set_config('enable_hashjoin', 'off', true),
                   set_config('enable_mergejoin', 'off', true), %s
            """.formatted(guard));
        singularClaimLock = sql("SELECT pg_advisory_xact_lock(" + SINGULAR_CLAIM_LOCK + ", :topic::integer)");

        finish = sql(finishSql(false));
        finishKeepingOutput = sql(finishSql(true));

        // Pure queue update: zero writes to pgtasks.task while retrying, suspended, or dead-lettered.
        wait = sql("""
            WITH d AS (
                SELECT * FROM unnest(:ids::bigint[], :claims::integer[], :states::text[], :delays::bigint[],
                                     :uncounted::integer[], :errors::text[])
                    AS d(task_id, claim, state, delay_ms, uncounted, error)
            )
            UPDATE pgtasks.queue q
            SET state = d.state::pgtasks.queue_state,
                run_at = CASE WHEN d.delay_ms IS NULL THEN NULL ELSE now() + d.delay_ms * interval '1 millisecond' END,
                node_id = NULL,
                claimed_at = NULL,
                attempt = q.attempt - d.uncounted,
                failures = CASE WHEN d.error IS NOT NULL THEN q.failures + 1
                                WHEN d.state IN ('scheduled', 'suspended') THEN 0 ELSE q.failures END,
                first_failed_at = CASE WHEN d.error IS NOT NULL THEN coalesce(q.first_failed_at, now())
                                       WHEN d.state IN ('scheduled', 'suspended') THEN NULL ELSE q.first_failed_at END,
                error = CASE WHEN d.error IS NOT NULL THEN d.error::jsonb ELSE q.error END
            FROM d
            WHERE q.task_id = ANY (:ids::bigint[])
              AND q.task_id = d.task_id
              AND q.claims = d.claim
              AND q.node_id = :node::integer
              AND q.topic_id = :topic::integer
              AND q.state = 'active'
            RETURNING q.task_id
            """);

        noteError = sql("""
            WITH d AS (
                SELECT * FROM unnest(:ids::bigint[], :claims::integer[]) AS d(task_id, claim)
            )
            UPDATE pgtasks.queue q
            SET error = :error::jsonb
            FROM d
            WHERE q.task_id = ANY (:ids::bigint[])
              AND q.task_id = d.task_id
              AND q.claims = d.claim
              AND q.node_id = :node::integer
              AND q.topic_id = :topic::integer
              AND q.state = 'active'
            RETURNING q.task_id
            """);

        promote = sql("""
            WITH due AS MATERIALIZED (
                SELECT o.ctid AS row FROM pgtasks.queue o
                WHERE o.state IN ('scheduled', 'retrying')
                  AND o.run_at <= (SELECT clock_timestamp())
                  AND (o.expires_at IS NULL OR o.expires_at > (SELECT clock_timestamp()))
                ORDER BY o.run_at
                LIMIT :limit::integer
                FOR UPDATE OF o SKIP LOCKED
            )
            UPDATE pgtasks.queue q
            SET state = 'ready', run_at = NULL
            WHERE q.ctid = ANY (ARRAY(SELECT row FROM due))
            RETURNING q.topic_id
            """);

        expireTasks = sql("""
            WITH doomed AS MATERIALIZED (
                SELECT o.ctid AS row
                FROM pgtasks.queue o
                WHERE o.expires_at IS NOT NULL
                  AND o.expires_at <= (SELECT clock_timestamp())
                ORDER BY o.expires_at
                LIMIT :limit::integer
                FOR UPDATE OF o SKIP LOCKED
            ),
            gone AS (
                DELETE FROM pgtasks.queue q
                WHERE q.ctid = ANY (ARRAY(SELECT row FROM doomed))
                RETURNING q.*
            ),
            archived AS (
                INSERT INTO pgtasks.task (
                    id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id, group_key,
                    headers, created_at, outcome, output, error, attempts, completed_at
                )
                SELECT g.task_id, g.topic_id, g.identifier, g.reference, g.payload, g.payload_type, g.parent_id, g.root_id, g.group_key,
                       g.headers, g.created_at, 'expired'::pgtasks.task_outcome, NULL, g.error, g.attempt, now()
                FROM gone g
                JOIN pgtasks.topic tp ON tp.id = g.topic_id
                WHERE coalesce(tp.retention->>'expired', '') <> 'PT0S'
            )
            SELECT tp.name AS topic, g.topic_id, g.task_id AS id, g.identifier, 'expired' AS state, true AS finished,
                   g.attempt, NULL::timestamptz AS run_at, g.priority, NULL::integer AS node_id,
                   0 AS failures, NULL::timestamptz AS first_failed_at,
                   g.reference, g.parent_id, g.root_id, g.payload, g.payload_type, NULL::text AS output,
                   g.error::text AS error, NULL::text AS previous_outcome, g.created_at, now() AS completed_at,
                   g.headers::text AS headers, NULL::timestamptz AS expires_at, g.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
            FROM gone g
            JOIN pgtasks.topic tp ON tp.id = g.topic_id
            ORDER BY g.expires_at, g.task_id
            """);

        expire = sql("""
            WITH stale AS (
                SELECT o.ctid AS row
                FROM pgtasks.queue o
                WHERE o.state = 'active'
                  AND o.node_id <> :node::integer
                  AND o.node_id IN (SELECT n.id FROM pgtasks.node n
                                    WHERE n.heartbeat_at < now() - coalesce(n.expiry, :expiry::bigint * interval '1 millisecond'))
                FOR UPDATE OF o SKIP LOCKED
            )
            UPDATE pgtasks.queue q
            SET state = CASE WHEN q.expiries + 1 >= :dead_at::integer THEN 'dead_letter'
                             WHEN :backoff::bigint = 0 THEN 'ready' ELSE 'retrying' END::pgtasks.queue_state,
                run_at = CASE WHEN q.expiries + 1 >= :dead_at::integer OR :backoff::bigint = 0 THEN NULL
                              ELSE now() + :backoff::bigint * power(2, least(q.expiries, 20)) * interval '1 millisecond' END,
                node_id = NULL, claimed_at = NULL,
                expiries = q.expiries + 1,
                failures = q.failures + 1,
                first_failed_at = coalesce(q.first_failed_at, now()),
                error = jsonb_build_object('message', CASE WHEN q.expiries + 1 >= :dead_at::integer
                        THEN 'Expired ' || (q.expiries + 1) || ' times: the node running it stopped every time'
                        ELSE 'Expired: the node running it stopped' END, 'type', 'expired')
            WHERE q.ctid = ANY (ARRAY(SELECT row FROM stale))
            RETURNING q.topic_id
            """);

        findQueued = sql("""
            SELECT tp.name AS topic, q.task_id AS id, q.identifier, q.state::text AS state, false AS finished,
                   q.attempt, q.run_at, q.priority, q.node_id, q.failures, q.first_failed_at,
                   q.reference, q.parent_id, q.root_id, q.payload, q.payload_type, NULL::text AS output,
                   q.error::text AS error, NULL::text AS previous_outcome, q.created_at, NULL::timestamptz AS completed_at,
                   q.headers::text AS headers, q.expires_at, q.group_key,
                   q.progress, q.progress_message, q.progress_at, q.cancel_requested_at
            FROM pgtasks.queue q
            JOIN pgtasks.topic tp ON tp.id = q.topic_id
            WHERE q.task_id = :id::bigint
            """);
        findHistory = sql("""
            SELECT tp.name AS topic, t.id, t.identifier, t.outcome::text AS state, true AS finished,
                   t.attempts AS attempt, NULL::timestamptz AS run_at, 0 AS priority, NULL::integer AS node_id,
                   0 AS failures, NULL::timestamptz AS first_failed_at,
                   t.reference, t.parent_id, t.root_id, t.payload, t.payload_type, t.output,
                   t.error::text AS error, t.previous_outcome::text AS previous_outcome, t.created_at, t.completed_at,
                   t.headers::text AS headers, NULL::timestamptz AS expires_at, t.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
            FROM pgtasks.task t
            JOIN pgtasks.topic tp ON tp.id = t.topic_id
            WHERE t.id = :id::bigint
            """);
        findArchive = sql("""
            SELECT tp.name AS topic, t.id, t.identifier, t.outcome::text AS state, true AS finished,
                   t.attempts AS attempt, NULL::timestamptz AS run_at, 0 AS priority, NULL::integer AS node_id,
                   0 AS failures, NULL::timestamptz AS first_failed_at,
                   t.reference, t.parent_id, t.root_id, t.payload, t.payload_type, t.output,
                   t.error::text AS error, t.previous_outcome::text AS previous_outcome, t.created_at, t.completed_at,
                   t.headers::text AS headers, NULL::timestamptz AS expires_at, t.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
            FROM pgtasks.task_archive t
            JOIN pgtasks.topic tp ON tp.id = t.topic_id
            WHERE t.id = :id::bigint
            """);
        flowQueued = sql("""
            SELECT * FROM (
                (SELECT tp.name AS topic, q.task_id AS id, q.identifier, q.state::text AS state, false AS finished,
                        q.attempt, q.run_at, q.priority, q.node_id, q.failures, q.first_failed_at,
                        q.reference, q.parent_id, q.root_id, q.payload, q.payload_type, NULL::text AS output,
                        q.error::text AS error, NULL::text AS previous_outcome, q.created_at, NULL::timestamptz AS completed_at,
                        q.headers::text AS headers, q.expires_at, q.group_key,
                   q.progress, q.progress_message, q.progress_at, q.cancel_requested_at
                 FROM pgtasks.queue q
                 JOIN pgtasks.topic tp ON tp.id = q.topic_id
                 WHERE q.task_id = :root::bigint)
                UNION ALL
                (SELECT tp.name AS topic, q.task_id AS id, q.identifier, q.state::text AS state, false AS finished,
                        q.attempt, q.run_at, q.priority, q.node_id, q.failures, q.first_failed_at,
                        q.reference, q.parent_id, q.root_id, q.payload, q.payload_type, NULL::text AS output,
                        q.error::text AS error, NULL::text AS previous_outcome, q.created_at, NULL::timestamptz AS completed_at,
                        q.headers::text AS headers, q.expires_at, q.group_key,
                   q.progress, q.progress_message, q.progress_at, q.cancel_requested_at
                 FROM pgtasks.queue q
                 JOIN pgtasks.topic tp ON tp.id = q.topic_id
                 WHERE q.root_id = :root::bigint AND q.task_id <> :root::bigint
                 ORDER BY q.task_id
                 LIMIT :limit::integer)
            ) f
            ORDER BY f.id
            LIMIT :limit::integer
            """);
        flowHistory = sql("""
            SELECT * FROM (
                (SELECT tp.name AS topic, t.id, t.identifier, t.outcome::text AS state, true AS finished,
                        t.attempts AS attempt, NULL::timestamptz AS run_at, 0 AS priority, NULL::integer AS node_id,
                        0 AS failures, NULL::timestamptz AS first_failed_at,
                        t.reference, t.parent_id, t.root_id, t.payload, t.payload_type, t.output,
                        t.error::text AS error, t.previous_outcome::text AS previous_outcome, t.created_at, t.completed_at,
                        t.headers::text AS headers, NULL::timestamptz AS expires_at, t.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
                 FROM pgtasks.task t
                 JOIN pgtasks.topic tp ON tp.id = t.topic_id
                 WHERE t.id = :root::bigint)
                UNION ALL
                (SELECT tp.name AS topic, t.id, t.identifier, t.outcome::text AS state, true AS finished,
                        t.attempts AS attempt, NULL::timestamptz AS run_at, 0 AS priority, NULL::integer AS node_id,
                        0 AS failures, NULL::timestamptz AS first_failed_at,
                        t.reference, t.parent_id, t.root_id, t.payload, t.payload_type, t.output,
                        t.error::text AS error, t.previous_outcome::text AS previous_outcome, t.created_at, t.completed_at,
                        t.headers::text AS headers, NULL::timestamptz AS expires_at, t.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
                 FROM pgtasks.task t
                 JOIN pgtasks.topic tp ON tp.id = t.topic_id
                 WHERE t.root_id = :root::bigint AND t.id <> :root::bigint
                 ORDER BY t.id
                 LIMIT :limit::integer)
            ) f
            ORDER BY f.id
            LIMIT :limit::integer
            """);
        flowArchive = sql("""
            SELECT * FROM (
                (SELECT tp.name AS topic, t.id, t.identifier, t.outcome::text AS state, true AS finished,
                        t.attempts AS attempt, NULL::timestamptz AS run_at, 0 AS priority, NULL::integer AS node_id,
                        0 AS failures, NULL::timestamptz AS first_failed_at,
                        t.reference, t.parent_id, t.root_id, t.payload, t.payload_type, t.output,
                        t.error::text AS error, t.previous_outcome::text AS previous_outcome, t.created_at, t.completed_at,
                        t.headers::text AS headers, NULL::timestamptz AS expires_at, t.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
                 FROM pgtasks.task_archive t
                 JOIN pgtasks.topic tp ON tp.id = t.topic_id
                 WHERE t.id = :root::bigint)
                UNION ALL
                (SELECT tp.name AS topic, t.id, t.identifier, t.outcome::text AS state, true AS finished,
                        t.attempts AS attempt, NULL::timestamptz AS run_at, 0 AS priority, NULL::integer AS node_id,
                        0 AS failures, NULL::timestamptz AS first_failed_at,
                        t.reference, t.parent_id, t.root_id, t.payload, t.payload_type, t.output,
                        t.error::text AS error, t.previous_outcome::text AS previous_outcome, t.created_at, t.completed_at,
                        t.headers::text AS headers, NULL::timestamptz AS expires_at, t.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
                 FROM pgtasks.task_archive t
                 JOIN pgtasks.topic tp ON tp.id = t.topic_id
                 WHERE t.root_id = :root::bigint AND t.id <> :root::bigint
                 ORDER BY t.id
                 LIMIT :limit::integer)
            ) f
            ORDER BY f.id
            LIMIT :limit::integer
            """);

        // Dead letters are few, so queue_dead_letter_idx keeps these to the topic's dead letters, with zero join to task.
        deadLetters = sql("""
            SELECT tp.name AS topic, q.task_id AS id, q.identifier, q.state::text AS state, false AS finished,
                   q.attempt, q.run_at, q.priority, q.node_id, q.failures, q.first_failed_at,
                   q.reference, q.parent_id, q.root_id, q.payload, q.payload_type, NULL::text AS output,
                   q.error::text AS error, NULL::text AS previous_outcome, q.created_at, NULL::timestamptz AS completed_at,
                   q.headers::text AS headers, q.expires_at, q.group_key,
                   q.progress, q.progress_message, q.progress_at, q.cancel_requested_at
            FROM pgtasks.queue q
            JOIN pgtasks.topic tp ON tp.id = q.topic_id
            WHERE q.topic_id = :topic::integer AND q.state = 'dead_letter' AND q.task_id > :after::bigint
              AND (:all::boolean OR q.task_id = ANY (:ids::bigint[]))
              AND (:identifier::text IS NULL OR q.identifier = :identifier::text)
              AND (:reference::text IS NULL OR q.reference = :reference::text)
              AND (:group::text IS NULL OR q.group_key = :group::text)
              AND (:header::text IS NULL OR q.headers @> jsonb_build_object(:header::text, :header_value::text))
              AND (:created_from::timestamptz IS NULL OR q.created_at >= :created_from::timestamptz)
              AND (:created_until::timestamptz IS NULL OR q.created_at < :created_until::timestamptz)
              AND (:error::text IS NULL OR coalesce(q.error->>'type', q.error->>'message', 'unknown') = :error::text)
              AND (:failed_from::timestamptz IS NULL OR q.first_failed_at >= :failed_from::timestamptz)
              AND (:failed_until::timestamptz IS NULL OR q.first_failed_at < :failed_until::timestamptz)
            ORDER BY q.task_id
            LIMIT :limit::integer
            """);
        String pickDeadLetters = """
            WITH picked AS MATERIALIZED (
                SELECT o.ctid AS row FROM pgtasks.queue o
                WHERE o.topic_id = :topic::integer AND o.state = 'dead_letter' AND o.task_id > :after::bigint
                  AND (:all::boolean OR o.task_id = ANY (:ids::bigint[]))
                  AND (:identifier::text IS NULL OR o.identifier = :identifier::text)
                  AND (:reference::text IS NULL OR o.reference = :reference::text)
                  AND (:group::text IS NULL OR o.group_key = :group::text)
                  AND (:header::text IS NULL OR o.headers @> jsonb_build_object(:header::text, :header_value::text))
                  AND (:created_from::timestamptz IS NULL OR o.created_at >= :created_from::timestamptz)
                  AND (:created_until::timestamptz IS NULL OR o.created_at < :created_until::timestamptz)
                  AND (:error::text IS NULL OR coalesce(o.error->>'type', o.error->>'message', 'unknown') = :error::text)
                  AND (:failed_from::timestamptz IS NULL OR o.first_failed_at >= :failed_from::timestamptz)
                  AND (:failed_until::timestamptz IS NULL OR o.first_failed_at < :failed_until::timestamptz)
                ORDER BY o.task_id
                LIMIT :limit::integer
                FOR UPDATE OF o SKIP LOCKED
            )""";
        revive = sql(pickDeadLetters + """
            UPDATE pgtasks.queue q
            SET state = 'ready', attempt = 0, run_at = NULL, failures = 0, first_failed_at = NULL, expiries = 0, cancel_requested_at = NULL
            WHERE q.ctid = ANY (ARRAY(SELECT row FROM picked))
            RETURNING q.task_id
            """);
        // One dead letter by id: waits for its row lock, then re-checks the state, so a task that
        // left the dead letters meanwhile is left alone. The update trigger wakes the topic's workers.
        reviveWithPayload = sql("""
            UPDATE pgtasks.queue q
            SET state = 'ready', attempt = 0, run_at = NULL, failures = 0, first_failed_at = NULL, expiries = 0, cancel_requested_at = NULL,
                payload = :payload::text, payload_type = :payload_type::text
            WHERE q.task_id = :id::bigint AND q.topic_id = :topic::integer AND q.state = 'dead_letter'
            """);
        discard = sql(pickDeadLetters + """
            , gone AS (
                DELETE FROM pgtasks.queue q
                WHERE q.ctid = ANY (ARRAY(SELECT row FROM picked))
                RETURNING q.*
            ),
            archived AS (
                INSERT INTO pgtasks.task (
                    id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id, group_key,
                    headers, created_at, outcome, output, error, attempts, completed_at
                )
                SELECT g.task_id, g.topic_id, g.identifier, g.reference, g.payload, g.payload_type, g.parent_id, g.root_id, g.group_key,
                       g.headers, g.created_at, 'failed'::pgtasks.task_outcome, NULL, g.error, g.attempt, now()
                FROM gone g
                JOIN pgtasks.topic tp ON tp.id = g.topic_id
                WHERE coalesce(tp.retention->>'failed', '') <> 'PT0S'
            )
            SELECT tp.name AS topic, g.task_id AS id, g.identifier, 'failed' AS state, true AS finished,
                   g.attempt, NULL::timestamptz AS run_at, g.priority, NULL::integer AS node_id,
                   0 AS failures, NULL::timestamptz AS first_failed_at,
                   g.reference, g.parent_id, g.root_id, g.payload, g.payload_type, NULL::text AS output,
                   g.error::text AS error, NULL::text AS previous_outcome, g.created_at, now() AS completed_at,
                   g.headers::text AS headers, NULL::timestamptz AS expires_at, g.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
            FROM gone g
            JOIN pgtasks.topic tp ON tp.id = g.topic_id
            ORDER BY g.task_id
            """);

        // Pure queue search/actions: every filter lives directly on pgtasks.queue (zero join to task).
        String candidates = """
            o.ctid = ANY (ARRAY(
                SELECT c.ctid FROM pgtasks.queue c
                WHERE c.topic_id = :topic::integer AND c.task_id + 0 > :after::bigint
                  AND (:all::boolean OR c.task_id = ANY (:ids::bigint[]))
                  AND (:identifier::text IS NULL OR c.identifier = :identifier::text)
                  AND (:reference::text IS NULL OR c.reference = :reference::text)
                  AND (:group::text IS NULL OR c.group_key = :group::text)
                  AND (:any_state::boolean OR c.state::text = ANY (:states::text[]))
                  AND (:header::text IS NULL OR c.headers @> jsonb_build_object(:header::text, :header_value::text))
                  AND (:created_from::timestamptz IS NULL OR c.created_at >= :created_from::timestamptz)
                  AND (:created_until::timestamptz IS NULL OR c.created_at < :created_until::timestamptz)
                  AND (:error::text IS NULL OR coalesce(c.error->>'type', c.error->>'message', 'unknown') = :error::text)
                  AND (:failed_from::timestamptz IS NULL OR c.first_failed_at >= :failed_from::timestamptz)
                  AND (:failed_until::timestamptz IS NULL OR c.first_failed_at < :failed_until::timestamptz)))
              AND o.task_id + 0 > :after::bigint
              AND (:any_state::boolean OR o.state::text = ANY (:states::text[]))
            """;
        searchTasks = sql("""
            SELECT (SELECT name FROM pgtasks.topic WHERE id = :topic::integer) AS topic, o.task_id AS id, o.identifier,
                   o.state::text AS state, false AS finished, o.attempt, o.run_at, o.priority, o.node_id,
                   o.failures, o.first_failed_at, o.reference, o.parent_id, o.root_id, o.payload, o.payload_type,
                   NULL::text AS output, o.error::text AS error, NULL::text AS previous_outcome, o.created_at,
                   NULL::timestamptz AS completed_at, o.headers::text AS headers, o.expires_at, o.group_key,
                   o.progress, o.progress_message, o.progress_at, o.cancel_requested_at
            FROM pgtasks.queue o
            WHERE
            """ + candidates + """
            ORDER BY o.task_id + 0
            LIMIT :limit::integer
            """);
        makeReady = sql("""
            WITH picked AS MATERIALIZED (
                SELECT o.ctid AS row FROM pgtasks.queue o
                WHERE
            """ + candidates + """
                ORDER BY o.task_id + 0
                LIMIT :limit::integer
                FOR UPDATE OF o SKIP LOCKED
            )
            UPDATE pgtasks.queue q
            SET state = 'ready', run_at = NULL
            WHERE q.ctid = ANY (ARRAY(SELECT row FROM picked))
            RETURNING q.task_id
            """);
        requestCancel = sql("""
            WITH picked AS MATERIALIZED (
                SELECT o.ctid AS row FROM pgtasks.queue o
                WHERE
            """ + candidates + """
                  AND o.state::text = 'active'
                ORDER BY o.task_id + 0
                LIMIT :limit::integer
                FOR UPDATE OF o SKIP LOCKED
            )
            UPDATE pgtasks.queue q
            SET cancel_requested_at = coalesce(q.cancel_requested_at, now())
            WHERE q.ctid = ANY (ARRAY(SELECT row FROM picked))
            RETURNING q.task_id
            """);
        cancelRequests = sql("""
            SELECT q.task_id FROM pgtasks.queue q
            WHERE q.node_id = :node::integer AND q.cancel_requested_at IS NOT NULL AND q.state = 'active'
            """);
        // Skips rows other transactions hold, such as their completion: they are about to leave
        // the active state, and waiting for them could deadlock with a completion that takes the
        // same rows in another order. A report skipped is only lost; a later one replaces it.
        recordProgress = sql("""
            WITH d AS (
                SELECT * FROM unnest(:ids::bigint[], :claims::integer[], :fractions::double precision[], :messages::text[])
                    AS d(task_id, claim, fraction, message)
            ),
            picked AS MATERIALIZED (
                SELECT q.ctid AS row, d.fraction, d.message
                FROM pgtasks.queue q
                CROSS JOIN LATERAL (SELECT d.fraction, d.message, d.claim FROM d WHERE d.task_id = q.task_id LIMIT 1) d
                WHERE q.task_id = ANY (:ids::bigint[])
                  AND q.node_id = :node::integer
                  AND q.state = 'active'
                  AND q.claims = d.claim
                ORDER BY q.task_id
                FOR UPDATE OF q SKIP LOCKED
            )
            UPDATE pgtasks.queue q
            SET progress = (SELECT p.fraction FROM picked p WHERE p.row = q.ctid),
                progress_message = (SELECT p.message FROM picked p WHERE p.row = q.ctid),
                progress_at = now()
            WHERE q.ctid = ANY (ARRAY(SELECT row FROM picked))
            RETURNING q.task_id
            """);
        cancel = sql("""
            WITH picked AS MATERIALIZED (
                SELECT o.ctid AS row FROM pgtasks.queue o
                WHERE
            """ + candidates + """
                  AND o.state::text <> 'active'
                ORDER BY o.task_id + 0
                LIMIT :limit::integer
                FOR UPDATE OF o SKIP LOCKED
            ),
            gone AS (
                DELETE FROM pgtasks.queue q
                WHERE q.ctid = ANY (ARRAY(SELECT row FROM picked))
                RETURNING q.*
            ),
            archived AS (
                INSERT INTO pgtasks.task (
                    id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id, group_key,
                    headers, created_at, outcome, output, error, attempts, completed_at
                )
                SELECT g.task_id, g.topic_id, g.identifier, g.reference, g.payload, g.payload_type, g.parent_id, g.root_id, g.group_key,
                       g.headers, g.created_at, 'cancelled'::pgtasks.task_outcome, NULL, g.error, g.attempt, now()
                FROM gone g
                JOIN pgtasks.topic tp ON tp.id = g.topic_id
                WHERE coalesce(tp.retention->>'cancelled', '') <> 'PT0S'
            )
            SELECT tp.name AS topic, g.task_id AS id, g.identifier, 'cancelled' AS state, true AS finished,
                   g.attempt, NULL::timestamptz AS run_at, g.priority, NULL::integer AS node_id,
                   0 AS failures, NULL::timestamptz AS first_failed_at,
                   g.reference, g.parent_id, g.root_id, g.payload, g.payload_type, NULL::text AS output,
                   g.error::text AS error, NULL::text AS previous_outcome, g.created_at, now() AS completed_at,
                   g.headers::text AS headers, NULL::timestamptz AS expires_at, g.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
            FROM gone g
            JOIN pgtasks.topic tp ON tp.id = g.topic_id
            ORDER BY g.task_id
            """);

        deleteDeadNodes = sql("""
            DELETE FROM pgtasks.node n
            WHERE n.heartbeat_at < now() - :dead::bigint * interval '1 millisecond'
              AND NOT EXISTS (SELECT 1 FROM pgtasks.queue q WHERE q.node_id = n.id AND q.state = 'active')
            """);
        deregisterNode = sql("""
            DELETE FROM pgtasks.node n
            WHERE n.id = :id::integer
              AND NOT EXISTS (SELECT 1 FROM pgtasks.queue q WHERE q.node_id = n.id AND q.state = 'active')
            """);
        listNodes = sql("""
            SELECT n.id, n.name, n.version, n.started_at, n.heartbeat_at,
                   coalesce((SELECT array_agg(l.name ORDER BY l.name) FROM pgtasks.lease l
                             WHERE l.node_id = n.id AND l.expires_at >= now()), '{}') AS leases
            FROM pgtasks.node n
            ORDER BY n.id
            """);
        notifyReady = sql("SELECT pg_notify('" + schema + "_ready', t::text) FROM unnest(:topics::integer[]) AS t");
        notifyChannel = sql("SELECT pg_notify(:channel::text, :payload::text)");
        countQueue = sql("""
            SELECT count(*) FILTER (WHERE state = 'scheduled'),
                   count(*) FILTER (WHERE state = 'retrying'),
                   count(*) FILTER (WHERE state = 'ready'),
                   count(*) FILTER (WHERE state = 'active'),
                   count(*) FILTER (WHERE state = 'suspended'),
                   count(*) FILTER (WHERE state = 'dead_letter'),
                   count(*) FILTER (WHERE state IN ('scheduled', 'retrying') AND run_at <= clock_timestamp()),
                   min(run_at),
                   min(created_at) FILTER (WHERE state = 'ready') AS oldest_ready_at,
                   count(*) FILTER (WHERE failures > 0) AS failing,
                   min(first_failed_at) AS oldest_failing_at
            FROM pgtasks.queue
            WHERE topic_id = :topic::integer
            """);
        // Matches both unpartitioned PK (id) and partitioned PK (completed_at, id).
        purge = sql("""
            WITH doomed AS MATERIALIZED (
                SELECT d.id, d.completed_at FROM pgtasks.task d
                WHERE d.topic_id = :topic::integer AND d.outcome = :outcome::pgtasks.task_outcome AND d.completed_at < :before::timestamptz
                ORDER BY d.completed_at
                LIMIT :limit::integer
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM pgtasks.task t
            USING doomed
            WHERE t.id = ANY (ARRAY(SELECT id FROM doomed))
              AND t.completed_at = doomed.completed_at
              AND t.id = doomed.id
            """);
        purgeAll = sql("""
            WITH doomed AS MATERIALIZED (
                SELECT d.id, d.completed_at FROM pgtasks.task d
                WHERE d.topic_id = :topic::integer
                LIMIT :limit::integer
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM pgtasks.task t
            USING doomed
            WHERE t.id = ANY (ARRAY(SELECT id FROM doomed))
              AND t.completed_at = doomed.completed_at
              AND t.id = doomed.id
            """);
        purgeAllArchive = sql("""
            WITH doomed AS MATERIALIZED (
                SELECT d.id FROM pgtasks.task_archive d
                WHERE d.topic_id = :topic::integer
                LIMIT :limit::integer
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM pgtasks.task_archive t
            WHERE t.id = ANY (ARRAY(SELECT id FROM doomed))
            """);
        lockTopic = sql("SELECT name, " + guard + " FROM pgtasks.topic WHERE id = :topic::integer FOR UPDATE");
        topicHasTasks = sql("""
            SELECT EXISTS (SELECT 1 FROM pgtasks.queue WHERE topic_id = :topic::integer)
                OR EXISTS (SELECT 1 FROM pgtasks.task WHERE topic_id = :topic::integer)
                OR EXISTS (SELECT 1 FROM pgtasks.task_archive WHERE topic_id = :topic::integer)
            """);
        deleteTopic = sql("""
            WITH counts AS (DELETE FROM pgtasks.topic_count WHERE topic_id = :topic::integer)
            DELETE FROM pgtasks.topic WHERE id = :topic::integer
            """);
        setRetention = sql("""
            UPDATE pgtasks.topic
            SET retention = jsonb_object(:outcomes::text[], :durations::text[])
            WHERE id = :topic::integer
              AND retention IS DISTINCT FROM jsonb_object(:outcomes::text[], :durations::text[])
            """);
        retention = sql("""
            SELECT t.id, r.key, r.value
            FROM pgtasks.topic t
            CROSS JOIN LATERAL jsonb_each_text(t.retention) AS r
            ORDER BY t.id
            """);
        setLastOutputRetention = sql("""
            UPDATE pgtasks.topic
            SET last_output_retention = :retention::bigint * interval '1 millisecond'
            WHERE id = :topic::integer
              AND last_output_retention IS DISTINCT FROM (:retention::bigint * interval '1 millisecond')
            """);
        lastOutputRetention = sql("""
            SELECT id, (EXTRACT(EPOCH FROM last_output_retention) * 1000)::bigint
            FROM pgtasks.topic
            WHERE last_output_retention IS NOT NULL
            ORDER BY id
            """);
        purgeIdentifierState = sql("""
            WITH doomed AS (
                SELECT topic_id, identifier
                FROM pgtasks.identifier_state
                WHERE topic_id = :topic::integer AND updated_at < :before::timestamptz
                ORDER BY updated_at
                LIMIT :limit::integer
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM pgtasks.identifier_state s
            USING doomed
            WHERE s.topic_id = doomed.topic_id AND s.identifier = doomed.identifier
            """);
        snapshot = sql("""
            INSERT INTO pgtasks.topic_count (topic_id, taken_at, scheduled, retrying, ready, active, suspended, dead_letters, due, next_run_at,
                                           oldest_ready_at, failing, oldest_failing_at)
            SELECT t.id, now(),
                   count(q.task_id) FILTER (WHERE q.state = 'scheduled'),
                   count(q.task_id) FILTER (WHERE q.state = 'retrying'),
                   count(q.task_id) FILTER (WHERE q.state = 'ready'),
                   count(q.task_id) FILTER (WHERE q.state = 'active'),
                   count(q.task_id) FILTER (WHERE q.state = 'suspended'),
                   count(q.task_id) FILTER (WHERE q.state = 'dead_letter'),
                   count(q.task_id) FILTER (WHERE q.state IN ('scheduled', 'retrying') AND q.run_at <= now()),
                   min(q.run_at),
                   min(q.created_at) FILTER (WHERE q.state = 'ready'),
                   count(q.task_id) FILTER (WHERE q.failures > 0),
                   min(q.first_failed_at)
            FROM pgtasks.topic t
            LEFT JOIN pgtasks.queue q ON q.topic_id = t.id
            GROUP BY t.id
            ON CONFLICT (topic_id) DO UPDATE SET taken_at = excluded.taken_at, scheduled = excluded.scheduled, retrying = excluded.retrying,
                ready = excluded.ready, active = excluded.active, suspended = excluded.suspended, dead_letters = excluded.dead_letters,
                due = excluded.due, next_run_at = excluded.next_run_at, oldest_ready_at = excluded.oldest_ready_at,
                failing = excluded.failing, oldest_failing_at = excluded.oldest_failing_at
            """);
        lead = sql("""
            INSERT INTO pgtasks.lease AS l (name, node_id, acquired_at, expires_at)
            SELECT :name, :node::integer, now(), now() + :term::bigint * interval '1 millisecond'
            FROM (SELECT %s) AS guard
            ON CONFLICT (name) DO UPDATE
            SET node_id = excluded.node_id,
                acquired_at = CASE WHEN l.node_id = excluded.node_id THEN l.acquired_at ELSE excluded.acquired_at END,
                expires_at = excluded.expires_at
            WHERE l.node_id = excluded.node_id OR l.expires_at < now()
            RETURNING l.expires_at
            """.formatted(guard));
        resign = sql("DELETE FROM pgtasks.lease WHERE name = :name AND node_id = :node::integer");
        extensionEntry = sql("""
            SELECT key, value, version, updated_at, expires_at
            FROM pgtasks.extension_data
            WHERE extension = :extension AND key = :key
              AND (expires_at IS NULL OR expires_at > now())
            """);
        extensionEntryForUpdate = sql("""
            SELECT key, value, version, updated_at, expires_at,
                   (expires_at IS NULL OR expires_at > now()) AS live
            FROM pgtasks.extension_data
            WHERE extension = :extension AND key = :key
            FOR UPDATE
            """);
        extensionEntries = sql("""
            SELECT key, value, version, updated_at, expires_at
            FROM pgtasks.extension_data
            WHERE extension = :extension AND key LIKE :pattern AND key > :after
              AND (expires_at IS NULL OR expires_at > now())
            ORDER BY key
            LIMIT :limit::integer
            """);
        putExtensionEntry = guarded("""
            INSERT INTO pgtasks.extension_data AS d (extension, key, value, version, updated_at, expires_at)
            SELECT :extension, :key, :value, nextval('pgtasks.extension_data_version_seq'), now(),
                   CASE WHEN :ttl::bigint IS NULL THEN NULL ELSE now() + :ttl::bigint * interval '1 millisecond' END
            FROM (SELECT %s) AS guard
            ON CONFLICT (extension, key) DO UPDATE
                SET value = excluded.value,
                    version = excluded.version,
                    updated_at = excluded.updated_at,
                    expires_at = excluded.expires_at
            RETURNING key, value, version, updated_at, expires_at
            """, guard);
        insertExtensionEntry = guarded("""
            INSERT INTO pgtasks.extension_data AS d (extension, key, value, version, updated_at, expires_at)
            SELECT :extension, :key, :value, nextval('pgtasks.extension_data_version_seq'), now(),
                   CASE WHEN :ttl::bigint IS NULL THEN NULL ELSE now() + :ttl::bigint * interval '1 millisecond' END
            FROM (SELECT %s) AS guard
            ON CONFLICT (extension, key) DO UPDATE
                SET value = excluded.value,
                    version = excluded.version,
                    updated_at = excluded.updated_at,
                    expires_at = excluded.expires_at
                WHERE d.expires_at IS NOT NULL AND d.expires_at <= now()
            RETURNING key, value, version, updated_at, expires_at
            """, guard);
        updateExtensionEntry = guarded("""
            UPDATE pgtasks.extension_data AS d
            SET value = :value,
                version = nextval('pgtasks.extension_data_version_seq'),
                updated_at = now(),
                expires_at = CASE WHEN :ttl::bigint IS NULL THEN NULL ELSE now() + :ttl::bigint * interval '1 millisecond' END
            FROM (SELECT %s) AS guard
            WHERE d.extension = :extension AND d.key = :key AND d.version = :version::bigint
              AND (d.expires_at IS NULL OR d.expires_at > now())
            RETURNING d.key, d.value, d.version, d.updated_at, d.expires_at
            """, guard);
        deleteExtensionEntry = guarded("""
            DELETE FROM pgtasks.extension_data AS d USING (SELECT %s) AS guard
            WHERE d.extension = :extension AND d.key = :key
              AND (d.expires_at IS NULL OR d.expires_at > now())
            """, guard);
        deleteExtensionEntryAt = guarded("""
            DELETE FROM pgtasks.extension_data AS d USING (SELECT %s) AS guard
            WHERE d.extension = :extension AND d.key = :key AND d.version = :version::bigint
              AND (d.expires_at IS NULL OR d.expires_at > now())
            """, guard);
        purgeExpiredExtensionData = sql("""
            WITH doomed AS (
                SELECT extension, key FROM pgtasks.extension_data
                WHERE expires_at IS NOT NULL AND expires_at <= now()
                ORDER BY expires_at
                LIMIT :limit::integer
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM pgtasks.extension_data d
            USING doomed
            WHERE d.extension = doomed.extension AND d.key = doomed.key
            """);
        snapshots = sql("""
            SELECT tp.name, c.scheduled, c.retrying, c.ready, c.active, c.suspended, c.dead_letters, c.due, c.next_run_at, c.taken_at,
                   c.oldest_ready_at, c.failing, c.oldest_failing_at
            FROM pgtasks.topic_count c
            JOIN pgtasks.topic tp ON tp.id = c.topic_id
            ORDER BY tp.name
            """);
        activeClaims = sql("""
            SELECT topic_id, task_id, attempt, claims, claimed_at
            FROM pgtasks.queue
            WHERE node_id = :node::integer AND state = 'active'
            ORDER BY task_id
            """);
        settledClaims = sql("""
            SELECT topic_id, task_id, attempt, claims, claimed_at
            FROM pgtasks.queue
            WHERE node_id = :node::integer AND state = 'active'
              AND claimed_at <= clock_timestamp() - :age::bigint * interval '1 millisecond'
            ORDER BY task_id
            """);
    }

    @Override
    public void prepare() throws SQLException {
        TaskSchema.prepare(dataSource, mode, schema, history);
        if (mode == SchemaMode.NONE) {
            return;
        }
        try (Connection connection = dataSource.getConnection()) {
            sampleClock(connection);
            analyzeTasksIfStatisticsSayEmpty(connection);
        }
    }

    private void sampleClock(Connection connection) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT clock_timestamp()")) {
            long before = clock.nanos();
            try (ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                clock.sample(requiredInstant(resultSet, "clock_timestamp"), before, clock.nanos());
            }
        }
    }

    /**
     * Repairs statistics on {@code pgtasks.task} (or any child partition if partitioned) when
     * Postgres believes it has pages but zero rows while rows exist.
     */
    private void analyzeTasksIfStatisticsSayEmpty(Connection connection) throws SQLException {
        boolean autoCommit = connection.getAutoCommit();
        Savepoint before = autoCommit ? null : connection.setSavepoint();
        try {
            String relkind = null;
            boolean empty = false;
            try (PreparedStatement statement = connection.prepareStatement(TaskSchema.qualify(TASK_STATISTICS_SAY_EMPTY, schema));
                 ResultSet resultSet = statement.executeQuery()) {
                if (resultSet.next()) {
                    relkind = resultSet.getString(1);
                    empty = resultSet.getBoolean(2);
                }
            }
            if ("p".equals(relkind)) {
                analyzeEmptyPartitions(connection);
            } else if (empty) {
                try (PreparedStatement statement = connection.prepareStatement(TaskSchema.qualify("ANALYZE pgtasks.task", schema))) {
                    statement.execute();
                }
            }
            if (before != null) {
                connection.releaseSavepoint(before);
            }
        } catch (SQLException e) {
            if (before == null) {
                throw e;
            }
            connection.rollback(before);
        }
    }

    private void analyzeEmptyPartitions(Connection connection) throws SQLException {
        List<String> candidates = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(TaskSchema.qualify(EMPTY_TASK_PARTITIONS, schema));
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                candidates.add(resultSet.getString(1));
            }
        }
        for (String partition : candidates) {
            boolean hasRows;
            try (PreparedStatement check = connection.prepareStatement("SELECT EXISTS (SELECT 1 FROM " + partition + ")");
                 ResultSet resultSet = check.executeQuery()) {
                hasRows = resultSet.next() && resultSet.getBoolean(1);
            }
            if (hasRows) {
                try (PreparedStatement analyze = connection.prepareStatement("ANALYZE " + partition)) {
                    analyze.execute();
                }
            }
        }
    }

    private static final String TASK_STATISTICS_SAY_EMPTY = """
        SELECT c.relkind::text,
               CASE WHEN c.relkind <> 'p' AND c.reltuples = 0 AND c.relpages > 0 THEN EXISTS (SELECT 1 FROM pgtasks.task) ELSE false END
        FROM pg_class c
        WHERE c.oid = 'pgtasks.task'::regclass
        """;

    private static final String EMPTY_TASK_PARTITIONS = """
        SELECT format('%I.%I', n.nspname, child.relname)
        FROM pg_inherits i
        JOIN pg_class child ON child.oid = i.inhrelid
        JOIN pg_namespace n ON n.oid = child.relnamespace
        WHERE i.inhparent = 'pgtasks.task'::regclass
          AND child.reltuples = 0
          AND child.relpages > 0
        """;

    @Override
    public InstantSource clock() {
        return clock;
    }

    /** The schema this store uses, for extensions that keep their own tables beside its own. */
    public String schema() {
        return schema;
    }

    /** How this store treats its schema, so an extension knows whether it may create its own tables. */
    public SchemaMode mode() {
        return mode;
    }

    /** The store's DataSource, for extensions that apply their own SQL files to the same database. */
    public DataSource dataSource() {
        return dataSource;
    }

    /** The history layout configured on this store. */
    public PostgresHistory history() {
        return history;
    }

    @Override
    public StoreTransaction begin() throws SQLException {
        return PostgresTransaction.open(dataSource.getConnection(), networkTimeout);
    }

    @Override
    public boolean joinsApplicationTransactions() {
        return true;
    }

    @Override
    public StoreTransaction join(Connection connection) {
        return PostgresTransaction.join(connection);
    }

    private NamedSql sql(String text) {
        return NamedSql.parse(TaskSchema.qualify(text, schema));
    }

    private static String pushSql(Insertion insertion, WakeUp wakeUp, boolean keepRedundantHistory) {
        String quiet = switch (wakeUp) {
            case AT_COMMIT -> "";
            case BY_CALLER -> "\n    CROSS JOIN (SELECT set_config('pgtasks.notify_after_commit', 'on', true)) AS quiet";
        };
        if (insertion == Insertion.APPEND) {
            // Pure queue insert: zero touches to pgtasks.task.
            return """
                WITH input AS MATERIALIZED (
                    SELECT nextval('pgtasks.task_id_seq') AS id, i.*
                    FROM unnest(:identifiers::text[], :payloads::text[], :types::text[], :references::text[],
                                :parents::bigint[], :roots::bigint[], :states::text[], :delays::bigint[],
                                :priorities::integer[], :dedup::text[], :headers::text[], :run_ats::text[],
                                :ttls::bigint[], :expires_ats::text[], :groups::text[])
                        WITH ORDINALITY AS i(identifier, payload, payload_type, reference, parent_id, root_id,
                                             state, delay_ms, priority, dedup_key, headers, run_at, ttl_ms, expires_at, group_key, ord)""" + quiet + """

                ),
                queued AS (
                    INSERT INTO pgtasks.queue (
                        task_id, topic_id, identifier, state, priority, run_at, dedup_key,
                        reference, payload, payload_type, parent_id, root_id, headers, created_at, expires_at, group_key
                    )
                    SELECT id, :topic::integer, identifier,
                           CASE WHEN state = 'scheduled' AND due <= statement_timestamp() THEN 'ready' ELSE state END::pgtasks.queue_state,
                           priority,
                           CASE WHEN state = 'scheduled' AND due > statement_timestamp() THEN due END,
                           dedup_key,
                           reference, payload, payload_type, parent_id, root_id, headers::jsonb, statement_timestamp(),
                           coalesce(expires_at::timestamptz, statement_timestamp() + ttl_ms * interval '1 millisecond'),
                           group_key
                    FROM input
                    CROSS JOIN LATERAL (SELECT coalesce(run_at::timestamptz, statement_timestamp() + delay_ms * interval '1 millisecond') AS due) AS d
                    WHERE state IS NOT NULL
                    ORDER BY ord
                    ON CONFLICT (topic_id, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
                    RETURNING task_id
                )
                SELECT id, false AS redundant, id IN (SELECT task_id FROM queued) AS queued
                FROM input
                ORDER BY ord
                """;
        }

        String inBatchHistory = keepRedundantHistory ? """
            ,
            in_batch_redundant AS (
                INSERT INTO pgtasks.task (
                    id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id, group_key,
                    headers, created_at, outcome, attempts, completed_at
                )
                SELECT i.id, :topic::integer, i.identifier, i.reference, i.payload, i.payload_type, i.parent_id, i.root_id, i.group_key,
                       i.headers::jsonb, statement_timestamp(), 'redundant'::pgtasks.task_outcome, 0, statement_timestamp()
                FROM input i
                JOIN pgtasks.topic tp ON tp.id = :topic::integer
                WHERE i.state IS NULL
                  AND coalesce(tp.retention->>'redundant', '') <> 'PT0S'
                ORDER BY i.ord
            )""" : "";

        String supersededStateFilter = insertion == Insertion.SUPERSEDE
            ? "o.state IN ('ready', 'scheduled', 'retrying')"
            : "o.state <> 'active'";

        String supersededHistory = keepRedundantHistory ? """
            ,
            superseded_history AS (
                INSERT INTO pgtasks.task (
                    id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id, group_key,
                    headers, created_at, outcome, error, attempts, completed_at
                )
                SELECT s.task_id, s.topic_id, s.identifier, s.reference, s.payload, s.payload_type, s.parent_id, s.root_id, s.group_key,
                       s.headers, s.created_at, 'redundant'::pgtasks.task_outcome, s.error, s.attempt, statement_timestamp()
                FROM superseded s
                JOIN pgtasks.topic tp ON tp.id = s.topic_id
                WHERE coalesce(tp.retention->>'redundant', '') <> 'PT0S'
            )""" : "";

        String replaceDone = insertion == Insertion.REPLACE ? """
            ,
            replaced_done_ids AS MATERIALIZED (
                SELECT d.id, d.completed_at FROM pgtasks.task d
                WHERE d.topic_id = (SELECT :topic::integer)
                  AND d.identifier = ANY (ARRAY(SELECT identifier FROM queued))
                  AND d.outcome::text IN ('succeeded', 'filtered', 'failed')
                FOR UPDATE OF d SKIP LOCKED
            ),
            replaced_done AS (
                UPDATE pgtasks.task t
                SET previous_outcome = t.outcome, outcome = 'redundant'
                FROM replaced_done_ids r
                WHERE t.id = ANY (ARRAY(SELECT id FROM replaced_done_ids))
                  AND t.completed_at = r.completed_at
                  AND t.id = r.id
            )""" : "";

        return """
            WITH input AS MATERIALIZED (
                SELECT nextval('pgtasks.task_id_seq') AS id, i.*
                FROM unnest(:identifiers::text[], :payloads::text[], :types::text[], :references::text[],
                            :parents::bigint[], :roots::bigint[], :states::text[], :delays::bigint[],
                            :priorities::integer[], :dedup::text[], :headers::text[], :run_ats::text[],
                            :ttls::bigint[], :expires_ats::text[], :groups::text[])
                    WITH ORDINALITY AS i(identifier, payload, payload_type, reference, parent_id, root_id,
                                         state, delay_ms, priority, dedup_key, headers, run_at, ttl_ms, expires_at, group_key, ord)""" + quiet + """

            ),
            queued AS (
                INSERT INTO pgtasks.queue (
                    task_id, topic_id, identifier, state, priority, run_at, dedup_key,
                    reference, payload, payload_type, parent_id, root_id, headers, created_at, expires_at, group_key
                )
                SELECT id, :topic::integer, identifier,
                       CASE WHEN state = 'scheduled' AND due <= statement_timestamp() THEN 'ready' ELSE state END::pgtasks.queue_state,
                       priority,
                       CASE WHEN state = 'scheduled' AND due > statement_timestamp() THEN due END,
                       dedup_key,
                       reference, payload, payload_type, parent_id, root_id, headers::jsonb, statement_timestamp(),
                       coalesce(expires_at::timestamptz, statement_timestamp() + ttl_ms * interval '1 millisecond'),
                       group_key
                FROM input
                CROSS JOIN LATERAL (SELECT coalesce(run_at::timestamptz, statement_timestamp() + delay_ms * interval '1 millisecond') AS due) AS d
                WHERE state IS NOT NULL
                ORDER BY ord
                ON CONFLICT (topic_id, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
                RETURNING task_id, identifier
            )""" + inBatchHistory + """
            ,
            superseded AS (
                DELETE FROM pgtasks.queue q
                WHERE q.topic_id = :topic::integer
                  AND q.identifier = ANY (ARRAY(SELECT identifier FROM queued))
                  AND q.task_id = ANY (ARRAY(
                    SELECT o.task_id FROM pgtasks.queue o
                    WHERE o.topic_id = :topic::integer
                      AND o.identifier = ANY (ARRAY(SELECT identifier FROM queued))
                      AND (""" + supersededStateFilter + """
                    )
                    FOR UPDATE OF o SKIP LOCKED))
                RETURNING q.*
            )""" + supersededHistory + replaceDone + """

            SELECT id, state IS NULL AS redundant, id IN (SELECT task_id FROM queued) AS queued
            FROM input
            ORDER BY ord
            """;
    }

    private static String updateWaitingSql(WakeUp wakeUp) {
        String quiet = switch (wakeUp) {
            case AT_COMMIT -> "";
            case BY_CALLER -> "\n    CROSS JOIN (SELECT set_config('pgtasks.notify_after_commit', 'on', true)) AS quiet";
        };
        return """
            WITH d AS MATERIALIZED (
                SELECT * FROM unnest(
                    :ids::bigint[], :identifiers::text[], :states::text[], :delays::bigint[],
                    :run_ats::text[], :priorities::integer[], :payloads::text[], :types::text[],
                    :references::text[], :headers::text[], :ttls::bigint[], :expires_ats::text[], :groups::text[]
                ) AS d(task_id, identifier, state, delay_ms, run_at, priority, payload, payload_type, reference, headers, ttl_ms, expires_at,
                       group_key)""" + quiet + """

            )
            UPDATE pgtasks.queue q
            SET state = CASE WHEN d.state = 'scheduled' AND due.at <= statement_timestamp() THEN 'ready' ELSE d.state END::pgtasks.queue_state,
                run_at = CASE WHEN d.state = 'scheduled' AND due.at > statement_timestamp() THEN due.at END,
                priority = d.priority,
                failures = 0,
                first_failed_at = NULL,
                payload = d.payload,
                payload_type = d.payload_type,
                reference = d.reference,
                headers = d.headers::jsonb,
                group_key = d.group_key,
                expires_at = coalesce(d.expires_at::timestamptz, statement_timestamp() + d.ttl_ms * interval '1 millisecond')
            FROM d
            CROSS JOIN LATERAL (SELECT coalesce(d.run_at::timestamptz, statement_timestamp() + d.delay_ms * interval '1 millisecond') AS at) AS due
            WHERE q.task_id = ANY (:ids::bigint[])
              AND q.task_id = d.task_id
              AND q.topic_id = :topic::integer
              AND q.identifier = d.identifier
              AND q.state IN ('ready', 'scheduled', 'retrying')
            RETURNING q.task_id
            """;
    }

    private static String finishSql(boolean keepLastOutput) {
        String savedState = keepLastOutput ? """
            ,
            saved_state AS (
                INSERT INTO pgtasks.identifier_state (topic_id, identifier, last_output, updated_at)
                SELECT DISTINCT ON (done.identifier) :topic::integer, done.identifier, done.output, now()
                FROM done
                WHERE done.outcome = 'succeeded' AND done.output IS NOT NULL
                ORDER BY done.identifier, done.task_id DESC
                ON CONFLICT (topic_id, identifier) DO UPDATE
                SET last_output = excluded.last_output, updated_at = excluded.updated_at
            )""" : "";
        return """
            WITH d AS (
                SELECT * FROM unnest(:ids::bigint[], :claims::integer[], :outcomes::text[], :outputs::text[], :keep_history::boolean[])
                    AS d(task_id, claim, outcome, output, keep_history)
            ),
            done AS (
                DELETE FROM pgtasks.queue q
                USING d
                WHERE q.task_id = ANY (:ids::bigint[])
                  AND q.task_id = d.task_id
                  AND q.claims = d.claim
                  AND q.node_id = :node::integer
                  AND q.topic_id = :topic::integer
                  AND q.state = 'active'
                RETURNING q.task_id, q.topic_id, q.identifier, q.reference, q.payload, q.payload_type,
                          q.parent_id, q.root_id, q.group_key, q.headers, q.error, q.created_at, q.attempt,
                          d.outcome, d.output, d.keep_history
            ),
            archived AS (
                INSERT INTO pgtasks.task (
                    id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id, group_key,
                    headers, created_at, outcome, output, error, attempts, completed_at
                )
                SELECT task_id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id, group_key,
                       headers, created_at, outcome::pgtasks.task_outcome, output, error, attempt, now()
                FROM done
                WHERE keep_history
            )""" + savedState + """

            SELECT task_id FROM done
            """;
    }

    /** The per-identifier condition on a candidate {@code c} under an ordering, or "" for FIFO. */
    private static String blockedCondition(Ordering ordering) {
        String blocking = switch (ordering) {
            case FIFO -> null;
            case SINGULAR_BY_IDENTIFIER -> "'ready', 'retrying'";
            case SINGULAR_BY_IDENTIFIER_ON_FAILURE -> "'ready', 'retrying', 'dead_letter'";
            case SINGULAR_BY_IDENTIFIER_UNTIL_SUCCESS -> "'ready', 'retrying', 'dead_letter', 'suspended', 'scheduled'";
        };
        // Deadlines are compared with the statement's start, one instant for every row: by
        // clock_timestamp(), read again for each row, an earlier task of an identifier could be
        // picked while still live and then, its deadline passed meanwhile, stop holding back a
        // later one, and the claim would take both.
        return blocking == null ? "" : """
                  AND NOT EXISTS (
                      SELECT 1 FROM pgtasks.queue b
                      WHERE b.topic_id = c.topic_id
                        AND b.identifier = c.identifier
                        AND b.task_id <> c.task_id
                        AND CASE WHEN b.state = 'active' THEN true
                                 WHEN b.task_id < c.task_id AND (b.expires_at IS NULL OR b.expires_at > statement_timestamp()) THEN b.state IN (%s)
                                 ELSE false END
                      OFFSET 0)
            """.formatted(blocking);
    }

    /** Updates the picked rows to active for the node, and returns them as a claim reads them, in {@code order}. */
    private static String claimPicked(boolean includePreviousOutput, String lead, String from, String order) {
        String previousColumn = includePreviousOutput ? ",\n                   s.last_output AS previous_output" : "";
        String previousJoin = includePreviousOutput
            ? "\n                LEFT JOIN pgtasks.identifier_state s ON s.topic_id = :topic::integer AND s.identifier = c.identifier"
            : "";
        return """
            claimed AS (
                UPDATE pgtasks.queue q
                SET state = 'active', node_id = :node::integer, attempt = q.attempt + 1, claims = q.claims + 1, claimed_at = clock_timestamp(),
                    expires_at = NULL, progress = NULL, progress_message = NULL, progress_at = NULL
                WHERE q.ctid = ANY (ARRAY(SELECT row FROM picked))
                RETURNING q.task_id, q.identifier, q.attempt, q.claims, q.priority, q.claimed_at, q.failures, q.first_failed_at,
                          q.payload, q.payload_type, q.reference, q.parent_id, q.root_id, q.created_at, q.headers::text AS headers,
                          q.group_key, q.cancel_requested_at IS NOT NULL AS cancel_requested
            )
            SELECT\s""" + lead + """
            c.task_id, c.identifier, c.attempt, c.claims, c.priority, c.claimed_at, c.failures, c.first_failed_at,
                   c.payload, c.payload_type, c.reference, c.parent_id, c.root_id, c.created_at, c.headers, p.expires_at,
                   c.group_key, c.cancel_requested""" + previousColumn + """

            FROM\s""" + from.formatted("""
                claimed c
                JOIN picked p ON p.task_id = c.task_id""" + previousJoin) + """

            ORDER BY\s""" + order + "\n";
    }

    /**
     * A claim while the topic has no grouped ready task: the highest priority first, then the
     * lowest id, from queue_ready_idx alone. It also reports whether a grouped task is ready, in a
     * row of its own with no task; then it claims nothing, and the claim is made fairly instead.
     */
    private static String pollSql(Ordering ordering, boolean includePreviousOutput) {
        return """
            WITH grouped AS MATERIALIZED (
                SELECT EXISTS (SELECT 1 FROM pgtasks.queue g
                               WHERE g.topic_id = :topic::integer AND g.state = 'ready' AND g.group_key IS NOT NULL) AS ready
            ),
            picked AS MATERIALIZED (
                SELECT c.ctid AS row, c.task_id, c.expires_at
                FROM pgtasks.queue c
                WHERE c.topic_id = :topic::integer
                  AND c.state = 'ready'
                  AND c.group_key IS NULL
                  AND (c.expires_at IS NULL OR c.expires_at > statement_timestamp())
                  AND NOT EXISTS (SELECT 1 FROM pgtasks.topic p WHERE p.id = :topic::integer AND p.paused_at IS NOT NULL)
                  AND NOT (SELECT ready FROM grouped)
            """ + blockedCondition(ordering) + """
                ORDER BY c.priority DESC, c.task_id
                LIMIT :limit::integer
                FOR UPDATE OF c SKIP LOCKED
            ),
            """ + claimPicked(includePreviousOutput, "grouped.ready,", "grouped LEFT JOIN (%s) ON true", "c.priority DESC, c.task_id");
    }

    /**
     * A fair claim's first step: which groups to take from, as {@link TaskStore#claim} describes.
     * Walks the topic's grouped ready tasks one group at a time, from the cursor round to it again,
     * with one descent of queue_group_ready_idx per group, however many tasks each has. Under a cap
     * a group is taken only if it has room and no other claim holds it: the claim locks it until
     * it commits, so two claims never count the same group's room. The fair claim itself runs as
     * a separate statement, whose snapshot comes after these locks, so it counts the active tasks
     * of every claim that held a group before. The walk's last row, if not visited, is where it
     * stopped: the groups after it went unvisited.
     */
    private static String groupWalkSql() {
        String next = """
            (SELECT x.key, x.wrapped FROM (
                (SELECT q.group_key AS key, %1$s AS wrapped FROM pgtasks.queue q
                 WHERE q.topic_id = :topic::integer AND q.state = 'ready' AND q.group_key IS NOT NULL AND q.group_key > %2$s
                 ORDER BY q.group_key
                 LIMIT 1)
                UNION ALL
                (SELECT q.group_key, true FROM pgtasks.queue q
                 WHERE %3$s AND q.topic_id = :topic::integer AND q.state = 'ready' AND q.group_key IS NOT NULL
                 ORDER BY q.group_key
                 LIMIT 1)
             ) x
             WHERE NOT x.wrapped OR :after::text IS NULL OR x.key <= :after::text COLLATE "C"
             LIMIT 1)""";
        String eligible = """
            (SELECT CASE WHEN NOT %1$s THEN false
                         WHEN :cap::integer = 0 THEN true
                         WHEN (SELECT count(*) FROM (SELECT 1 FROM pgtasks.queue a
                                                     WHERE a.topic_id = :topic::integer AND a.group_key = s.key AND a.state = 'active'
                                                     LIMIT :cap::integer) AS a) >= :cap::integer THEN false
                         ELSE pg_try_advisory_xact_lock(:topic::integer, hashtext(s.key)) END AS ok)""";
        return """
            WITH RECURSIVE shared AS MATERIALIZED (
                SELECT EXISTS (SELECT 1 FROM pgtasks.queue u
                               WHERE u.topic_id = :topic::integer AND u.state = 'ready' AND u.group_key IS NULL) AS ready
            ),
            slots AS MATERIALIZED (
                SELECT greatest(1, :limit::integer - ready::integer) AS groups FROM shared
            ),
            walk (step, key, wrapped, visits, taken, visited, ok) AS (
                SELECT 1, s.key, s.wrapped, 1, e.ok::integer, true, e.ok
                FROM\s""" + next.formatted("false", ":after::text COLLATE \"C\"", "true") + """
             AS s
                CROSS JOIN LATERAL\s""" + eligible.formatted("true") + """
             AS e
                WHERE NOT EXISTS (SELECT 1 FROM pgtasks.topic p WHERE p.id = :topic::integer AND p.paused_at IS NOT NULL)
              UNION ALL
                SELECT w.step + 1, s.key, s.wrapped, w.visits + v.visited::integer, w.taken + e.ok::integer, v.visited, e.ok
                FROM walk w
                CROSS JOIN LATERAL\s""" + next.formatted("w.wrapped", "w.key", "NOT w.wrapped") + """
             AS s
                CROSS JOIN LATERAL (SELECT w.visits < :budget::integer AND w.taken < (SELECT groups FROM slots) AS visited) AS v
                CROSS JOIN LATERAL\s""" + eligible.formatted("v.visited") + """
             AS e
                WHERE w.visited
            )
            SELECT w.key, w.visited, w.ok, sh.ready AS shared
            FROM shared sh
            LEFT JOIN walk w ON true
            ORDER BY w.step
            """;
    }

    /**
     * A fair claim's second step: an equal share from each group the walk took (and from the
     * ungrouped tasks, if they have any ready), each group's highest priority first and no more
     * than its cap leaves room for, then rounds across the groups. A task the claim skips under
     * SKIP LOCKED leaves its group's scan going on to the next.
     */
    private static String fairPollSql(Ordering ordering, boolean includePreviousOutput) {
        String condition = blockedCondition(ordering);
        return """
            WITH buckets AS MATERIALIZED (
                SELECT b.key, b.ord,
                       CASE WHEN :cap::integer = 0 THEN :quota::integer
                            ELSE least(:quota::integer, greatest(0, :cap::integer - (
                                SELECT count(*) FROM (SELECT 1 FROM pgtasks.queue a
                                                      WHERE a.topic_id = :topic::integer AND a.group_key = b.key AND a.state = 'active'
                                                      LIMIT :cap::integer) AS a)::integer)) END AS room
                FROM unnest(:groups::text[]) WITH ORDINALITY AS b(key, ord)
                WHERE NOT EXISTS (SELECT 1 FROM pgtasks.topic p WHERE p.id = :topic::integer AND p.paused_at IS NOT NULL)
            ),
            picked AS MATERIALIZED (
                SELECT r.row, r.task_id, r.expires_at, r.round
                FROM (
                    SELECT t.row, t.task_id, t.expires_at, t.priority,
                           row_number() OVER (PARTITION BY t.ord ORDER BY t.priority DESC, t.task_id) AS round
                    FROM (
                        SELECT b.ord, x.row, x.task_id, x.expires_at, x.priority
                        FROM buckets b
                        CROSS JOIN LATERAL (
                            SELECT c.ctid AS row, c.task_id, c.expires_at, c.priority
                            FROM pgtasks.queue c
                            WHERE c.topic_id = :topic::integer
                              AND c.state = 'ready'
                              AND c.group_key = b.key
                              AND (c.expires_at IS NULL OR c.expires_at > statement_timestamp())
            """ + condition + """
                            ORDER BY c.priority DESC, c.task_id
                            LIMIT b.room
                            FOR UPDATE OF c SKIP LOCKED
                        ) AS x
                        UNION ALL
                        SELECT 0, x.row, x.task_id, x.expires_at, x.priority
                        FROM (
                            SELECT c.ctid AS row, c.task_id, c.expires_at, c.priority
                            FROM pgtasks.queue c
                            WHERE :shared::boolean
                              AND c.topic_id = :topic::integer
                              AND c.state = 'ready'
                              AND c.group_key IS NULL
                              AND (c.expires_at IS NULL OR c.expires_at > statement_timestamp())
                              AND NOT EXISTS (SELECT 1 FROM pgtasks.topic p WHERE p.id = :topic::integer AND p.paused_at IS NOT NULL)
            """ + condition + """
                            ORDER BY c.priority DESC, c.task_id
                            LIMIT :quota::integer
                            FOR UPDATE OF c SKIP LOCKED
                        ) AS x
                    ) AS t
                ) AS r
                ORDER BY r.round, r.priority DESC, r.task_id
                LIMIT :limit::integer
            ),
            """ + claimPicked(includePreviousOutput, "", "%s", "p.round, c.priority DESC, c.task_id");
    }

    @Override
    public int createTopic(StoreTransaction transaction, String name) throws SQLException {
        Connection connection = transaction.connection();
        try (PreparedStatement statement = createTopic.prepare(connection, NamedSql.parameters().set("name", name));
             ResultSet resultSet = statement.executeQuery()) {
            resultSet.next();
            return resultSet.getInt(1);
        }
    }

    @Override
    public OptionalInt findTopic(StoreTransaction transaction, String name) throws SQLException {
        Connection connection = transaction.connection();
        try (PreparedStatement statement = findTopic.prepare(connection, NamedSql.parameters().set("name", name));
             ResultSet resultSet = statement.executeQuery()) {
            return resultSet.next() ? OptionalInt.of(resultSet.getInt(1)) : OptionalInt.empty();
        }
    }

    @Override
    public List<TopicInfo> topics(StoreTransaction transaction) throws SQLException {
        List<TopicInfo> topics = new ArrayList<>();
        try (PreparedStatement statement = listTopics.prepare(transaction.connection(), NamedSql.parameters());
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                topics.add(TopicInfo.of(resultSet.getInt(1), resultSet.getString(2))
                    .withPausedAt(instant(resultSet, "paused_at")));
            }
        }
        return topics;
    }

    @Override
    public boolean pauseTopic(StoreTransaction transaction, int topicId) throws SQLException {
        try (PreparedStatement statement = pauseTopic.prepare(transaction.connection(), NamedSql.parameters().set("topic", topicId))) {
            return statement.executeUpdate() > 0;
        }
    }

    @Override
    public boolean resumeTopic(StoreTransaction transaction, int topicId) throws SQLException {
        boolean resumed;
        try (PreparedStatement statement = resumeTopic.prepare(transaction.connection(), NamedSql.parameters().set("topic", topicId))) {
            resumed = statement.executeUpdate() > 0;
        }
        if (resumed) {
            notifyReady(transaction, List.of(topicId));
        }
        return resumed;
    }

    @Override
    public List<Pushed> push(StoreTransaction transaction, PushRequest request) throws SQLException {
        Connection connection = transaction.connection();
        List<NewTask> tasks = request.tasks();
        if (tasks.isEmpty()) {
            return List.of();
        }
        int topicId = request.topicId();
        Insertion insertion = request.insertion();
        Map<String, Integer> last = new HashMap<>();
        for (int index = 0; index < tasks.size(); index++) {
            last.put(tasks.get(index).identifier(), index);
        }
        int size = tasks.size();
        @Nullable Object[] identifiers = new @Nullable Object[size], payloads = new @Nullable Object[size], types = new @Nullable Object[size], references = new @Nullable Object[size];
        @Nullable Object[] parents = new @Nullable Object[size], roots = new @Nullable Object[size], delays = new @Nullable Object[size], priorities = new @Nullable Object[size], dedup = new @Nullable Object[size];
        @Nullable Object[] headers = new @Nullable Object[size], runAts = new @Nullable Object[size], states = new @Nullable Object[size];
        @Nullable Object[] ttls = new @Nullable Object[size], expiresAts = new @Nullable Object[size], groups = new @Nullable Object[size];
        for (int index = 0; index < size; index++) {
            NewTask task = tasks.get(index);
            boolean superseded = insertion != Insertion.APPEND && last.getOrDefault(task.identifier(), index) != index;
            states[index] = superseded ? null : task.suspended() ? "suspended" : task.delayed() ? "scheduled" : "ready";
            identifiers[index] = task.identifier();
            payloads[index] = task.payload();
            types[index] = task.payloadType();
            references[index] = task.reference();
            parents[index] = task.parentId();
            roots[index] = task.rootId();
            delays[index] = task.delay() == null ? null : task.delay().toMillis();
            priorities[index] = task.priority();
            dedup[index] = task.dedupKey();
            headers[index] = HeaderJson.write(task.headers());
            runAts[index] = task.runAt() == null ? null : task.runAt().toString();
            ttls[index] = task.ttl() == null ? null : task.ttl().toMillis();
            expiresAts[index] = task.expiresAt() == null ? null : task.expiresAt().toString();
            groups[index] = task.group();
        }
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("topic", topicId)
            .array("identifiers", "text", identifiers)
            .array("payloads", "text", payloads)
            .array("types", "text", types)
            .array("references", "text", references)
            .array("parents", "bigint", parents)
            .array("roots", "bigint", roots)
            .array("states", "text", states)
            .array("delays", "bigint", delays)
            .array("priorities", "integer", priorities)
            .array("dedup", "text", dedup)
            .array("headers", "text", headers)
            .array("run_ats", "text", runAts)
            .array("ttls", "bigint", ttls)
            .array("expires_ats", "text", expiresAts)
            .array("groups", "text", groups);
        if (insertion != Insertion.APPEND) {
            acquireIdentifierLocks(transaction, connection, topicId, identifiers);
        }
        NamedSql pushStmt = Objects.requireNonNull(pushes.get(new PushKey(insertion, request.wakeUp(), request.keepRedundantHistory())));
        List<Pushed> results = new ArrayList<>(size);
        try (PreparedStatement statement = pushStmt.prepare(connection, parameters);
             ResultSet resultSet = statement.executeQuery()) {
            for (int index = 0; index < size; index++) {
                String identifier = tasks.get(index).identifier();
                if (!resultSet.next()) {
                    throw new IllegalStateException("Push returned fewer rows than it was given");
                }
                long id = resultSet.getLong("id");
                if (resultSet.getBoolean("redundant")) {
                    results.add(new Pushed(identifier, Pushed.Status.REDUNDANT, request.keepRedundantHistory() ? id : null));
                } else if (resultSet.getBoolean("queued")) {
                    results.add(new Pushed(identifier, Pushed.Status.QUEUED, id));
                } else {
                    results.add(new Pushed(identifier, Pushed.Status.DUPLICATE, null));
                }
            }
        }
        return results;
    }

    private void acquireIdentifierLocks(StoreTransaction transaction, Connection connection, int topicId, @Nullable Object[] identifiers) throws SQLException {
        boolean owned = transaction instanceof PostgresTransaction own && own.owned();
        boolean whole = new HashSet<>(Arrays.asList(identifiers)).size() > MAX_IDENTIFIER_LOCKS;
        NamedSql locks = whole ? (owned ? topicLockGuarded : topicLock) : owned ? identifierLocksGuarded : identifierLocks;
        NamedSql.Parameters parameters = NamedSql.parameters().set("topic", topicId);
        if (!whole) {
            parameters.array("identifiers", "text", identifiers);
        }
        try (PreparedStatement statement = locks.prepare(connection, parameters);
             ResultSet resultSet = statement.executeQuery()) {
            resultSet.next();
        }
    }

    @Override
    public void lockIdentifiers(StoreTransaction transaction, int topicId, Collection<String> identifiers) throws SQLException {
        if (identifiers.isEmpty()) {
            return;
        }
        acquireIdentifierLocks(transaction, transaction.connection(), topicId, identifiers.toArray());
    }

    @Override
    public Map<String, WaitingTask> lockWaiting(StoreTransaction transaction, int topicId, Collection<String> identifiers) throws SQLException {
        if (identifiers.isEmpty()) {
            return Map.of();
        }
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("topic", topicId)
            .array("identifiers", "text", identifiers.toArray());
        Map<String, WaitingTask> latest = new LinkedHashMap<>();
        try (PreparedStatement statement = lockWaiting.prepare(transaction.connection(), parameters);
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                long taskId = resultSet.getLong("task_id");
                String identifier = resultSet.getString("identifier");
                // Rows are ordered by ascending task_id, so later rows overwrite earlier ones.
                latest.put(identifier, WaitingTask.builder(taskId, identifier)
                    .payload(resultSet.getString("payload"), resultSet.getString("payload_type"))
                    .reference(resultSet.getString("reference"))
                    .priority(resultSet.getInt("priority"))
                    .headers(HeaderJson.readOrNone(taskId, resultSet.getString("headers")))
                    .build());
            }
        }
        return latest;
    }

    @Override
    public Set<Long> updateWaiting(StoreTransaction transaction, int topicId, List<WaitingUpdate> updates, WakeUp wakeUp) throws SQLException {
        if (updates.isEmpty()) {
            return Set.of();
        }
        int size = updates.size();
        @Nullable Object[] ids = new @Nullable Object[size], identifiers = new @Nullable Object[size], states = new @Nullable Object[size];
        @Nullable Object[] delays = new @Nullable Object[size], runAts = new @Nullable Object[size], priorities = new @Nullable Object[size];
        @Nullable Object[] payloads = new @Nullable Object[size], types = new @Nullable Object[size], references = new @Nullable Object[size], headers = new @Nullable Object[size];
        @Nullable Object[] ttls = new @Nullable Object[size], expiresAts = new @Nullable Object[size], groups = new @Nullable Object[size];
        for (int index = 0; index < size; index++) {
            WaitingUpdate update = updates.get(index);
            NewTask replacement = update.replacement();
            ids[index] = update.taskId();
            identifiers[index] = replacement.identifier();
            states[index] = replacement.suspended() ? "suspended" : replacement.delayed() ? "scheduled" : "ready";
            delays[index] = replacement.delay() == null ? null : replacement.delay().toMillis();
            runAts[index] = replacement.runAt() == null ? null : replacement.runAt().toString();
            priorities[index] = replacement.priority();
            payloads[index] = replacement.payload();
            types[index] = replacement.payloadType();
            references[index] = replacement.reference();
            headers[index] = HeaderJson.write(replacement.headers());
            ttls[index] = replacement.ttl() == null ? null : replacement.ttl().toMillis();
            expiresAts[index] = replacement.expiresAt() == null ? null : replacement.expiresAt().toString();
            groups[index] = replacement.group();
        }
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("topic", topicId)
            .array("ids", "bigint", ids)
            .array("identifiers", "text", identifiers)
            .array("states", "text", states)
            .array("delays", "bigint", delays)
            .array("run_ats", "text", runAts)
            .array("priorities", "integer", priorities)
            .array("payloads", "text", payloads)
            .array("types", "text", types)
            .array("references", "text", references)
            .array("headers", "text", headers)
            .array("ttls", "bigint", ttls)
            .array("expires_ats", "text", expiresAts)
            .array("groups", "text", groups);
        NamedSql stmt = wakeUp == WakeUp.BY_CALLER ? updateWaitingByCaller : updateWaiting;
        Set<Long> updated = new LinkedHashSet<>();
        collect(stmt, transaction.connection(), parameters, updated);
        return updated;
    }

    @Override
    public Claim claim(StoreTransaction transaction, ClaimRequest request) throws SQLException {
        Connection connection = transaction.connection();
        try (PreparedStatement statement = claimPlanning.prepare(connection, NamedSql.parameters())) {
            statement.execute();
        }
        if (request.ordering() != Ordering.FIFO) {
            try (PreparedStatement statement = singularClaimLock.prepare(connection, NamedSql.parameters().set("topic", request.topicId()))) {
                statement.execute();
            }
        }
        int topicId = request.topicId();
        boolean includePreviousOutput = request.includePreviousOutput();
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("topic", topicId)
            .set("node", request.nodeId())
            .set("limit", request.limit());
        if (!groupedTopics.contains(topicId)) {
            List<ClaimedTask> tasks = new ArrayList<>();
            NamedSql poll = Objects.requireNonNull((includePreviousOutput ? pollsWithPreviousOutput : polls).get(request.ordering()));
            if (!readClaimed(connection, poll, parameters, includePreviousOutput, tasks)) {
                return tasks.isEmpty() ? Claim.EMPTY : new Claim(tasks);
            }
            groupedTopics.add(topicId);
        }
        return claimFairly(connection, request, parameters);
    }

    private Claim claimFairly(Connection connection, ClaimRequest request, NamedSql.Parameters parameters) throws SQLException {
        int topicId = request.topicId();
        int cap = request.maxActivePerGroup();
        List<String> groups = new ArrayList<>();
        String cursor = null;
        boolean moreGroups = false;
        boolean walked = false;
        boolean shared = false;
        NamedSql.Parameters walk = NamedSql.parameters()
            .set("topic", topicId)
            .set("limit", request.limit())
            .set("after", request.groupCursor())
            .set("cap", cap)
            .set("budget", ClaimRequest.GROUP_VISITS_PER_TASK * request.limit());
        try (PreparedStatement statement = groupWalk.prepare(connection, walk);
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                shared = resultSet.getBoolean("shared");
                String key = resultSet.getString("key");
                if (key == null) {
                    continue;
                }
                walked = true;
                if (resultSet.getBoolean("visited")) {
                    cursor = key;
                    if (resultSet.getBoolean("ok")) {
                        groups.add(key);
                    }
                } else {
                    moreGroups = true;
                }
            }
        }
        if (!walked) {
            // No grouped task is ready any more (or the topic is paused): claim as a plain topic does.
            groupedTopics.remove(topicId);
            List<ClaimedTask> tasks = new ArrayList<>();
            boolean includePreviousOutput = request.includePreviousOutput();
            NamedSql poll = Objects.requireNonNull((includePreviousOutput ? pollsWithPreviousOutput : polls).get(request.ordering()));
            readClaimed(connection, poll, parameters, includePreviousOutput, tasks);
            return tasks.isEmpty() ? Claim.EMPTY : new Claim(tasks);
        }
        int buckets = groups.size() + (shared ? 1 : 0);
        if (buckets == 0) {
            return new Claim(List.of(), cursor, moreGroups);
        }
        boolean includePreviousOutput = request.includePreviousOutput();
        NamedSql poll = Objects.requireNonNull((includePreviousOutput ? fairPollsWithPreviousOutput : fairPolls).get(request.ordering()));
        parameters
            .array("groups", "text", groups.toArray())
            .set("shared", shared)
            .set("quota", (request.limit() + buckets - 1) / buckets)
            .set("cap", cap);
        List<ClaimedTask> tasks = new ArrayList<>();
        readClaimed(connection, poll, parameters, includePreviousOutput, tasks);
        return new Claim(tasks, cursor, moreGroups);
    }

    /**
     * Runs a claim statement and adds what it claimed to {@code tasks}. Returns whether it reported
     * grouped ready tasks it left for a fair claim; only the plain claim does.
     */
    private static boolean readClaimed(Connection connection, NamedSql poll, NamedSql.Parameters parameters, boolean includePreviousOutput,
                                       List<ClaimedTask> tasks) throws SQLException {
        boolean grouped = false;
        try (PreparedStatement statement = poll.prepare(connection, parameters);
             ResultSet resultSet = statement.executeQuery()) {
            boolean reportsGroups = resultSet.getMetaData().getColumnLabel(1).equals("ready");
            while (resultSet.next()) {
                if (reportsGroups && resultSet.getBoolean("ready")) {
                    grouped = true;
                }
                long taskId = resultSet.getLong("task_id");
                if (resultSet.wasNull()) {
                    continue;
                }
                tasks.add(ClaimedTask.builder(taskId, resultSet.getString("identifier"), resultSet.getInt("attempt"), resultSet.getInt("claims"),
                        requiredInstant(resultSet, "created_at"), requiredInstant(resultSet, "claimed_at"))
                    .priority(resultSet.getInt("priority"))
                    .payload(resultSet.getString("payload"), resultSet.getString("payload_type"))
                    .reference(resultSet.getString("reference"))
                    .flow(resultSet.getObject("parent_id", Long.class), resultSet.getObject("root_id", Long.class))
                    .headers(HeaderJson.readOrNone(taskId, resultSet.getString("headers")))
                    .failures(resultSet.getInt("failures"), instant(resultSet, "first_failed_at"))
                    .previousOutput(includePreviousOutput ? resultSet.getString("previous_output") : null)
                    .expiresAt(instant(resultSet, "expires_at"))
                    .group(resultSet.getString("group_key"))
                    .cancelRequested(resultSet.getBoolean("cancel_requested"))
                    .build());
            }
        }
        return grouped;
    }

    @Override
    public void complete(StoreTransaction transaction, CompleteRequest request) throws SQLException {
        Set<Long> matched = apply(transaction.connection(), request);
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
    public int completeMatching(StoreTransaction transaction, CompleteRequest request) throws SQLException {
        return apply(transaction.connection(), request).size();
    }

    @Override
    public int noteError(StoreTransaction transaction, int topicId, int nodeId, List<ActiveClaim> claims, String error) throws SQLException {
        if (claims.isEmpty()) {
            return 0;
        }
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("topic", topicId)
            .set("node", nodeId)
            .array("ids", "bigint", claims.stream().map(ActiveClaim::taskId).toArray())
            .array("claims", "integer", claims.stream().map(ActiveClaim::claim).toArray())
            .set("error", storable(error));
        Set<Long> marked = new HashSet<>();
        collect(noteError, transaction.connection(), parameters, marked);
        return marked.size();
    }

    private Set<Long> apply(Connection connection, CompleteRequest request) throws SQLException {
        int topicId = request.topicId();
        int nodeId = request.nodeId();
        List<Completion> finished = new ArrayList<>(), waiting = new ArrayList<>();
        Set<Long> unique = new HashSet<>();
        for (Completion completion : request.completions()) {
            if (!unique.add(completion.taskId())) {
                throw new IllegalArgumentException("Task " + completion.taskId() + " is completed twice");
            }
            (completion.resolution() instanceof Resolution.Finished ? finished : waiting).add(completion);
        }
        Set<Long> matched = new HashSet<>();
        if (!finished.isEmpty()) {
            int size = finished.size();
            @Nullable Object[] ids = new @Nullable Object[size], claims = new @Nullable Object[size], outcomes = new @Nullable Object[size];
            @Nullable Object[] outputs = new @Nullable Object[size], keepHistory = new @Nullable Object[size];
            for (int index = 0; index < size; index++) {
                Completion completion = finished.get(index);
                Resolution.Finished resolution = (Resolution.Finished) completion.resolution();
                ids[index] = completion.taskId();
                claims[index] = completion.claim();
                outcomes[index] = resolution.outcome().label();
                outputs[index] = storable(resolution.output());
                keepHistory[index] = resolution.keepHistory();
            }
            NamedSql.Parameters parameters = NamedSql.parameters()
                .set("topic", topicId)
                .set("node", nodeId)
                .array("ids", "bigint", ids)
                .array("claims", "integer", claims)
                .array("outcomes", "text", outcomes)
                .array("outputs", "text", outputs)
                .array("keep_history", "boolean", keepHistory);
            collect(request.keepLastOutput() ? finishKeepingOutput : finish, connection, parameters, matched);
        }
        if (!waiting.isEmpty()) {
            int size = waiting.size();
            @Nullable Object[] ids = new @Nullable Object[size], claims = new @Nullable Object[size], states = new @Nullable Object[size], delays = new @Nullable Object[size];
            @Nullable Object[] uncounted = new @Nullable Object[size], errors = new @Nullable Object[size];
            for (int index = 0; index < size; index++) {
                Completion completion = waiting.get(index);
                Resolution.Waiting resolution = (Resolution.Waiting) completion.resolution();
                ids[index] = completion.taskId();
                claims[index] = completion.claim();
                states[index] = switch (resolution.state()) {
                    case SCHEDULED -> "scheduled";
                    case RETRYING -> "retrying";
                    case SUSPENDED -> "suspended";
                    case DEAD_LETTER -> "dead_letter";
                };
                delays[index] = resolution.delay() == null ? null : resolution.delay().toMillis();
                uncounted[index] = resolution.counted() ? 0 : 1;
                errors[index] = storable(resolution.error());
            }
            NamedSql.Parameters parameters = NamedSql.parameters()
                .set("topic", topicId)
                .set("node", nodeId)
                .array("ids", "bigint", ids)
                .array("claims", "integer", claims)
                .array("states", "text", states)
                .array("delays", "bigint", delays)
                .array("uncounted", "integer", uncounted)
                .array("errors", "text", errors);
            collect(wait, connection, parameters, matched);
        }
        return matched;
    }

    private static @Nullable String storable(@Nullable String text) {
        return text == null || text.indexOf('\0') < 0 ? text : text.replace('\0', '\uFFFD');
    }

    private static void collect(NamedSql sql, Connection connection, NamedSql.Parameters parameters, Set<Long> matched) throws SQLException {
        try (PreparedStatement statement = sql.prepare(connection, parameters);
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                matched.add(resultSet.getLong(1));
            }
        }
    }

    @Override
    public Promoted promoteDue(StoreTransaction transaction, int limit) throws SQLException {
        int tasks = 0;
        Set<Integer> topics = new LinkedHashSet<>();
        try (PreparedStatement statement = promote.prepare(transaction.connection(), NamedSql.parameters().set("limit", limit));
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                tasks++;
                topics.add(resultSet.getInt(1));
            }
        }
        return new Promoted(tasks, List.copyOf(topics));
    }

    @Override
    public List<TaskView> expireTasks(StoreTransaction transaction, int limit) throws SQLException {
        if (limit < 1) {
            return List.of();
        }
        List<TaskView> expired = new ArrayList<>();
        Set<Integer> topicIds = new LinkedHashSet<>();
        try (PreparedStatement statement = expireTasks.prepare(transaction.connection(), NamedSql.parameters().set("limit", limit));
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                topicIds.add(resultSet.getInt("topic_id"));
                expired.add(taskView(resultSet));
            }
        }
        if (!topicIds.isEmpty()) {
            notifyReady(transaction, topicIds);
        }
        return expired;
    }

    @Override
    public List<Integer> requeueExpired(StoreTransaction transaction, int nodeId, Duration expiry, Expiries expiries) throws SQLException {
        NamedSql.Parameters parameters = NamedSql.parameters().set("node", nodeId).set("expiry", expiry.toMillis())
            .set("dead_at", expiries.deadLetterAt()).set("backoff", expiries.backoff().toMillis());
        Set<Integer> topics = new LinkedHashSet<>();
        try (PreparedStatement statement = expire.prepare(transaction.connection(), parameters);
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                topics.add(resultSet.getInt(1));
            }
        }
        return List.copyOf(topics);
    }

    @Override
    public <V> V shared(Class<V> type, Supplier<? extends V> create) {
        Objects.requireNonNull(create, "create");
        return type.cast(shared.computeIfAbsent(type, ignored -> Objects.requireNonNull(create.get(), "create returned nothing")));
    }

    @Override
    public boolean lead(StoreTransaction transaction, String name, int nodeId, Duration term) throws SQLException {
        NamedSql.Parameters parameters = NamedSql.parameters().set("name", name).set("node", nodeId).set("term", term.toMillis());
        try (PreparedStatement statement = lead.prepare(transaction.connection(), parameters);
             ResultSet resultSet = statement.executeQuery()) {
            return resultSet.next();
        }
    }

    @Override
    public void resign(StoreTransaction transaction, String name, int nodeId) throws SQLException {
        try (PreparedStatement statement = resign.prepare(transaction.connection(), NamedSql.parameters().set("name", name).set("node", nodeId))) {
            statement.executeUpdate();
        }
    }

    @Override
    public Optional<ExtensionEntry> extensionEntry(StoreTransaction transaction, String extension, String key) throws SQLException {
        try (PreparedStatement statement = extensionEntry.prepare(transaction.connection(), NamedSql.parameters().set("extension", extension).set("key", key));
             ResultSet resultSet = statement.executeQuery()) {
            return resultSet.next() ? Optional.of(entry(resultSet)) : Optional.empty();
        }
    }

    @Override
    public Optional<ExtensionEntry> extensionEntryForUpdate(StoreTransaction transaction, String extension, String key) throws SQLException {
        try (PreparedStatement statement = extensionEntryForUpdate.prepare(transaction.connection(), NamedSql.parameters().set("extension", extension).set("key", key));
             ResultSet resultSet = statement.executeQuery()) {
            return resultSet.next() && resultSet.getBoolean("live") ? Optional.of(entry(resultSet)) : Optional.empty();
        }
    }

    @Override
    public List<ExtensionEntry> extensionEntries(StoreTransaction transaction, String extension, String prefix, @Nullable String after, int limit)
        throws SQLException {
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("extension", extension)
            .set("pattern", likePrefix(prefix))
            .set("after", after == null ? "" : after)
            .set("limit", limit);
        List<ExtensionEntry> entries = new ArrayList<>();
        try (PreparedStatement statement = extensionEntries.prepare(transaction.connection(), parameters);
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                entries.add(entry(resultSet));
            }
        }
        return entries;
    }

    @Override
    public Optional<ExtensionEntry> putExtensionEntry(StoreTransaction transaction, String extension, String key, String value,
                                                      @Nullable Long version, @Nullable Duration ttl) throws SQLException {
        Long ttlMillis = null;
        if (ttl != null) {
            if (!ttl.isPositive()) {
                throw new IllegalArgumentException("TTL must be positive, not " + ttl);
            }
            ttlMillis = Math.max(1L, ttl.toMillis());
        }
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("extension", extension)
            .set("key", key)
            .set("value", value)
            .set("ttl", ttlMillis);
        NamedSql statementSql;
        if (version == null) {
            statementSql = putExtensionEntry.in(transaction);
        } else if (version == 0) {
            statementSql = insertExtensionEntry.in(transaction);
        } else {
            statementSql = updateExtensionEntry.in(transaction);
            parameters.set("version", version);
        }
        try (PreparedStatement statement = statementSql.prepare(transaction.connection(), parameters);
             ResultSet resultSet = statement.executeQuery()) {
            return resultSet.next() ? Optional.of(entry(resultSet)) : Optional.empty();
        }
    }

    @Override
    public boolean deleteExtensionEntry(StoreTransaction transaction, String extension, String key, @Nullable Long version) throws SQLException {
        NamedSql.Parameters parameters = NamedSql.parameters().set("extension", extension).set("key", key);
        if (version != null) {
            parameters.set("version", version);
        }
        try (PreparedStatement statement = (version == null ? deleteExtensionEntry : deleteExtensionEntryAt).in(transaction)
            .prepare(transaction.connection(), parameters)) {
            return statement.executeUpdate() > 0;
        }
    }

    @Override
    public int purgeExpiredExtensionData(StoreTransaction transaction, int limit) throws SQLException {
        if (limit < 1) {
            return 0;
        }
        try (PreparedStatement statement = purgeExpiredExtensionData.prepare(transaction.connection(),
            NamedSql.parameters().set("limit", limit))) {
            return statement.executeUpdate();
        }
    }

    private static ExtensionEntry entry(ResultSet resultSet) throws SQLException {
        return new ExtensionEntry(resultSet.getString("key"), resultSet.getString("value"),
            resultSet.getLong("version"), requiredInstant(resultSet, "updated_at"), instant(resultSet, "expires_at"));
    }

    private static String likePrefix(String prefix) {
        StringBuilder escaped = new StringBuilder(prefix.length() + 1);
        for (int index = 0; index < prefix.length(); index++) {
            char c = prefix.charAt(index);
            if (c == '\\' || c == '%' || c == '_') {
                escaped.append('\\');
            }
            escaped.append(c);
        }
        return escaped.append('%').toString();
    }

    @Override
    public MaintenanceReport maintainHistory(Instant now, Duration budget, BooleanSupplier stillLeading) throws SQLException {
        Objects.requireNonNull(now, "now");
        Objects.requireNonNull(budget, "budget");
        Objects.requireNonNull(stillLeading, "stillLeading");
        MaintenanceReport partitioned = PartitionedHistoryManager.maintain(dataSource, schema, history, now, budget, stillLeading);
        if (partitioned != null) {
            return partitioned;
        }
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
        for (int topic : order) {
            for (Map.Entry<Outcome, Retention> kept : Objects.requireNonNull(policies.get(topic)).entrySet()) {
                Retention policy = kept.getValue();
                if (policy.isForever()) {
                    continue;
                }
                Instant cutoff = now.minus(Objects.requireNonNull(policy.duration()));
                try {
                    int deleted;
                    do {
                        try (StoreTransaction tx = begin()) {
                            deleted = purge(tx, topic, kept.getKey(), cutoff, PURGE_BATCH);
                            tx.commit();
                        }
                        totalDeleted += deleted;
                        if (System.nanoTime() > deadline) {
                            purgeStoppedAt = topic;
                            return MaintenanceReport.builder()
                                .deletedRows(totalDeleted)
                                .completedWithinBudget(false)
                                .build();
                        }
                    } while (deleted == PURGE_BATCH && stillLeading.getAsBoolean());
                } catch (SQLException e) {
                    String state = e.getSQLState();
                    if (state != null && (state.startsWith("08") || state.startsWith("40") || state.startsWith("53") || state.startsWith("57"))) {
                        throw e;
                    }
                    LOGGER.warn("Could not apply retention of {} ({}) to topic {}; continuing with remaining topics",
                        kept.getKey().label(), policy, topic, e);
                }
            }
        }
        return MaintenanceReport.builder()
            .deletedRows(totalDeleted)
            .completedWithinBudget(true)
            .build();
    }

    @Override
    public int purge(StoreTransaction transaction, int topicId, Outcome outcome, Instant completedBefore, int limit) throws SQLException {
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("topic", topicId)
            .set("outcome", outcome.label())
            .set("before", OffsetDateTime.ofInstant(completedBefore, ZoneOffset.UTC))
            .set("limit", limit);
        try (PreparedStatement statement = purge.prepare(transaction.connection(), parameters)) {
            return statement.executeUpdate();
        }
    }

    @Override
    public int purgeAll(StoreTransaction transaction, int topicId, int limit) throws SQLException {
        Connection connection = transaction.connection();
        int deleted;
        try (PreparedStatement statement = purgeAll.prepare(connection, NamedSql.parameters().set("topic", topicId).set("limit", limit))) {
            deleted = statement.executeUpdate();
        }
        if (deleted < limit) {
            try (PreparedStatement statement = purgeAllArchive.prepare(connection,
                NamedSql.parameters().set("topic", topicId).set("limit", limit - deleted))) {
                deleted += statement.executeUpdate();
            }
        }
        return deleted;
    }

    @Override
    public boolean deleteTopic(StoreTransaction transaction, int topicId) throws SQLException {
        Connection connection = transaction.connection();
        NamedSql.Parameters topic = NamedSql.parameters().set("topic", topicId);
        try (PreparedStatement lock = lockTopic.prepare(connection, topic); ResultSet locked = lock.executeQuery()) {
            if (!locked.next()) {
                return false;
            }
        }
        try (PreparedStatement check = topicHasTasks.prepare(connection, topic); ResultSet tasks = check.executeQuery()) {
            tasks.next();
            if (tasks.getBoolean(1)) {
                return false;
            }
        }
        try (PreparedStatement delete = deleteTopic.prepare(connection, topic)) {
            return delete.executeUpdate() == 1;
        }
    }

    @Override
    public void setRetention(StoreTransaction transaction, int topicId, Map<Outcome, Retention> retention) throws SQLException {
        List<Outcome> outcomes = retention.entrySet().stream()
            .filter(entry -> !entry.getValue().isForever())
            .map(Map.Entry::getKey)
            .sorted()
            .toList();
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("topic", topicId)
            .array("outcomes", "text", outcomes.stream().map(Outcome::label).toArray())
            .array("durations", "text", outcomes.stream().map(outcome -> Objects.requireNonNull(retention.get(outcome)).format()).toArray());
        try (PreparedStatement statement = setRetention.prepare(transaction.connection(), parameters)) {
            statement.executeUpdate();
        }
    }

    @Override
    public Map<Integer, Map<Outcome, Retention>> retention(StoreTransaction transaction) throws SQLException {
        Map<Integer, Map<Outcome, Retention>> result = new LinkedHashMap<>();
        try (PreparedStatement statement = retention.prepare(transaction.connection(), NamedSql.parameters());
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                String label = resultSet.getString(2);
                Outcome outcome;
                try {
                    outcome = Outcome.of(label);
                } catch (IllegalArgumentException ignored) {
                    continue;
                }
                Retention parsed;
                try {
                    parsed = Retention.parse(resultSet.getString(3));
                } catch (IllegalArgumentException e) {
                    LOGGER.warn("Topic {} keeps its {} tasks forever: its retention '{}' is invalid", resultSet.getInt(1), label,
                        resultSet.getString(3));
                    continue;
                }
                if (!parsed.isForever()) {
                    result.computeIfAbsent(resultSet.getInt(1), ignored -> new EnumMap<>(Outcome.class))
                        .put(outcome, parsed);
                }
            }
        }
        return result;
    }

    @Override
    public void setLastOutputRetention(StoreTransaction transaction, int topicId, @Nullable Duration retention) throws SQLException {
        if (retention != null && !retention.isPositive()) {
            throw new IllegalArgumentException("lastOutputRetention must be positive, not " + retention);
        }
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("topic", topicId)
            .set("retention", retention == null ? null : retention.toMillis());
        try (PreparedStatement statement = setLastOutputRetention.prepare(transaction.connection(), parameters)) {
            statement.executeUpdate();
        }
    }

    @Override
    public Map<Integer, Duration> lastOutputRetention(StoreTransaction transaction) throws SQLException {
        Map<Integer, Duration> result = new LinkedHashMap<>();
        try (PreparedStatement statement = lastOutputRetention.prepare(transaction.connection(), NamedSql.parameters());
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                result.put(resultSet.getInt(1), Duration.ofMillis(resultSet.getLong(2)));
            }
        }
        return result;
    }

    @Override
    public int purgeIdentifierState(StoreTransaction transaction, int topicId, Instant updatedBefore, int limit) throws SQLException {
        Objects.requireNonNull(updatedBefore, "updatedBefore");
        if (limit < 1) {
            return 0;
        }
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("topic", topicId)
            .set("before", OffsetDateTime.ofInstant(updatedBefore, ZoneOffset.UTC))
            .set("limit", limit);
        try (PreparedStatement statement = purgeIdentifierState.prepare(transaction.connection(), parameters)) {
            return statement.executeUpdate();
        }
    }

    @Override
    public void snapshotCounts(StoreTransaction transaction) throws SQLException {
        try (PreparedStatement statement = snapshot.prepare(transaction.connection(), NamedSql.parameters())) {
            statement.executeUpdate();
        }
        analyzeTasksIfStatisticsSayEmpty(transaction.connection());
    }

    @Override
    public List<TopicSnapshot> snapshots(StoreTransaction transaction) throws SQLException {
        List<TopicSnapshot> result = new ArrayList<>();
        try (PreparedStatement statement = snapshots.prepare(transaction.connection(), NamedSql.parameters());
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                QueueCounts counts = QueueCounts.builder()
                    .scheduled(resultSet.getLong(2))
                    .retrying(resultSet.getLong(3))
                    .ready(resultSet.getLong(4))
                    .active(resultSet.getLong(5))
                    .suspended(resultSet.getLong(6))
                    .deadLetters(resultSet.getLong(7))
                    .due(resultSet.getLong(8))
                    .nextRunAt(instant(resultSet, "next_run_at"))
                    .oldestReadyAt(instant(resultSet, "oldest_ready_at"))
                    .failing(resultSet.getLong("failing"))
                    .oldestFailingAt(instant(resultSet, "oldest_failing_at"))
                    .build();
                result.add(new TopicSnapshot(resultSet.getString(1), counts, requiredInstant(resultSet, "taken_at")));
            }
        }
        return result;
    }

    @Override
    public List<ActiveClaim> activeClaims(StoreTransaction transaction, int nodeId, Duration claimedFor) throws SQLException {
        PreparedStatement prepared = claimedFor.isZero()
            ? activeClaims.prepare(transaction.connection(), NamedSql.parameters().set("node", nodeId))
            : settledClaims.prepare(transaction.connection(), NamedSql.parameters().set("node", nodeId).set("age", claimedFor.toMillis()));
        List<ActiveClaim> claims = new ArrayList<>();
        try (PreparedStatement statement = prepared;
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                claims.add(new ActiveClaim(resultSet.getInt(1), resultSet.getLong(2), resultSet.getInt(3), resultSet.getInt(4),
                    requiredInstant(resultSet, "claimed_at")));
            }
        }
        return claims;
    }

    @Override
    public int registerNode(StoreTransaction transaction, String name, @Nullable String version, @Nullable Duration expiry) throws SQLException {
        if (expiry != null && !expiry.isPositive()) {
            throw new IllegalArgumentException("A node's expiry must be positive, not " + expiry);
        }
        Connection connection = transaction.connection();
        try (PreparedStatement statement = registerNode.prepare(connection, NamedSql.parameters().set("name", name).set("version", version)
            .set("expiry", expiry == null ? null : expiry.toMillis()))) {
            long before = clock.nanos();
            try (ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                clock.sample(requiredInstant(resultSet, "clock_timestamp"), before, clock.nanos());
                return resultSet.getInt(1);
            }
        }
    }

    @Override
    public boolean heartbeat(StoreTransaction transaction, int nodeId) throws SQLException {
        Connection connection = transaction.connection();
        try (PreparedStatement statement = heartbeat.prepare(connection, NamedSql.parameters().set("node", nodeId))) {
            long before = clock.nanos();
            try (ResultSet resultSet = statement.executeQuery()) {
                if (!resultSet.next()) {
                    return false;
                }
                clock.sample(requiredInstant(resultSet, "clock_timestamp"), before, clock.nanos());
                return true;
            }
        }
    }

    @Override
    public Optional<TaskView> find(StoreTransaction transaction, long taskId) throws SQLException {
        Connection connection = transaction.connection();
        NamedSql.Parameters params = NamedSql.parameters().set("id", taskId);
        try (PreparedStatement statement = findQueued.prepare(connection, params);
             ResultSet resultSet = statement.executeQuery()) {
            if (resultSet.next()) {
                return Optional.of(taskView(resultSet));
            }
        }
        try (PreparedStatement statement = findHistory.prepare(connection, params);
             ResultSet resultSet = statement.executeQuery()) {
            if (resultSet.next()) {
                return Optional.of(taskView(resultSet));
            }
        }
        try (PreparedStatement statement = findArchive.prepare(connection, params);
             ResultSet resultSet = statement.executeQuery()) {
            return resultSet.next() ? Optional.of(taskView(resultSet)) : Optional.empty();
        }
    }

    @Override
    public List<TaskView> flow(StoreTransaction transaction, long rootId, int limit) throws SQLException {
        if (limit < 1) {
            return List.of();
        }
        Connection connection = transaction.connection();
        NamedSql.Parameters params = NamedSql.parameters().set("root", rootId).set("limit", limit);
        Map<Long, TaskView> byId = new java.util.TreeMap<>();
        readViews(connection, flowQueued, params, byId);
        readViews(connection, flowHistory, params, byId);
        readViews(connection, flowArchive, params, byId);
        return byId.values().stream().limit(limit).toList();
    }

    /** Turns off bitmap scans and sorts for the transaction; returns the statement that puts them back. */
    private static String pinOrderedWalk(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet settings = statement.executeQuery("SELECT current_setting('enable_bitmapscan'), current_setting('enable_sort')")) {
            settings.next();
            String bitmap = settings.getString(1);
            String sort = settings.getString(2);
            statement.execute("SELECT set_config('enable_bitmapscan', 'off', true), set_config('enable_sort', 'off', true)");
            return "SELECT set_config('enable_bitmapscan', '" + ("on".equals(bitmap) ? "on" : "off") + "', true), set_config('enable_sort', '"
                + ("on".equals(sort) ? "on" : "off") + "', true)";
        }
    }

    private void readViews(Connection connection, NamedSql query, NamedSql.Parameters params, Map<Long, TaskView> target) throws SQLException {
        try (PreparedStatement statement = query.prepare(connection, params);
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                TaskView view = taskView(resultSet);
                target.putIfAbsent(view.id(), view);
            }
        }
    }

    @Override
    public List<TaskView> deadLetters(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException {
        List<TaskView> result = new ArrayList<>();
        try (PreparedStatement statement = deadLetters.prepare(transaction.connection(), query(query, topicId, limit));
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                result.add(taskView(resultSet));
            }
        }
        return result;
    }

    @Override
    public List<Long> revive(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException {
        return ids(revive, transaction, query(query, topicId, limit));
    }

    @Override
    public boolean reviveWithPayload(StoreTransaction transaction, int topicId, long taskId, String payload, @Nullable String payloadType)
        throws SQLException {
        Objects.requireNonNull(payload, "payload");
        NamedSql.Parameters params = NamedSql.parameters()
            .set("id", taskId)
            .set("topic", topicId)
            .set("payload", payload)
            .set("payload_type", payloadType);
        try (PreparedStatement statement = reviveWithPayload.prepare(transaction.connection(), params)) {
            return statement.executeUpdate() > 0;
        }
    }

    @Override
    public List<TaskView> discardTasks(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException {
        List<TaskView> discarded = readViewsList(transaction.connection(), discard, query(query, topicId, limit));
        if (!discarded.isEmpty()) {
            notifyReady(transaction, List.of(topicId));
        }
        return discarded;
    }

    @Override
    public List<TaskView> tasks(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException {
        List<TaskView> result = new ArrayList<>();
        try (PreparedStatement statement = searchTasks.prepare(transaction.connection(), query(query, topicId, limit));
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                result.add(taskView(resultSet));
            }
        }
        return result;
    }

    @Override
    public List<TaskView> finished(StoreTransaction transaction, int topicId, FinishedQuery query, int limit) throws SQLException {
        if (limit < 1) {
            return List.of();
        }
        List<Long> taskIds = query.taskIds();
        if (taskIds != null && taskIds.isEmpty()) {
            return List.of();
        }
        int effectiveLimit = taskIds == null ? limit : Math.min(limit, taskIds.size());
        NamedSql.Parameters params = finishedParameters(query, topicId, effectiveLimit);
        Connection connection = transaction.connection();
        Map<Long, TaskView> byId = new LinkedHashMap<>();
        // A page found by no indexed key walks the topic's history in index order and stops at the
        // limit. The planner may instead fetch every row the keyset bound leaves and sort them, when
        // statistics older than the history make that look cheap (tipped by as little as a new
        // column), so that walk is pinned for these two statements and the settings put back after.
        boolean walk = taskIds == null && query.identifier() == null && query.reference() == null && query.group() == null;
        String restore = walk ? pinOrderedWalk(connection) : null;
        try {
            readViews(connection, finishedSql("task", query), params, byId);
            readViews(connection, finishedSql("task_archive", query), params, byId);
        } finally {
            if (restore != null) {
                try (Statement statement = connection.createStatement()) {
                    statement.execute(restore);
                }
            }
        }
        return byId.values().stream()
            .sorted(query.comparator())
            .limit(effectiveLimit)
            .toList();
    }

    @Override
    public List<TaskView> search(StoreTransaction transaction, TaskSearch search, int limit) throws SQLException {
        if (limit < 1) {
            return List.of();
        }
        NamedSql.Parameters params = NamedSql.parameters().set("before", search.beforeId()).set("limit", limit);
        if (search.identifier() != null) {
            params.set("identifier", search.identifier());
        }
        if (search.reference() != null) {
            params.set("reference", search.reference());
        }
        Connection connection = transaction.connection();
        Map<Long, TaskView> byId = new TreeMap<>(Comparator.reverseOrder());
        readViews(connection, searchSql("queue", search), params, byId);
        readViews(connection, searchSql("task", search), params, byId);
        readViews(connection, searchSql("task_archive", search), params, byId);
        return byId.values().stream().limit(limit).toList();
    }

    /**
     * One table's part of a {@link #search}. Every topic's id is named, so the per-topic indexes on
     * identifier and reference find the rows, one descent per topic, without an index of their own:
     * a search reads the matching rows and the topics, whatever else the tables hold.
     * Only the conditions the search sets are written, so a generic plan uses those indexes too.
     */
    private NamedSql searchSql(String table, TaskSearch search) {
        boolean queue = table.equals("queue");
        String alias = queue ? "q" : "t";
        // "+ 0" keeps the order and the cursor off the primary key: walked backward under a
        // LIMIT, it reads every task of every topic when the statistics say the table is empty.
        String id = queue ? "q.task_id + 0" : "t.id + 0";
        StringBuilder builder = new StringBuilder(queue ? """
            SELECT tp.name AS topic, q.task_id AS id, q.identifier, q.state::text AS state, false AS finished,
                   q.attempt, q.run_at, q.priority, q.node_id, q.failures, q.first_failed_at,
                   q.reference, q.parent_id, q.root_id, q.payload, q.payload_type, NULL::text AS output,
                   q.error::text AS error, NULL::text AS previous_outcome, q.created_at, NULL::timestamptz AS completed_at,
                   q.headers::text AS headers, q.expires_at, q.group_key,
                   q.progress, q.progress_message, q.progress_at, q.cancel_requested_at
            FROM pgtasks.queue q
            """ : """
            SELECT tp.name AS topic, t.id, t.identifier, t.outcome::text AS state, true AS finished,
                   t.attempts AS attempt, NULL::timestamptz AS run_at, 0 AS priority, NULL::integer AS node_id,
                   0 AS failures, NULL::timestamptz AS first_failed_at,
                   t.reference, t.parent_id, t.root_id, t.payload, t.payload_type, t.output,
                   t.error::text AS error, t.previous_outcome::text AS previous_outcome, t.created_at, t.completed_at,
                   t.headers::text AS headers, NULL::timestamptz AS expires_at, t.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
            FROM pgtasks.""" + table + " t\n");
        builder.append("JOIN pgtasks.topic tp ON tp.id = ").append(alias).append(".topic_id\n");
        builder.append("WHERE ").append(alias).append(".topic_id = ANY (ARRAY(SELECT id FROM pgtasks.topic))\n");
        if (search.identifier() != null) {
            builder.append("  AND ").append(alias).append(".identifier = :identifier::text\n");
        }
        if (search.reference() != null) {
            builder.append("  AND ").append(alias).append(".reference = :reference::text\n");
        }
        builder.append("  AND ").append(id).append(" < :before::bigint\n");
        builder.append("ORDER BY ").append(id).append(" DESC\n");
        builder.append("LIMIT :limit::integer\n");
        return sql(builder.toString());
    }

    private NamedSql finishedSql(String table, FinishedQuery query) {
        StringBuilder builder = new StringBuilder("""
            SELECT tp.name AS topic, t.id, t.identifier, t.outcome::text AS state, true AS finished,
                   t.attempts AS attempt, NULL::timestamptz AS run_at, 0 AS priority, NULL::integer AS node_id,
                   0 AS failures, NULL::timestamptz AS first_failed_at,
                   t.reference, t.parent_id, t.root_id, t.payload, t.payload_type, t.output,
                   t.error::text AS error, t.previous_outcome::text AS previous_outcome, t.created_at, t.completed_at,
                   t.headers::text AS headers, NULL::timestamptz AS expires_at, t.group_key,
                   NULL::double precision AS progress, NULL::text AS progress_message, NULL::timestamptz AS progress_at, NULL::timestamptz AS cancel_requested_at
            FROM pgtasks.""").append(table).append("""
             t
            JOIN pgtasks.topic tp ON tp.id = t.topic_id
            WHERE t.topic_id = :topic::integer
            """);
        if (query.taskIds() != null) {
            builder.append("  AND t.id = ANY (:ids::bigint[])\n");
        }
        if (query.cursor() != null) {
            if (query.order() == FinishedQuery.Order.NEWEST_FIRST) {
                builder.append("  AND t.completed_at <= :cursor_at::timestamptz\n");
                builder.append("  AND (t.completed_at, t.id) < (:cursor_at::timestamptz, :cursor_id::bigint)\n");
            } else {
                builder.append("  AND t.completed_at >= :cursor_at::timestamptz\n");
                builder.append("  AND (t.completed_at, t.id) > (:cursor_at::timestamptz, :cursor_id::bigint)\n");
            }
        }
        if (query.identifier() != null) {
            builder.append("  AND t.identifier = :identifier::text\n");
        }
        if (query.reference() != null) {
            builder.append("  AND t.reference = :reference::text\n");
        }
        if (query.group() != null) {
            builder.append("  AND t.group_key = :group::text\n");
        }
        if (!query.outcomes().isEmpty()) {
            if (query.outcomes().size() == 1) {
                builder.append("  AND t.outcome = :outcome::pgtasks.task_outcome\n");
            } else {
                builder.append("  AND t.outcome = ANY (CAST(:outcomes::text[] AS pgtasks.task_outcome[]))\n");
            }
        }
        if (query.headerName() != null) {
            builder.append("  AND t.headers @> jsonb_build_object(:header::text, :header_value::text)\n");
        }
        if (query.createdFrom() != null) {
            builder.append("  AND t.created_at >= :created_from::timestamptz\n");
        }
        if (query.createdUntil() != null) {
            builder.append("  AND t.created_at < :created_until::timestamptz\n");
        }
        if (query.completedFrom() != null) {
            builder.append("  AND t.completed_at >= :completed_from::timestamptz\n");
        }
        if (query.completedUntil() != null) {
            builder.append("  AND t.completed_at < :completed_until::timestamptz\n");
        }
        if (query.error() != null) {
            builder.append("  AND coalesce(t.error->>'type', t.error->>'message', 'unknown') = :error::text\n");
        }
        if (query.order() == FinishedQuery.Order.NEWEST_FIRST) {
            builder.append("ORDER BY t.completed_at DESC, t.id DESC\n");
        } else {
            builder.append("ORDER BY t.completed_at ASC, t.id ASC\n");
        }
        builder.append("LIMIT :limit::integer\n");
        return sql(builder.toString());
    }

    private static NamedSql.Parameters finishedParameters(FinishedQuery query, int topicId, int limit) {
        NamedSql.Parameters params = NamedSql.parameters()
            .set("topic", topicId)
            .set("limit", limit);
        List<Long> taskIds = query.taskIds();
        if (taskIds != null) {
            params.array("ids", "bigint", taskIds.toArray());
        }
        FinishedQuery.Cursor cursor = query.cursor();
        if (cursor != null) {
            params.set("cursor_at", OffsetDateTime.ofInstant(cursor.completedAt(), ZoneOffset.UTC));
            params.set("cursor_id", cursor.id());
        }
        if (query.identifier() != null) {
            params.set("identifier", query.identifier());
        }
        if (query.reference() != null) {
            params.set("reference", query.reference());
        }
        if (query.group() != null) {
            params.set("group", query.group());
        }
        if (!query.outcomes().isEmpty()) {
            if (query.outcomes().size() == 1) {
                params.set("outcome", query.outcomes().iterator().next().label());
            } else {
                params.array("outcomes", "text", query.outcomes().stream().map(Outcome::label).toArray());
            }
        }
        if (query.headerName() != null) {
            params.set("header", query.headerName());
            params.set("header_value", query.headerValue());
        }
        if (query.createdFrom() != null) {
            params.set("created_from", OffsetDateTime.ofInstant(query.createdFrom(), ZoneOffset.UTC));
        }
        if (query.createdUntil() != null) {
            params.set("created_until", OffsetDateTime.ofInstant(query.createdUntil(), ZoneOffset.UTC));
        }
        if (query.completedFrom() != null) {
            params.set("completed_from", OffsetDateTime.ofInstant(query.completedFrom(), ZoneOffset.UTC));
        }
        if (query.completedUntil() != null) {
            params.set("completed_until", OffsetDateTime.ofInstant(query.completedUntil(), ZoneOffset.UTC));
        }
        if (query.error() != null) {
            params.set("error", query.error());
        }
        return params;
    }

    @Override
    public List<Long> releaseSuspended(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException {
        return ids(makeReady, transaction, query(query.inStates(QueueState.SUSPENDED), topicId, limit));
    }

    @Override
    public List<Long> requestCancel(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException {
        return ids(requestCancel, transaction, query(query, topicId, limit));
    }

    @Override
    public List<Long> cancelRequests(StoreTransaction transaction, int nodeId) throws SQLException {
        return ids(cancelRequests, transaction, NamedSql.parameters().set("node", nodeId));
    }

    @Override
    public int recordProgress(StoreTransaction transaction, int nodeId, List<ProgressReport> reports) throws SQLException {
        if (reports.isEmpty()) {
            return 0;
        }
        Set<Long> unique = new HashSet<>();
        for (ProgressReport report : reports) {
            if (!unique.add(report.taskId())) {
                throw new IllegalArgumentException("Task " + report.taskId() + " is reported twice");
            }
        }
        NamedSql.Parameters parameters = NamedSql.parameters()
            .set("node", nodeId)
            .array("ids", "bigint", reports.stream().map(ProgressReport::taskId).toArray())
            .array("claims", "integer", reports.stream().map(ProgressReport::claim).toArray())
            .array("fractions", "float8", reports.stream().map(ProgressReport::fraction).toArray())
            .array("messages", "text", reports.stream().map(report -> storable(report.message())).toArray());
        Set<Long> recorded = new HashSet<>();
        collect(recordProgress, transaction.connection(), parameters, recorded);
        return recorded.size();
    }

    @Override
    public List<Long> runNow(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException {
        Set<QueueState> waiting = EnumSet.of(QueueState.SCHEDULED, QueueState.RETRYING);
        if (!query.states().isEmpty()) {
            waiting.retainAll(query.states());
        }
        if (waiting.isEmpty()) {
            return List.of();
        }
        return ids(makeReady, transaction, query(query.inStates(waiting), topicId, limit));
    }

    @Override
    public List<TaskView> cancelTasks(StoreTransaction transaction, int topicId, TaskQuery query, int limit) throws SQLException {
        List<TaskView> cancelled = readViewsList(transaction.connection(), cancel, query(query, topicId, limit));
        if (!cancelled.isEmpty()) {
            notifyReady(transaction, List.of(topicId));
        }
        return cancelled;
    }

    private List<TaskView> readViewsList(Connection connection, NamedSql query, NamedSql.Parameters params) throws SQLException {
        List<TaskView> result = new ArrayList<>();
        try (PreparedStatement statement = query.prepare(connection, params);
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                result.add(taskView(resultSet));
            }
        }
        return result;
    }

    @Override
    public void notifyReady(StoreTransaction transaction, Collection<Integer> topicIds) throws SQLException {
        if (topicIds.isEmpty()) {
            return;
        }
        try (PreparedStatement statement = notifyReady.prepare(transaction.connection(),
            NamedSql.parameters().array("topics", "integer", topicIds.toArray()))) {
            statement.execute();
        }
    }

    @Override
    public void send(StoreTransaction transaction, String channel, String payload) throws SQLException {
        if (!Notifier.CHANNEL.matcher(channel).matches() || channel.equals("ready")) {
            throw new IllegalArgumentException("Invalid channel '" + channel + "': a lowercase word other than ready");
        }
        try (PreparedStatement statement = notifyChannel.prepare(transaction.connection(),
            NamedSql.parameters().set("channel", TaskSchema.channel(schema, channel)).set("payload", payload))) {
            statement.execute();
        }
    }

    private static NamedSql.Parameters query(TaskQuery query, int topicId, int limit) {
        return NamedSql.parameters()
            .set("topic", topicId)
            .set("after", query.afterId())
            .set("all", query.taskIds() == null)
            .array("ids", "bigint", query.taskIds() == null ? new Object[0] : query.taskIds().toArray())
            .set("identifier", query.identifier())
            .set("reference", query.reference())
            .set("group", query.group())
            .set("any_state", query.states().isEmpty())
            .array("states", "text", query.states().stream().map(QueueState::label).toArray())
            .set("header", query.headerName())
            .set("header_value", query.headerValue())
            .set("created_from", query.createdFrom() == null ? null : OffsetDateTime.ofInstant(query.createdFrom(), ZoneOffset.UTC))
            .set("created_until", query.createdUntil() == null ? null : OffsetDateTime.ofInstant(query.createdUntil(), ZoneOffset.UTC))
            .set("error", query.error())
            .set("failed_from", query.failedFrom() == null ? null : OffsetDateTime.ofInstant(query.failedFrom(), ZoneOffset.UTC))
            .set("failed_until", query.failedUntil() == null ? null : OffsetDateTime.ofInstant(query.failedUntil(), ZoneOffset.UTC))
            .set("limit", query.taskIds() == null ? limit : Math.min(limit, query.taskIds().size()));
    }

    private static List<Long> ids(NamedSql sql, StoreTransaction transaction, NamedSql.Parameters parameters) throws SQLException {
        List<Long> ids = new ArrayList<>();
        try (PreparedStatement statement = sql.prepare(transaction.connection(), parameters);
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                ids.add(resultSet.getLong(1));
            }
        }
        ids.sort(null);
        return ids;
    }

    @Override
    public int deleteDeadNodes(StoreTransaction transaction, Duration deadFor) throws SQLException {
        try (PreparedStatement statement = deleteDeadNodes.prepare(transaction.connection(), NamedSql.parameters().set("dead", deadFor.toMillis()))) {
            return statement.executeUpdate();
        }
    }

    @Override
    public boolean deregisterNode(StoreTransaction transaction, int nodeId) throws SQLException {
        try (PreparedStatement statement = deregisterNode.prepare(transaction.connection(), NamedSql.parameters().set("id", nodeId))) {
            return statement.executeUpdate() > 0;
        }
    }

    private static TaskView taskView(ResultSet resultSet) throws SQLException {
        long id = resultSet.getLong("id");
        String previousOutcome = resultSet.getString("previous_outcome");
        return TaskView.builder(resultSet.getString("topic"), id, resultSet.getString("identifier"),
                resultSet.getString("state"), requiredInstant(resultSet, "created_at"))
            .finished(resultSet.getBoolean("finished"))
            .attempt(resultSet.getInt("attempt"))
            .runAt(instant(resultSet, "run_at"))
            .priority(resultSet.getInt("priority"))
            .nodeId(resultSet.getObject("node_id", Integer.class))
            .reference(resultSet.getString("reference"))
            .parentId(resultSet.getObject("parent_id", Long.class))
            .rootId(resultSet.getObject("root_id", Long.class))
            .payload(resultSet.getString("payload"))
            .payloadType(resultSet.getString("payload_type"))
            .output(resultSet.getString("output"))
            .error(resultSet.getString("error"))
            .previousOutcome(previousOutcome == null ? null : Outcome.of(previousOutcome))
            .completedAt(instant(resultSet, "completed_at"))
            .failures(resultSet.getInt("failures"))
            .firstFailedAt(instant(resultSet, "first_failed_at"))
            .headers(HeaderJson.readOrNone(id, resultSet.getString("headers")))
            .expiresAt(instant(resultSet, "expires_at"))
            .group(resultSet.getString("group_key"))
            .progress(progress(resultSet))
            .cancelRequestedAt(instant(resultSet, "cancel_requested_at"))
            .build();
    }

    /** A running task's progress, if its handler reported any; a task that isn't active has none. */
    private static @Nullable TaskProgress progress(ResultSet resultSet) throws SQLException {
        Instant at = instant(resultSet, "progress_at");
        if (at == null || !"active".equals(resultSet.getString("state"))) {
            return null;
        }
        double fraction = resultSet.getDouble("progress");
        return new TaskProgress(resultSet.wasNull() ? null : fraction, resultSet.getString("progress_message"), at);
    }

    @Override
    public QueueCounts count(StoreTransaction transaction, int topicId) throws SQLException {
        try (PreparedStatement statement = countQueue.prepare(transaction.connection(), NamedSql.parameters().set("topic", topicId));
             ResultSet resultSet = statement.executeQuery()) {
            resultSet.next();
            return QueueCounts.builder()
                .scheduled(resultSet.getLong(1))
                .retrying(resultSet.getLong(2))
                .ready(resultSet.getLong(3))
                .active(resultSet.getLong(4))
                .suspended(resultSet.getLong(5))
                .deadLetters(resultSet.getLong(6))
                .due(resultSet.getLong(7))
                .nextRunAt(instant(resultSet, "min"))
                .oldestReadyAt(instant(resultSet, "oldest_ready_at"))
                .failing(resultSet.getLong("failing"))
                .oldestFailingAt(instant(resultSet, "oldest_failing_at"))
                .build();
        }
    }

    @Override
    public List<NodeView> nodes(StoreTransaction transaction) throws SQLException {
        List<NodeView> nodes = new ArrayList<>();
        try (PreparedStatement statement = listNodes.prepare(transaction.connection(), NamedSql.parameters());
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                nodes.add(NodeView.of(resultSet.getInt("id"), resultSet.getString("name"),
                        requiredInstant(resultSet, "started_at"), requiredInstant(resultSet, "heartbeat_at"))
                    .withVersion(resultSet.getString("version"))
                    .withLeases(List.of((String[]) resultSet.getArray("leases").getArray())));
            }
        }
        return nodes;
    }

    private static Instant requiredInstant(ResultSet resultSet, String column) throws SQLException {
        return Objects.requireNonNull(instant(resultSet, column), column);
    }

    private static @Nullable Instant instant(ResultSet resultSet, String column) throws SQLException {
        OffsetDateTime value = resultSet.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }

    @Override
    public Notifier notifier() {
        return new PostgresNotifier(NotifierConnections.of(dataSource), schema);
    }

    @Override
    public String toString() {
        return "PostgresTaskStore[" + dataSource + ", " + mode + ", " + schema
            + (history.isPartitioned() ? ", partitioned" : "") + "]";
    }
}
