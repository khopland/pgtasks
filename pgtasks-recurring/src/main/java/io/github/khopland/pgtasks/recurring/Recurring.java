package io.github.khopland.pgtasks.recurring;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.TaskWriter;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.HousekeepingJob;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.engine.extension.SettingKey;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pushes tasks on cron schedules, once per run across the cluster.
 *
 * <pre>
 * TaskEngine.builder()
 *     .extension(Recurring.of(
 *         Schedule.of(REPORTS, "nightly", Cron.parse("0 2 * * *", ZoneId.of("Europe/Oslo")), new ReportRequest("daily"))))
 *     ...
 * </pre>
 *
 * With Spring, declare a {@code Recurring} bean instead. Each node fires the schedules it
 * declares: moving a schedule on to its next run is a write at the version it was read at, and it
 * and the run's push commit together, so a run fires once however many nodes declare it, and a
 * node that dies halfway leaves the run to another. The housekeeping leader isn't needed, so a
 * schedule fires even when the leader is a node of another application that shares the schema.
 * The schedules are kept in the extension's data, the same on every store: no table or module of
 * their own.
 *
 * <ul>
 *   <li>A run is pushed up to {@link #INTERVAL} after it is due, one second unless set.</li>
 *   <li>Runs missed while no node that declares the schedule was up are made up once, not once
 *       per missed run; the next run counts from then.</li>
 *   <li>A run whose push fails, say because its topic doesn't exist yet, is logged and tried again
 *       a minute later, or at the next run if that comes first. The other schedules still fire.</li>
 *   <li>Each push {@link io.github.khopland.pgtasks.Insertion#SUPERSEDE supersedes} a run that is
 *       still waiting, unless the schedule says otherwise, so runs don't pile up.</li>
 * </ul>
 *
 * <p>A schedule is kept by its topic and name. A node that starts with another cron or zone for
 * it moves its next run to what the new one says; one that keeps them leaves the next run alone.
 * While old and new nodes both run during a deploy, each moves the schedule on by its own cron,
 * so change a schedule's cron in a release that every node runs before relying on it. A schedule
 * that no running node declares stops firing, and is deleted after 30 days.
 *
 * <p>Its {@code schedules} view shows every stored schedule in the starter's endpoint and
 * dashboard, with Run now on those this node declares.
 */
public final class Recurring implements Extension {

    /** How often a node looks for due runs unless set. */
    public static final Duration DEFAULT_INTERVAL = Duration.ofSeconds(1);

    /**
     * How often a node looks for due runs: a run is pushed up to this long after it is due. An
     * engine-wide setting: {@code TaskEngine.builder().set(Recurring.INTERVAL, ...)}, or the
     * override {@code extensions.recurring.interval} (in Spring {@code pgtasks.extensions.recurring.interval}),
     * which takes {@code 5s} or ISO-8601.
     */
    public static final SettingKey<Duration> INTERVAL =
        SettingKey.duration("recurring.interval", DEFAULT_INTERVAL).checking(interval -> {
            if (!interval.isPositive()) {
                throw new IllegalArgumentException("must be positive, not " + interval);
            }
        });

    /** The job that fires the due runs, on every node. */
    static final String JOB = "recurring tasks";
    /** How soon a run whose push failed is tried again, unless the next run comes first. */
    static final Duration RETRY_AFTER = Duration.ofMinutes(1);
    /** How often a node marks its schedules as seen, and deletes those no node has seen for {@link #FORGET_AFTER}. */
    static final Duration TIDY_EVERY = Duration.ofHours(1);
    /** A schedule no running node has declared for this long is deleted. */
    static final Duration FORGET_AFTER = Duration.ofDays(30);
    private static final int BATCH = 100;

    private static final Logger LOGGER = LoggerFactory.getLogger(Recurring.class);

    private final Map<StoredSchedules.Key, Schedule<?>> schedules;
    /** One per running engine this is installed in: one instance may outlive many engines, as in tests. */
    private final List<Runner> runners = new CopyOnWriteArrayList<>();

    private Recurring(Map<StoredSchedules.Key, Schedule<?>> schedules) {
        this.schedules = schedules;
    }

    /** The extension, firing these schedules; see {@link #of(Collection)}. */
    public static Recurring of(Schedule<?>... schedules) {
        return of(List.of(schedules));
    }

    /**
     * The extension, firing these schedules on every node it is installed on.
     *
     * @throws IllegalArgumentException if two schedules of a topic have the same name
     */
    public static Recurring of(Collection<? extends Schedule<?>> schedules) {
        Map<StoredSchedules.Key, Schedule<?>> byKey = new LinkedHashMap<>();
        for (Schedule<?> schedule : schedules) {
            Objects.requireNonNull(schedule, "schedule");
            if (byKey.putIfAbsent(schedule.key(), schedule) != null) {
                throw new IllegalArgumentException("Two schedules of topic " + schedule.topic().name() + " are named '" + schedule.name() + "'");
            }
        }
        return new Recurring(Collections.unmodifiableMap(byKey));
    }

    /** The schedules this node declares. */
    public List<Schedule<?>> schedules() {
        return List.copyOf(schedules.values());
    }

    @Override
    public String name() {
        return "Recurring";
    }

    @Override
    public List<SettingKey<?>> engineSettings() {
        return List.of(INTERVAL);
    }

    /**
     * Readies the schedules' storage on every start, before the topics and jobs run. With no
     * schedules of its own, a node only shows the others' to operators.
     */
    @Override
    public void install(ExtensionContext context) {
        Runner runner = new Runner(context, new StoredSchedules(context.data(), context.clock()));
        context.onStart(() -> {
            runner.start();
            runners.add(runner);
        });
        context.onStop(() -> runners.remove(runner));
        if (!schedules.isEmpty()) {
            runner.job = context.job(HousekeepingJob.everyNode(JOB, context.setting(INTERVAL), runner::run));
        }
        context.operatorView(runner.view());
    }

    /**
     * Every stored schedule, by topic and name, with when it runs next and last ran: this node's,
     * and those other nodes declare. For operators: the starter's endpoint and dashboard show it.
     *
     * @throws IllegalStateException unless this is installed in a running engine
     */
    public List<Status> status() {
        return installed().status();
    }

    /**
     * Makes a schedule's next run due now and runs the job at once, so it is pushed within moments,
     * as if its time had come; the run after it is the schedule's next time from then. Only a
     * schedule this node declares.
     *
     * @return false if this node declares no such schedule, or it isn't stored yet
     * @throws IllegalStateException unless this is installed in a running engine
     */
    public boolean runNow(String topic, String name) {
        return installed().runNow(new StoredSchedules.Key(topic, name));
    }

    private Runner installed() {
        return runners.stream().findFirst().orElseThrow(() -> new IllegalStateException("Recurring isn't installed in a running engine"));
    }

    @Override
    public String toString() {
        return "Recurring" + schedules.values();
    }

    /**
     * A stored schedule as an operator sees it.
     */
    public static final class Status {

        private final String topic;
        private final String name;
        private final String cron;
        private final String zone;
        private final Instant nextRunAt;
        private final @Nullable Instant lastRunAt;
        private final boolean declared;

        Status(String topic, String name, String cron, String zone, Instant nextRunAt, @Nullable Instant lastRunAt, boolean declared) {
            this.topic = Objects.requireNonNull(topic, "topic");
            this.name = Objects.requireNonNull(name, "name");
            this.cron = Objects.requireNonNull(cron, "cron");
            this.zone = Objects.requireNonNull(zone, "zone");
            this.nextRunAt = Objects.requireNonNull(nextRunAt, "nextRunAt");
            this.lastRunAt = lastRunAt;
            this.declared = declared;
        }

        /** The topic this schedule pushes to. */
        public String topic() {
            return topic;
        }

        /** The schedule's name within its topic. */
        public String name() {
            return name;
        }

        /** The cron expression. */
        public String cron() {
            return cron;
        }

        /** The time zone id. */
        public String zone() {
            return zone;
        }

        /** When the schedule next fires. */
        public Instant nextRunAt() {
            return nextRunAt;
        }

        /** When the schedule last fired, or null if it has never fired. */
        public @Nullable Instant lastRunAt() {
            return lastRunAt;
        }

        /** Whether this node declares it; one no running node declares doesn't fire, and is deleted 30 days after a node last declared it. */
        public boolean declared() {
            return declared;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Status that
                && topic.equals(that.topic)
                && name.equals(that.name)
                && cron.equals(that.cron)
                && zone.equals(that.zone)
                && nextRunAt.equals(that.nextRunAt)
                && Objects.equals(lastRunAt, that.lastRunAt)
                && declared == that.declared;
        }

        @Override
        public int hashCode() {
            return Objects.hash(topic, name, cron, zone, nextRunAt, lastRunAt, declared);
        }

        @Override
        public String toString() {
            return "Status[topic=" + topic + ", name=" + name + ", cron=" + cron + ", zone=" + zone
                + ", nextRunAt=" + nextRunAt + ", lastRunAt=" + lastRunAt + ", declared=" + declared + "]";
        }
    }

    /** One engine's firing of the schedules. */
    private final class Runner {

        private final ExtensionContext context;
        private final StoredSchedules store;
        private volatile Instant tidied = Instant.MIN;
        /** The job that fires the due schedules; none on a node without schedules of its own. Set while installing. */
        private ExtensionContext.@Nullable Job job;

        Runner(ExtensionContext context, StoredSchedules store) {
            this.context = context;
            this.store = store;
        }

        /** Before the jobs run, so the first run finds this node's schedules declared. */
        void start() {
            if (schedules.isEmpty()) {
                return;
            }
            Instant now = context.clock().instant();
            List<StoredSchedules.Declaration> declared = schedules.values().stream()
                .map(schedule -> new StoredSchedules.Declaration(schedule.key(), schedule.cron().expression(), schedule.cron().zone().getId(),
                    schedule.cron().following(now)))
                .toList();
            context.transact("Storing the recurring tasks " + schedules.values(), transaction -> {
                store.declare(transaction, declared);
                return null;
            });
            tidied = now;
        }

        List<Status> status() {
            return context.transact("Reading the recurring tasks", store::list).stream()
                .map(row -> new Status(row.key().topic(), row.key().name(), row.cron(), row.zone(), row.nextRunAt(), row.lastRunAt(),
                    schedules.containsKey(row.key())))
                .toList();
        }

        boolean runNow(StoredSchedules.Key key) {
            if (!schedules.containsKey(key)) {
                return false;
            }
            boolean stored = context.transact("Running recurring task " + key.name() + " of " + key.topic() + " now",
                transaction -> store.dueNow(transaction, key));
            ExtensionContext.Job firing = job;
            if (stored && firing != null) {
                firing.runSoon();
            }
            return stored;
        }

        /** Serialized, so a test that moves the clock and the scheduled job don't fire at once. */
        synchronized void run() {
            Instant now = context.clock().instant();
            if (!now.isBefore(tidied.plus(TIDY_EVERY))) {
                tidy(now);
            }
            while (fireDue() == BATCH) {
                // A full batch: there may be more.
            }
        }

        /** Marks this node's schedules as seen, and deletes those no node has seen for a long time. */
        private void tidy(Instant now) {
            int forgotten = context.transact("Tidying the recurring tasks", transaction -> {
                store.seen(transaction, schedules.keySet());
                return store.forget(transaction, now.minus(FORGET_AFTER));
            });
            tidied = now;
            if (forgotten > 0) {
                LOGGER.info("Deleted {} recurring task(s) that no node has declared for {}", forgotten, FORGET_AFTER);
            }
        }

        /**
         * Pushes the due runs, each in the same transaction as moving its schedule on, so a run
         * fires once even if this node dies halfway. Each has a savepoint of its own, so one whose
         * push fails is undone, logged and tried again later, and the others still fire.
         *
         * @return how many were due
         */
        private int fireDue() {
            return context.transact("Firing the due recurring tasks", transaction -> {
                List<StoredSchedules.Row> due = store.due(transaction, schedules.keySet(), BATCH);
                if (due.isEmpty()) {
                    return 0;
                }
                Instant now = context.clock().instant();
                TaskWriter writer = context.tasks(transaction);
                for (StoredSchedules.Row row : due) {
                    Schedule<?> schedule = schedules.get(row.key());
                    if (schedule != null) {
                        fire(transaction, writer, schedule, row, now);
                    }
                }
                return due.size();
            });
        }

        private void fire(StoreTransaction transaction, TaskWriter writer, Schedule<?> schedule, StoredSchedules.Row row, Instant now)
            throws SQLException {
            // The store decides what is due by its own clock (the database server's), this node by its
            // sample of it. From whichever is later, so a node a little behind can't give back the run
            // it just fired and fire it again.
            Instant from = now.isAfter(row.nextRunAt()) ? now : row.nextRunAt();
            Instant next = schedule.cron().following(from);
            StoreTransaction.Savepoint savepoint = transaction.savepoint();
            try {
                // Moved on first, at the version it was read at: a node that got there first has
                // fired this run, and this one waits for its commit, finds that and pushes nothing.
                if (!store.fired(transaction, row, now, next)) {
                    savepoint.release();
                    return;
                }
                schedule.pushTo(writer);
                savepoint.release();
            } catch (SQLException | RuntimeException e) {
                undo(savepoint, e);
                Instant retry = now.plus(RETRY_AFTER);
                Instant at = next.isBefore(retry) ? next : retry;
                LOGGER.warn("Recurring task {} could not be pushed; tried again at {}", schedule, at, e);
                store.fired(transaction, row, null, at);
            }
        }

        /** Rolls back to the savepoint; if even that fails, the transaction can't go on, and the whole run is retried. */
        private static void undo(StoreTransaction.Savepoint savepoint, Exception cause) throws SQLException {
            try {
                savepoint.rollback();
            } catch (SQLException | RuntimeException e) {
                e.addSuppressed(cause);
                throw e;
            }
        }

        /** Every stored schedule, with Run now on those this node declares. */
        OperatorView view() {
            return new OperatorView() {
                @Override
                public String name() {
                    return "schedules";
                }

                @Override
                public String title() {
                    return "Recurring tasks";
                }

                @Override
                public String note() {
                    return "Every node fires the schedules it declares, each run once. A schedule no running node declares doesn't fire, "
                        + "and is deleted 30 days after a node last declared it.";
                }

                @Override
                public List<Column> columns() {
                    return List.of(Column.of("topic", "Topic", Column.Kind.TOPIC), Column.of("name", "Name", Column.Kind.CODE),
                        Column.of("cron", "Cron", Column.Kind.CODE), Column.text("zone", "Zone"), Column.of("nextRunAt", "Next run", Column.Kind.TIME),
                        Column.of("lastRunAt", "Last run", Column.Kind.TIME), Column.of("declared", "Declared here", Column.Kind.FLAG));
                }

                @Override
                public List<Row> rows() {
                    return status().stream().map(status -> {
                        Map<String, Object> values = new LinkedHashMap<>();
                        values.put("topic", status.topic());
                        values.put("name", status.name());
                        values.put("cron", status.cron());
                        values.put("zone", status.zone());
                        values.put("nextRunAt", status.nextRunAt());
                        if (status.lastRunAt() != null) {
                            values.put("lastRunAt", status.lastRunAt());
                        }
                        values.put("declared", status.declared());
                        return new Row(new StoredSchedules.Key(status.topic(), status.name()).path(), values, status.declared() ? Set.of("run") : Set.of());
                    }).toList();
                }

                @Override
                public List<Action> actions() {
                    return List.of(Action.of("run", "Run now", "Push a run now, as if its time had come. Its schedule goes on as before.", key -> {
                        StoredSchedules.Key parsed = StoredSchedules.Key.of(key);
                        if (parsed == null || !runNow(parsed)) {
                            throw new IllegalStateException("No recurring task " + key + " that this node declares");
                        }
                    }));
                }
            };
        }
    }
}
