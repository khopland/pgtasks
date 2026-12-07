package io.github.khopland.pgtasks.model;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;
import io.github.khopland.pgtasks.Task;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The properties model/PgTasks.tla has TLC check, checked on a real cluster under the same names,
 * so a chaos or soak run tests what the model assumes and the model covers what the run can't
 * reach. The store's, by sampling pgtasks.queue while the cluster runs; the handlers', by
 * recording each run as it starts and ends. Every node runs in this JVM, so the runs of all of
 * them are seen together.
 *
 * <ul>
 *   <li>{@code AttemptAtMostClaims}: no task's attempt is above its claim number. Needs a database
 *       created at schema 3 or later: rows from before it start with no claims.</li>
 *   <li>{@code OneActivePerIdentifier}: on the topics {@link #singular(String...) marked SINGULAR},
 *       no two tasks of one identifier are active at once.</li>
 *   <li>{@code OneRunningPerTask}: no task runs twice at once.</li>
 *   <li>{@code OneRunningPerIdentifier}: on the SINGULAR topics, no two tasks of one identifier run
 *       at once.</li>
 * </ul>
 *
 * The running ones are what the model calls HandlersStop: they hold as long as a node whose
 * heartbeat is late fences itself, and its handlers stop, before the others take its tasks over.
 */
public final class ModelInvariants implements AutoCloseable {

    private final Set<String> singular = ConcurrentHashMap.newKeySet();
    private final Map<Long, AtomicInteger> runningTasks = new ConcurrentHashMap<>();
    private final Map<List<String>, AtomicInteger> runningIdentifiers = new ConcurrentHashMap<>();
    private final List<String> violations = new CopyOnWriteArrayList<>();
    private final AtomicLong samples = new AtomicLong(), runs = new AtomicLong();
    private volatile Thread sampler;

    /** Marks topics as ordered SINGULAR_BY_IDENTIFIER or a variant of it. */
    public ModelInvariants singular(String... topics) {
        singular.addAll(List.of(topics));
        return this;
    }

    /** Records a handler running {@code task} until the returned run is closed. */
    public Run run(Task<?> task) {
        String topic = task.topic().name();
        AtomicInteger perTask = runningTasks.computeIfAbsent(task.id(), ignored -> new AtomicInteger());
        if (perTask.incrementAndGet() > 1) {
            violations.add("OneRunningPerTask: task " + task.id() + " of " + topic + " started while it was running");
        }
        AtomicInteger perIdentifier = null;
        if (singular.contains(topic)) {
            perIdentifier = runningIdentifiers.computeIfAbsent(List.of(topic, task.identifier()), ignored -> new AtomicInteger());
            if (perIdentifier.incrementAndGet() > 1) {
                violations.add("OneRunningPerIdentifier: task " + task.id() + " of " + topic + " started while another task of "
                    + task.identifier() + " was running");
            }
        }
        runs.incrementAndGet();
        AtomicInteger identifier = perIdentifier;
        return () -> {
            perTask.decrementAndGet();
            if (identifier != null) {
                identifier.decrementAndGet();
            }
        };
    }

    /** A handler run, recorded until it's closed. */
    @FunctionalInterface
    public interface Run extends AutoCloseable {

        @Override
        void close();
    }

    /** Checks the store's properties once, in one snapshot of pgtasks.queue. */
    public void sample(DataSource dataSource) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setReadOnly(true);
            try (PreparedStatement statement = connection.prepareStatement("""
                    SELECT q.task_id, q.attempt, q.claims FROM pgtasks.queue q WHERE q.attempt > q.claims LIMIT 10
                    """);
                 ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    violations.add("AttemptAtMostClaims: task " + rows.getLong(1) + " at attempt " + rows.getInt(2) + " with "
                        + rows.getInt(3) + " claims");
                }
            }
            if (!singular.isEmpty()) {
                Array topics = connection.createArrayOf("text", singular.toArray());
                try (PreparedStatement statement = connection.prepareStatement("""
                        SELECT t.name, q.identifier, array_agg(q.task_id ORDER BY q.task_id)::text
                        FROM pgtasks.queue q JOIN pgtasks.topic t ON t.id = q.topic_id
                        WHERE q.state = 'active' AND t.name = ANY (?)
                        GROUP BY t.name, q.identifier
                        HAVING count(*) > 1
                        LIMIT 10
                        """)) {
                    statement.setArray(1, topics);
                    try (ResultSet rows = statement.executeQuery()) {
                        while (rows.next()) {
                            violations.add("OneActivePerIdentifier: " + rows.getString(1) + " has tasks " + rows.getString(3) + " of "
                                + rows.getString(2) + " active at once");
                        }
                    }
                }
            }
        }
        samples.incrementAndGet();
    }

    /** Samples the store every {@code interval} until {@link #close()}, on a thread of its own. */
    public ModelInvariants sampleEvery(DataSource dataSource, Duration interval) {
        sampler = Thread.ofPlatform().daemon().name("model-invariants").start(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    sample(dataSource);
                    Thread.sleep(interval);
                } catch (InterruptedException e) {
                    return;
                } catch (SQLException e) {
                    // The database may be out of reach on purpose; sample again next time.
                }
            }
        });
        return this;
    }

    /** How many handler runs and store samples were checked, for a report. */
    public String checked() {
        return runs.get() + " handler runs and " + samples.get() + " samples of the queue";
    }

    /** Asserts that nothing broke a property, and that something was checked. */
    public void assertHeld() {
        assertThat(violations).as("the model's properties, over " + checked()).isEmpty();
        assertThat(runs.get() + samples.get()).as("handler runs and samples checked").isPositive();
    }

    /** Stops sampling. */
    @Override
    public void close() throws InterruptedException {
        Thread current = sampler;
        if (current != null) {
            current.interrupt();
            current.join();
        }
    }
}
