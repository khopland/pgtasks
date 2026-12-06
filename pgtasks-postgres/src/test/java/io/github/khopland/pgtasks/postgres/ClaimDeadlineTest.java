package io.github.khopland.pgtasks.postgres;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimedTask;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A deadline that passes while a claim scans the queue. The claim compares every task's deadline
 * with one instant: if it read the clock again for each row, the earliest task of an identifier
 * could be picked while live and then, expired by the time a later task of its identifier was
 * looked at, no longer hold that one back, and a SINGULAR claim would take both.
 */
class ClaimDeadlineTest {

    @RegisterExtension
    static PostgresExtension postgres = PostgresStoreFixture.extension();

    /** Tasks of another identifier between the two, in claim order, so the scan takes a while. */
    private static final int FILLER = 20_000;

    private PostgresStoreFixture fixture;
    private int topic, node;

    @BeforeEach
    void setUp(PostgresDatabase database) throws SQLException {
        fixture = new PostgresStoreFixture(database);
        topic = fixture.topic("topic");
        node = fixture.node("node-a");
        // The earliest task of x first in claim order, the filler next, the later task of x last.
        fixture.execute("INSERT INTO pgtasks.queue (topic_id, identifier, state, priority, payload) VALUES (" + topic + ", 'x', 'ready', 10, 'first')");
        fixture.execute("INSERT INTO pgtasks.queue (topic_id, identifier, state, priority) SELECT " + topic + ", 'y', 'ready', 5 FROM generate_series(1, "
            + FILLER + ")");
        fixture.execute("INSERT INTO pgtasks.queue (topic_id, identifier, state, priority, payload) VALUES (" + topic + ", 'x', 'ready', 0, 'second')");
        fixture.execute("ANALYZE pgtasks.queue");
    }

    @ParameterizedTest
    @EnumSource(value = Ordering.class, names = "SINGULAR.*", mode = EnumSource.Mode.MATCH_ALL)
    void a_claim_never_takes_two_tasks_of_an_identifier_whose_first_expires_meanwhile(Ordering ordering) throws SQLException {
        long scan = claimNanos(ordering);
        // Deadlines from before the claim starts to after it ends, so some fall within its scan.
        for (int step = 0; step <= 20; step++) {
            long deadline = scan * step / 16;
            try (StoreTransaction transaction = fixture.store().begin()) {
                try (PreparedStatement statement = transaction.connection().prepareStatement(TaskSchema.qualify(
                    "UPDATE pgtasks.queue SET expires_at = clock_timestamp() + ? * interval '1 microsecond' WHERE payload = 'first'", fixture.schema))) {
                    statement.setLong(1, deadline / 1_000);
                    statement.executeUpdate();
                }
                List<ClaimedTask> claimed = fixture.store().claim(transaction, TaskStore.ClaimRequest.of(topic, node, ordering, 10)).tasks();

                assertThat(claimed).filteredOn(task -> task.identifier().equals("x"))
                    .as("tasks of x claimed with the first's deadline %d µs after it was set", deadline / 1_000)
                    .hasSizeLessThanOrEqualTo(1);
                transaction.rollback();
            }
        }
    }

    /** How long a claim of the whole queue takes, rolled back. */
    private long claimNanos(Ordering ordering) throws SQLException {
        try (StoreTransaction transaction = fixture.store().begin()) {
            long started = System.nanoTime();
            fixture.store().claim(transaction, TaskStore.ClaimRequest.of(topic, node, ordering, 10));
            long took = System.nanoTime() - started;
            transaction.rollback();
            return took;
        }
    }
}
